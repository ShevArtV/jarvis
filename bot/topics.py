"""Топик как рабочее место: ключ, роль, разделяемое состояние.

Топик Telegram — единица работы Jarvis: у него свой cwd, движок и своя очередь.
Здесь то, что относится к топику как таковому, до всякой бизнес-логики.

**Про разделяемое состояние.** Словари ниже — не кэш, а рабочие реестры живых
объектов: локов, процессов, живых воркеров. Они делятся ПО ССЫЛКЕ, поэтому
модули, которым они нужны, импортируют их отсюда и работают с тем же объектом.
Переприсваивать их нельзя (``chat_locks = {}`` в другом модуле создаст второй
реестр, и per-topic лок перестанет что-либо защищать) — только мутировать.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os

from telegram import Update

from bot.db import _db
from bot.settings import int_env
from bot.timeutil import utcnow
from engines.process_control import terminate_process_tree

logger = logging.getLogger(__name__)

TopicKey = tuple[int, int]


def _resolve_topic_from_env(prefix: str) -> TopicKey | None:
    raw_chat = os.environ.get(f"JARVIS_{prefix}_CHAT_ID")
    raw_thread = os.environ.get(f"JARVIS_{prefix}_THREAD_ID")
    if not (raw_chat and raw_thread):
        return None
    try:
        return int(raw_chat), int(raw_thread)
    except ValueError:
        logger.warning(
            "JARVIS_%s_{CHAT,THREAD}_ID not int: %r/%r",
            prefix, raw_chat, raw_thread,
        )
        return None


def resolve_secretary_topic() -> TopicKey | None:
    """Return the Secretary topic, or None.

    The old Manager topic becomes Secretary. New installs may set explicit
    JARVIS_SECRETARY_* variables; existing installs keep working through
    JARVIS_MANAGER_* as the compatibility alias.
    """
    return _resolve_topic_from_env("SECRETARY") or _resolve_topic_from_env("MANAGER")


def resolve_teamlead_topic() -> TopicKey | None:
    """Return the Teamlead topic, or fall back to Secretary/legacy Manager.

    Engineering notices must not disappear while the new topic is being wired.
    Once JARVIS_TEAMLEAD_* is configured, they stop waking Secretary.
    """
    return _resolve_topic_from_env("TEAMLEAD") or resolve_secretary_topic()


def resolve_manager_topic() -> TopicKey | None:
    """Compatibility alias for the old Manager topic, now Secretary.

    Existing MCP tools, docs and tests still use the manager naming. Keep the
    API stable while the human-facing role is split into Secretary + Teamlead.
    """
    return resolve_secretary_topic()


def resolve_service_topic(role: str) -> TopicKey | None:
    """Resolve a service role target used for notices/auto-kick."""
    role = (role or "").strip().lower()
    if role in {"teamlead", "lead", "engineering"}:
        return resolve_teamlead_topic()
    if role in {"secretary", "manager", "communications", "communication"}:
        return resolve_secretary_topic()
    logger.warning("unknown service topic role %r", role)
    return None


def resolve_job_notice_target(
    origin_chat_id: int | None,
    origin_thread_id: int | None,
) -> TopicKey | None:
    """Кому адресован нотис по job'у: топику-инициатору делегирования.

    origin_* приходят из строки jobs (их пишет manager_send). Пусты у старых
    job и у self_notice — тогда fallback на Тимлида, как было до разделения
    адресатов. Без инициатора любой job будил Тимлида, и тот вклинивался в
    чужую задачу — вплоть до параллельной сессии в одном топике.
    """
    if origin_chat_id is None or origin_thread_id is None:
        return resolve_teamlead_topic()
    return origin_chat_id, origin_thread_id


def resolve_topic_role(key: TopicKey) -> str:
    """Role of a Jarvis topic for external per-topic MCP credentials.

    The selected LLM engine is irrelevant here — the role belongs to the topic.
    External MCP servers use it to pick credentials, so that one forum can act
    under two identities without either leaking into the other's topics.
    """
    if _resolve_topic_from_env("TEAMLEAD") == key:
        return "teamlead"
    if resolve_secretary_topic() == key:
        return "secretary"
    if _resolve_topic_from_env("REVIEWER") == key:
        return "reviewer"
    return "agent"


def save_message_context(chat_id: int, message_id: int, ctx: dict) -> None:
    with _db() as conn:
        conn.execute(
            "INSERT OR REPLACE INTO messages(chat_id, message_id, context_json, created_at) "
            "VALUES (?, ?, ?, ?)",
            (chat_id, message_id, json.dumps(ctx, ensure_ascii=False),
             utcnow().isoformat()),
        )


def load_message_context(chat_id: int, message_id: int) -> dict | None:
    with _db() as conn:
        row = conn.execute(
            "SELECT context_json, created_at FROM messages WHERE chat_id = ? AND message_id = ?",
            (chat_id, message_id),
        ).fetchone()
        if not row:
            return None
        try:
            ctx = json.loads(row[0])
        except json.JSONDecodeError:
            return None
        ctx["_created_at"] = row[1]
        return ctx


# Последнее известное сообщение топика: key -> telegram_message_id.
# Нужен журналу хода: он правит СВОЁ сообщение, и если ниже него уже успело
# уехать что-то ещё (вопрос ask_user, ответ бота, реплика пользователя),
# трансляция продолжается в сообщение, которое уехало вверх и которого не
# видно на экране. Реестр даёт журналу повод отцепиться и начать новое
# сообщение внизу топика.
last_topic_message: dict[TopicKey, int] = {}


def note_topic_message(chat_id: int | None, thread_id: int, message_id: int | None) -> None:
    """Запомнить, что в топик уехало сообщение с таким id.

    Реестр вспомогательный: если id по какой-то причине неизвестен, это не
    повод ронять саму отправку.
    """
    if not message_id or chat_id is None:
        return
    key = (chat_id, thread_id or 0)
    if message_id > last_topic_message.get(key, 0):
        last_topic_message[key] = message_id


def latest_topic_message_id(chat_id: int, thread_id: int) -> int:
    """Самое свежее известное сообщение топика.

    Реестр в памяти знает только про то, что отправил сам бот. Вопросы
    ask_user шлёт ДРУГОЙ процесс (MCP-сервер), а входящие реплики
    пользователя пишет хендлер, — поэтому сверяемся ещё и с БД.
    """
    thread_id = thread_id or 0
    best = last_topic_message.get((chat_id, thread_id), 0)
    try:
        with _db() as conn:
            row = conn.execute(
                "SELECT MAX(telegram_message_id) FROM messages_log "
                "WHERE chat_id = ? AND thread_id = ?",
                (chat_id, thread_id),
            ).fetchone()
            if row and row[0]:
                best = max(best, int(row[0]))
            row = conn.execute(
                "SELECT MAX(telegram_message_id) FROM ask_requests "
                "WHERE chat_id = ? AND thread_id = ?",
                (chat_id, thread_id),
            ).fetchone()
            if row and row[0]:
                best = max(best, int(row[0]))
    except Exception:
        logger.debug("latest_topic_message_id: db lookup failed", exc_info=True)
    return best


def _key(update: Update) -> tuple[int, int]:
    chat_id = update.effective_chat.id
    msg = update.message or update.effective_message
    thread_id = 0
    if msg is not None and getattr(msg, "is_topic_message", False):
        thread_id = msg.message_thread_id or 0
    return chat_id, thread_id


chat_locks: dict[tuple[int, int], asyncio.Lock] = {}


active_procs: dict[tuple[int, int], asyncio.subprocess.Process] = {}


# Отдельный реестр для /spawn: key=(chat_id, thread_id, spawn_id_hex).
# Основной /stop не трогает эти процессы; снять spawn можно через /stop <spawn_id>.
spawn_procs: dict[tuple[int, int, str], asyncio.subprocess.Process] = {}


# Живые процессы для топиков с /persistent on. Отдельно от active_procs:
# эти сообщения НЕ идут через chat_locks — сообщение, пришедшее пока живой
# процесс занят ходом, дописывается в него, а не ждёт очереди.
persistent_workers: dict[tuple[int, int], object] = {}


# Запуск живого процесса занимает секунды (await start_persistent_*). Без
# per-key лока два почти одновременных хода топика успевали оба увидеть пустой
# persistent_workers и поднять по процессу — второй затирал первого в реестре,
# а первый оставался сиротой на той же сессии.
persistent_spawn_locks: dict[tuple[int, int], asyncio.Lock] = {}


# Простаивающий живой процесс не экономит токены (сессия и так резюмируется
# с диска) — только задержку на старте. Держать его вечно смысла нет.
PERSISTENT_IDLE_MINUTES = int_env("JARVIS_PERSISTENT_IDLE_MINUTES", 20)
# Процесс с фоновой работой (субагент, фоновая команда) reaper не трогает, но
# не дольше этого срока простоя — зависшая задача не держит процесс вечно.
BACKGROUND_MAX_HOURS = int_env("JARVIS_BACKGROUND_MAX_HOURS", 6)


def _lock_for(key: tuple[int, int]) -> asyncio.Lock:
    lock = chat_locks.get(key)
    if lock is None:
        lock = asyncio.Lock()
        chat_locks[key] = lock
    return lock


# Реестр отменяемых ожидающих запросов: queue_id -> asyncio.Event.
# Когда запрос ждёт освобождения lock'а топика, в реестре лежит его event.
# Callback "cancel_queue:<queue_id>" выставляет event, ожидающая корутина видит
# это и выходит, не захватывая lock и не вызывая claude.
# Когда запрос уже начал выполняться (lock захвачен) — его id удаляется из реестра;
# попытка отменить в этот момент отвечает пользователю «используй /stop».
pending_queue: dict[str, asyncio.Event] = {}


async def wait_turn_end(worker) -> None:
    """Дождаться конца идущего хода живого процесса (или его смерти).
    Результат хода не трогаем: его ждёт и доставляет тот, кто ход начал."""
    while worker.busy and not worker.dead:
        fut = worker.pending_future
        if fut is not None and not fut.done():
            await asyncio.wait({fut}, timeout=5.0)
        else:
            await asyncio.sleep(0.5)


async def _kill_persistent_worker(key: tuple[int, int], reason: str) -> bool:
    """Убить живой процесс топика, если есть. Будит того, кто ждёт
    результата текущего хода (не вешает его до прерывания по тишине). Возвращает
    True, если воркер был и его убили."""
    worker = persistent_workers.pop(key, None)
    if worker is None:
        return False
    logger.info("killing persistent worker key=%s reason=%s", key, reason)
    worker.dead = True
    if worker.pending_future is not None and not worker.pending_future.done():
        worker.pending_future.set_result((False, reason))
    if worker.reader_task is not None:
        worker.reader_task.cancel()
    stderr_task = getattr(worker, "stderr_task", None)
    if stderr_task is not None:
        stderr_task.cancel()
    await terminate_process_tree(worker.proc)
    return True
