"""Апдейты Telegram Business: личка оператора → журнал и триггер Секретарю.

Один ``TypeHandler`` раньше всех обработчиков ядра: business-апдейты забираются
целиком (``ApplicationHandlerStop``), иначе ``unauthorized_handler`` ответил бы
собеседнику оператора от его имени. Подключение чужого пользователя (не из
``ALLOWED_USER_IDS``) и его сообщения игнорируются.

Будят Секретаря только входящие и их правки. Исходящие оператора и ответы бота от
его имени пишутся в журнал для контекста, удаления — отметкой."""

from __future__ import annotations

import asyncio
import logging

from telegram import Message, Update
from telegram.ext import ApplicationHandlerStop, ContextTypes

from bot.db import _db
from bot.queues import enqueue_agent_trigger
from bot.timeutil import utcnow
from bot.topics import resolve_secretary_topic
from config import ALLOWED_USER_IDS
from plugins.tg_business import store

logger = logging.getLogger(__name__)

SOURCE = "tg_business"
TRIGGER_ROLE = "manager"

_MEDIA = (
    ("photo", "фото"), ("video", "видео"), ("voice", "голосовое"),
    ("video_note", "кружок"), ("audio", "аудио"), ("document", "файл"),
    ("sticker", "стикер"), ("animation", "GIF"), ("contact", "контакт"),
    ("location", "геопозиция"), ("poll", "опрос"),
)


def describe(msg: Message) -> str:
    """Текст сообщения; у медиа — пометка вида и подпись."""
    text = msg.text or msg.caption or ""
    kinds = [label for attr, label in _MEDIA if getattr(msg, attr, None)]
    if kinds:
        text = f"[{', '.join(kinds)}] {text}".strip()
    return text or "[сообщение без текста]"


def _user_label(user) -> str:
    if user is None:
        return "?"
    label = user.full_name or str(user.id)
    return f"{label} (@{user.username})" if user.username else label


def _record(msg: Message, conn_id: str, owner_id: int) -> dict:
    outgoing = msg.sender_business_bot is not None or (
        msg.from_user is not None and msg.from_user.id == owner_id)
    return {
        "chat_id": msg.chat_id,
        "message_id": msg.message_id,
        "connection_id": conn_id,
        "direction": "out" if outgoing else "in",
        "chat_title": msg.chat.full_name or msg.chat.title or str(msg.chat_id),
        "sender": _user_label(msg.from_user),
        "text": describe(msg),
        "date": msg.date.isoformat(),
    }


def trigger_text(rec: dict, edited: bool, reply_to: Message | None) -> str:
    head = (f"Личка Telegram — {rec['sender']} → тебе "
            f"(chat_id={rec['chat_id']}, message_id={rec['message_id']})")
    if edited:
        head += ", сообщение изменено"
    parts = [head]
    if reply_to is not None:
        parts.append(f"В ответ на: {describe(reply_to)[:300]}")
    parts.append(rec["text"])
    return "\n".join(parts)


def _known_connection(conn_id: str) -> dict | None:
    with _db() as conn:
        store.ensure_schema(conn)
        return store.get_connection(conn, conn_id)


def _save_connection(bc) -> None:
    can_reply = bool(bc.rights and bc.rights.can_reply)
    with _db() as conn:
        store.ensure_schema(conn)
        store.save_connection(conn, bc.id, bc.user.id, bc.is_enabled, can_reply,
                              utcnow().isoformat())


async def _connection(context: ContextTypes.DEFAULT_TYPE, conn_id: str) -> dict | None:
    """Подключение разрешённого пользователя; неизвестное — дозапрос у Telegram
    (подключили до установки плагина или апдейт подключения потерялся)."""
    found = await asyncio.to_thread(_known_connection, conn_id)
    if found is None:
        try:
            bc = await context.bot.get_business_connection(conn_id)
        except Exception as exc:  # noqa: BLE001 — без подключения сообщение не наше
            logger.warning("tg_business: getBusinessConnection %s failed: %s", conn_id, exc)
            return None
        await asyncio.to_thread(_save_connection, bc)
        found = await asyncio.to_thread(_known_connection, conn_id)
    if found is None or found["user_id"] not in ALLOWED_USER_IDS:
        return None
    return found


def _store_and_trigger(rec: dict, edited: bool, text: str | None) -> None:
    with _db() as conn:
        store.ensure_schema(conn)
        store.save_message(conn, rec, edited)
    if text is None:
        return
    topic = resolve_secretary_topic()
    if topic is None:
        logger.warning("tg_business: no Secretary topic (JARVIS_SECRETARY_*/"
                       "JARVIS_MANAGER_*) — message stored, no trigger")
        return
    item = f"{rec['chat_id']}:{rec['message_id']}"
    if edited:
        item += f":{utcnow().isoformat()}"
    enqueue_agent_trigger(*topic, text, SOURCE, role=TRIGGER_ROLE,
                          seen_key=(SOURCE, "edit" if edited else "msg", item))


def _mark_deleted(chat_id: int, ids: list[int]) -> None:
    with _db() as conn:
        store.ensure_schema(conn)
        store.mark_deleted(conn, chat_id, ids)


async def _on_message(context, msg: Message, edited: bool) -> None:
    found = await _connection(context, msg.business_connection_id)
    if found is None or not found["is_enabled"]:
        return
    rec = _record(msg, found["id"], found["user_id"])
    text = None
    if rec["direction"] == "in":
        text = trigger_text(rec, edited, msg.reply_to_message)
    await asyncio.to_thread(_store_and_trigger, rec, edited, text)


async def handle_business_update(update: Update,
                                 context: ContextTypes.DEFAULT_TYPE) -> None:
    if update.business_connection is not None:
        bc = update.business_connection
        if bc.user.id in ALLOWED_USER_IDS:
            await asyncio.to_thread(_save_connection, bc)
            logger.info("tg_business: connection %s enabled=%s", bc.id, bc.is_enabled)
        else:
            logger.warning("tg_business: connection from foreign user %s ignored",
                           bc.user.id)
    elif update.business_message is not None:
        await _on_message(context, update.business_message, edited=False)
    elif update.edited_business_message is not None:
        await _on_message(context, update.edited_business_message, edited=True)
    elif update.deleted_business_messages is not None:
        deleted = update.deleted_business_messages
        if await _connection(context, deleted.business_connection_id) is not None:
            await asyncio.to_thread(_mark_deleted, deleted.chat.id,
                                    list(deleted.message_ids))
    else:
        return
    raise ApplicationHandlerStop
