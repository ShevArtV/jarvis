"""Выбор модели топика: ``/model``.

Список — полный набор моделей движка топика под его аккаунтом (у аккаунтов
списки разные, см. engines/base.py). Смена модели сохраняет сессию; живой
процесс топика гасится — модель он получает один раз, при запуске. Кнопок у Telegram не больше 100 на сообщение, а у opencode моделей больше —
поэтому список листается страницами.
"""

from __future__ import annotations

import asyncio
import logging

from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.error import BadRequest, TelegramError
from telegram.ext import ContextTypes

from bot.delivery import send_to_topic
from bot.session_lanes import dialog_busy_reasons
from bot.sessions import get_model, get_session, update_model_only
from bot.topic_account import get_account
from bot.topics import (
    _key,
    _kill_persistent_worker,
    persistent_spawn_locks,
    persistent_workers,
)
from engines import get_engine_by_name
from engines.model_cache import label_for

logger = logging.getLogger(__name__)

PAGE_SIZE = 20
DEFAULT_TOKEN = "-"


def model_label(model: str) -> str:
    """Сокращение для отображения: 'deepseek/deepseek-v4-flash' → 'deepseek-v4-flash'.

    Провайдера прячем, только если он и так дублируется в имени модели: в списке
    opencode рядом живут 'deepseek/deepseek-chat' и 'opencode/hy3-free', и у
    второго провайдер — единственное, что говорит, чья это модель.
    Если CLI сообщил имя модели (claude: 'opus' → 'Opus 5.5') — показываем его."""
    label = label_for(model)
    if label:
        return label
    provider, _, short = model.partition("/")
    if short and short.startswith(provider):
        return short
    return model


async def topic_models(key: tuple[int, int]) -> tuple[str, str, list[str]]:
    """(движок, аккаунт, модели) топика. Холодный кэш опрашивает CLI — в потоке."""
    _, _, engine_name = get_session(*key)
    account = get_account(*key)
    engine = get_engine_by_name(engine_name)
    models = await asyncio.to_thread(engine.models_for, account)
    return engine_name, account, list(models)


def model_keyboard(
    engine_name: str, models: list[str], current: str | None, page: int,
) -> InlineKeyboardMarkup:
    """Страница моделей: по одной в строке, текущая с ✓; снизу — дефолт
    движка и листание. В callback_data — индекс, а не имя: лимит 64 байта."""
    pages = max(1, -(-len(models) // PAGE_SIZE))
    page = min(max(page, 0), pages - 1)
    start = page * PAGE_SIZE
    rows = [
        [InlineKeyboardButton(
            f"✓ {model_label(m)}" if m == current else model_label(m),
            callback_data=f"model_select:{engine_name}:{idx}",
        )]
        for idx, m in enumerate(models[start:start + PAGE_SIZE], start)
    ]
    rows.append([InlineKeyboardButton(
        "✓ По умолчанию" if current is None else "По умолчанию",
        callback_data=f"model_select:{engine_name}:{DEFAULT_TOKEN}",
    )])
    if pages > 1:
        nav = []
        if page > 0:
            nav.append(InlineKeyboardButton("◀", callback_data=f"model_page:{engine_name}:{page - 1}"))
        nav.append(InlineKeyboardButton(f"{page + 1}/{pages}", callback_data=f"model_page:{engine_name}:{page}"))
        if page < pages - 1:
            nav.append(InlineKeyboardButton("▶", callback_data=f"model_page:{engine_name}:{page + 1}"))
        rows.append(nav)
    return InlineKeyboardMarkup(rows)


def _header(engine_name: str, account: str, current: str | None, total: int) -> str:
    now = model_label(current) if current else "по умолчанию"
    return (
        f"Движок: {engine_name}, аккаунт: {account}.\n"
        f"Модель: {now}. Доступно моделей: {total}.\n"
        "Выбери модель — контекст сессии сохранится."
    )


def _busy_text(key: tuple[int, int]) -> str | None:
    """Почему живой процесс нельзя погасить сейчас; None — можно.

    Разовый процесс (oneshot) не мешает: он доработает на прежней модели,
    а следующий ход возьмёт новую."""
    spawn_lock = persistent_spawn_locks.get(key)
    if spawn_lock is not None and spawn_lock.locked():
        return "⚠️ Живой процесс топика запускается, модель не сменена. Повтори через несколько секунд."
    if key not in persistent_workers:
        return None
    reasons = set(dialog_busy_reasons(key)) - {"oneshot"}
    if not reasons:
        return None
    if reasons == {"background"}:
        return (
            "⚠️ В топике идёт фоновая работа, модель не сменена. Дождись её завершения "
            "и повтори (или /new — новый сеанс, фоновая работа прервётся)."
        )
    return "⚠️ Топик занят активным запросом, модель не сменена. Дождись завершения или /stop, потом повтори."


async def _set_model(key: tuple[int, int], engine_name: str, model: str | None) -> str:
    if model != get_model(*key):
        busy = _busy_text(key)
        if busy:
            return busy
        update_model_only(key[0], key[1], model)
        await _kill_persistent_worker(key, "модель сменена через /model")
        logger.info("model changed for key=%s engine=%s: -> %s", key, engine_name, model)
    shown = model_label(model) if model else "по умолчанию"
    return f"Модель {engine_name}: {shown}.\nКонтекст сессии сохранён."


def _match(models: list[str], query: str) -> list[str]:
    q = query.strip().lower()
    exact = [m for m in models if q in (m.lower(), model_label(m).lower())]
    if exact:
        return exact[:1]
    return [m for m in models if q in m.lower() or q in model_label(m).lower()]


async def cmd_model(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """/model — список моделей топика кнопками; /model <подстрока> — сменить."""
    key = _key(update)
    engine_name, account, models = await topic_models(key)
    current = get_model(*key)
    query = " ".join(context.args or []).strip()
    if not models:
        await update.message.reply_text(f"У движка {engine_name} модель не выбирается.")
        return
    if query:
        if query.lower() in ("default", "по умолчанию", DEFAULT_TOKEN):
            await update.message.reply_text(await _set_model(key, engine_name, None))
            return
        found = _match(models, query)
        if len(found) != 1:
            await update.message.reply_text(
                f"{query!r} подходит к {len(found)} моделям {engine_name}. "
                "Открой /model без аргументов и выбери кнопкой."
            )
            return
        await update.message.reply_text(await _set_model(key, engine_name, found[0]))
        return
    page = models.index(current) // PAGE_SIZE if current in models else 0
    await update.message.reply_text(
        _header(engine_name, account, current, len(models)),
        reply_markup=model_keyboard(engine_name, models, current, page),
    )


async def _answer(query, text: str | None = None) -> None:
    try:
        await query.answer(text)
    except TelegramError:
        logger.debug("failed to answer callback query", exc_info=True)


async def _edit(update: Update, key: tuple[int, int], text: str, markup=None) -> None:
    try:
        await update.callback_query.edit_message_text(text, reply_markup=markup)
    except BadRequest as exc:
        if "not modified" in str(exc).lower():
            return
        await send_to_topic(update.effective_chat, key[1], text, reply_markup=markup)


async def on_model_select(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Callback ``model_select:<engine>:<idx|->``."""
    query = update.callback_query
    if query is None:
        return
    parts = (query.data or "").split(":")
    if len(parts) != 3:
        return
    _, engine_name, token = parts
    key = _key(update)
    current_engine, _, models = await topic_models(key)
    if engine_name != current_engine:
        await _answer(query)
        await _edit(update, key, f"Топик уже на движке {current_engine}. Открой /model заново.")
        return
    if token == DEFAULT_TOKEN:
        chosen = None
    else:
        try:
            idx = int(token)
        except ValueError:
            return
        if not 0 <= idx < len(models):
            await _answer(query, "Список моделей обновился, открой /model заново")
            return
        chosen = models[idx]
    await _answer(query)
    await _edit(update, key, await _set_model(key, engine_name, chosen))


async def on_model_page(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Callback ``model_page:<engine>:<page>`` — листание списка."""
    query = update.callback_query
    if query is None:
        return
    parts = (query.data or "").split(":")
    if len(parts) != 3:
        return
    try:
        page = int(parts[2])
    except ValueError:
        return
    key = _key(update)
    engine_name, account, models = await topic_models(key)
    await _answer(query)
    if engine_name != parts[1]:
        await _edit(update, key, f"Топик уже на движке {engine_name}. Открой /model заново.")
        return
    current = get_model(*key)
    await _edit(
        update, key,
        _header(engine_name, account, current, len(models)),
        model_keyboard(engine_name, models, current, page),
    )
