"""Выбор аккаунта движка топика: ``/account`` (кнопки) и ``/account <имя>``.

Аккаунты движка настраиваются в JARVIS_ACCOUNTS (engines/accounts.py). Смена
аккаунта сохраняет сессию; живой процесс топика гасится — он залогинен под
прежним аккаунтом. Модель, которой нет у нового аккаунта, сбрасывается на
дефолт движка: у аккаунтов списки моделей разные.
"""

from __future__ import annotations

import asyncio
import logging

from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.error import BadRequest, TelegramError
from telegram.ext import ContextTypes

from bot.delivery import send_to_topic
from bot.sessions import get_model, get_session, update_model_only
from bot.topic_account import get_account, set_account
from bot.topics import _key, _kill_persistent_worker, _lock_for
from engines import get_engine_by_name
from engines.accounts import account_names

logger = logging.getLogger(__name__)


def account_rows(key: tuple[int, int]) -> list[list[InlineKeyboardButton]]:
    """Ряд кнопок аккаунтов движка топика; пусто, если выбирать не из чего."""
    _, _, engine_name = get_session(*key)
    names = account_names(engine_name)
    if len(names) < 2:
        return []
    current = get_account(*key)
    return [[
        InlineKeyboardButton(
            f"👤 ✓ {name}" if name == current else f"👤 {name}",
            callback_data=f"account_select:{engine_name}:{name}",
        )
        for name in names
    ]]


async def switch_account(key: tuple[int, int], engine_name: str, account: str) -> str:
    """Переключает аккаунт топика; возвращает текст ответа."""
    _, _, current_engine = get_session(*key)
    if engine_name != current_engine:
        return f"Топик уже на движке `{current_engine}`, аккаунт не сменён. Открой /account заново."
    names = account_names(engine_name)
    if account not in names:
        return f"У движка `{engine_name}` нет аккаунта {account!r}. Доступны: {', '.join(names)}."
    current = get_account(*key)
    if account == current:
        return f"Топик уже на аккаунте {account} ({engine_name})."
    if _lock_for(key).locked():
        return "⚠️ Топик занят активным запросом. Дождись завершения или /stop, потом повтори."
    await _kill_persistent_worker(key, "аккаунт сменён через /account")
    set_account(key[0], key[1], account)
    logger.info("account switched for key=%s engine=%s: %s -> %s",
                key, engine_name, current, account)
    model_line = ""
    model = get_model(*key)
    engine = get_engine_by_name(engine_name)
    if model and model not in await asyncio.to_thread(engine.models_for, account):
        update_model_only(key[0], key[1], None)
        model_line = f"\nМодели {model} у аккаунта {account} нет — стоит модель по умолчанию (/model)."
    return (
        f"👤 Аккаунт {engine_name}: {current} → {account}.\n"
        "Сессия сохранена, следующий ход пойдёт под новым аккаунтом."
        f"{model_line}"
    )


async def on_account_select(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Callback ``account_select:<engine>:<account>``."""
    query = update.callback_query
    if query is None:
        return
    parts = (query.data or "").split(":", 2)
    if len(parts) != 3:
        return
    _, engine_name, account = parts
    key = _key(update)
    text = await switch_account(key, engine_name, account)
    try:
        await query.answer()
    except TelegramError:
        logger.debug("failed to answer callback query", exc_info=True)
    try:
        await query.edit_message_text(text)
    except BadRequest:
        await send_to_topic(update.effective_chat, key[1], text)


async def cmd_account(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """/account — аккаунты движка топика кнопками; /account <имя> — сменить."""
    key = _key(update)
    args = [a.lstrip("@") for a in (context.args or []) if a.strip("@")]
    _, _, engine_name = get_session(*key)
    if args:
        await update.message.reply_text(await switch_account(key, engine_name, args[0]))
        return
    rows = account_rows(key)
    if not rows:
        await update.message.reply_text(
            f"У движка {engine_name} один аккаунт ({get_account(*key)}), выбирать не из чего."
        )
        return
    await update.message.reply_text(
        f"Движок: {engine_name}, аккаунт: {get_account(*key)}.\n"
        "Выбери аккаунт — сессия сохранится.",
        reply_markup=InlineKeyboardMarkup(rows),
    )
