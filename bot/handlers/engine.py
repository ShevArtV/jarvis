"""Переключение движка: ``/engine`` и его инлайн-диалог.

Модель и аккаунт — отдельными командами ``/model`` и ``/account``; новый
движок встаёт на дефолтный аккаунт и дефолтную модель.

Смена движка — не просто запись в БД: у каждого CLI свой формат транскрипта,
поэтому контекст не переносится, и пользователя надо спросить, переносить ли
текстовое резюме прежнего диалога (``_carry_keyboard`` → handoff).
"""

from __future__ import annotations

import logging
import re
import shutil

from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.constants import ParseMode
from telegram.error import BadRequest, TelegramError
from telegram.ext import ContextTypes

from bot.delivery import send_to_topic
from bot.formatting import _html_escape
from bot.handlers.commands import _topic_status_block
from bot.handlers.model import model_label
from bot.sessions import _transfer_marker, get_session, set_engine, set_pending_summary
from bot.settings import CLAUDE_CWD, DEFAULT_ENGINE_NAME
from bot.topics import _key, _kill_persistent_worker, _lock_for, active_procs
from engines import SUPPORTED_ENGINES, ensure_engine_tools, get_engine_by_name
from engines.process_control import terminate_process_tree

logger = logging.getLogger(__name__)

def _engine_keyboard(current_engine: str) -> InlineKeyboardMarkup:
    """Inline-клавиатура с кнопками выбора движка, по два в ряд. Текущий помечается ✓."""
    buttons = [
        InlineKeyboardButton(f"✓ {name}" if name == current_engine else name,
                             callback_data=f"engine_select:{name}")
        for name in SUPPORTED_ENGINES
    ]
    return InlineKeyboardMarkup([buttons[i:i + 2] for i in range(0, len(buttons), 2)])


def _carry_keyboard(old_engine: str, new_engine: str) -> InlineKeyboardMarkup:
    """Inline-клавиатура «перенести контекст?». Четвёртое поле callback_data
    (`-`) — бывший индекс модели: формат сохранён ради кнопок старых сообщений."""
    mtoken = "-"
    return InlineKeyboardMarkup([[
        InlineKeyboardButton(
            "✅ Да, с резюме",
            callback_data=f"engine_carry:{old_engine}:{new_engine}:{mtoken}:y",
        ),
        InlineKeyboardButton(
            "🚫 Нет, чисто",
            callback_data=f"engine_carry:{old_engine}:{new_engine}:{mtoken}:n",
        ),
    ]])


def _engine_precheck(key: tuple[int, int], target: str) -> tuple[bool, str, str | None]:
    """Проверяет переключение ДО действий. Возвращает (ok, message, current_engine).
    current_engine != None даже при ok=False (если запись в БД есть)."""
    available = ", ".join(SUPPORTED_ENGINES)
    if target not in SUPPORTED_ENGINES:
        return False, f"Неизвестный движок: {target!r}. Доступны: {available}.", None

    _, _, current_engine = get_session(*key)
    if target == current_engine:
        return False, (
            f"Этот топик уже на движке `{target}`. /new — если нужна свежая сессия."
        ), current_engine

    target_engine = get_engine_by_name(target)
    if shutil.which(target_engine.bin_path) is None:
        return False, (
            f"⚠️ Бинарь `{target_engine.bin_path}` не найден в PATH. "
            f"Установи {target!r} CLI или задай путь через "
            f"{target.upper()}_BIN, перезапусти бота."
        ), current_engine

    return True, "", current_engine


async def _do_engine_switch(
    key: tuple[int, int], target: str, model: str | None = None,
) -> str:
    """Финальное действие переключения (без pre-check, который уже сделан вызывающим).
    Прерывает активный процесс, создаёт новый session_id, сохраняет model (или
    NULL для движков без моделей), возвращает текст ответа."""
    _, _, current_engine = get_session(*key)
    target_engine = get_engine_by_name(target)
    mcp_ok, mcp_status = ensure_engine_tools(target_engine)

    proc = active_procs.get(key)
    if proc is not None:
        await terminate_process_tree(proc)
        active_procs.pop(key, None)
        logger.info("engine switch: killed active proc for key=%s", key)
    await _kill_persistent_worker(key, "движок переключён через /engine")

    new_id, cwd = set_engine(key[0], key[1], target, model=model)
    effective = cwd or CLAUDE_CWD
    logger.info("engine switched for key=%s: %s -> %s (new sid=%s, model=%s)",
                key, current_engine, target, new_id, model)
    mcp_line = f"\n{mcp_status}" if mcp_ok else f"\n⚠️ {mcp_status}"
    model_line = f"\nМодель: {model_label(model)}" if model else ""
    return (
        f"🔁 Движок переключён: {current_engine} → {target}"
        f"{model_line}\n"
        f"Новая сессия: {new_id}\n"
        f"Cwd сохранён: {effective}"
        f"{mcp_line}"
    )


async def _do_engine_handoff(
    key: tuple[int, int],
    old_engine_name: str,
    new_engine_name: str,
    progress_edit,
    model: str | None = None,
) -> str:
    """Сценарий «с переносом контекста»: переключить движок и велеть новому
    поднять историю топика самому (через manager_inbox).

    Раньше здесь старый движок гонялся за резюме — полный проход по всей его
    истории, самый дорогой вызов из возможных, да ещё и до переключения. Теперь
    переключение мгновенное и бесплатное: новый движок читает ровно столько,
    сколько ему нужно, и только когда ему нужно.
    """
    chat_id, thread_id = key

    lock = _lock_for(key)
    if lock.locked():
        return (
            "⚠️ Топик занят активным запросом. Дождись завершения или /stop, "
            "потом повтори переключение."
        )

    await lock.acquire()
    try:
        await progress_edit("🔁 Переключаю движок...")
        switch_text = await _do_engine_switch(key, new_engine_name, model=model)
        set_pending_summary(
            chat_id, thread_id, _transfer_marker(old_engine_name),
        )
        logger.info("handoff: stored transfer marker for key=%s (old=%s)",
                    key, old_engine_name)
        return (
            f"{switch_text}\n\n"
            f"📖 Новый движок сам поднимет историю топика через manager_inbox "
            f"при первом сообщении — резюме у {old_engine_name} не запрашиваем."
        )
    finally:
        try:
            lock.release()
        except RuntimeError:
            pass


_HINT = "\nМодель — по умолчанию (/model), аккаунт — main (/account)."


async def cmd_engine(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """/engine — показать движок топика с кнопками переключения;
    /engine <name> [--keep-context] — переключить движок. С флагом
    --keep-context новый движок сам поднимет историю топика; без флага —
    чистый старт новой сессии. Модель и аккаунт встают по умолчанию."""
    key = _key(update)
    args = [a for a in (context.args or []) if a != "--keep-context"]
    keep_context = len(args) != len(context.args or [])

    if not args:
        _, _, engine_name = get_session(*key)
        footer = _html_escape(
            f"\n\nДефолт (для новых топиков): {DEFAULT_ENGINE_NAME}\n"
            "Выбери новый движок ниже или введи /engine <name> [--keep-context].\n"
            "Модель — /model, аккаунт — /account."
        )
        await update.message.reply_text(
            _topic_status_block(key) + footer,
            parse_mode=ParseMode.HTML,
            reply_markup=_engine_keyboard(engine_name),
        )
        return

    target = args[0].strip().lower()
    _, _, current_engine = get_session(*key)
    ok, msg, _ = _engine_precheck(key, target)
    if not ok:
        await update.message.reply_text(msg)
        return

    if keep_context:
        async def _progress_edit(text: str) -> None:
            pass  # из текстовой команды не можем обновлять карточку
        text = await _do_engine_handoff(key, current_engine, target, _progress_edit)
        await update.message.reply_text(re.sub(r"<[^>]+>", "", text) + _HINT)
    else:
        text = await _do_engine_switch(key, target)
        await update.message.reply_text(
            text + "\nКонтекст прежнего диалога не переносится." + _HINT,
        )


async def on_engine_select(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Callback от inline-кнопки выбора движка. Не переключает сразу — после
    pre-check'а спрашивает: переносить контекст?"""
    query = update.callback_query
    if query is None:
        return
    data = query.data or ""
    if not data.startswith("engine_select:"):
        return
    target = data.split(":", 1)[1].strip().lower()
    key = _key(update)

    ok, msg, current = _engine_precheck(key, target)
    if not ok:
        try:
            await query.answer("Не могу переключить", show_alert=False)
        except TelegramError:
            logger.debug("failed to answer callback query", exc_info=True)
        hint = "\nМодель — /model, аккаунт — /account." if target == current else ""
        try:
            await query.edit_message_text(
                msg + hint + (f"\n\n(текущий движок: {current})" if current else ""),
                reply_markup=_engine_keyboard(current) if current else None,
            )
        except BadRequest:
            await send_to_topic(update.effective_chat, key[1], msg + hint)
        return

    try:
        await query.answer()
    except TelegramError:
        logger.debug("failed to answer callback query", exc_info=True)
    try:
        await query.edit_message_text(
            f"Переключаюсь {current} → {target}.\n"
            "Перенести контекст текущего диалога в новый движок?\n"
            "(резюме старого движка будет добавлено к первому твоему сообщению)",
            reply_markup=_carry_keyboard(current, target),
        )
    except BadRequest:
        await send_to_topic(
            update.effective_chat, key[1],
            f"Переключаюсь {current} → {target}. Перенести контекст?",
            reply_markup=_carry_keyboard(current, target),
        )


async def on_engine_carry(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Callback после ответа «Да/Нет» на вопрос о переносе контекста.
    Формат callback_data: engine_carry:<old>:<new>:-:<y|n> (модель не выбирается)."""
    query = update.callback_query
    if query is None:
        return
    data = query.data or ""
    if not data.startswith("engine_carry:"):
        return
    parts = data.split(":")
    if len(parts) != 5:
        return
    _, old_engine, new_engine, _, choice = parts
    key = _key(update)

    # Проверим, что состояние с момента предыдущего шага не изменилось.
    ok, msg, current = _engine_precheck(key, new_engine)
    if not ok or current != old_engine:
        try:
            await query.answer("Состояние изменилось", show_alert=False)
        except TelegramError:
            logger.debug("failed to answer callback query", exc_info=True)
        try:
            await query.edit_message_text(
                (msg or f"Состояние изменилось: текущий движок — {current}.")
                + ("\n\nВыбери движок заново." if current else ""),
                reply_markup=_engine_keyboard(current) if current else None,
            )
        except BadRequest:
            await send_to_topic(update.effective_chat, key[1],
                                msg or "Состояние изменилось.")
        return

    try:
        await query.answer()
    except TelegramError:
        logger.debug("failed to answer callback query", exc_info=True)

    if choice == "n":
        text = await _do_engine_switch(key, new_engine)
        text += "\nКонтекст прежнего диалога не переносится." + _HINT
        try:
            await query.edit_message_text(text)
        except BadRequest:
            await send_to_topic(update.effective_chat, key[1], text)
        return

    # choice == 'y' — handoff с резюме. Может занять десятки секунд.
    async def progress_edit(t: str) -> None:
        try:
            await query.edit_message_text(t)
        except BadRequest:
            pass

    text = await _do_engine_handoff(key, old_engine, new_engine, progress_edit)
    text += _html_escape(_HINT)
    try:
        await query.edit_message_text(text, parse_mode=ParseMode.HTML)
    except BadRequest:
        # Возможно HTML невалиден — fallback на plain.
        plain = re.sub(r"<[^>]+>", "", text)
        try:
            await query.edit_message_text(plain)
        except BadRequest:
            await send_to_topic(update.effective_chat, key[1], plain)
