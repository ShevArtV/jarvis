"""Служебная строка агенту: сброс контекста отложен из-за фоновых субагентов.

Уходит вместе со следующим ходом, не чаще раза за сеанс; оператору ничего не
отправляется, живые субагенты не трогаются."""

from __future__ import annotations

import asyncio
import logging

from bot.db import _db
from bot.session_lanes import get_rotate_reasons
from bot.sessions import get_session
from bot.settings import context_rotate_tokens
from bot.topic_account import get_account
from engines.accounts import engine_account_scope
from engines.background_work import has_background_work
from engines.session_usage import inspect_session_usage

logger = logging.getLogger(__name__)

# Сеансы, чей ход со строкой ещё идёт: довесок к нему строку не повторяет.
_in_flight: set[tuple[tuple[int, int], str]] = set()


async def submit_with_rotate_notice(
    worker, key: tuple[int, int], prompt: str, **kwargs,
) -> tuple[bool, asyncio.Future | None]:
    """``worker.submit`` со служебной строкой, если она нужна.

    Отметка «предупреждён» ставится после успешного хода: submit не сообщает о
    неудачной записи в процесс, и отметка при отправке потеряла бы строку."""
    session_id, notice = _notice_for(worker, key)
    if notice is None:
        return await worker.submit(prompt, **kwargs)

    mark = (key, session_id)
    _in_flight.add(mark)
    fut = None
    try:
        is_new, fut = await worker.submit(f"{notice}\n\n{prompt}", **kwargs)
    finally:
        if fut is None:
            _in_flight.discard(mark)
    if fut is not None:
        fut.add_done_callback(lambda done: _on_turn_done(mark, done))
    return is_new, fut


def _notice_for(worker, key: tuple[int, int]) -> tuple[str, str | None]:
    """(session_id, строка); None — предупреждать не нужно. Ошибка ход не роняет."""
    try:
        if not has_background_work(worker) or "background" not in get_rotate_reasons(*key):
            return "", None
        session_id, cwd, engine = get_session(*key)
        if (key, session_id) in _in_flight or _notified_session(key) == session_id:
            return session_id, None
        with engine_account_scope(engine, get_account(*key)):
            usage = inspect_session_usage(engine, session_id, cwd)
        size = usage.threshold_tokens
        return session_id, (
            "[SYSTEM NOTE: сброс контекста отложен — ещё работают твои фоновые "
            f"субагенты или команды. Контекст: {size if size is not None else 'неизвестно'} из "
            f"{context_rotate_tokens(key)} токенов. Новых субагентов не запускай, запиши "
            "состояние работы: когда текущие закончат, сеанс закроется.]"
        )
    except Exception:
        logger.exception("rotate notice failed key=%s", key)
        return "", None


def _on_turn_done(mark: tuple[tuple[int, int], str], fut: asyncio.Future) -> None:
    _in_flight.discard(mark)
    if fut.cancelled() or fut.exception() is not None or not fut.result()[0]:
        return  # ход не состоялся — строка уйдёт со следующим
    key, session_id = mark
    try:
        with _db() as conn:
            conn.execute(
                "UPDATE sessions SET rotate_notice_session = ? "
                "WHERE chat_id = ? AND thread_id = ?",
                (session_id, *key),
            )
    except Exception:
        logger.exception("rotate notice mark failed key=%s", key)


def _notified_session(key: tuple[int, int]) -> str | None:
    with _db() as conn:
        row = conn.execute(
            "SELECT rotate_notice_session FROM sessions WHERE chat_id = ? AND thread_id = ?",
            key,
        ).fetchone()
    return row[0] if row else None
