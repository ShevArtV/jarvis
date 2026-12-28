"""Наблюдение за ходом со стороны бота: ждёт ли агент ответа оператора, кому
сообщить о долгом ходе и чем закончить ход, прерванный по тишине.

Сами пороги и ожидание — в ``engines/turn_wait.py``."""

from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import timedelta

from telegram.ext import Application

from bot.asks import POLL_STALE_SECONDS
from bot.db import _db
from bot.delivery import _send_manager_notice
from bot.timeutil import utcnow
from bot.topics import TopicKey, _kill_persistent_worker, resolve_job_notice_target
from engines import turn_wait
from engines.turn_wait import TurnInterrupted, TurnWatch, current_watch, wait_turn, watch_scope

logger = logging.getLogger(__name__)

# Дольше вопрос не живёт: предел timeout_seconds у ask_user.
ASK_MAX_SECONDS = 3600

_app: Application | None = None


def setup(app: Application) -> None:
    """Старт бота: через ``app`` уходят уведомления о долгих ходах."""
    global _app
    _app = app
    if os.environ.get("CLAUDE_TIMEOUT", "").strip():
        logger.warning(
            "CLAUDE_TIMEOUT больше не действует: ход claude прерывается по тишине, "
            "срок — JARVIS_TURN_SILENCE (сейчас %s с). Убери переменную из .env.",
            turn_wait.SILENCE,
        )


def agent_waits_for_operator(key: TopicKey) -> bool:
    """В топике открыт ``ask_user``, и агент его ещё опрашивает.

    Только чтение: ``get_pending_ask`` заодно закрывает брошенные вопросы."""
    now = utcnow()
    fresh = (now - timedelta(seconds=POLL_STALE_SECONDS)).isoformat()
    oldest = (now - timedelta(seconds=ASK_MAX_SECONDS)).isoformat()
    with _db() as conn:
        row = conn.execute(
            # polled_at IS NULL — MCP-сервер старой версии пульса не пишет.
            "SELECT 1 FROM ask_requests WHERE chat_id = ? AND thread_id = ? "
            "AND status = 'pending' AND (polled_at >= ? "
            "OR (polled_at IS NULL AND created_at >= ?)) LIMIT 1",
            (*key, fresh, oldest),
        ).fetchone()
    return row is not None


def new_watch(
    key: TopicKey, job_id: int | None = None, origin: tuple[int | None, int | None] = (None, None),
) -> TurnWatch:
    """Наблюдение за ходом топика. ``origin`` — инициатор job'а."""

    async def notify(elapsed: float, action: str) -> None:
        await _notify_long(key, job_id, origin, elapsed, action)

    return TurnWatch(key=key, asking=lambda: agent_waits_for_operator(key), notify_long=notify)


@contextmanager
def ensure_watch(key: TopicKey) -> Iterator[TurnWatch]:
    """Наблюдение вызывающего, если оно есть, иначе новое: повторы одного хода
    делят общее начало отсчёта и одно уведомление."""
    watch = current_watch()
    if watch is not None and watch.key == key:
        yield watch
        return
    with watch_scope(new_watch(key)) as watch:
        yield watch


async def await_worker_turn(
    worker, fut: asyncio.Future, key: TopicKey, engine_name: str,
) -> tuple[bool, str]:
    """Дождаться хода живого процесса; замолчавший процесс остановить."""
    with ensure_watch(key):
        try:
            return await wait_turn(fut, worker.activity, engine=engine_name)
        except TurnInterrupted as exc:
            logger.warning("persistent turn interrupted key=%s: %s", key, exc)
            await _kill_persistent_worker(key, "")
            return False, str(exc)


async def _notify_long(
    key: TopicKey, job_id: int | None, origin: tuple[int | None, int | None],
    elapsed: float, action: str,
) -> None:
    target = resolve_job_notice_target(*origin)
    if _app is None or target is None:
        logger.warning("long turn key=%s: некому сообщить, последнее действие — %s", key, action)
        return
    with _db() as conn:
        row = conn.execute(
            "SELECT topic_title FROM sessions WHERE chat_id = ? AND thread_id = ?", key,
        ).fetchone()
    title = (row[0] if row else None) or f"thread_id={key[1]}"
    longer = "часа" if turn_wait.LONG == 3600 else f"{turn_wait.LONG // 60} мин"
    stop = (
        f"manager_interrupt(thread_id={key[1]})" if job_id is not None else "/stop в топике"
    )
    await _send_manager_notice(
        _app,
        f"⏰ топик «{title}» работает больше {longer} (идёт {turn_wait.duration(elapsed)}, "
        f"thread_id={key[1]}{f', job #{job_id}' if job_id is not None else ''}), "
        f"последнее действие — {action}.\n"
        f"Ход не прерван. Остановить — {stop}.",
        kind="turn_long", target_role="teamlead", target=target,
        # О собственном ходе — только текст: будить некого, топик и так работает.
        kick=target != key,
    )
