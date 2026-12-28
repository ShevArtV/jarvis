"""Ожидание хода агента — одно на все движки, живые процессы и разовые запуски.

Ход прерывает тишина, а не длительность: ``JARVIS_TURN_SILENCE`` секунд без
действий (``engines/turn_activity.py``). О ходе длиннее ``JARVIS_TURN_LONG``
один раз уходит уведомление, сам ход продолжается.

Что знает только бот (ждёт ли агент ответа оператора, кому уведомление),
приходит через ``TurnWatch`` из ContextVar: ``engines/`` не импортирует ``bot/``."""

from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any

from engines import turn_activity
from engines.turn_activity import TurnActivity

logger = logging.getLogger(__name__)

# Bash claude молчит до 10 минут: порог ниже прерывал бы здоровые команды.
SILENCE_FLOOR = 660
# Как часто сверяемся с вопросом оператору и порогами.
TICK = 5.0


def _seconds(name: str, default: int, floor: int) -> int:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError:
        logger.warning("%s=%r — не число, действует %s с", name, raw, default)
        return default
    if value < floor:
        logger.warning("%s=%s меньше допустимого, действует %s с", name, value, floor)
        return floor
    return value


SILENCE = _seconds("JARVIS_TURN_SILENCE", 1200, SILENCE_FLOOR)
LONG = _seconds("JARVIS_TURN_LONG", 3600, 60)


class TurnInterrupted(Exception):
    """Ход прерван; текст — ответ топику."""


@dataclass
class TurnWatch:
    """Наблюдение за одним ходом, общее для всех его попыток (сетевых повторов)."""

    key: tuple[int, int] | None = None
    # Агент ждёт ответа оператора — это не тишина.
    asking: Callable[[], bool] | None = None
    # (сколько секунд идёт ход, последнее действие и его давность)
    notify_long: Callable[[float, str], Awaitable[None]] | None = None
    started: float | None = None
    notice: asyncio.Task | None = None

    def is_asking(self) -> bool:
        if self.asking is None:
            return False
        try:
            return self.asking()
        except Exception:
            # Состояние вопроса неизвестно — ход в этот раз не трогаем.
            logger.exception("turn watch: ask state failed key=%s", self.key)
            return True

    def report_long(self, at: float, activity: TurnActivity) -> None:
        if self.started is None or self.notice is not None or self.notify_long is None:
            return
        if at - self.started < LONG:
            return
        ago = f"{describe(activity)} ({duration(at - activity.last_at)} назад)"
        # Отдельной задачей: повторы Telegram не должны задерживать ожидание хода.
        self.notice = asyncio.create_task(self._notify(at - self.started, ago))

    async def _notify(self, elapsed: float, action: str) -> None:
        try:
            await self.notify_long(elapsed, action)
        except Exception:
            logger.exception("turn watch: long turn notice failed key=%s", self.key)


_current: ContextVar[TurnWatch | None] = ContextVar("turn_watch", default=None)


def current_watch() -> TurnWatch | None:
    return _current.get()


@contextmanager
def watch_scope(watch: TurnWatch) -> Iterator[TurnWatch]:
    token = _current.set(watch)
    try:
        yield watch
    finally:
        _current.reset(token)


def duration(seconds: float) -> str:
    return f"{int(seconds // 60)} мин" if seconds >= 60 else f"{seconds:.0f} с"


def describe(activity: TurnActivity) -> str:
    return f"«{activity.last_step}»" if activity.last_step else "ни одного с начала хода"


async def wait_turn(
    fut: Awaitable[Any], activity: TurnActivity, *, engine: str, limit: float | None = None,
) -> Any:
    """Дождаться результата хода. ``TurnInterrupted`` — ход пора остановить;
    процесс гасит вызывающий.

    ``limit`` — общий предел вместо тишины, для движка, чей поток событий не
    показывает начало вызова инструмента."""
    fut = asyncio.ensure_future(fut)
    watch = current_watch() or TurnWatch()
    began = turn_activity.now()
    if watch.started is None:
        watch.started = began
    asked_at = 0.0  # когда агент в последний раз ждал оператора
    try:
        while True:
            at = turn_activity.now()
            if limit is not None:
                until = began + limit
            else:
                if watch.is_asking():
                    asked_at = at
                until = max(max(activity.last_at, asked_at) + SILENCE, activity.deadline())
            done, _ = await asyncio.wait({fut}, timeout=min(TICK, max(until - at, 0.0)))
            if done:
                return fut.result()
            at = turn_activity.now()
            # За время ожидания могло прийти действие или открыться вопрос.
            if at < until or (limit is None and (activity.last_at + SILENCE > at or watch.is_asking())):
                watch.report_long(at, activity)
                continue
            if limit is not None:
                raise TurnInterrupted(f"Timeout: {engine} не ответил за {limit:g}с.")
            raise TurnInterrupted(_silence_text(engine, at - max(activity.last_at, asked_at), activity))
    finally:
        if not fut.done():
            fut.cancel()


def _silence_text(engine: str, silent: float, activity: TurnActivity) -> str:
    return (
        f"⏱ Ход прерван: {engine} молчал {duration(silent)} — ни текста, ни вызовов "
        f"инструментов, ни результатов. Последнее действие — {describe(activity)}.\n\n"
        "Сеанс сохранён: его можно продолжить следующим сообщением."
    )
