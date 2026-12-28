"""Подставные часы для тестов ожидания хода: минуты проходят мгновенно."""

from __future__ import annotations

import asyncio
import contextlib
from unittest.mock import patch

from engines import turn_activity, turn_wait


class Clock:
    def __init__(self) -> None:
        self.at = 1000.0

    def __call__(self) -> float:
        return self.at

    async def go(self, seconds: float) -> None:
        """Сдвинуть часы и дать ожиданию несколько раз свериться с порогами."""
        await asyncio.sleep(0)  # дать стартовать только что созданным задачам
        self.at += seconds
        for _ in range(8):
            await asyncio.sleep(0.001)


@contextlib.contextmanager
def fake_clock(silence: float = 1200, long: float = 3600):
    clock = Clock()
    with patch.object(turn_activity, "now", clock), \
            patch.object(turn_wait, "TICK", 0.0005), \
            patch.object(turn_wait, "SILENCE", silence), \
            patch.object(turn_wait, "LONG", long):
        yield clock
