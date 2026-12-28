"""Ожидание хода: прерывает тишина, а не длительность (engines/turn_wait.py)."""

from __future__ import annotations

import asyncio
import unittest
from unittest.mock import patch

from engines import turn_wait
from engines.turn_activity import TurnActivity, call_limit
from engines.turn_wait import TurnInterrupted, TurnWatch, wait_turn, watch_scope
from tests.turn_clock import fake_clock


class WaitTurnTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        scope = fake_clock()
        self.clock = scope.__enter__()
        self.addCleanup(scope.__exit__, None, None, None)
        self.activity = TurnActivity()
        self.fut = asyncio.get_running_loop().create_future()

    def _wait(self, watch: TurnWatch | None = None, **kwargs) -> asyncio.Task:
        with watch_scope(watch or TurnWatch()):
            return asyncio.create_task(wait_turn(self.fut, self.activity, engine="claude", **kwargs))

    async def test_action_resets_silence(self) -> None:
        turn = self._wait()
        for _ in range(4):
            await self.clock.go(1100)
            self.activity.act("пишет")
        await self.clock.go(1100)
        self.assertFalse(turn.done())
        self.fut.set_result((True, "готово"))
        self.assertEqual(await turn, (True, "готово"))

    async def test_silence_interrupts(self) -> None:
        turn = self._wait()
        await self.clock.go(60)
        self.activity.act("🔧 $ make test")
        await self.clock.go(1199)
        self.assertFalse(turn.done())
        await self.clock.go(1)
        with self.assertRaises(TurnInterrupted) as caught:
            await turn
        text = str(caught.exception)
        self.assertIn("claude молчал 20 мин", text)
        self.assertIn("Последнее действие — «🔧 $ make test»", text)
        self.assertIn("продолжить следующим сообщением", text)
        self.assertTrue(self.fut.cancelled())

    async def test_long_turn_notifies_once_and_lives(self) -> None:
        notices: list[tuple[float, str]] = []

        async def notify(elapsed: float, action: str) -> None:
            notices.append((elapsed, action))

        turn = self._wait(TurnWatch(notify_long=notify))
        for minute in range(0, 150, 10):
            self.assertEqual(len(notices), 1 if minute >= 60 else 0, minute)
            self.activity.act(f"шаг {minute}")
            await self.clock.go(600)
        self.assertFalse(turn.done())
        self.assertEqual(notices, [(3600, "«шаг 50» (10 мин назад)")])
        self.fut.set_result((True, "готово"))
        self.assertEqual(await turn, (True, "готово"))

    async def test_retries_share_one_notice(self) -> None:
        notices: list[str] = []

        async def notify(_elapsed: float, action: str) -> None:
            notices.append(action)

        watch = TurnWatch(notify_long=notify)
        for _attempt in range(3):
            self.fut = asyncio.get_running_loop().create_future()
            turn = self._wait(watch)
            for _ in range(4):
                self.activity.act("шаг")
                await self.clock.go(1000)
            self.fut.set_result((False, "сеть"))
            await turn
        self.assertEqual(len(notices), 1)

    async def test_failed_notice_keeps_turn(self) -> None:
        async def notify(_elapsed: float, _action: str) -> None:
            raise RuntimeError("telegram")

        turn = self._wait(TurnWatch(notify_long=notify))
        with self.assertLogs(turn_wait.logger, "ERROR"):
            for _ in range(4):
                self.activity.act("шаг")
                await self.clock.go(1000)
        self.fut.set_result((True, "ok"))
        self.assertEqual(await turn, (True, "ok"))

    async def test_declared_wait_extends_deadline(self) -> None:
        name = "mcp__jarvis__manager_wait_reply"
        self.activity.call_started("t1", "жду ответа", call_limit(name, {"timeout_seconds": 1800}))
        turn = self._wait()
        await self.clock.go(1201)
        self.assertFalse(turn.done())
        await self.clock.go(658)
        self.assertFalse(turn.done())
        await self.clock.go(1)
        with self.assertRaises(TurnInterrupted):
            await turn

    async def test_finished_call_no_longer_extends(self) -> None:
        self.activity.call_started("t1", "жду ответа", 3660)
        self.activity.call_finished("t1")
        turn = self._wait()
        await self.clock.go(1200)
        with self.assertRaises(TurnInterrupted) as caught:
            await turn
        self.assertIn("«результат: жду ответа»", str(caught.exception))

    async def test_open_call_without_deadline_is_interrupted(self) -> None:
        self.activity.call_started("t1", "🔧 Read a.py", call_limit("Read", {"file_path": "a.py"}))
        turn = self._wait()
        await self.clock.go(1200)
        with self.assertRaises(TurnInterrupted):
            await turn

    async def test_total_limit_ignores_activity(self) -> None:
        turn = self._wait(limit=3600)
        for _ in range(3):
            await self.clock.go(1199)
            self.activity.act("шаг")
        self.assertFalse(turn.done())
        await self.clock.go(3)
        with self.assertRaisesRegex(TurnInterrupted, "Timeout: claude не ответил за 3600с"):
            await turn


class SettingsTest(unittest.TestCase):
    def _read(self, value: str) -> int:
        with patch.dict("os.environ", {"JARVIS_TURN_SILENCE": value}):
            return turn_wait._seconds("JARVIS_TURN_SILENCE", 1200, turn_wait.SILENCE_FLOOR)

    def test_silence_has_floor(self) -> None:
        with self.assertLogs(turn_wait.logger, "WARNING"):
            self.assertEqual(self._read("60"), 660)
        with self.assertLogs(turn_wait.logger, "WARNING"):
            self.assertEqual(self._read("20m"), 1200)
        self.assertEqual(self._read("900"), 900)
        self.assertEqual(self._read(""), 1200)

    def test_call_limit(self) -> None:
        self.assertEqual(call_limit("Bash", {"timeout": 600_000}), 660)
        self.assertEqual(call_limit("mcp__jarvis__ask_user", {}), 1860)
        self.assertEqual(call_limit("mcp__x__wait", {"timeout_seconds": 99_999}), 3660)
        self.assertIsNone(call_limit("Read", {"timeout": 5}))
        self.assertIsNone(call_limit("Bash", None))


if __name__ == "__main__":
    unittest.main()
