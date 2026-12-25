"""Служебная строка об отложенном сбросе: когда уходит, не теряется, не повторяется."""

from __future__ import annotations

import asyncio
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from bot import db as bot_db
from bot import rotate_notice
from bot.db import init_db
from bot.handlers import messages
from bot.rotate_notice import submit_with_rotate_notice
from bot.session_lanes import get_rotate_pending, get_rotate_reasons, set_rotate_pending
from bot.sessions import ensure_active_session, get_session, touch_session
from bot.topics import persistent_workers

KEY = (-100, 42)


class FakeWorker:
    dead = False
    session_id = None

    def __init__(self) -> None:
        self.background = True
        self.busy = False
        self.sent: list[str] = []
        self.accept = True
        self.fut: asyncio.Future | None = None
        self.proc = SimpleNamespace(returncode=None, pid=None)

    def has_background_work(self) -> bool:
        return self.background

    async def submit(self, prompt, exclusive=False):
        if not self.accept:
            return False, None
        self.sent.append(prompt)
        if self.fut is None or self.fut.done():
            self.fut = asyncio.get_running_loop().create_future()
            return True, self.fut
        return False, self.fut


class RotateNoticeTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        for patcher in (
            patch.object(bot_db, "DB_PATH", str(Path(tmp.name) / "bot.db")),
            patch.object(
                rotate_notice, "inspect_session_usage",
                return_value=SimpleNamespace(threshold_tokens=131_000),
            ),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)
        init_db()
        get_session(*KEY)
        rotate_notice._in_flight.clear()
        self.worker = FakeWorker()
        set_rotate_pending(*KEY, True, ["background"])

    async def turn(self, ok=True) -> bool:
        """Отправить ход и завершить его; была ли в нём служебная строка."""
        _new, fut = await submit_with_rotate_notice(self.worker, KEY, "привет")
        fut.set_result((ok, ""))
        await asyncio.sleep(0)
        self.assertTrue(self.worker.sent[-1].endswith("привет"))
        return "SYSTEM NOTE" in self.worker.sent[-1]

    async def test_sent_once_per_session(self) -> None:
        self.assertTrue(await self.turn())
        self.assertIn("131000 из 120000", self.worker.sent[-1])
        self.assertFalse(await self.turn())
        with bot_db._db() as conn:
            conn.execute("UPDATE sessions SET session_id = 'другой'")
        self.assertTrue(await self.turn())

    async def test_failed_turn_does_not_lose_notice(self) -> None:
        self.assertTrue(await self.turn(ok=False))
        self.assertTrue(await self.turn())
        self.assertFalse(await self.turn())

    async def test_cancelled_turn_does_not_lose_notice(self) -> None:
        _new, fut = await submit_with_rotate_notice(self.worker, KEY, "привет")
        fut.cancel()
        await asyncio.sleep(0)
        self.assertTrue(await self.turn())

    async def test_rejected_submit_does_not_lose_notice(self) -> None:
        self.worker.accept = False
        _new, fut = await submit_with_rotate_notice(self.worker, KEY, "привет")
        self.assertIsNone(fut)
        self.worker.accept = True
        self.assertTrue(await self.turn())

    async def test_append_to_running_turn_does_not_repeat(self) -> None:
        await submit_with_rotate_notice(self.worker, KEY, "первое")
        await submit_with_rotate_notice(self.worker, KEY, "довесок")
        self.assertEqual(["SYSTEM NOTE" in s for s in self.worker.sent], [True, False])

    async def test_only_for_background_deferral(self) -> None:
        self.worker.background = False
        self.assertFalse(await self.turn())
        self.worker.background = True
        set_rotate_pending(*KEY, True, ["ask_user"])
        self.assertFalse(await self.turn())
        set_rotate_pending(*KEY, False)
        self.assertFalse(await self.turn())

    async def test_db_failure_does_not_break_turn(self) -> None:
        with (
            patch.object(rotate_notice, "get_rotate_reasons", side_effect=OSError),
            self.assertLogs(rotate_notice.logger, "ERROR"),
        ):
            self.assertFalse(await self.turn())

    async def test_deferral_stores_reason_and_keeps_worker(self) -> None:
        set_rotate_pending(*KEY, False)
        persistent_workers[KEY] = self.worker
        self.addCleanup(persistent_workers.pop, KEY, None)
        with (
            patch.object(messages, "plan_dialog_rotate", return_value="defer"),
            patch.object(messages, "send_to_topic", new_callable=AsyncMock) as send,
            patch.object(messages, "_kill_persistent_worker", new_callable=AsyncMock) as kill,
        ):
            await messages._maybe_rotate_dialog(None, 42, KEY, "claude", "sid", None)
            self.assertEqual(get_rotate_reasons(*KEY), ["background"])
            # Следующий ход идёт в тот же процесс: субагентов не убиваем.
            worker, spawned = await messages._get_or_start_persistent_worker(None, 42, KEY)
        self.assertIs(worker, self.worker)
        self.assertFalse(spawned)
        self.assertTrue(get_rotate_pending(*KEY))
        kill.assert_not_awaited()
        send.assert_not_awaited()

    async def test_job_does_not_drop_deferral_of_live_worker(self) -> None:
        """Job зовёт ensure_active_session до процесса: id и отсрочка остаются."""
        touch_session(*KEY)
        persistent_workers[KEY] = self.worker
        self.addCleanup(persistent_workers.pop, KEY, None)
        before = get_session(*KEY)[0]
        session_id, *_rest, opened_new = ensure_active_session(*KEY)
        self.assertEqual((session_id, opened_new), (before, False))
        self.assertTrue(await self.turn())
        # Процесса больше нет — отложенный сброс выполняется.
        self.worker.dead = True
        session_id, *_rest, opened_new = ensure_active_session(*KEY)
        self.assertNotEqual(session_id, before)
        self.assertTrue(opened_new)


if __name__ == "__main__":
    unittest.main()
