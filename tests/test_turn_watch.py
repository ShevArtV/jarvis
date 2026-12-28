"""Ход со стороны бота: пауза на ask_user, адресат уведомления, job'ы сторожа."""

from __future__ import annotations

import asyncio
import tempfile
import unittest
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from bot import db as bot_db
from bot import delivery, turn_watch, workers
from bot.timeutil import utcnow
from engines.turn_activity import TurnActivity
from engines.turn_wait import watch_scope
from tests.test_job_origin_notice import SERVICE_ENV
from tests.turn_clock import fake_clock

KEY = (-100, 7)
ORIGIN = (-100, 555)
TEAMLEAD = (-100, 202)


def _ago(seconds: float) -> str:
    return (utcnow() - timedelta(seconds=seconds)).isoformat()


class TurnWatchTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.sent: list[tuple[int, str]] = []

        async def send(chat, thread_id, text, **_kwargs):
            self.sent.append((thread_id, text))
            return SimpleNamespace(message_id=1)

        for patcher in (
            patch.object(bot_db, "DB_PATH", str(Path(tmp.name) / "state.db")),
            patch.dict("os.environ", SERVICE_ENV),
            patch.object(delivery, "send_to_topic", send),
            patch.object(turn_watch, "_app", AsyncMock()),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)
        bot_db.init_db()

    def _sql(self, query: str, *args) -> list:
        with bot_db._db() as conn:
            return conn.execute(query, args).fetchall()

    def _ask(self, polled: str | None, created: str | None = None, status: str = "pending") -> None:
        self._sql(
            "INSERT INTO ask_requests(chat_id, thread_id, question, status, created_at, polled_at) "
            "VALUES (?, ?, 'Да?', ?, ?, ?)", *KEY, status, created or _ago(1), polled,
        )

    def _kicked(self) -> list[int]:
        return [r[0] for r in self._sql("SELECT thread_id FROM jobs WHERE source = 'self_notice'")]

    async def _turn(self, clock, steps: int, pause: float, *, watch=None):
        """Ход из ``steps`` пауз; действие — только в начале."""
        worker = SimpleNamespace(activity=TurnActivity())
        fut = asyncio.get_running_loop().create_future()
        with watch_scope(watch or turn_watch.new_watch(KEY)):
            turn = asyncio.create_task(turn_watch.await_worker_turn(worker, fut, KEY, "claude"))
        for _ in range(steps):
            await clock.go(pause)
        return worker, fut, turn

    async def test_pending_ask_pauses_silence(self) -> None:
        self._ask(_ago(1))
        with fake_clock(long=10**9) as clock:
            _worker, fut, turn = await self._turn(clock, 5, 1000)
            self.assertFalse(turn.done())
            # Ответили: отсчёт тишины начинается заново.
            self._sql("UPDATE ask_requests SET status = 'answered'")
            await clock.go(1100)
            self.assertFalse(turn.done())
            await clock.go(200)
            ok, text = await turn
        self.assertFalse(ok)
        self.assertIn("молчал 21 мин", text)
        self.assertTrue(fut.cancelled())

    async def test_abandoned_ask_does_not_pause(self) -> None:
        self._ask(_ago(600))
        with fake_clock() as clock, patch.object(
            turn_watch, "_kill_persistent_worker", AsyncMock(),
        ) as kill:
            _worker, _fut, turn = await self._turn(clock, 1, 1201)
            ok, _text = await turn
        self.assertFalse(ok)
        kill.assert_awaited_once_with(KEY, "")
        # Проверка только читает: закрывать вопросы — дело bot/asks.py.
        self.assertEqual(self._sql("SELECT status FROM ask_requests"), [("pending",)])

    async def test_ask_state(self) -> None:
        cases = [
            ("нет пульса у старого MCP", None, _ago(60), "pending", True),
            ("старый MCP, вопрос протух", None, _ago(4000), "pending", False),
            ("уже отвечен", _ago(1), _ago(5), "answered", False),
        ]
        for name, polled, created, status, expected in cases:
            with self.subTest(name):
                self._sql("DELETE FROM ask_requests")
                self._ask(polled, created, status)
                self.assertEqual(turn_watch.agent_waits_for_operator(KEY), expected)
        self.assertFalse(turn_watch.agent_waits_for_operator((-100, 8)))

    async def _long_turn(self, watch) -> None:
        with fake_clock(silence=10**9) as clock:
            worker, fut, turn = await self._turn(clock, 0, 0, watch=watch)
            worker.activity.act("🔧 $ make test")
            await clock.go(3700)
            await clock.go(3700)
            fut.set_result((True, "готово"))
            self.assertEqual(await turn, (True, "готово"))
            await watch.notice

    async def test_long_notice_target(self) -> None:
        for origin, expected in ((ORIGIN, ORIGIN), ((None, None), TEAMLEAD)):
            with self.subTest(origin=origin):
                self.sent.clear()
                await self._long_turn(turn_watch.new_watch(KEY, 42, origin))
                self.assertEqual([thread for thread, _ in self.sent], [expected[1]])
                text = self.sent[0][1]
                self.assertIn("топик «thread_id=7» работает больше часа", text)
                self.assertIn("последнее действие — «🔧 $ make test»", text)
                self.assertIn("job #42", text)

    async def test_notice_about_other_topic_wakes_initiator(self) -> None:
        await self._long_turn(turn_watch.new_watch(KEY, 42, ORIGIN))
        self.assertEqual(self._kicked(), [ORIGIN[1]])

    async def test_notice_about_own_turn_is_text_only(self) -> None:
        await self._long_turn(turn_watch.new_watch(KEY, 42, KEY))
        self.assertEqual([thread for thread, _ in self.sent], [KEY[1]])
        self.assertEqual(self._kicked(), [])

    async def test_health_worker_spares_running_job(self) -> None:
        for _ in range(2):
            self._sql(
                "INSERT INTO jobs(chat_id, thread_id, text, status, created_at, claimed_at) "
                "VALUES (?, ?, 'x', 'in_progress', ?, ?)", *KEY, _ago(9000), _ago(9000),
            )

        async def stop(_seconds) -> None:
            raise asyncio.CancelledError

        with patch.object(workers, "_running_job_ids", {1}), \
                patch.object(workers.asyncio, "sleep", stop), \
                self.assertRaises(asyncio.CancelledError):
            await workers.health_worker(AsyncMock())
        self.assertEqual(
            self._sql("SELECT id, status FROM jobs WHERE source != 'self_notice' ORDER BY id"),
            [(1, "in_progress"), (2, "failed")],
        )

    async def test_job_slot_registers_running_job(self) -> None:
        seen: list[set[int]] = []

        async def run(_app, _job):
            seen.append(set(workers._running_job_ids))
            return True, 1, None

        sem = asyncio.Semaphore(1)
        await sem.acquire()
        with patch.object(workers, "_run_manager_job", run), \
                patch.object(workers, "finish_job"):
            await workers._run_job_slot(AsyncMock(), {"id": 9}, KEY, sem)
        self.assertEqual(seen, [{9}])
        self.assertNotIn(9, workers._running_job_ids)

    async def test_ignored_claude_timeout_is_reported(self) -> None:
        with patch.dict("os.environ", {"CLAUDE_TIMEOUT": "7200"}), \
                self.assertLogs(turn_watch.logger, "WARNING") as logs:
            turn_watch.setup(AsyncMock())
        self.assertIn("CLAUDE_TIMEOUT больше не действует", logs.output[0])


if __name__ == "__main__":
    unittest.main()
