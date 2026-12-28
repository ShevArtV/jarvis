"""Отложенный сброс и живой процесс: причины, снятие отсрочки, реплики job'у."""

from __future__ import annotations

import asyncio
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from bot import db as bot_db
from bot import jobs, rotate_notice
from bot.db import init_db
from bot.handlers import messages
from bot.session_lanes import get_rotate_pending, get_rotate_reasons, set_rotate_pending
from bot.sessions import ensure_active_session, get_session, touch_session
from bot.topics import persistent_spawn_locks, persistent_workers
from engines.process_control import SPAWN_ENV, TOPIC_CHAT_ENV, TOPIC_THREAD_ENV
from engines.turn_activity import TurnActivity

KEY = (-100, 42)
SEED = "[Контекст: реплики]"


class FakeWorker:
    session_id = None
    on_intermediate = None

    def __init__(self, background: bool = False) -> None:
        self.background = background
        self.busy = False
        self.dead = False
        self.activity = TurnActivity()
        self.sent: list[str] = []
        self.proc = SimpleNamespace(returncode=None, pid=None)

    def has_background_work(self) -> bool:
        return self.background

    async def submit(self, prompt, exclusive=False):
        self.sent.append(prompt)
        fut = asyncio.get_running_loop().create_future()
        fut.set_result((True, "готово"))
        return True, fut


class RotateWorkerTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.fresh = FakeWorker()
        self.spawn_env: dict | None = None

        async def start(*_args, **_kwargs):
            self.spawn_env = SPAWN_ENV.get()
            return self.fresh

        async def kill(key, *_args):
            persistent_workers.pop(key, None)

        self.kill = AsyncMock(side_effect=kill)
        self.send = AsyncMock()
        for patcher in (
            patch.object(bot_db, "DB_PATH", str(Path(tmp.name) / "bot.db")),
            patch.object(messages, "start_persistent", side_effect=start),
            patch.object(messages, "_kill_persistent_worker", self.kill),
            patch.object(messages, "send_to_topic", self.send),
            patch.object(messages, "get_persistent_for_engine", return_value=True),
            patch.object(messages, "_persistent_column_for_engine", return_value="x"),
            patch.object(messages, "build_dialog_seed", return_value=SEED),
            patch.object(messages, "build_system_prefix", return_value=""),
            patch.object(messages, "attach_background_turns"),
            patch.object(messages, "capture_baseline"),
            patch.object(
                rotate_notice, "inspect_session_usage",
                return_value=SimpleNamespace(threshold_tokens=131_000),
            ),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)
        for registry in (persistent_workers, persistent_spawn_locks,
                         messages._pending_dialog_seed, rotate_notice._in_flight):
            registry.clear()
            self.addCleanup(registry.clear)
        init_db()
        get_session(*KEY)
        touch_session(*KEY)
        self.worker = FakeWorker(background=True)
        persistent_workers[KEY] = self.worker

    async def acquire(self):
        return await messages._get_or_start_persistent_worker(None, KEY[1], KEY)

    async def run_job(self) -> tuple[bool, str]:
        return await jobs._run_job_turn_persistent(None, KEY[1], KEY, "задача", None)

    def row(self, columns: str) -> tuple:
        with bot_db._db() as conn:
            return conn.execute(f"SELECT {columns} FROM sessions").fetchone()

    def make_idle(self) -> None:
        with bot_db._db() as conn:
            conn.execute("UPDATE sessions SET last_activity_at = '2000-01-01T00:00:00'")

    def test_idle_session_of_live_worker_is_kept(self) -> None:
        before = get_session(*KEY)[0]
        self.make_idle()
        session_id, *_rest, opened_new = ensure_active_session(*KEY)
        self.assertEqual((session_id, opened_new), (before, False))
        # Без процесса тот же простой открывает новый сеанс.
        self.make_idle()
        self.worker.dead = True
        self.assertTrue(ensure_active_session(*KEY)[3])

    async def test_deferral_reason_is_refreshed(self) -> None:
        set_rotate_pending(*KEY, True, ["ask_user"])
        self.assertIs((await self.acquire())[0], self.worker)
        self.assertEqual(get_rotate_reasons(*KEY), ["background"])

    async def test_reason_is_kept_during_turn(self) -> None:
        set_rotate_pending(*KEY, True, ["ask_user"])
        self.worker.busy = True
        self.assertIs((await self.acquire())[0], self.worker)
        self.assertEqual(get_rotate_reasons(*KEY), ["ask_user"])
        self.kill.assert_not_awaited()

    async def test_reset_clears_deferral(self) -> None:
        before = get_session(*KEY)[0]
        set_rotate_pending(*KEY, True, ["background"])
        self.worker.background = False
        self.assertEqual(await self.acquire(), (self.fresh, True))
        self.kill.assert_awaited_once()
        self.assertFalse(get_rotate_pending(*KEY))
        self.assertEqual(self.row("rotate_pending, rotate_reason"), (0, None))
        self.assertNotEqual(get_session(*KEY)[0], before)

    async def test_worker_gets_topic_in_environment(self) -> None:
        persistent_workers.clear()
        await self.acquire()
        self.assertEqual(self.spawn_env[TOPIC_CHAT_ENV], str(KEY[0]))
        self.assertEqual(self.spawn_env[TOPIC_THREAD_ENV], str(KEY[1]))

    async def test_job_gets_deferral_notice(self) -> None:
        set_rotate_pending(*KEY, True, ["background"])
        self.assertEqual(await self.run_job(), (True, "готово"))
        self.assertIn("SYSTEM NOTE", self.worker.sent[0])
        self.assertTrue(self.worker.sent[0].endswith("задача"))

    async def test_job_takes_dialog_seed(self) -> None:
        set_rotate_pending(*KEY, True, ["background"])
        self.worker.background = False
        self.assertTrue((await self.run_job())[0])
        self.send.assert_awaited_once()  # топику обещаны реплики
        self.assertEqual(self.fresh.sent, [f"{SEED}\n\nзадача"])
        self.assertIsNone(messages._take_dialog_seed(KEY))
        persistent_workers[KEY] = self.fresh
        await self.run_job()
        self.assertEqual(self.fresh.sent[1], "задача")

    async def test_dead_worker_returns_seed(self) -> None:
        persistent_workers.clear()
        messages._queue_dialog_seed(KEY)
        self.fresh.dead = True
        self.assertFalse((await self.run_job())[0])
        self.assertEqual(self.fresh.sent, [])
        self.assertEqual(messages._take_dialog_seed(KEY), SEED)


if __name__ == "__main__":
    unittest.main()
