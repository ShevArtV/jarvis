"""MCP-тул manager_limits: топик, аккаунт, ответ, изоляция окружения."""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
import tempfile
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

from bot import db as bot_db
from engines import limits_cache
from engines.accounts import CURRENT_ACCOUNT, env_for_account
from engines.limits import FIVE_HOURS, SEVEN_DAYS, EngineLimits, LimitWindow
from engines.limits_http import AUTH_EXPIRED
from engines.process_control import (
    TOPIC_CHAT_ENV,
    TOPIC_THREAD_ENV,
    spawn,
    topic_env_scope,
)
from mcp_server import caller, common
from mcp_server.tools import limits as tool

CHAT = -100500
ROOT = Path(__file__).resolve().parent.parent


def live_limits(five=10.0, week=5.0):
    now = datetime.now(UTC)
    return EngineLimits(
        "claude",
        [
            LimitWindow("5 часов", five, now + timedelta(hours=2), seconds=FIVE_HOURS),
            LimitWindow("7 дней", week, now + timedelta(days=3), seconds=SEVEN_DAYS),
        ],
        fetched_at=now, live=True,
    )


class ManagerLimitsTest(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.db = self.root / "bot_state.db"
        (self.root / ".env").write_text(
            f"TELEGRAM_TOKEN=sekret\nJARVIS_ACCOUNTS=claude:work={self.root}/work\n"
            "JARVIS_LIMIT_BIG_MAX=50\nJARVIS_CONTEXT_ROTATE_TOKENS=90000\n",
            encoding="utf-8",
        )
        env = {k: v for k, v in os.environ.items() if not k.startswith("JARVIS_") }
        for patcher in (
            patch.object(bot_db, "DB_PATH", str(self.db)),
            patch.object(common, "_DB_PATH", self.db),
            patch.dict(os.environ, {**env, "JARVIS_DOTENV": "0"}, clear=True),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)
        bot_db.init_db()
        self.add_topic(1, "claude", "work")

    def add_topic(self, thread, engine, account=None, **extra) -> None:
        row = {
            "chat_id": CHAT, "thread_id": thread, "session_id": f"sid-{thread}",
            "cwd": str(self.root), "engine": engine, "account": account,
            "updated_at": "2026-12-25T00:00:00", **extra,
        }
        with bot_db.connect(str(self.db)) as conn:
            conn.execute(
                f"INSERT INTO sessions({','.join(row)}) VALUES ({','.join('?' * len(row))})",
                tuple(row.values()),
            )

    def test_topic_threshold_overrides_common(self) -> None:
        with (self.root / ".env").open("a", encoding="utf-8") as env:
            env.write(f"JARVIS_CONTEXT_ROTATE_TOPICS={CHAT}:1=160000\n")
        self.add_topic(2, "claude", "work")
        for thread, expected in ((1, 160_000), (2, 90_000)):
            result = self.call(thread)
            self.assertEqual(result["context"]["reset_threshold"], expected)

    def call(self, thread=None, fetched=None, **kwargs):
        self.accounts = []

        def fetch():
            self.accounts.append(CURRENT_ACCOUNT.get())
            return fetched or live_limits()

        with patch.object(limits_cache.engine_limits, "claude_limits", side_effect=fetch):
            return asyncio.run(tool.manager_limits(thread, **kwargs))

    def test_answer_for_topic_account(self) -> None:
        result = self.call(1)
        self.assertEqual(self.accounts, [("claude", "work")])
        self.assertEqual((result["engine"], result["account"]), ("claude", "work"))
        self.assertEqual(result["verdict"]["text"], "можно брать крупное")
        self.assertEqual(result["limits"]["source"], "api")
        self.assertEqual(result["limits"]["age_seconds"], 0)
        self.assertEqual(
            [w["used_percent"] for w in result["limits"]["windows"]], [10, 5],
        )
        self.assertEqual(result["context"]["reset_threshold"], 90000)
        json.dumps(result)

    def test_thresholds_come_from_dotenv(self) -> None:
        result = self.call(1, live_limits(five=55))
        self.assertEqual(result["verdict"]["code"], "finish_only")

    def test_only_accounts_leave_dotenv(self) -> None:
        before = set(os.environ)
        self.call(1)
        self.assertEqual(set(os.environ) - before, {"JARVIS_ACCOUNTS"})

    def test_expired_login_is_unknown_with_reason(self) -> None:
        result = self.call(1, EngineLimits(
            "claude", reason=AUTH_EXPIRED, note="API отклонил токен (HTTP 401)",
        ))
        self.assertEqual(result["limits"]["status"], "unknown")
        self.assertEqual(result["limits"]["reason"], AUTH_EXPIRED)
        self.assertEqual(result["verdict"]["code"], "unknown")

    def test_expired_window_percent_is_not_shown(self) -> None:
        past = datetime.now(UTC) - timedelta(hours=1)
        old = LimitWindow("5 часов", 80.0, past, seconds=FIVE_HOURS)
        result = self.call(1, EngineLimits(
            "claude", [old], fetched_at=past, reason=AUTH_EXPIRED,
        ))
        self.assertEqual(result["limits"]["status"], "unknown")
        self.assertIsNone(result["limits"]["windows"][0]["used_percent"])

    def test_untracked_engine(self) -> None:
        self.add_topic(2, "opencode")
        result = self.call(2)
        self.assertEqual(result["limits"]["reason"], "not_tracked")
        self.assertEqual(result["limits"]["windows"], [])
        self.assertEqual(result["verdict"]["code"], "unknown")

    def test_removed_account_is_not_replaced_by_main(self) -> None:
        self.add_topic(3, "claude", "gone")
        result = self.call(3)
        self.assertEqual(self.accounts, [])
        self.assertEqual(result["limits"]["reason"], "unknown_account")

    def test_account_env_of_mcp_process_is_ignored(self) -> None:
        os.environ["JARVIS_ACCOUNTS"] = f"cursor:job={self.root}/job"
        os.environ.update(env_for_account("cursor", self.root / "job"))
        self.call(1)
        self.assertNotIn("XDG_CONFIG_HOME", os.environ)

    def test_deferred_reset_reason(self) -> None:
        self.add_topic(4, "claude", rotate_pending=1, rotate_reason="background,ask_user")
        context = self.call(4)["context"]
        self.assertTrue(context["reset_deferred"])
        self.assertEqual(context["deferred_reasons"], ["background", "ask_user"])
        self.assertIn("субагенты", context["deferred_text"])

    def test_works_before_bot_restart(self) -> None:
        with bot_db.connect(str(self.db)) as conn:
            conn.execute("ALTER TABLE sessions DROP COLUMN rotate_reason")
        self.assertFalse(self.call(1)["context"]["reset_deferred"])

    def test_caller_topic_is_default(self) -> None:
        with patch.object(tool, "caller_topic", return_value=(CHAT, 1)):
            self.assertEqual(self.call()["thread_id"], 1)
        with patch.object(tool, "caller_topic", return_value=None):
            with self.assertRaisesRegex(RuntimeError, "передай thread_id"):
                self.call()

    def test_mcp_process_does_not_load_dotenv(self) -> None:
        """Импорт тула не тянет config.py: тот поднял бы весь .env в окружение."""
        code = "import sys, mcp_server.tools.limits; print('config' in sys.modules)"
        out = subprocess.run(
            [sys.executable, "-c", code], cwd=ROOT, capture_output=True, text=True, check=True,
        )
        self.assertEqual(out.stdout.strip(), "False")

    def test_cursor_estimate_does_not_load_dotenv(self) -> None:
        self.add_topic(5, "cursor")
        with (
            patch.dict(sys.modules, {"bot.db": None}),
            patch.object(
                limits_cache.engine_limits, "cursor_limits",
                return_value=EngineLimits("cursor", reason="blocked"),
            ),
        ):
            result = self.call(5)
        self.assertEqual(result["limits"]["reason"], "blocked")


class CallerTopicTest(unittest.TestCase):
    ENV = {TOPIC_CHAT_ENV: "-1", TOPIC_THREAD_ENV: "7"}

    def test_from_own_env(self) -> None:
        with patch.dict(os.environ, self.ENV):
            self.assertEqual(caller.caller_topic(), (-1, 7))

    def test_from_ancestor_and_denied_access(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            parent, grand = os.getppid(), 999_999
            (root / str(parent)).mkdir()
            # environ у родителя нет — как при отказе в доступе.
            (root / str(parent) / "stat").write_text(f"{parent} (a (b) c) S {grand} 1")
            (root / str(grand)).mkdir()
            (root / str(grand) / "environ").write_bytes(
                b"SECRET=x\0" + b"\0".join(f"{k}={v}".encode() for k, v in self.ENV.items())
            )
            with patch.dict(os.environ):
                os.environ.pop(TOPIC_CHAT_ENV, None)
                self.assertEqual(caller.caller_topic(root), (-1, 7))
                (root / str(grand) / "environ").unlink()
                self.assertIsNone(caller.caller_topic(root))

    def test_spawned_cli_gets_topic(self) -> None:
        async def run() -> str:
            with topic_env_scope((-1, 7)):
                proc = await spawn([
                    sys.executable, "-c",
                    f"import os; print(os.environ['{TOPIC_CHAT_ENV}'], os.environ['{TOPIC_THREAD_ENV}'])",
                ])
            return (await proc.communicate())[0].decode().strip()

        self.assertEqual(asyncio.run(run()), "-1 7")


if __name__ == "__main__":
    unittest.main()
