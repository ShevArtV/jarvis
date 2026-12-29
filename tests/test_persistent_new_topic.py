from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from bot import db as bot_db
from bot import sessions as bot_sessions
from mcp_server import common
from mcp_server.tools import topics


class NewTopicPersistentTest(unittest.TestCase):
    """В рабочей базе DEFAULT колонок persistent_claude/codex — 0 (колонки
    старше решения «включено по умолчанию»), новый топик всё равно живой."""

    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.db = str(Path(tmp.name) / "bot_state.db")
        with bot_db.connect(self.db) as conn:
            conn.execute(
                "CREATE TABLE sessions (chat_id INTEGER NOT NULL, "
                "thread_id INTEGER NOT NULL DEFAULT 0, session_id TEXT NOT NULL, "
                "cwd TEXT, engine TEXT NOT NULL DEFAULT 'claude', "
                "updated_at TEXT NOT NULL, "
                "persistent_claude INTEGER NOT NULL DEFAULT 0, "
                "persistent_codex INTEGER NOT NULL DEFAULT 0, "
                "PRIMARY KEY (chat_id, thread_id))"
            )
        patcher = patch.object(bot_db, "DB_PATH", self.db)
        patcher.start()
        self.addCleanup(patcher.stop)
        bot_db.init_db()

    def _assert_on(self, thread_id: int) -> None:
        for engine in ("claude", "codex"):
            self.assertTrue(bot_sessions.get_persistent_for_engine(1, thread_id, engine))

    def test_first_message_creates_persistent_topic(self) -> None:
        bot_sessions.get_session(1, 10)
        self._assert_on(10)

    def test_manager_create_topic_is_persistent(self) -> None:
        def connect():
            conn = sqlite3.connect(self.db)
            conn.row_factory = sqlite3.Row
            self.addCleanup(conn.close)  # Windows не удалит открытый файл базы
            return conn

        with patch.object(common, "_connect", connect), patch.object(
            common, "_telegram_api", return_value={"message_thread_id": 11},
        ):
            topics.manager_create_topic("t", "/tmp", chat_id=1, force=True)
        self._assert_on(11)


if __name__ == "__main__":
    unittest.main()
