"""Плагин bitrix: окно опроса, курсоры, baseline, дедуп, фильтры, выключенные дни.

БД — временный файл, Битрикс24 подменяется фейковым клиентом: сеть не нужна.
"""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import tempfile
import unittest
from datetime import date, datetime
from pathlib import Path
from unittest.mock import patch

from bot import db as bot_db
from mcp_server import common
from plugins.bitrix import mcp_tools, poller, store
from plugins.bitrix.client import BitrixCli
from plugins.bitrix.plugin import build_prompt

SELF = 105
TOPIC = (-1001, 77)
IGNORE = frozenset({"17", "chat5"})
CFG = poller.Config(cli="jarvis-bitrix", account=None, interval=120, hour_from=10,
                    hour_to=22, weekdays=frozenset({1, 2, 3, 4, 5}), tz="Europe/Moscow")


def user_item(uid: int, msg_id: int, author: int, text: str = "привет") -> dict:
    return {"id": str(uid), "type": "user", "title": f"User {uid}", "counter": 1,
            "message": {"id": msg_id, "author_id": author, "text": text, "date": "d"},
            "chat": {"mute_list": []}}


def chat_item(cid: int, msg_id: int, author: int, text: str = "", muted=False) -> dict:
    return {"id": f"chat{cid}", "type": "chat", "title": f"Chat {cid}", "counter": 1,
            "message": {"id": msg_id, "author_id": author, "text": text, "date": "d"},
            "chat": {"mute_list": {str(SELF): True} if muted else []}}


class FakeClient(BitrixCli):
    def __init__(self) -> None:
        super().__init__("jarvis-bitrix")
        self.items: list[dict] = []
        self.notify: list[dict] = []
        self.history: dict[str, list[dict]] = {}

    def self_id(self) -> int:
        return SELF

    def recent(self) -> list[dict]:
        return self.items

    def notifications(self):
        return self.notify, {"7": {"id": 7, "name": "Анна"}}

    def messages_after(self, dialog_id, first_id):
        msgs = [m for m in self.history.get(dialog_id, []) if m["id"] > first_id]
        return msgs, {"7": {"id": 7, "name": "Анна"}}


class DbCase(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = str(Path(self._tmp.name) / "bot_state.db")
        self._patch = patch.object(bot_db, "DB_PATH", self.db_path)
        self._patch.start()
        bot_db.init_db()
        self.client = FakeClient()

    def tearDown(self) -> None:
        self._patch.stop()
        self._tmp.cleanup()

    def triggers(self) -> list[tuple]:
        with bot_db.connect(self.db_path) as conn:
            return conn.execute("SELECT text, source, role, chat_id, thread_id "
                                "FROM agent_triggers ORDER BY id").fetchall()

    def baseline(self) -> None:
        self.client.items = [user_item(17, 100, 17), chat_item(5, 200, 7)]
        self.client.notify = [{"id": 300, "author_id": 7, "text": "old"}]
        self.assertEqual(poller.poll_once(self.client, TOPIC), 0)


class WindowTest(unittest.TestCase):
    def check(self, local: datetime, expected: bool, off: bool = False) -> None:
        self.assertEqual(poller.in_window(local, CFG, off), expected, local)

    def test_hours_bounds(self) -> None:
        wed = (2026, 12, 9)
        self.check(datetime(*wed, 9, 59), False)
        self.check(datetime(*wed, 10, 0), True)
        self.check(datetime(*wed, 21, 59), True)
        self.check(datetime(*wed, 22, 0), False)

    def test_weekend(self) -> None:
        self.check(datetime(2026, 12, 12, 12, 0), False)  # суббота
        self.check(datetime(2026, 12, 13, 12, 0), False)  # воскресенье
        self.check(datetime(2026, 12, 11, 12, 0), True)   # пятница

    def test_off_day(self) -> None:
        self.check(datetime(2026, 12, 9, 12, 0), False, off=True)

    def test_env_config(self) -> None:
        env = {"JARVIS_BITRIX_HOUR_FROM": "9", "JARVIS_BITRIX_WEEKDAYS": "6,7",
               "JARVIS_BITRIX_INTERVAL": "300", "JARVIS_BITRIX_ACCOUNT": "beauty"}
        with patch.dict("os.environ", env):
            cfg = poller.load_config()
        self.assertEqual((cfg.hour_from, cfg.hour_to, cfg.interval, cfg.account),
                         (9, 22, 300, "beauty"))
        self.assertEqual(cfg.weekdays, frozenset({6, 7}))


    def test_ignore_dialogs_parsing(self) -> None:
        cases = {"": set(), " , ,": set(),
                 " 2163, chat30697 ,,chat30699,": {"2163", "chat30697", "chat30699"}}
        for raw, expected in cases.items():
            with patch.dict("os.environ", {"JARVIS_BITRIX_IGNORE_DIALOGS": raw}):
                self.assertEqual(poller.load_config().ignore_dialogs, expected, raw)
        with patch.dict("os.environ"):
            os.environ.pop("JARVIS_BITRIX_IGNORE_DIALOGS", None)
            self.assertEqual(poller.load_config().ignore_dialogs, frozenset())


class PollTest(DbCase):
    def test_baseline_no_triggers(self) -> None:
        self.baseline()
        self.assertEqual(self.triggers(), [])
        with bot_db.connect(self.db_path) as conn:
            cursors = store.load_cursors(conn)
        self.assertEqual(cursors[("dialog", "17")], 100)
        self.assertEqual(cursors[("dialog", "chat5")], 200)
        self.assertEqual(cursors[("notify", "")], 300)
        self.assertIn(poller.BASELINE, cursors)

    def test_baseline_with_empty_portal_still_marks(self) -> None:
        self.assertEqual(poller.poll_once(self.client, TOPIC), 0)
        self.client.items = [user_item(17, 101, 17)]
        self.assertEqual(poller.poll_once(self.client, TOPIC), 1)

    def test_catch_up_all_kinds_once(self) -> None:
        self.baseline()
        # «Ночью» пришло: личное, упоминание в чате, уведомление.
        self.client.items = [user_item(17, 150, 17, "срочно"),
                             chat_item(5, 260, 7, "без упоминания")]
        self.client.history["chat5"] = [
            {"id": 250, "author_id": 7, "text": f"[USER={SELF}]Арт[/USER], глянь", "date": "d"},
            {"id": 260, "author_id": 7, "text": "без упоминания", "date": "d"},
        ]
        self.client.notify = [{"id": 301, "author_id": 7, "text": "Новая задача",
                               "setting_name": "tasks|manage"},
                              {"id": 300, "author_id": 7, "text": "old"}]
        self.assertEqual(poller.poll_once(self.client, TOPIC), 3)
        rows = self.triggers()
        self.assertEqual({r[1] for r in rows}, {"bitrix"})
        self.assertEqual({r[2] for r in rows}, {"manager"})
        self.assertEqual({(r[3], r[4]) for r in rows}, {TOPIC})
        texts = "\n".join(r[0] for r in rows)
        self.assertIn("DIALOG_ID 17", texts)
        self.assertIn("срочно", texts)
        self.assertIn("упоминание в чате «Chat 5»", texts)
        self.assertIn("от Анна", texts)
        self.assertIn("Новая задача", texts)
        self.assertNotIn("без упоминания", texts)
        # Повторный опрос без изменений — ничего нового.
        self.assertEqual(poller.poll_once(self.client, TOPIC), 0)

    def test_dedup_when_cursor_not_saved(self) -> None:
        self.baseline()
        self.client.items = [user_item(17, 150, 17)]
        self.assertEqual(poller.poll_once(self.client, TOPIC), 1)
        # Сбой между триггером и курсором: курсор откатился — seen_key гасит повтор.
        with bot_db.connect(self.db_path) as conn:
            conn.execute("UPDATE bitrix_seen SET last_id = 100 WHERE item = '17'")
        self.assertEqual(poller.poll_once(self.client, TOPIC), 0)
        self.assertEqual(len(self.triggers()), 1)

    def test_own_and_muted_skipped(self) -> None:
        self.baseline()
        self.client.items = [
            user_item(17, 150, SELF, "мой ответ"),
            chat_item(9, 500, 7, f"[USER={SELF}] в заглушённом", muted=True),
            chat_item(5, 270, SELF, f"сам себя [USER={SELF}]"),
        ]
        self.client.history["chat5"] = [{"id": 270, "author_id": SELF,
                                         "text": f"сам себя [USER={SELF}]"}]
        self.client.notify = [{"id": 302, "author_id": SELF, "text": "Создал задачу"}]
        self.assertEqual(poller.poll_once(self.client, TOPIC), 0)
        with bot_db.connect(self.db_path) as conn:
            cursors = store.load_cursors(conn)
        # Курсоры по пропущенным всё равно сдвинулись.
        self.assertEqual(cursors[("dialog", "17")], 150)
        self.assertEqual(cursors[("dialog", "chat9")], 500)
        self.assertEqual(cursors[("notify", "")], 302)

    def feed_bot_and_people(self) -> None:
        """Личка 17 и чат chat5 — «тестовые», 18 и chat6 — рабочие."""
        mention = f"[USER={SELF}] глянь"
        self.client.items = [user_item(17, 150, 17, "ответ бота"), chat_item(5, 260, 7, mention),
                             user_item(18, 151, 18, "личное"), chat_item(6, 261, 7, mention)]
        for chat, mid in (("chat5", 260), ("chat6", 261)):
            self.client.history[chat] = [{"id": mid, "author_id": 7, "text": mention}]
        self.client.notify = [{"id": 301, "author_id": 7, "text": "Новая задача"}]

    def test_ignored_dialogs_no_triggers_no_requests(self) -> None:
        self.baseline()
        self.feed_bot_and_people()
        self.client.items = self.client.items[:2]
        self.client.notify = []
        with patch.object(self.client, "messages_after") as messages_after:
            self.assertEqual(poller.poll_once(self.client, TOPIC, IGNORE), 0)
        messages_after.assert_not_called()
        self.assertEqual(self.triggers(), [])

    def test_ignored_cursor_moves_no_replay_after_unset(self) -> None:
        self.baseline()
        self.feed_bot_and_people()
        poller.poll_once(self.client, TOPIC, IGNORE)
        with bot_db.connect(self.db_path) as conn:
            cursors = store.load_cursors(conn)
        self.assertEqual((cursors[("dialog", "17")], cursors[("dialog", "chat5")]), (150, 260))
        # Настройку сняли: старое не прилетает, новое — да.
        self.assertEqual(poller.poll_once(self.client, TOPIC), 0)
        self.client.items = [user_item(17, 160, 17, "после снятия")]
        self.assertEqual(poller.poll_once(self.client, TOPIC), 1)

    def test_ignore_keeps_other_dialogs_and_notifications(self) -> None:
        self.baseline()
        self.feed_bot_and_people()
        self.assertEqual(poller.poll_once(self.client, TOPIC, IGNORE), 3)
        texts = "\n".join(r[0] for r in self.triggers())
        for expected in ("DIALOG_ID 18", "DIALOG_ID chat6", "Новая задача"):
            self.assertIn(expected, texts)
        self.assertNotIn("DIALOG_ID 17", texts)
        self.assertNotIn("DIALOG_ID chat5", texts)

    def test_empty_ignore_changes_nothing(self) -> None:
        self.baseline()
        self.feed_bot_and_people()
        self.assertEqual(poller.poll_once(self.client, TOPIC, frozenset()), 5)

    def test_worker_passes_ignore_from_env(self) -> None:
        env = {"JARVIS_BITRIX_IGNORE_DIALOGS": "17, chat5"}
        with patch.dict("os.environ", env), \
                patch.object(poller, "resolve_topic", return_value=TOPIC), \
                patch.object(poller, "in_window", return_value=True), \
                patch.object(poller, "poll_once", side_effect=asyncio.CancelledError) as poll:
            with self.assertRaises(asyncio.CancelledError):
                asyncio.run(poller.bitrix_worker(None))
        self.assertEqual(poll.call_args.args[1:], (TOPIC, IGNORE))

    def test_new_chat_after_baseline_checks_last_message(self) -> None:
        self.baseline()
        self.client.items = [chat_item(42, 900, 7, f"[USER={SELF}] новый чат")]
        self.assertEqual(poller.poll_once(self.client, TOPIC), 1)

    def test_off_day_lookup(self) -> None:
        self.assertFalse(poller._off_day(date(2026, 12, 31)))
        with bot_db.connect(self.db_path) as conn:
            store.ensure_schema(conn)
            store.off_days_add(conn, ["2026-12-31"], "now")
        self.assertTrue(poller._off_day(date(2026, 12, 31)))


class PromptTest(unittest.TestCase):
    def test_prompt(self) -> None:
        prompt = build_prompt(["a", "b"])
        self.assertIn("2 шт.", prompt)
        self.assertIn("manager/AGENTS.md", prompt)
        self.assertIn("[[SILENT]]", prompt)


class CliTest(unittest.TestCase):
    def test_command_and_parse(self) -> None:
        done = subprocess.CompletedProcess([], 0, stdout=json.dumps({"ID": "105"}), stderr="")
        with patch("plugins.bitrix.client.subprocess.run", return_value=done) as run:
            self.assertEqual(BitrixCli("jb", "beauty").self_id(), 105)
        self.assertEqual(run.call_args.args[0], ["jb", "--json", "--account", "beauty", "profile"])

    def test_call_is_read_method(self) -> None:
        done = subprocess.CompletedProcess([], 0, stdout="[]", stderr="")
        with patch("plugins.bitrix.client.subprocess.run", return_value=done) as run:
            self.assertEqual(BitrixCli("jb").recent(), [])
        self.assertEqual(run.call_args.args[0],
                         ["jb", "--json", "call", "im.recent.get", "SKIP_OPENLINES=Y"])


class FakeMcp:
    def __init__(self) -> None:
        self.tools: dict = {}

    def tool(self, name: str, description: str = ""):
        def deco(fn):
            self.tools[name] = fn
            return fn
        return deco


class OffDaysMcpTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self._patch = patch.object(common, "_DB_PATH", Path(self._tmp.name) / "s.db")
        self._patch.start()
        self.mcp = FakeMcp()
        mcp_tools.register(self.mcp)

    def tearDown(self) -> None:
        self._patch.stop()
        self._tmp.cleanup()

    def test_add_list_remove(self) -> None:
        t = self.mcp.tools
        res = t["manager_bitrix_offdays_add"](["2026-12-31", "2027-01-02", "2026-12-31"])
        self.assertEqual(res["off_days"], ["2026-12-31", "2027-01-02"])
        self.assertEqual(t["manager_bitrix_offdays_list"](),
                         {"off_days": ["2026-12-31", "2027-01-02"]})
        res = t["manager_bitrix_offdays_remove"](["2026-12-31"])
        self.assertEqual(res["off_days"], ["2027-01-02"])

    def test_bad_date_rejected(self) -> None:
        with self.assertRaises(ValueError):
            self.mcp.tools["manager_bitrix_offdays_add"](["31.12.2026"])


if __name__ == "__main__":
    unittest.main()
