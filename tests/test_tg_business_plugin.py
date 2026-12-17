"""Плагин tg_business: подключение, личка → журнал и триггер, MCP-ответ.

БД — временный файл, Telegram подменяется моками: сеть не нужна."""

from __future__ import annotations

import asyncio
import tempfile
import unittest
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from telegram import (
    BusinessBotRights,
    BusinessConnection,
    BusinessMessagesDeleted,
    Chat,
    Message,
    Update,
    User,
)
from telegram.ext import ApplicationHandlerStop, TypeHandler

import telegram_bot
from bot import app as bot_app
from bot import db as bot_db
from mcp_server import common
from plugins.tg_business import handlers, mcp_tools, store
from plugins.tg_business.plugin import PLUGIN, build_prompt

OWNER = User(1, "Артур", False)
FRIEND = User(42, "Катя", False, username="katya")
STRANGER = User(99, "Чужой", False)
TOPIC = (-1001, 2338)
DATE = datetime(2026, 12, 17, 12, 0, tzinfo=UTC)


def connection(user=OWNER, enabled=True, can_reply=True, cid="bc1"):
    return BusinessConnection(cid, user, user.id, DATE, enabled,
                              rights=BusinessBotRights(can_reply=can_reply))


def message(mid=10, sender=FRIEND, text="привет", cid="bc1", **kw):
    chat = Chat(FRIEND.id, Chat.PRIVATE, first_name="Катя")
    return Message(mid, DATE, chat, from_user=sender, text=text,
                   business_connection_id=cid, **kw)


class DbCase(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = str(Path(self._tmp.name) / "bot_state.db")
        patches = [
            patch.object(bot_db, "DB_PATH", self.db_path),
            patch.object(handlers, "ALLOWED_USER_IDS", {OWNER.id}),
            patch.object(handlers, "resolve_secretary_topic", return_value=TOPIC),
        ]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)
        bot_db.init_db()
        with bot_db.connect(self.db_path) as conn:
            store.ensure_schema(conn)
        self.bot = SimpleNamespace(get_business_connection=AsyncMock())
        self.context = SimpleNamespace(bot=self.bot)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def handle(self, **update_kw) -> bool:
        """True — апдейт забран плагином (ApplicationHandlerStop)."""
        try:
            asyncio.run(handlers.handle_business_update(Update(1, **update_kw),
                                                        self.context))
        except ApplicationHandlerStop:
            return True
        return False

    def query(self, sql: str) -> list[tuple]:
        with bot_db.connect(self.db_path) as conn:
            return conn.execute(sql).fetchall()

    def triggers(self) -> list[tuple]:
        return self.query("SELECT chat_id, thread_id, source, text FROM agent_triggers")

    def messages(self) -> list[tuple]:
        return self.query("SELECT message_id, direction, text, edited, deleted "
                          "FROM tg_business_messages ORDER BY message_id")


class ConnectionTest(DbCase):
    def test_owner_connection_saved(self) -> None:
        self.assertTrue(self.handle(business_connection=connection()))
        self.assertEqual(self.query("SELECT id, user_id, is_enabled, can_reply "
                                    "FROM tg_business_connections"),
                         [("bc1", 1, 1, 1)])

    def test_foreign_connection_ignored_but_consumed(self) -> None:
        self.assertTrue(self.handle(business_connection=connection(STRANGER)))
        self.assertEqual(self.query("SELECT id FROM tg_business_connections"), [])

    def test_ordinary_update_passes_through(self) -> None:
        self.assertFalse(self.handle(message=message(cid=None)))


class MessageTest(DbCase):
    def setUp(self) -> None:
        super().setUp()
        self.handle(business_connection=connection())

    def test_incoming_stored_and_triggers_secretary_once(self) -> None:
        self.assertTrue(self.handle(business_message=message()))
        self.handle(business_message=message())  # повторная доставка
        self.assertEqual(self.messages(), [(10, "in", "привет", 0, 0)])
        [(chat_id, thread_id, source, text)] = self.triggers()
        self.assertEqual((chat_id, thread_id, source), (*TOPIC, "tg_business"))
        self.assertIn("Катя (@katya)", text)
        self.assertIn("chat_id=42", text)

    def test_owner_outgoing_stored_without_trigger(self) -> None:
        self.handle(business_message=message(11, sender=OWNER, text="ответ"))
        self.assertEqual(self.messages(), [(11, "out", "ответ", 0, 0)])
        self.assertEqual(self.triggers(), [])

    def test_edit_updates_text_and_triggers(self) -> None:
        self.handle(business_message=message())
        self.handle(edited_business_message=message(text="привет!"))
        self.assertEqual(self.messages(), [(10, "in", "привет!", 1, 0)])
        self.assertEqual(len(self.triggers()), 2)
        self.assertIn("изменено", self.triggers()[1][3])

    def test_deleted_marked(self) -> None:
        self.handle(business_message=message())
        deleted = BusinessMessagesDeleted("bc1", Chat(42, Chat.PRIVATE), [10])
        self.assertTrue(self.handle(deleted_business_messages=deleted))
        self.assertEqual(self.messages()[0][4], 1)

    def test_disabled_connection_ignores_messages(self) -> None:
        self.handle(business_connection=connection(enabled=False))
        self.handle(business_message=message())
        self.assertEqual(self.messages(), [])

    def test_media_described(self) -> None:
        msg = Message(12, DATE, Chat(42, Chat.PRIVATE), from_user=FRIEND,
                      caption="смотри", business_connection_id="bc1",
                      voice=SimpleNamespace())
        self.assertEqual(handlers.describe(msg), "[голосовое] смотри")


class UnknownConnectionTest(DbCase):
    def test_fetched_from_telegram(self) -> None:
        self.bot.get_business_connection.return_value = connection(cid="bc2")
        self.handle(business_message=message(cid="bc2"))
        self.bot.get_business_connection.assert_awaited_once_with("bc2")
        self.assertEqual(len(self.triggers()), 1)

    def test_foreign_fetched_connection_ignored(self) -> None:
        self.bot.get_business_connection.return_value = connection(STRANGER, cid="bc3")
        self.assertTrue(self.handle(business_message=message(cid="bc3")))
        self.assertEqual(self.messages(), [])
        self.assertEqual(self.triggers(), [])


class PluginTest(unittest.TestCase):
    def test_prompt_allows_silence(self) -> None:
        prompt = build_prompt(["a", "b"])
        self.assertIn("2 шт.", prompt)
        self.assertIn("[[SILENT]]", prompt)

    def test_handler_registered_before_everything(self) -> None:
        with patch.object(bot_app, "load_plugins", return_value=(PLUGIN,)):
            app = telegram_bot.build_application(token="123456:fake",
                                                 allowed_user_ids={1})
        first_group = min(app.handlers)
        [handler] = app.handlers[first_group]
        self.assertEqual(first_group, -3)
        self.assertIsInstance(handler, TypeHandler)
        self.assertIs(handler.callback, handlers.handle_business_update)


class FakeMcp:
    def __init__(self) -> None:
        self.tools: dict = {}

    def tool(self, name: str, description: str = ""):
        def deco(fn):
            self.tools[name] = fn
            return fn
        return deco


class McpToolsTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        for p in (patch.object(common, "_DB_PATH", Path(self._tmp.name) / "s.db"),
                  patch.object(mcp_tools, "ALLOWED_USER_IDS", {OWNER.id})):
            p.start()
            self.addCleanup(p.stop)
        self.mcp = FakeMcp()
        mcp_tools.register(self.mcp)
        self.tools = self.mcp.tools

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def add_connection(self, can_reply: bool) -> None:
        with common._connect() as conn:
            store.ensure_schema(conn)
            store.save_connection(conn, "bc1", OWNER.id, True, can_reply, "t")
            store.save_message(conn, {
                "chat_id": 42, "message_id": 10, "connection_id": "bc1",
                "direction": "in", "chat_title": "Катя", "sender": "Катя",
                "text": "привет", "date": DATE.isoformat()}, edited=False)

    def test_reply_without_connection_fails(self) -> None:
        with self.assertRaises(RuntimeError):
            self.tools["manager_tg_reply"](42, "ок")

    def test_reply_without_right_fails(self) -> None:
        self.add_connection(can_reply=False)
        with self.assertRaises(RuntimeError):
            self.tools["manager_tg_reply"](42, "ок")

    def test_reply_sends_via_connection_and_logs(self) -> None:
        self.add_connection(can_reply=True)
        sent = {"message_id": 11, "date": int(DATE.timestamp()) + 60}
        with patch.object(common, "_telegram_api", return_value=sent) as api:
            self.tools["manager_tg_reply"](42, "ок", reply_to_message_id=10)
        method, params = api.call_args.args
        self.assertEqual(method, "sendMessage")
        self.assertEqual(params["business_connection_id"], "bc1")
        self.assertEqual(params["reply_parameters"]["message_id"], 10)
        history = self.tools["manager_tg_history"](42)["messages"]
        self.assertEqual([(m["message_id"], m["direction"]) for m in history],
                         [(10, "in"), (11, "out")])
        [chat] = self.tools["manager_tg_chats"]()["chats"]
        self.assertEqual((chat["title"], chat["last_text"], chat["messages"]),
                         ("Катя", "ок", 2))


if __name__ == "__main__":
    unittest.main()
