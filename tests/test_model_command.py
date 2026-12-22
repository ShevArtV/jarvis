"""/model и /account отдельно от /engine; списки моделей — по аккаунту."""

from __future__ import annotations

import asyncio
import os
import tempfile
import threading
import types
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

from bot import db as bot_db
from bot.sessions import get_model, set_engine, update_model_only
from bot.topic_account import set_account
from bot.topics import persistent_workers
from engines import accounts, get_engine_by_name, model_cache, process_control

ENV = {"JARVIS_ACCOUNTS": "claude:work=/tmp/claude-work"}
MAIN_MODELS = ["opus", "sonnet"]
WORK_MODELS = ["opus", "sonnet", "claude-opus-4-8"]


def _discover() -> list[str]:
    return WORK_MODELS if accounts.account_env() else MAIN_MODELS


class _Base(unittest.TestCase):
    def setUp(self) -> None:
        env = patch.dict(os.environ, ENV)
        env.start()
        self.addCleanup(env.stop)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        db = patch.object(bot_db, "DB_PATH", str(Path(tmp.name) / "bot_state.db"))
        db.start()
        self.addCleanup(db.stop)
        bot_db.init_db()
        cache = patch.dict(model_cache._cache, {}, clear=True)
        cache.start()
        self.addCleanup(cache.stop)
        self.engine = get_engine_by_name("claude")
        disc = patch.object(type(self.engine), "_discover_models", lambda _self: _discover())
        disc.start()
        self.addCleanup(disc.stop)


class PerAccountModelsTest(_Base):
    def test_each_account_has_own_list(self) -> None:
        self.assertEqual(self.engine.models_for("main"), MAIN_MODELS)
        self.assertEqual(self.engine.models_for("work"), WORK_MODELS)
        self.assertEqual(self.engine.models, MAIN_MODELS)
        self.assertIn("claude@work", model_cache._cache)

    def test_background_refresh_keeps_account(self) -> None:
        self.engine.models_for("work")
        model_cache._cache["claude@work"] = (-1e9, ["stale"])
        done = threading.Event()
        orig = model_cache._refresh

        def _refresh(*a, **kw):
            try:
                return orig(*a, **kw)
            finally:
                done.set()

        with patch.object(model_cache, "_refresh", _refresh):
            self.assertEqual(self.engine.models_for("work"), ["stale"])
            self.assertTrue(done.wait(5))
        self.assertEqual(model_cache._cache["claude@work"][1], WORK_MODELS)

    def test_run_cli_gets_account_env(self) -> None:
        with patch("subprocess.run") as run, accounts.engine_account_scope("claude", "work"):
            process_control.run_cli(["claude", "-p"])
        self.assertEqual(run.call_args.kwargs["env"]["CLAUDE_CONFIG_DIR"], str(Path("/tmp/claude-work")))


class ModelKeyboardTest(unittest.TestCase):
    def test_long_list_is_paged_under_telegram_limit(self) -> None:
        from bot.handlers.model import PAGE_SIZE, model_keyboard

        models = [f"p/m{i}" for i in range(105)]
        kb = model_keyboard("opencode", models, "p/m50", 2)
        buttons = [b for row in kb.inline_keyboard for b in row]
        self.assertLessEqual(len(buttons), 100)
        self.assertEqual(kb.inline_keyboard[0][0].callback_data, f"model_select:opencode:{2 * PAGE_SIZE}")
        self.assertIn("✓ p/m50", [b.text for b in buttons])
        self.assertEqual([b.text for b in kb.inline_keyboard[-1]], ["◀", "3/6", "▶"])
        self.assertEqual(kb.inline_keyboard[-2][0].callback_data, "model_select:opencode:-")


def _update(data: str | None = None, args=None):
    query = MagicMock()
    query.data = data
    query.answer = AsyncMock()
    query.edit_message_text = AsyncMock()
    message = MagicMock()
    message.reply_text = AsyncMock()
    upd = types.SimpleNamespace(callback_query=query, message=message, effective_chat=None)
    ctx = types.SimpleNamespace(args=args or [])
    return upd, ctx


class CommandsTest(_Base):
    KEY = (-100, 9)

    def setUp(self) -> None:
        super().setUp()
        set_engine(*self.KEY, "claude")
        from bot.handlers import account, engine, model
        for mod in (account, engine, model):
            p = patch.object(mod, "_key", return_value=self.KEY)
            p.start()
            self.addCleanup(p.stop)
        p = patch.object(account, "_kill_persistent_worker", AsyncMock())
        p.start()
        self.addCleanup(p.stop)

    def test_model_list_uses_topic_account(self) -> None:
        from bot.handlers.model import cmd_model

        set_account(*self.KEY, "work")
        upd, ctx = _update()
        asyncio.run(cmd_model(upd, ctx))
        kb = upd.message.reply_text.call_args.kwargs["reply_markup"]
        texts = [b.text for row in kb.inline_keyboard for b in row]
        self.assertIn("claude-opus-4-8", texts)
        self.assertIn("аккаунт: work", upd.message.reply_text.call_args.args[0])

    def test_model_select_and_text_and_default(self) -> None:
        from bot.handlers.model import cmd_model, on_model_select

        upd, ctx = _update("model_select:claude:1")
        asyncio.run(on_model_select(upd, ctx))
        self.assertEqual(get_model(*self.KEY), "sonnet")
        upd, ctx = _update(args=["opus"])
        asyncio.run(cmd_model(upd, ctx))
        self.assertEqual(get_model(*self.KEY), "opus")
        upd, ctx = _update("model_select:claude:-")
        asyncio.run(on_model_select(upd, ctx))
        self.assertIsNone(get_model(*self.KEY))

    def _switch_with_worker(self, model: str, **worker_attrs):
        """/model <model> при живом процессе; (ответ, kill-мок)."""
        from bot.handlers import model as handler

        worker = types.SimpleNamespace(**{"busy": False, "dead": False, **worker_attrs})
        upd, ctx = _update(args=[model])
        with patch.dict(persistent_workers, {self.KEY: worker}), \
                patch.object(handler, "_kill_persistent_worker", AsyncMock()) as kill:
            asyncio.run(handler.cmd_model(upd, ctx))
        return upd.message.reply_text.call_args.args[0], kill

    def test_model_change_stops_idle_worker(self) -> None:
        text, kill = self._switch_with_worker("sonnet")
        kill.assert_awaited_once()
        self.assertEqual(get_model(*self.KEY), "sonnet")
        self.assertIn("Контекст сессии сохранён", text)

    def test_model_change_refused_while_worker_busy(self) -> None:
        update_model_only(*self.KEY, "opus")
        text, kill = self._switch_with_worker("sonnet", busy=True)
        kill.assert_not_awaited()
        self.assertEqual(get_model(*self.KEY), "opus")
        self.assertIn("/stop", text)

    def test_model_change_refused_during_background_work(self) -> None:
        update_model_only(*self.KEY, "opus")
        with patch("bot.session_lanes.has_background_work", return_value=True):
            text, kill = self._switch_with_worker("sonnet")
        kill.assert_not_awaited()
        self.assertEqual(get_model(*self.KEY), "opus")
        self.assertIn("фоновая работа", text)

    def test_same_model_keeps_worker(self) -> None:
        update_model_only(*self.KEY, "opus")
        _, kill = self._switch_with_worker("opus", busy=True)
        kill.assert_not_awaited()

    def test_account_switch_resets_missing_model(self) -> None:
        from bot.handlers.account import cmd_account

        set_account(*self.KEY, "work")
        update_model_only(*self.KEY, "claude-opus-4-8")
        upd, ctx = _update(args=["main"])
        asyncio.run(cmd_account(upd, ctx))
        self.assertIsNone(get_model(*self.KEY))
        self.assertIn("по умолчанию", upd.message.reply_text.call_args.args[0])

    def test_account_switch_keeps_available_model(self) -> None:
        from bot.handlers.account import cmd_account

        update_model_only(*self.KEY, "opus")
        upd, ctx = _update(args=["work"])
        asyncio.run(cmd_account(upd, ctx))
        self.assertEqual(get_model(*self.KEY), "opus")

    def test_engine_select_goes_straight_to_carry(self) -> None:
        from bot.handlers import engine

        upd, ctx = _update("engine_select:codex")
        with patch.object(engine, "_engine_precheck", return_value=(True, "", "claude")):
            asyncio.run(engine.on_engine_select(upd, ctx))
        kb = upd.callback_query.edit_message_text.call_args.kwargs["reply_markup"]
        datas = [b.callback_data for row in kb.inline_keyboard for b in row]
        self.assertEqual(datas, ["engine_carry:claude:codex:-:y", "engine_carry:claude:codex:-:n"])


if __name__ == "__main__":
    unittest.main()
