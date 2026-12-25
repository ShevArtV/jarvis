"""Настройки отдельных топиков из env: порог ротации и файл настроек claude."""

from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from bot import session_lanes, settings
from bot.handlers import toggles
from engines import mcp_config_file, topic_overrides
from engines.claude_cli import _claude_command
from engines.topic_overrides import (
    CLAUDE_SETTINGS_ENV,
    ROTATE_TOPICS_ENV,
    claude_settings_flags,
    parse_topic_values,
    rotate_threshold,
)

LEAD = (-100500, 7)
OTHER = (-100500, 8)


class ParseTest(unittest.TestCase):
    def test_reads_several_topics(self) -> None:
        self.assertEqual(
            parse_topic_values(" -100500:7=a , -100500:8=b,", "X"), {LEAD: "a", OTHER: "b"},
        )
        self.assertEqual(parse_topic_values(None, "X"), {})

    def test_bad_entry_does_not_drop_others(self) -> None:
        with self.assertLogs(topic_overrides.logger, "WARNING") as logs:
            values = parse_topic_values("7=1,-100500:x=1,-100500:8=,-100500:7=2", "X")
        self.assertEqual(values, {LEAD: "2"})
        self.assertEqual(len(logs.output), 3)


class RotateThresholdTest(unittest.TestCase):
    def setUp(self) -> None:
        for patcher in (
            patch.dict(os.environ, {ROTATE_TOPICS_ENV: "-100500:7=160000"}),
            patch.object(settings, "CONTEXT_ROTATE_TOKENS", 120_000),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)

    def test_own_threshold_only_for_listed_topic(self) -> None:
        self.assertEqual(settings.context_rotate_tokens(LEAD), 160_000)
        self.assertEqual(settings.context_rotate_tokens(OTHER), 120_000)

    def test_zero_disables_and_garbage_falls_back(self) -> None:
        self.assertEqual(rotate_threshold("-100500:7=0", LEAD, 120_000), 0)
        with self.assertLogs(topic_overrides.logger, "WARNING"):
            self.assertEqual(rotate_threshold("-100500:7=много", LEAD, 120_000), 120_000)

    def test_rotation_plan_uses_topic_threshold(self) -> None:
        usage = SimpleNamespace(threshold_tokens=130_000)
        with (
            patch.object(session_lanes, "inspect_session_usage", return_value=usage),
            patch.object(session_lanes, "get_rotate_pending", return_value=False),
            patch.object(session_lanes, "dialog_busy_reasons", return_value=[]),
        ):
            self.assertEqual(
                session_lanes.plan_dialog_rotate(LEAD, "claude", "sid", None), "noop")
            self.assertEqual(
                session_lanes.plan_dialog_rotate(OTHER, "claude", "sid", None), "close")


class WarnTest(unittest.IsolatedAsyncioTestCase):
    async def test_warning_waits_for_topic_threshold(self) -> None:
        """155k: у топика с порогом 160k тихо, у остальных — предупреждение."""
        usage = SimpleNamespace(threshold_tokens=155_000)
        with (
            patch.dict(os.environ, {ROTATE_TOPICS_ENV: "-100500:7=160000"}),
            patch.object(toggles, "CONTEXT_WARN_TOKENS", 150_000),
            patch.object(toggles, "inspect_session_usage", return_value=usage),
            patch.object(toggles, "_usage_line", return_value="155k"),
            patch.object(toggles, "send_to_topic", new_callable=AsyncMock) as send,
        ):
            for key, sent in ((LEAD, 0), (OTHER, 1)):
                await toggles._warn_large_context_if_needed(
                    None, key[1], "claude", "sid", None, key,
                )
                self.assertEqual(send.await_count, sent)


class ClaudeSettingsTest(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.file = Path(tmp.name) / "lean.json"
        self.file.write_text(json.dumps({"disableClaudeAiConnectors": True}), encoding="utf-8")
        patcher = patch.dict(os.environ, {CLAUDE_SETTINGS_ENV: f"-100500:7={self.file}"})
        patcher.start()
        self.addCleanup(patcher.stop)

    def command(self, key) -> list[str]:
        cmd, config = _claude_command(key, [], None, "", False, None)
        self.addCleanup(mcp_config_file.remove_mcp_config, config)
        return cmd

    def test_flag_only_for_listed_topic(self) -> None:
        cmd = self.command(LEAD)
        self.assertEqual(cmd[cmd.index("--settings") + 1], str(self.file))
        self.assertNotIn("--settings", self.command(OTHER))

    def test_missing_or_broken_file_starts_without_flag(self) -> None:
        for text in ("{", "[]", None):
            if text is None:
                self.file.unlink()
            else:
                self.file.write_text(text, encoding="utf-8")
            with self.subTest(text), self.assertLogs(topic_overrides.logger, "WARNING"):
                self.assertEqual(claude_settings_flags(LEAD), [])


if __name__ == "__main__":
    unittest.main()
