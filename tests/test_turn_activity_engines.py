"""Что каждый движок считает действием агента, а что — служебным событием."""

from __future__ import annotations

import asyncio
import unittest
from unittest.mock import patch

from engines import turn_activity
from engines.claude_cli import note_claude_event
from engines.codex_activity import note_codex_item, note_codex_notification
from engines.cursor_events import note_acp_update, note_cursor_event
from engines.kimi_events import KimiStream
from engines.opencode_engine import _OpenCodeStream
from engines.persistent_opencode import _note_event
from engines.turn_activity import TurnActivity
from tests.turn_clock import Clock

OPAQUE = 3000


async def _ignore(_text: str) -> None:
    return None


def _claude(activity: TurnActivity, ev: dict) -> None:
    note_claude_event(activity, ev, "/tmp")


def _codex_live(activity: TurnActivity, ev: dict) -> None:
    note_codex_notification(activity, ev["method"], ev.get("params") or {}, opaque_limit=OPAQUE)


def _codex_once(activity: TurnActivity, ev: dict) -> None:
    note_codex_item(activity, ev["item"], done=ev["type"] == "item.completed", opaque_limit=OPAQUE)


def _acp(activity: TurnActivity, ev: dict) -> None:
    note_acp_update(activity, ev, ev, "/tmp", opaque_limit=OPAQUE)


def _cursor(activity: TurnActivity, ev: dict) -> None:
    note_cursor_event(activity, ev, "/tmp", opaque_limit=OPAQUE)


def _opencode_live(activity: TurnActivity, ev: dict) -> None:
    _note_event(activity, ev["type"], ev.get("properties") or {})


def _kimi(activity: TurnActivity, ev: dict) -> None:
    stream = KimiStream("/tmp", None, _ignore)
    stream.activity = activity
    asyncio.run(stream.handle_event(ev))


def _opencode_once(activity: TurnActivity, ev: dict) -> None:
    stream = _OpenCodeStream(None, _ignore)
    stream.activity = activity
    asyncio.run(stream.handle_event(ev))


def _blocks(role: str, *blocks: dict) -> dict:
    return {"type": role, "message": {"content": list(blocks)}}


def _oc_tool(status: str) -> dict:
    return {"type": "message.part.updated", "properties": {"part": {
        "id": "p1", "type": "tool", "tool": "bash",
        "state": {"status": status, "input": {"command": "ls"}},
    }}}


_CMD = {"id": "i1", "type": "commandExecution", "command": "ls"}
_CMD_ONCE = {"id": "i1", "type": "command_execution", "command": "ls"}

ACTIONS = [
    ("claude text", _claude, _blocks("assistant", {"type": "text", "text": "привет"})),
    ("claude tool", _claude,
     _blocks("assistant", {"type": "tool_use", "id": "t", "name": "Read", "input": {}})),
    ("claude result", _claude, _blocks("user", {"type": "tool_result", "tool_use_id": "t"})),
    ("claude subagent", _claude, {
        **_blocks("assistant", {"type": "tool_use", "id": "s", "name": "Bash", "input": {}}),
        "parent_tool_use_id": "t"}),
    ("claude thinking", _claude, {"type": "system", "subtype": "thinking_tokens"}),
    ("codex live tool", _codex_live, {"method": "item/started", "params": {"item": _CMD}}),
    ("codex live result", _codex_live, {"method": "item/completed", "params": {"item": _CMD}}),
    ("codex live output", _codex_live, {"method": "item/commandExecution/outputDelta"}),
    ("codex live text", _codex_live, {"method": "item/agentMessage/delta"}),
    ("codex once tool", _codex_once, {"type": "item.started", "item": _CMD_ONCE}),
    ("codex once text", _codex_once,
     {"type": "item.completed", "item": {"type": "agent_message", "text": "ок"}}),
    ("acp text", _acp, {"sessionUpdate": "agent_message_chunk"}),
    ("acp thought", _acp, {"sessionUpdate": "agent_thought_chunk"}),
    ("acp tool", _acp, {"sessionUpdate": "tool_call", "toolCallId": "c", "title": "ls"}),
    ("acp result", _acp,
     {"sessionUpdate": "tool_call_update", "toolCallId": "c", "status": "completed"}),
    ("cursor once text", _cursor, {"type": "assistant"}),
    ("cursor once tool", _cursor, {
        "type": "tool_call", "subtype": "started", "call_id": "c",
        "tool_call": {"shellToolCall": {"args": {"command": "ls"}}}}),
    ("kimi once text", _kimi, {"role": "assistant", "content": "ок"}),
    ("kimi once tool", _kimi, {"role": "assistant", "tool_calls": [
        {"id": "k", "function": {"name": "Shell", "arguments": '{"command": "ls"}'}}]}),
    ("kimi once result", _kimi, {"role": "tool", "tool_call_id": "k", "content": "a"}),
    ("opencode live text", _opencode_live,
     {"type": "message.part.updated", "properties": {"part": {"type": "text"}}}),
    ("opencode live delta", _opencode_live, {"type": "message.part.delta"}),
    ("opencode live tool", _opencode_live, _oc_tool("running")),
    ("opencode live result", _opencode_live, _oc_tool("completed")),
    ("opencode once tool", _opencode_once, {"type": "tool_use", "part": {
        "tool": "bash", "state": {"status": "completed", "input": {"command": "ls"}}}}),
    ("opencode once text", _opencode_once, {"type": "text", "part": {"id": "p", "text": "ок"}}),
]

SERVICE = [
    ("claude init", _claude, {"type": "system", "subtype": "init"}),
    ("claude api retry", _claude, {"type": "system", "subtype": "api_retry"}),
    ("claude task", _claude, {"type": "system", "subtype": "task_progress"}),
    ("claude timer", _claude, {"type": "tool_progress", "tool_use_id": "t"}),
    ("claude prompt", _claude, _blocks("user", {"type": "text", "text": "вопрос"})),
    ("codex tokens", _codex_live, {"method": "thread/tokenUsage/updated"}),
    ("codex status", _codex_live, {"method": "thread/status/changed"}),
    ("codex prompt", _codex_live, {"method": "item/started", "params": {"item": {"type": "userMessage"}}}),
    ("acp commands", _acp, {"sessionUpdate": "available_commands_update"}),
    ("cursor init", _cursor, {"type": "system", "subtype": "init"}),
    ("kimi meta", _kimi, {"role": "meta", "type": "system.version", "version": "2"}),
    ("opencode retry", _opencode_live,
     {"type": "message.part.updated", "properties": {"part": {"type": "retry"}}}),
    ("opencode status", _opencode_live, {"type": "session.status"}),
    ("opencode heartbeat", _opencode_live, {"type": "server.heartbeat"}),
]


class EngineActivityTest(unittest.TestCase):
    def setUp(self) -> None:
        self.clock = Clock()
        patcher = patch.object(turn_activity, "now", self.clock)
        patcher.start()
        self.addCleanup(patcher.stop)

    def _last_at_after(self, note, ev: dict) -> float:
        activity = TurnActivity()
        self.clock.at += 100
        note(activity, ev)
        return self.clock.at - activity.last_at

    def test_actions_reset_per_engine(self) -> None:
        for name, note, ev in ACTIONS:
            with self.subTest(name):
                self.assertEqual(self._last_at_after(note, ev), 0)

    def test_service_events_are_not_actions(self) -> None:
        for name, note, ev in SERVICE:
            with self.subTest(name):
                self.assertEqual(self._last_at_after(note, ev), 100)

    def test_opaque_calls_have_engine_deadline(self) -> None:
        """Команда codex и субагенты без своих событий молчат законно."""
        cases = [
            ("codex live", _codex_live, {"method": "item/started", "params": {"item": _CMD}}),
            ("codex once", _codex_once, {"type": "item.started", "item": _CMD_ONCE}),
            ("acp subagent", _acp, {
                "sessionUpdate": "tool_call", "toolCallId": "c", "title": "Task",
                "rawInput": {"subagent_type": "explore"}}),
            ("cursor subagent", _cursor, {
                "type": "tool_call", "subtype": "started", "call_id": "c",
                "tool_call": {"taskToolCall": {"args": {}}}}),
        ]
        for name, note, ev in cases:
            with self.subTest(name):
                activity = TurnActivity()
                note(activity, ev)
                self.assertEqual(activity.deadline(), self.clock.at + OPAQUE)


if __name__ == "__main__":
    unittest.main()
