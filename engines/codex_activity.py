"""События codex (живой app-server и ``codex exec --json``) → действия хода."""

from __future__ import annotations

from typing import Any

from engines.tool_steps import _tool_step
from engines.turn_activity import THINKING, WRITING, TurnActivity, call_limit

# Типы item: в app-server — camelCase, в exec — snake_case.
_COMMAND = {"commandExecution", "command_execution"}
_SUBAGENT = {"collabAgentToolCall", "collab_tool_call"}
_MCP = {"mcpToolCall", "mcp_tool_call"}
_MESSAGE = {"agentMessage", "agent_message"}


def note_codex_item(activity: TurnActivity, item: dict, *, done: bool, opaque_limit: float) -> None:
    """``opaque_limit`` — срок команд и субагентов: их молчание от зависания не
    отличить, codex ждёт команду сколько угодно и без вывода событий не шлёт."""
    itype = item.get("type") or ""
    if itype in ("userMessage", "user_message", "error"):
        return
    if itype in _MESSAGE or itype == "reasoning":
        activity.act(THINKING if itype == "reasoning" else str(item.get("text") or "") or WRITING)
        return
    limit: float | None = None
    if itype in _COMMAND:
        step, limit = f"🔧 exec {item.get('command') or ''}", opaque_limit
    elif itype in _SUBAGENT:
        step, limit = f"🤖 субагент {item.get('tool') or ''}", opaque_limit
    elif itype in _MCP:
        name = f"mcp__{item.get('server') or 'mcp'}__{item.get('tool') or ''}"
        step, limit = _tool_step(name, item.get("arguments")), call_limit(name, item.get("arguments"))
    else:
        step = f"🔧 {itype}"
    if done:
        activity.call_finished(item.get("id"), step)
    else:
        activity.call_started(item.get("id"), step, limit)


def note_codex_notification(
    activity: TurnActivity, method: Any, params: dict, *, opaque_limit: float,
) -> None:
    if not isinstance(method, str) or not method.startswith("item/"):
        return
    if method in ("item/started", "item/completed"):
        item = params.get("item")
        if isinstance(item, dict):
            note_codex_item(activity, item, done=method == "item/completed", opaque_limit=opaque_limit)
    elif method.lower().endswith("delta"):
        if method.startswith("item/reasoning/"):
            activity.act(THINKING)
        elif method == "item/agentMessage/delta":
            activity.act(WRITING)
        else:
            activity.act()  # вывод команды: описание — сам вызов
