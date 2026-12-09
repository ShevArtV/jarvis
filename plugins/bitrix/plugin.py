"""Битрикс24: новые входящие (личные диалоги, упоминания, уведомления) будят
Секретаря внешним триггером. Опрос — ``poller.py``, выключенные дни — MCP-тулы
``manager_bitrix_offdays_*`` (``mcp_tools.py``)."""

from __future__ import annotations

from bot.delivery import SILENT_MARKER
from bot.plugins import Plugin, TriggerSource
from bot.workers import _env_int
from plugins.bitrix.poller import SOURCE, bitrix_worker
from plugins.bitrix.store import SCHEMA


def build_prompt(events: list[str]) -> str:
    parts = [f"[Новые входящие Битрикс24, {len(events)} шт., от старых к новым. "
             "Это не сообщение оператора.]"]
    parts += [f"--- {n} ---\n{text}" for n, text in enumerate(events, 1)]
    parts.append(
        "Новые входящие Б24 — разобрать по правилам триажа manager/AGENTS.md, "
        "доложить оператору только требующее его внимания. Полный диалог — "
        "`jarvis-bitrix messages <DIALOG_ID>`. Если реагировать не нужно — ответь "
        f"ровно {SILENT_MARKER}."
    )
    return "\n\n".join(parts)


PLUGIN = Plugin(
    name="bitrix",
    workers=(bitrix_worker,),
    schema=SCHEMA,
    trigger_sources={
        SOURCE: TriggerSource(
            build_prompt=build_prompt,
            coalesce_seconds=_env_int("JARVIS_BITRIX_COALESCE_SECONDS", 60, 0),
            allow_silent=True,
        ),
    },
)
