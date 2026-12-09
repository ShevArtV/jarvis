"""MCP-тулы плагина bitrix: выключенные дни, когда Б24 не опрашивается."""

from __future__ import annotations

from typing import Any

from bot.timeutil import utcnow
from mcp_server import common
from plugins.bitrix import store


def register(mcp) -> None:
    @mcp.tool(
        name="manager_bitrix_offdays_add",
        description=(
            "Добавляет выключенные дни (ISO YYYY-MM-DD, список): в эти дни бот не "
            "опрашивает Битрикс24, накопленное заберёт первый опрос в рабочий день. "
            "Возвращает полный список выключенных дней."
        ),
    )
    def manager_bitrix_offdays_add(dates: list[str]) -> dict[str, Any]:
        parsed = store.parse_dates(dates)
        with common._connect() as conn:
            store.ensure_schema(conn)
            days = store.off_days_add(conn, parsed, utcnow().isoformat())
        return {"added": parsed, "off_days": days}

    @mcp.tool(
        name="manager_bitrix_offdays_remove",
        description="Убирает выключенные дни (ISO YYYY-MM-DD, список). Возвращает список.",
    )
    def manager_bitrix_offdays_remove(dates: list[str]) -> dict[str, Any]:
        parsed = store.parse_dates(dates)
        with common._connect() as conn:
            store.ensure_schema(conn)
            days = store.off_days_remove(conn, parsed)
        return {"removed": parsed, "off_days": days}

    @mcp.tool(
        name="manager_bitrix_offdays_list",
        description="Список выключенных дней опроса Битрикс24 (ISO, по возрастанию).",
    )
    def manager_bitrix_offdays_list() -> dict[str, Any]:
        with common._connect() as conn:
            store.ensure_schema(conn)
            return {"off_days": store.off_days_list(conn)}
