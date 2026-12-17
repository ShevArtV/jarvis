"""MCP-тулы плагина tg_business: диалоги и история лички, ответ от имени оператора."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from config import ALLOWED_USER_IDS
from mcp_server import common
from plugins.tg_business import store


def register(mcp) -> None:
    @mcp.tool(
        name="manager_tg_chats",
        description=(
            "Личные диалоги Telegram оператора, которые видел бот через Telegram "
            "Business: chat_id, имя, последнее сообщение. Свежие сверху."
        ),
    )
    def manager_tg_chats(limit: int = 30) -> dict[str, Any]:
        with common._connect() as conn:
            store.ensure_schema(conn)
            return {"chats": store.list_chats(conn, max(1, min(limit, 200)))}

    @mcp.tool(
        name="manager_tg_history",
        description=(
            "История личного диалога Telegram оператора (chat_id из manager_tg_chats "
            "или триггера), от старых к новым. direction: in — написали оператору, "
            "out — оператор или бот от его имени. Только с момента подключения бота."
        ),
    )
    def manager_tg_history(chat_id: int, limit: int = 30) -> dict[str, Any]:
        with common._connect() as conn:
            store.ensure_schema(conn)
            return {"chat_id": chat_id,
                    "messages": store.history(conn, chat_id, max(1, min(limit, 200)))}

    @mcp.tool(
        name="manager_tg_reply",
        description=(
            "Отправить сообщение в личный диалог Telegram ОТ ИМЕНИ ОПЕРАТОРА. Только "
            "по явной команде оператора с согласованным текстом. Telegram пускает "
            "ответ только в диалог, активный за последние 24 часа, и только если "
            "оператор дал боту право отвечать."
        ),
    )
    def manager_tg_reply(chat_id: int, text: str,
                         reply_to_message_id: int | None = None) -> dict[str, Any]:
        text = text.strip()
        if not text:
            raise ValueError("text is required")
        with common._connect() as conn:
            store.ensure_schema(conn)
            found = store.active_connection(conn, ALLOWED_USER_IDS)
        if found is None:
            raise RuntimeError("нет включённого подключения Telegram Business")
        if not found["can_reply"]:
            raise RuntimeError("у бота нет права отвечать — оператор включает его "
                               "в настройках Telegram Business")
        params: dict[str, Any] = {"business_connection_id": found["id"],
                                  "chat_id": chat_id, "text": text}
        if reply_to_message_id is not None:
            params["reply_parameters"] = {"message_id": reply_to_message_id,
                                          "allow_sending_without_reply": True}
        sent = common._telegram_api("sendMessage", params)
        record = {
            "chat_id": chat_id, "message_id": sent["message_id"],
            "connection_id": found["id"], "direction": "out",
            "chat_title": None, "sender": "бот от имени оператора", "text": text,
            "date": datetime.fromtimestamp(sent["date"], UTC).isoformat(),
        }
        with common._connect() as conn:
            store.save_message(conn, record, edited=False)
        return {"chat_id": chat_id, "message_id": sent["message_id"]}
