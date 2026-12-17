"""Таблицы плагина tg_business: подключения Telegram Business и журнал лички.

Функции принимают открытое соединение: бот ходит через ``bot.db._db``, MCP-сервер —
через ``mcp_server.common._connect``, а SQL у них общий."""

from __future__ import annotations

import sqlite3
from typing import Any

SCHEMA = (
    """
    CREATE TABLE IF NOT EXISTS tg_business_connections (
        id TEXT PRIMARY KEY,
        user_id INTEGER NOT NULL,
        is_enabled INTEGER NOT NULL,
        can_reply INTEGER NOT NULL,
        updated_at TEXT NOT NULL
    )
    """,
    # direction: in — написали оператору, out — оператор (или бот от его имени).
    """
    CREATE TABLE IF NOT EXISTS tg_business_messages (
        chat_id INTEGER NOT NULL,
        message_id INTEGER NOT NULL,
        connection_id TEXT NOT NULL,
        direction TEXT NOT NULL,
        chat_title TEXT,
        sender TEXT,
        text TEXT NOT NULL,
        date TEXT NOT NULL,
        edited INTEGER NOT NULL DEFAULT 0,
        deleted INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (chat_id, message_id)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_tg_business_messages_date "
    "ON tg_business_messages(chat_id, date)",
)


def ensure_schema(conn: sqlite3.Connection) -> None:
    for ddl in SCHEMA:
        conn.execute(ddl)


def save_connection(conn: sqlite3.Connection, conn_id: str, user_id: int,
                    is_enabled: bool, can_reply: bool, now_iso: str) -> None:
    conn.execute(
        "INSERT INTO tg_business_connections(id, user_id, is_enabled, can_reply, "
        "updated_at) VALUES (?, ?, ?, ?, ?) ON CONFLICT(id) DO UPDATE SET "
        "user_id = excluded.user_id, is_enabled = excluded.is_enabled, "
        "can_reply = excluded.can_reply, updated_at = excluded.updated_at",
        (conn_id, user_id, int(is_enabled), int(can_reply), now_iso),
    )


def get_connection(conn: sqlite3.Connection, conn_id: str) -> dict[str, Any] | None:
    row = conn.execute(
        "SELECT id, user_id, is_enabled, can_reply FROM tg_business_connections "
        "WHERE id = ?", (conn_id,),
    ).fetchone()
    if row is None:
        return None
    return {"id": row[0], "user_id": row[1], "is_enabled": bool(row[2]),
            "can_reply": bool(row[3])}


def active_connection(conn: sqlite3.Connection,
                      allowed_user_ids: set[int]) -> dict[str, Any] | None:
    """Последнее включённое подключение разрешённого пользователя."""
    for row in conn.execute(
        "SELECT id FROM tg_business_connections WHERE is_enabled = 1 "
        "ORDER BY updated_at DESC"
    ).fetchall():
        found = get_connection(conn, row[0])
        if found and found["user_id"] in allowed_user_ids:
            return found
    return None


def save_message(conn: sqlite3.Connection, msg: dict[str, Any], edited: bool) -> None:
    """Upsert: правка переписывает текст и ставит отметку edited."""
    conn.execute(
        "INSERT INTO tg_business_messages(chat_id, message_id, connection_id, "
        "direction, chat_title, sender, text, date, edited) "
        "VALUES (:chat_id, :message_id, :connection_id, :direction, :chat_title, "
        ":sender, :text, :date, :edited) ON CONFLICT(chat_id, message_id) DO UPDATE "
        "SET text = excluded.text, "
        "chat_title = COALESCE(excluded.chat_title, chat_title), "
        "edited = MAX(edited, excluded.edited)",
        {**msg, "edited": int(edited)},
    )


def mark_deleted(conn: sqlite3.Connection, chat_id: int, message_ids: list[int]) -> None:
    conn.executemany(
        "UPDATE tg_business_messages SET deleted = 1 WHERE chat_id = ? AND message_id = ?",
        [(chat_id, mid) for mid in message_ids],
    )


def list_chats(conn: sqlite3.Connection, limit: int) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT m.chat_id, c.title, m.date, m.direction, m.text, c.n FROM "
        "(SELECT chat_id, MAX(date) AS last, COUNT(*) AS n, MAX(chat_title) AS title "
        " FROM tg_business_messages GROUP BY chat_id) c JOIN tg_business_messages m "
        "ON m.chat_id = c.chat_id AND m.date = c.last "
        "GROUP BY m.chat_id ORDER BY m.date DESC LIMIT ?",
        (limit,),
    ).fetchall()
    return [{"chat_id": r[0], "title": r[1], "last_at": r[2], "last_direction": r[3],
             "last_text": r[4][:200], "messages": r[5]} for r in rows]


def history(conn: sqlite3.Connection, chat_id: int, limit: int) -> list[dict[str, Any]]:
    rows = conn.execute(
        "SELECT message_id, direction, sender, text, date, edited, deleted "
        "FROM tg_business_messages WHERE chat_id = ? "
        "ORDER BY date DESC, message_id DESC LIMIT ?",
        (chat_id, limit),
    ).fetchall()
    return [{"message_id": r[0], "direction": r[1], "sender": r[2], "text": r[3],
             "date": r[4], "edited": bool(r[5]), "deleted": bool(r[6])}
            for r in reversed(rows)]
