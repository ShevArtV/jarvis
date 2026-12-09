"""Таблицы плагина bitrix: курсоры опроса и выключенные дни.

Функции принимают открытое соединение: бот ходит через ``bot.db._db``, MCP-сервер —
через ``mcp_server.common._connect``, а SQL у них общий."""

from __future__ import annotations

import sqlite3
from datetime import date

# bitrix_seen: последний обработанный id по ключу (kind, item):
#   dialog/<DIALOG_ID> — id последнего сообщения диалога из im.recent.get;
#   notify/''          — максимальный id уведомления im.notify.get;
#   meta/baseline      — отметка, что первый (базовый) снимок уже сделан.
SCHEMA = (
    """
    CREATE TABLE IF NOT EXISTS bitrix_seen (
        kind TEXT NOT NULL,
        item TEXT NOT NULL,
        last_id INTEGER NOT NULL,
        updated_at TEXT NOT NULL,
        PRIMARY KEY (kind, item)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS bitrix_off_days (
        date TEXT PRIMARY KEY,
        created_at TEXT NOT NULL
    )
    """,
)

Cursors = dict[tuple[str, str], int]


def ensure_schema(conn: sqlite3.Connection) -> None:
    for ddl in SCHEMA:
        conn.execute(ddl)


def load_cursors(conn: sqlite3.Connection) -> Cursors:
    rows = conn.execute("SELECT kind, item, last_id FROM bitrix_seen").fetchall()
    return {(r[0], r[1]): int(r[2]) for r in rows}


def save_cursors(conn: sqlite3.Connection, cursors: Cursors, now_iso: str) -> None:
    conn.executemany(
        "INSERT INTO bitrix_seen(kind, item, last_id, updated_at) VALUES (?, ?, ?, ?) "
        "ON CONFLICT(kind, item) DO UPDATE SET last_id = excluded.last_id, "
        "updated_at = excluded.updated_at",
        [(kind, item, last_id, now_iso) for (kind, item), last_id in cursors.items()],
    )


def parse_dates(dates: list[str] | str) -> list[str]:
    """ISO-даты (YYYY-MM-DD) из списка или одной строки; ValueError на мусор."""
    if isinstance(dates, str):
        dates = [dates]
    result = []
    for raw in dates:
        result.append(date.fromisoformat(str(raw).strip()).isoformat())
    if not result:
        raise ValueError("dates is empty")
    return sorted(set(result))


def off_days_add(conn: sqlite3.Connection, dates: list[str], now_iso: str) -> list[str]:
    conn.executemany(
        "INSERT OR IGNORE INTO bitrix_off_days(date, created_at) VALUES (?, ?)",
        [(d, now_iso) for d in dates],
    )
    return off_days_list(conn)


def off_days_remove(conn: sqlite3.Connection, dates: list[str]) -> list[str]:
    conn.executemany("DELETE FROM bitrix_off_days WHERE date = ?", [(d,) for d in dates])
    return off_days_list(conn)


def off_days_list(conn: sqlite3.Connection) -> list[str]:
    return [r[0] for r in conn.execute("SELECT date FROM bitrix_off_days ORDER BY date")]


def is_off_day(conn: sqlite3.Connection, day: date) -> bool:
    row = conn.execute("SELECT 1 FROM bitrix_off_days WHERE date = ?",
                       (day.isoformat(),)).fetchone()
    return row is not None
