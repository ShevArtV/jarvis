"""Общий кэш лимитов в БД бота: ключ — движок и аккаунт.

Процессов MCP много (по одному на живой CLI), поэтому кэш в памяти не
сократил бы число запросов. Хранятся только проценты, даты и причина."""

from __future__ import annotations

import contextvars
import json
import logging
import sqlite3
import threading
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from engines import limits as engine_limits
from engines.accounts import MAIN_ACCOUNT, engine_account_scope
from engines.limits import EngineLimits, LimitWindow
from engines.limits_http import FETCH_TIMEOUT, NETWORK, NOT_TRACKED

logger = logging.getLogger(__name__)

TTL_OK = timedelta(minutes=5)
TTL_ERROR = timedelta(minutes=1)
REQUEST_TIMEOUT = 4.0  # на одну сетевую операцию
TOTAL_TIMEOUT = 6.0  # на всё: таймаут сокета не покрывает DNS

FROM_API = "api"
FROM_CACHE = "cache"
FROM_CLI = "cli_cache"

_SCHEMA = """CREATE TABLE IF NOT EXISTS engine_limits_cache (
    engine TEXT NOT NULL, account TEXT NOT NULL, checked_at TEXT NOT NULL,
    data TEXT NOT NULL, PRIMARY KEY (engine, account))"""


@dataclass
class Snapshot:
    """Данные о лимите и откуда они. ``reason`` — почему нет живых."""

    windows: list[LimitWindow]
    source: str | None
    fetched_at: datetime | None
    checked_at: datetime
    reason: str | None = None
    note: str | None = None


def get_limits(
    conn: sqlite3.Connection, engine: str, account: str | None, now: datetime | None = None,
) -> Snapshot:
    """Лимит аккаунта: из кэша, если он свежий, иначе запросом. API не ответил —
    последние известные данные с причиной. Наружу не бросает."""
    now = now or datetime.now(UTC)
    account = account or MAIN_ACCOUNT
    saved = _load(conn, engine, account)
    if saved is not None and _is_fresh(saved, now):
        if saved.source == FROM_API:
            saved.source = FROM_CACHE
        return saved

    result = _fetch(engine, account)
    if result.live or result.reason == NOT_TRACKED:
        snapshot = Snapshot(
            result.windows, FROM_API if result.live else None,
            result.fetched_at, now, result.reason, result.note,
        )
    else:
        snapshot = _fallback(result, saved, now)
    if result.reason != NOT_TRACKED:
        _save(conn, engine, account, snapshot)
    return snapshot


def _is_fresh(saved: Snapshot, now: datetime) -> bool:
    age = now - saved.checked_at
    if saved.reason is not None:
        return timedelta(0) <= age < TTL_ERROR
    # Окно сбросилось после запроса — процент уже не про сейчас.
    reset_since = any(
        w.resets_at is not None and saved.checked_at < w.resets_at <= now for w in saved.windows
    )
    return timedelta(0) <= age < TTL_OK and not reset_since


def _fallback(result: EngineLimits, saved: Snapshot | None, now: datetime) -> Snapshot:
    """Живых данных нет: новее из двух — наш кэш или локальный файл CLI."""
    oldest = datetime.min.replace(tzinfo=UTC)
    local = Snapshot(
        result.windows, FROM_CLI if result.windows else None, result.fetched_at, now,
        result.reason or NETWORK, result.note,
    )
    if saved is None or not saved.windows:
        return local
    if local.windows and (local.fetched_at or oldest) >= (saved.fetched_at or oldest):
        return local
    source = FROM_CACHE if saved.source == FROM_API else saved.source
    return Snapshot(saved.windows, source, saved.fetched_at, now, local.reason, local.note)


def _fetch(engine: str, account: str) -> EngineLimits:
    """Запрос в отдельном потоке: зависший DNS не задерживает ответ агенту."""
    fetcher = {
        "claude": engine_limits.claude_limits,
        "codex": engine_limits.codex_limits,
        "cursor": engine_limits.cursor_limits,
        "opencode": engine_limits.opencode_limits,
        "kimi": engine_limits.kimi_limits,
    }.get(engine)
    if fetcher is None:
        return EngineLimits(engine, reason=NOT_TRACKED, note=f"лимиты {engine} не отслеживаются")
    box: list[EngineLimits] = []

    def run() -> None:
        FETCH_TIMEOUT.set(REQUEST_TIMEOUT)
        try:
            with engine_account_scope(engine, account):
                box.append(fetcher())
        except Exception as exc:  # noqa: BLE001 — причина уходит агенту как «неизвестно»
            # Без текста и трейсбека: в них может оказаться заголовок с токеном.
            logger.warning("limits fetch failed engine=%s: %s", engine, type(exc).__name__)

    thread = threading.Thread(target=contextvars.copy_context().run, args=(run,), daemon=True)
    thread.start()
    thread.join(TOTAL_TIMEOUT)
    if box:
        return box[0]
    note = (
        f"API не ответил за {TOTAL_TIMEOUT:g} с" if thread.is_alive()
        else "не удалось прочитать лимиты (см. журнал MCP-сервера)"
    )
    return EngineLimits(engine, reason=NETWORK, note=note)


def _load(conn: sqlite3.Connection, engine: str, account: str) -> Snapshot | None:
    try:
        conn.execute(_SCHEMA)
        row = conn.execute(
            "SELECT checked_at, data FROM engine_limits_cache WHERE engine = ? AND account = ?",
            (engine, account),
        ).fetchone()
        if row is None:
            return None
        data = json.loads(row[1])
        return Snapshot(
            windows=[
                LimitWindow(**{**w, "resets_at": _from_iso(w.get("resets_at"))})
                for w in data["windows"]
            ],
            source=data["source"], fetched_at=_from_iso(data["fetched_at"]),
            checked_at=datetime.fromisoformat(row[0]),
            reason=data["reason"], note=data["note"],
        )
    except (sqlite3.Error, ValueError, KeyError, TypeError):
        logger.warning("limits cache read failed engine=%s", engine, exc_info=True)
        return None


def _save(conn: sqlite3.Connection, engine: str, account: str, item: Snapshot) -> None:
    data = {
        "windows": [{**vars(w), "resets_at": _to_iso(w.resets_at)} for w in item.windows],
        "source": item.source, "fetched_at": _to_iso(item.fetched_at),
        "reason": item.reason, "note": item.note,
    }
    try:
        conn.execute(
            "INSERT OR REPLACE INTO engine_limits_cache (engine, account, checked_at, data) "
            "VALUES (?, ?, ?, ?)",
            (engine, account, item.checked_at.isoformat(), json.dumps(data, ensure_ascii=False)),
        )
    except sqlite3.Error:
        logger.warning("limits cache write failed engine=%s", engine, exc_info=True)


def _to_iso(value: datetime | None) -> str | None:
    return value.isoformat() if value else None


def _from_iso(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value) if value else None
