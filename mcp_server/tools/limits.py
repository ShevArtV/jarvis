"""MCP-тул ``manager_limits``: остаток лимита и размер контекста топика."""

from __future__ import annotations

import asyncio
import os
import sqlite3
from datetime import UTC, datetime, timedelta
from typing import Any

from engines.accounts import (
    MAIN_ACCOUNT,
    account_names,
    configured,
    engine_account_scope,
    env_for_account,
)
from engines.limits_cache import Snapshot, get_limits
from engines.limits_verdict import Thresholds, decide, is_expired
from engines.session_usage import inspect_session_usage
from engines.topic_overrides import ROTATE_TOPICS_ENV, rotate_threshold
from mcp_server import common
from mcp_server.caller import caller_topic
from mcp_server.common import mcp

UNKNOWN_ACCOUNT = "unknown_account"
# Кэш старше — уже не основание брать крупное (см. limits_verdict.decide).
STALE_AFTER = timedelta(minutes=30)
DEFAULT_ROTATE_TOKENS = 120_000

DEFER_TEXTS = {
    "background": "работают фоновые субагенты или задачи",
    "ask_user": "ждём ответа на ask_user",
    "turn": "шёл ход",
    "oneshot": "работает разовый процесс движка",
}


@mcp.tool(
    name="manager_limits",
    description=(
        "Remaining subscription limit and context size of a topic. Defaults to "
        "the calling topic; pass thread_id for another one. Returns engine and "
        "account of the topic, limit windows (percent used, reset time, data "
        "age), context size vs the rotation threshold and why the reset is "
        "deferred, and a ready verdict: may you take big work, only finish what "
        "is started, or only urgent things. If the limit cannot be read, status "
        "is 'unknown' with a reason, never 0%. Read-only; call it before big "
        "work and before spawning subagents."
    ),
)
async def manager_limits(
    thread_id: int | None = None, chat_id: int | None = None,
) -> dict[str, Any]:
    """Сеть и чтение файлов — в потоке, чтобы не держать остальные тулы."""
    return await asyncio.to_thread(_collect, thread_id, chat_id)


def _collect(thread_id: int | None, chat_id: int | None) -> dict[str, Any]:
    now = datetime.now(UTC)
    _use_accounts_of_bot()
    with common._connect() as conn:
        topic = _find_topic(conn, thread_id, chat_id)
        engine = (topic["engine"] or "claude").lower()
        account = topic["account"] or MAIN_ACCOUNT
        known = account in account_names(engine)
        if known:
            snapshot = get_limits(conn, engine, account)
        else:
            snapshot = Snapshot(
                [], None, None, now, UNKNOWN_ACCOUNT,
                f"аккаунта {account} нет в JARVIS_ACCOUNTS; ходы топика идут под main",
            )
    thresholds, thresholds_error = Thresholds.load(common._env_or_dotenv)
    age = now - snapshot.fetched_at if snapshot.fetched_at else None
    verdict = decide(
        snapshot.windows, now=now, model=topic["actual_model"] or topic["model"],
        stale=bool(snapshot.windows) and (age is None or age > STALE_AFTER),
        thresholds=thresholds,
    )
    result: dict[str, Any] = {
        "chat_id": topic["chat_id"], "thread_id": topic["thread_id"],
        "topic_title": topic["topic_title"], "engine": engine, "account": account,
        "verdict": {
            "code": verdict.code, "text": verdict.text, "why": verdict.why,
            "thresholds": vars(thresholds),
        },
        "limits": _limits_view(snapshot, age, now),
        "context": _context_view(topic, engine, account),
    }
    if thresholds_error:
        result["verdict"]["thresholds_error"] = thresholds_error
    return result


def _use_accounts_of_bot() -> None:
    """Аккаунты — по настройкам бота, а не по окружению этого процесса.

    CLI под доп. аккаунтом передаёт MCP-серверу свои каталоги (XDG_CONFIG_HOME
    и т.п.) — с ними main другого топика прочитался бы из чужого каталога."""
    accounts = common._env_or_dotenv("JARVIS_ACCOUNTS")
    if accounts:
        os.environ["JARVIS_ACCOUNTS"] = accounts
    for engine, names in configured().items():
        for path in names.values():
            for name, value in env_for_account(engine, path).items():
                if os.environ.get(name) == value:
                    del os.environ[name]


def _find_topic(
    conn: sqlite3.Connection, thread_id: int | None, chat_id: int | None,
) -> dict[str, Any]:
    if thread_id is None:
        caller = caller_topic()
        if caller is None:
            raise RuntimeError(
                "не удалось определить вызывающий топик — передай thread_id "
                "(он есть в системном блоке хода: «Твой топик»)"
            )
        chat_id, thread_id = caller
    sql, params = "SELECT * FROM sessions WHERE thread_id = ?", [thread_id]
    if chat_id is not None:
        sql, params = sql + " AND chat_id = ?", [thread_id, chat_id]
    rows = conn.execute(sql, params).fetchall()
    if not rows:
        raise RuntimeError(f"топик thread_id={thread_id} не найден — список в manager_topics")
    if len(rows) > 1:
        raise RuntimeError(f"thread_id={thread_id} есть в нескольких чатах — передай chat_id")
    # Колонок отсрочки нет, пока бот не перезапущен на новой версии.
    optional = {"account": None, "actual_model": None, "rotate_pending": 0, "rotate_reason": None}
    return {**optional, **dict(rows[0])}


def _limits_view(item: Snapshot, age: timedelta | None, now: datetime) -> dict[str, Any]:
    windows = []
    for window in item.windows:
        expired = is_expired(window, now)
        view: dict[str, Any] = {
            "name": window.name,
            "used_percent": (
                None if expired or window.used_percent is None else round(window.used_percent, 1)
            ),
            "resets_at": window.resets_at.isoformat() if window.resets_at else None,
        }
        note = "окно уже сбросилось, текущий расход неизвестен" if expired else window.note
        if note:
            view["note"] = note
        windows.append(view)
    known = any(w["used_percent"] is not None for w in windows)
    return {
        "status": "ok" if known else "unknown",
        "source": item.source,
        "age_seconds": max(0, int(age.total_seconds())) if age is not None else None,
        "windows": windows,
        "reason": item.reason,
        "note": item.note,
    }


def _context_view(topic: dict[str, Any], engine: str, account: str) -> dict[str, Any]:
    threshold = _rotate_threshold((topic["chat_id"], topic["thread_id"]))
    with engine_account_scope(engine, account):
        usage = inspect_session_usage(
            engine, topic["session_id"] or "", topic["cwd"], common._DB_PATH,
        )
    tokens = usage.threshold_tokens
    view: dict[str, Any] = {
        "tokens": tokens,
        "is_estimate": usage.is_estimate,
        "reset_threshold": threshold or None,
        "reset_deferred": bool(topic["rotate_pending"]),
    }
    if tokens is None:
        view["note"] = usage.note or "размер контекста неизвестен"
    if topic["rotate_pending"]:
        reasons = [r for r in (topic["rotate_reason"] or "").split(",") if r]
        view["deferred_reasons"] = reasons
        view["deferred_text"] = (
            "; ".join(DEFER_TEXTS.get(r, r) for r in reasons) or "причина не записана"
        )
    elif threshold and tokens is not None and tokens >= threshold:
        view["note"] = "порог пройден: сеанс закроется в конце хода, если ничто не мешает"
    return view


def _rotate_threshold(key: tuple[int, int]) -> int:
    """Тот же разбор, что в bot.settings: порог топика, иначе общий; 0 — выключено."""
    try:
        value = int(common._env_or_dotenv("JARVIS_CONTEXT_ROTATE_TOKENS") or DEFAULT_ROTATE_TOKENS)
    except ValueError:
        value = DEFAULT_ROTATE_TOKENS
    return rotate_threshold(common._env_or_dotenv(ROTATE_TOPICS_ENV), key, max(0, value))
