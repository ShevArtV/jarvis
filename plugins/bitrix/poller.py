"""Опрос Битрикс24: новые входящие → внешний триггер (agent_triggers) Секретарю.

Новое — по курсорам в ``bitrix_seen`` (последний id на диалог и на уведомления):
- личный диалог (type=user), последнее сообщение не от пользователя вебхука;
- групповой чат (type=chat): сообщения после курсора с упоминанием ``[USER=<self>]``;
- уведомление (im.notify.get) с id выше курсора, автор не пользователь вебхука.
Заглушённые чаты (``chat.mute_list`` с self) и диалоги из
``JARVIS_BITRIX_IGNORE_DIALOGS`` пропускаются, курсор по ним идёт.

Опрос — только в окне (дни недели и часы в своей TZ, не выключенный день). Вне
окна не опрашиваем; первый опрос в окне забирает всё накопленное по курсорам.
Пустой ``bitrix_seen`` — первый запуск: снимок без триггеров.
"""

from __future__ import annotations

import asyncio
import logging
import os
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from bot.db import _db
from bot.queues import enqueue_agent_trigger
from bot.timeutil import utcnow
from bot.topics import TopicKey, _resolve_topic_from_env, resolve_secretary_topic
from plugins.bitrix import store
from plugins.bitrix.client import BitrixCli

logger = logging.getLogger(__name__)

SOURCE = "bitrix"
TRIGGER_ROLE = "manager"
EXCERPT_CHARS = 500
BASELINE = ("meta", "baseline")


@dataclass(frozen=True)
class Config:
    cli: str
    account: str | None
    interval: int
    hour_from: int
    hour_to: int
    weekdays: frozenset[int]
    tz: str
    ignore_dialogs: frozenset[str] = frozenset()


def _int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name) or default)
    except ValueError:
        logger.warning("%s=%r is not int, using %d", name, os.environ.get(name), default)
        return default


def load_config() -> Config:
    raw_days = os.environ.get("JARVIS_BITRIX_WEEKDAYS") or "1,2,3,4,5"
    raw_ignore = os.environ.get("JARVIS_BITRIX_IGNORE_DIALOGS") or ""
    return Config(
        cli=os.environ.get("JARVIS_BITRIX_CLI") or "jarvis-bitrix",
        account=os.environ.get("JARVIS_BITRIX_ACCOUNT") or None,
        interval=max(10, _int("JARVIS_BITRIX_INTERVAL", 120)),
        hour_from=_int("JARVIS_BITRIX_HOUR_FROM", 10),
        hour_to=_int("JARVIS_BITRIX_HOUR_TO", 22),
        weekdays=frozenset(int(d) for d in raw_days.split(",") if d.strip()),
        tz=os.environ.get("JARVIS_BITRIX_TZ") or "Europe/Moscow",
        ignore_dialogs=frozenset(d.strip() for d in raw_ignore.split(",") if d.strip()),
    )


def resolve_topic() -> TopicKey | None:
    return _resolve_topic_from_env("BITRIX") or resolve_secretary_topic()


def in_window(local: datetime, cfg: Config, off_day: bool) -> bool:
    """Окно опроса: ISO-день недели из cfg.weekdays, hour_from ≤ час < hour_to."""
    return (not off_day and local.isoweekday() in cfg.weekdays
            and cfg.hour_from <= local.hour < cfg.hour_to)


def _excerpt(text: Any) -> str:
    text = " ".join(str(text or "").split())
    return text if len(text) <= EXCERPT_CHARS else text[:EXCERPT_CHARS] + "…"


def _name(users: dict[str, dict], user_id: Any) -> str:
    user = users.get(str(user_id)) or {}
    return (user.get("name") or "").strip() or f"id={user_id}"


def _muted(item: dict, self_id: int) -> bool:
    mute = (item.get("chat") or {}).get("mute_list") or {}
    return bool(isinstance(mute, dict) and mute.get(str(self_id)))


@dataclass(frozen=True)
class Event:
    kind: str
    item_id: str
    text: str


def dialog_events(client: BitrixCli, item: dict, prev: int | None, self_id: int) -> list[Event]:
    dialog = str(item.get("id"))
    msg = item.get("message") or {}
    title = item.get("title") or dialog
    if item.get("type") == "user":
        if int(msg.get("author_id") or 0) == self_id:
            return []
        return [Event("dialog", f"{dialog}:{msg.get('id')}", "\n".join([
            f"Б24 · личный диалог · от {title} (DIALOG_ID {dialog})",
            f"Сообщение #{msg.get('id')} от {msg.get('date') or '—'}, "
            f"непрочитанных: {item.get('counter') or 0}",
            f"Текст: {_excerpt(msg.get('text'))}",
        ]))]
    # Групповой чат: только упоминания пользователя вебхука. Курсора ещё нет
    # (чат появился после снимка) — смотрим одно последнее сообщение.
    if prev is None:
        msgs, users = [msg], {}
    else:
        msgs, users = client.messages_after(dialog, prev)
    mark = f"[USER={self_id}]"
    events = []
    for m in msgs:
        if int(m.get("author_id") or 0) == self_id or mark not in (m.get("text") or ""):
            continue
        events.append(Event("mention", f"{dialog}:{m.get('id')}", "\n".join([
            f"Б24 · упоминание в чате «{title}» (DIALOG_ID {dialog}) · "
            f"от {_name(users, m.get('author_id'))}",
            f"Сообщение #{m.get('id')} от {m.get('date') or '—'}",
            f"Текст: {_excerpt(m.get('text'))}",
        ])))
    return events


def notify_event(n: dict, users: dict[str, dict]) -> Event:
    title = n.get("notify_title") or n.get("setting_name") or "уведомление"
    return Event("notify", str(n.get("id")), "\n".join([
        f"Б24 · уведомление ({n.get('setting_name') or '—'}) · {title} · "
        f"от {_name(users, n.get('author_id'))}",
        f"Уведомление #{n.get('id')} от {n.get('date') or '—'}",
        f"Текст: {_excerpt(n.get('text'))}",
    ]))


def collect(client: BitrixCli, cursors: store.Cursors,
            ignore: frozenset[str] = frozenset()) -> tuple[list[Event], store.Cursors]:
    """Новые события и обновлённые курсоры (только изменившиеся ключи).

    ``ignore`` — DIALOG_ID, по которым двигается только курсор."""
    self_id = client.self_id()
    events: list[Event] = []
    updated: store.Cursors = {}
    for item in client.recent():
        msg_id = int((item.get("message") or {}).get("id") or 0)
        key = ("dialog", str(item.get("id")))
        prev = cursors.get(key)
        if msg_id <= (prev or 0):
            continue
        updated[key] = msg_id
        if key[1] not in ignore and not _muted(item, self_id):
            events += dialog_events(client, item, prev, self_id)
    notifications, users = client.notifications()
    last = cursors.get(("notify", ""), 0)
    for n in sorted(notifications, key=lambda x: int(x.get("id") or 0)):
        nid = int(n.get("id") or 0)
        if nid <= last:
            continue
        updated[("notify", "")] = nid
        if int(n.get("author_id") or 0) != self_id:
            events.append(notify_event(n, users))
    return events, updated


def poll_once(client: BitrixCli, topic: TopicKey,
              ignore: frozenset[str] = frozenset()) -> int:
    """Один опрос: триггеры по новым событиям, затем курсоры. Возвращает число
    поставленных триггеров. Повтор после сбоя между ними гасит seen_key."""
    with _db() as conn:
        store.ensure_schema(conn)
        cursors = store.load_cursors(conn)
    first = not cursors
    events, updated = collect(client, cursors, ignore)
    queued = 0
    if first:
        updated[BASELINE] = 1
        logger.info("bitrix: baseline — %d cursors saved, %d events skipped",
                    len(updated) - 1, len(events))
    else:
        for ev in events:
            if enqueue_agent_trigger(*topic, ev.text, SOURCE, role=TRIGGER_ROLE,
                                     seen_key=("bitrix", ev.kind, ev.item_id)) is not None:
                queued += 1
    if updated:
        with _db() as conn:
            store.save_cursors(conn, updated, utcnow().isoformat())
    if queued:
        logger.info("bitrix: %d new event(s) → agent_triggers", queued)
    return queued


def _off_day(day) -> bool:
    with _db() as conn:
        store.ensure_schema(conn)
        return store.is_off_day(conn, day)


async def bitrix_worker(app: Any) -> None:
    """Фоновая задача бота. Никогда не падает (кроме отмены)."""
    from zoneinfo import ZoneInfo
    topic = resolve_topic()
    if topic is None:
        logger.warning("bitrix_worker: no topic (JARVIS_BITRIX_*/JARVIS_SECRETARY_*/"
                       "JARVIS_MANAGER_*) — off")
        return
    cfg = load_config()
    tz = ZoneInfo(cfg.tz)
    client = BitrixCli(cfg.cli, cfg.account)
    logger.info("bitrix_worker started (every %ds, %s %02d–%02d, days %s, "
                "ignore %s → topic %s)",
                cfg.interval, cfg.tz, cfg.hour_from, cfg.hour_to,
                sorted(cfg.weekdays), sorted(cfg.ignore_dialogs), topic)
    while True:
        try:
            local = datetime.now(tz)
            if in_window(local, cfg, await asyncio.to_thread(_off_day, local.date())):
                await asyncio.to_thread(poll_once, client, topic, cfg.ignore_dialogs)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — сбой опроса не валит воркер
            logger.warning("bitrix: poll failed: %s: %s", type(exc).__name__, exc)
        await asyncio.sleep(cfg.interval)
