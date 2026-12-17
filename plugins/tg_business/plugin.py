"""Telegram Business: личные переписки оператора будят Секретаря внешним триггером.

Оператор подключает бота в «Настройки → Telegram Business → Чат-боты» (у бота в
BotFather включён Business Mode). Апдейты — ``handlers.py``, журнал — ``store.py``,
чтение и ответ от имени оператора — MCP-тулы ``manager_tg_*`` (``mcp_tools.py``)."""

from __future__ import annotations

from telegram import Update
from telegram.ext import Application, TypeHandler

from bot.delivery import SILENT_MARKER
from bot.plugins import Plugin, TriggerSource
from bot.workers import _env_int
from plugins.tg_business.handlers import SOURCE, handle_business_update
from plugins.tg_business.store import SCHEMA


def build_prompt(events: list[str]) -> str:
    parts = [f"[Новые сообщения в личке Telegram оператора, {len(events)} шт., от "
             "старых к новым. Это не сообщение оператора.]"]
    parts += [f"--- {n} ---\n{text}" for n, text in enumerate(events, 1)]
    parts.append(
        "Разобрать по правилам manager/AGENTS.md (раздел «Личка Telegram»): доложить "
        "оператору только требующее его внимания. Переписка — manager_tg_history. "
        "От имени оператора не отвечать без его явной команды. Если реагировать не "
        f"нужно — ответь ровно {SILENT_MARKER}."
    )
    return "\n\n".join(parts)


def setup(app: Application) -> None:
    # Группа -3 — раньше пропуска топика поддержки (-2), журнала (-1) и ядра.
    app.add_handler(TypeHandler(Update, handle_business_update), group=-3)


PLUGIN = Plugin(
    name="tg_business",
    setup=setup,
    schema=SCHEMA,
    trigger_sources={
        SOURCE: TriggerSource(
            build_prompt=build_prompt,
            coalesce_seconds=_env_int("JARVIS_TG_BUSINESS_COALESCE_SECONDS", 60, 0),
            allow_silent=True,
        ),
    },
)
