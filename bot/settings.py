"""Константы и env-настройки Jarvis.

Нижний слой пакета: не импортирует ничего из ``bot.*``, поэтому его можно
безопасно тянуть откуда угодно. Все остальные модули строятся над ним.
"""

from __future__ import annotations

import logging
import os
import re

from config import BASE_DIR
from engines import default_engine_name, get_engine_by_name
from engines.topic_overrides import ROTATE_TOPICS_ENV, rotate_threshold


def int_env(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, str(default)))
    except ValueError:
        return default


def bool_env(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() not in {"0", "false", "no", "off", ""}


# Движок per-topic: env JARVIS_ENGINE — дефолт для новых топиков; существующие
# топики хранят свой engine в БД и переключаются командой /engine.
DEFAULT_ENGINE_NAME = default_engine_name()
DEFAULT_ENGINE = get_engine_by_name(DEFAULT_ENGINE_NAME)

# Дефолтный cwd для топиков без явного /bind. Имя переменной историческое (CLAUDE_CWD),
# для обратной совместимости: задаёт дефолт для любого движка.
CLAUDE_CWD = os.environ.get("CLAUDE_CWD") or os.path.expanduser("~")

# Топик отдельного бота поддержки: сообщения в нём не запускают Jarvis.
SUPPORT_CHAT_ID = int_env("JARVIS_SUPPORT_CHAT_ID", 0)
SUPPORT_THREAD_ID = int_env("JARVIS_SUPPORT_THREAD_ID", 0)

MSG_LIMIT = 3500           # порог отправки ответа как документ
TG_HARD_LIMIT = 4096       # жёсткий лимит Telegram
TG_FILE_LIMIT_MB = 50      # Telegram Bot API лимит на sendDocument

# Сеанс = окно терминала. Открывается первым сообщением, закрывается командой
# /close или сам — после SESSION_IDLE_MINUTES без активности в топике. Топик
# (cwd, движок, модель) переживает закрытие, контекст сессии — нет.
SESSION_IDLE_MINUTES = int_env("JARVIS_SESSION_IDLE_MINUTES", 180)
CONTEXT_WARN_TOKENS = int_env("JARVIS_CONTEXT_WARN_TOKENS", 150_000)
# Ротация диалогового сеанса по размеру контекста. 0 — выкл. Дефолт 120k:
# у Тимлида первый ход уже ~40k (system+tools), 100k менял бы сеанс слишком часто.
CONTEXT_ROTATE_TOKENS = int_env("JARVIS_CONTEXT_ROTATE_TOKENS", 120_000)


def context_rotate_tokens(key: tuple[int, int]) -> int:
    """Порог ротации топика: свой из JARVIS_CONTEXT_ROTATE_TOPICS либо общий."""
    return rotate_threshold(os.environ.get(ROTATE_TOPICS_ENV), key, CONTEXT_ROTATE_TOKENS)


# Сколько последних диалоговых реплик подставить в первый prompt нового сеанса
# (без LLM-сводки). Уведомления QW в seed не входят.
SESSION_SEED_MESSAGES = int_env("JARVIS_SESSION_SEED_MESSAGES", 8)
# Простой отдельного сеанса уведомлений QueueWarden (разовый CLI-процесс).
NOTIFY_IDLE_MINUTES = int_env("JARVIS_NOTIFY_IDLE_MINUTES", 8)
DONE_CONFIRM_ON_DONE = bool_env(
    "JARVIS_DONE_CONFIRM_ON_DONE",
    bool_env("JARVIS_AUTOCLOSE_ON_DONE", True),
)

# Маркер для отправки файлов из LLM-сессии: [[FILE: /abs/path]] или [[FILE: /path | подпись]].
# Должен стоять на отдельной строке (но допускаются пробелы вокруг).
FILE_MARKER_RE = re.compile(
    r"^[ \t]*\[\[FILE:\s*(?P<path>[^|\]\n]+?)(?:\s*\|\s*(?P<caption>[^\]\n]+?))?\s*\]\][ \t]*$",
    re.MULTILINE,
)

DB_PATH = os.path.join(BASE_DIR, "bot_state.db")
MEDIA_DIR = os.path.join(BASE_DIR, "temp", "media")
os.makedirs(MEDIA_DIR, exist_ok=True)


def configure_logging() -> None:
    """Единый формат логов. Имя логгера в формат не входит, поэтому строки
    выглядят одинаково независимо от модуля, из которого пишут."""
    logging.basicConfig(
        format="[bot] %(asctime)s %(levelname)s %(message)s",
        level=logging.INFO,
    )
    # httpx пишет на INFO каждый запрос с полным URL, а в URL Bot API — токен.
    logging.getLogger("httpx").setLevel(logging.WARNING)


configure_logging()
