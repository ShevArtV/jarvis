"""Настройки отдельных топиков из env: ``<chat_id>:<thread_id>=<значение>, …``.

Лежит в ``engines``, потому что нужен и боту, и движкам, и MCP-серверу.
"""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path

logger = logging.getLogger(__name__)

TopicKey = tuple[int, int]

ROTATE_TOPICS_ENV = "JARVIS_CONTEXT_ROTATE_TOPICS"
CLAUDE_SETTINGS_ENV = "JARVIS_CLAUDE_SETTINGS_TOPICS"


def parse_topic_values(raw: str | None, name: str) -> dict[TopicKey, str]:
    """Негодная запись пропускается с предупреждением: опечатка не роняет ход."""
    values: dict[TopicKey, str] = {}
    for item in (raw or "").split(","):
        if not item.strip():
            continue
        topic, sep, value = item.partition("=")
        chat, colon, thread = topic.partition(":")
        try:
            if not (sep and colon and value.strip()):
                raise ValueError(item)
            values[int(chat), int(thread)] = value.strip()
        except ValueError:
            logger.warning(
                "%s: ожидается <chat_id>:<thread_id>=<значение>, пропущено %r", name, item,
            )
    return values


def rotate_threshold(raw: str | None, key: TopicKey, default: int) -> int:
    """Порог ротации топика; 0 — ротация выключена, негодное число — ``default``."""
    value = parse_topic_values(raw, ROTATE_TOPICS_ENV).get(key)
    if value is None:
        return default
    try:
        return max(0, int(value))
    except ValueError:
        logger.warning("%s: не число для топика %s: %r", ROTATE_TOPICS_ENV, key, value)
        return default


def claude_settings_flags(key: TopicKey) -> list[str]:
    """``--settings <файл>`` топика. Негодный файл пропускаем: с ним CLI не
    стартует, а топик с лишними инструментами лучше молчащего."""
    value = parse_topic_values(os.environ.get(CLAUDE_SETTINGS_ENV), CLAUDE_SETTINGS_ENV).get(key)
    if value is None:
        return []
    path = Path(value).expanduser()
    try:
        valid = isinstance(json.loads(path.read_text(encoding="utf-8")), dict)
    except (OSError, ValueError):
        valid = False
    if not valid:
        logger.warning("%s: нет файла или не JSON-объект для топика %s: %s",
                       CLAUDE_SETTINGS_ENV, key, path)
        return []
    return ["--settings", str(path)]
