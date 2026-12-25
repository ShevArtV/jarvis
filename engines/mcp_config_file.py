"""Временный файл ``--mcp-config`` для claude: токены не попадают в argv.

Командную строку процесса видно в ``ps`` и ``systemctl status``, файл с правами
0600 — только владельцу. Файл живёт столько же, сколько процесс CLI. Остатки
после падения бота убирает следующий запуск: имя несёт pid бота-создателя.
"""

from __future__ import annotations

import json
import logging
import os
import re
import tempfile
from pathlib import Path

from engines.process_control import pid_alive

logger = logging.getLogger(__name__)

PREFIX = "jarvis-mcp-"
_NAME = re.compile(re.escape(PREFIX) + r"(\d{1,9})-.*\.json")
# Файлы живых процессов этого бота: свой pid в имени ещё не значит, что файл
# наш — после перезапуска в контейнере pid тот же.
_live: set[str] = set()


def write_mcp_config(servers: dict[str, dict]) -> str | None:
    """Записать конфиг и вернуть путь; ``None`` — не вышло, ход идёт без серверов.

    Удаляет файл вызывающий — ``remove_mcp_config`` после конца процесса."""
    _sweep_leftovers()
    path = None
    try:
        # mkstemp сразу создаёт файл с правами 0600.
        fd, path = tempfile.mkstemp(prefix=f"{PREFIX}{os.getpid()}-", suffix=".json")
        _live.add(path)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump({"mcpServers": servers}, fh, ensure_ascii=False)
    except OSError:
        logger.exception("cannot write MCP config, starting without %s", ", ".join(servers))
        remove_mcp_config(path)
        return None
    return path


def remove_mcp_config(path: str | None) -> None:
    if path is None:
        return
    _live.discard(path)
    try:
        Path(path).unlink(missing_ok=True)
    except OSError:
        logger.warning("cannot remove MCP config %s", path, exc_info=True)


def _sweep_leftovers() -> None:
    for path in Path(tempfile.gettempdir()).glob(f"{PREFIX}*.json"):
        match = _NAME.fullmatch(path.name)
        if match is None or str(path) in _live:
            continue
        owner = int(match[1])
        if owner == os.getpid() or not pid_alive(owner):
            remove_mcp_config(str(path))
