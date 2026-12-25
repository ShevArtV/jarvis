"""Какой топик вызвал инструмент: переменные, которыми бот пометил процесс CLI."""

from __future__ import annotations

import os
from collections.abc import Iterator
from pathlib import Path

from engines.process_control import TOPIC_CHAT_ENV, TOPIC_THREAD_ENV

_MAX_DEPTH = 12


def caller_topic(proc_root: Path = Path("/proc")) -> tuple[int, int] | None:
    """(chat_id, thread_id) вызывающего топика; None — определить нельзя.

    Не все CLI передают окружение MCP-серверу (codex отдаёт белый список),
    поэтому на Linux смотрим ещё и окружение процессов-предков."""
    found = _topic_from(os.environ)
    if found is not None:
        return found
    for pid in _ancestors(proc_root):
        found = _topic_from(_read_environ(proc_root, pid))
        if found is not None:
            return found
    return None


def _topic_from(env) -> tuple[int, int] | None:
    try:
        return int(env[TOPIC_CHAT_ENV]), int(env[TOPIC_THREAD_ENV])
    except (KeyError, ValueError):
        return None


def _ancestors(proc_root: Path) -> Iterator[int]:
    pid = os.getppid()
    for _ in range(_MAX_DEPTH):
        if pid <= 1:
            return
        yield pid
        try:
            # Имя процесса в скобках может содержать пробелы и скобки.
            stat = (proc_root / str(pid) / "stat").read_text(errors="replace")
            pid = int(stat.rpartition(")")[2].split()[1])
        except (OSError, ValueError, IndexError):
            return


def _read_environ(proc_root: Path, pid: int) -> dict[str, str]:
    """Только две наши переменные: остальное окружение предка не трогаем."""
    try:
        raw = (proc_root / str(pid) / "environ").read_bytes()
    except OSError:  # чужой процесс или закрытый доступ
        return {}
    env: dict[str, str] = {}
    for item in raw.split(b"\0"):
        name, _, value = item.partition(b"=")
        if name.decode("ascii", "replace") in (TOPIC_CHAT_ENV, TOPIC_THREAD_ENV):
            env[name.decode("ascii")] = value.decode("ascii", "replace")
    return env
