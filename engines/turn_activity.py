"""Учёт действий агента в ходе: когда было последнее и какие вызовы ещё открыты.

Действие — текст или рассуждение модели, начало вызова инструмента, его
результат, вывод команды. Служебные события движка сюда не попадают: зависший
агент может слать их бесконечно."""

from __future__ import annotations

import time
from typing import Any

# Потолок объявленного срока — столько же ждут ask_user и manager_wait_reply —
# и запас на доставку результата после него.
CALL_LIMIT_CAP = 3600
CALL_LIMIT_MARGIN = 60
ASK_USER_DEFAULT = 1800  # срок ask_user, если агент его не указал

THINKING = "💭 рассуждает"
WRITING = "✍️ пишет ответ"
_STEP_CHARS = 200


def now() -> float:
    return time.monotonic()


class TurnActivity:
    """Действия одного хода. Живой процесс сбрасывает учёт в начале каждого."""

    def __init__(self) -> None:
        self.reset()

    def reset(self) -> None:
        self.last_at = now()
        self.last_step = ""
        self._open: dict[str, tuple[str, float]] = {}  # id → (шаг, срок; 0 — без срока)

    def act(self, step: str = "") -> None:
        """Действие; пустой ``step`` оставляет прежнее описание."""
        self.last_at = now()
        if step:
            self.last_step = " ".join(step.split())[:_STEP_CHARS]

    def call_started(self, call_id: Any, step: str, limit: float | None = None) -> None:
        """Открыт вызов. ``limit`` — сколько секунд он вправе молчать."""
        self.act(step)
        if call_id:
            self._open[str(call_id)] = (self.last_step, self.last_at + limit if limit else 0.0)

    def call_finished(self, call_id: Any, step: str = "") -> None:
        step = self._open.pop(str(call_id), (step, 0.0))[0] or step
        self.act(f"результат: {step}" if step else "результат инструмента")

    def deadline(self) -> float:
        """До какого момента молчание объяснено открытым вызовом; 0 — ни до какого."""
        return max((until for _step, until in self._open.values()), default=0.0)


def call_limit(name: str, args: Any) -> float | None:
    """Срок, который вызов объявил сам: сколько секунд он вправе молчать."""
    args = args if isinstance(args, dict) else {}
    seconds = _number(args.get("timeout_seconds"))
    if seconds is None and name.lower() in ("bash", "shell"):
        millis = _number(args.get("timeout"))
        seconds = millis / 1000 if millis else None
    if seconds is None and name.endswith("ask_user"):
        seconds = ASK_USER_DEFAULT
    return min(seconds, CALL_LIMIT_CAP) + CALL_LIMIT_MARGIN if seconds else None


def _number(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or value <= 0:
        return None
    return float(value)
