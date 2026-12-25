"""Вывод по лимиту: сколько работы можно брать. Чистая функция, без ввода-вывода.

Правила (требование оператора): до 60% пятичасового окна и при недельном
расходе в темпе — можно брать крупное; 60–85% — только заканчивать начатое;
выше 85% — только ответы оператору и срочное. Лимит неизвестен — действует
правило двух крупных дел."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

from engines.limits import FIVE_HOURS, SEVEN_DAYS, LimitWindow

BIG_OK = "big_ok"
FINISH_ONLY = "finish_only"
URGENT_ONLY = "urgent_only"
UNKNOWN = "unknown"

TEXTS = {
    BIG_OK: "можно брать крупное",
    FINISH_ONLY: "только заканчивать начатое",
    URGENT_ONLY: "только ответы оператору и срочное",
    UNKNOWN: "неизвестно, действует правило двух крупных дел",
}


@dataclass(frozen=True)
class Thresholds:
    big_max: float = 60.0  # с этого процента пятичасового окна крупное не брать
    urgent_from: float = 85.0  # выше — только срочное
    week_slack: float = 5.0  # на сколько п.п. неделя может обгонять темп

    @classmethod
    def load(cls, read: Callable[[str], str | None]) -> tuple[Thresholds, str | None]:
        """Пороги из настроек; ``read(имя)`` — способ их прочитать. Негодные
        значения не применяются: вторым возвращается, что исправить."""
        names = {
            "big_max": "JARVIS_LIMIT_BIG_MAX",
            "urgent_from": "JARVIS_LIMIT_URGENT_FROM",
            "week_slack": "JARVIS_LIMIT_WEEK_SLACK",
        }
        values: dict[str, float] = {}
        for field_name, env_name in names.items():
            raw = (read(env_name) or "").split("#")[0].strip()
            if not raw:
                continue
            try:
                values[field_name] = float(raw)
            except ValueError:
                return cls(), f"{env_name} — не число; действуют пороги по умолчанию"
        loaded = cls(**values)
        if not (0 <= loaded.big_max <= loaded.urgent_from <= 100 and 0 <= loaded.week_slack <= 100):
            return cls(), (
                "нужно 0 ≤ JARVIS_LIMIT_BIG_MAX ≤ JARVIS_LIMIT_URGENT_FROM ≤ 100 и "
                "JARVIS_LIMIT_WEEK_SLACK от 0 до 100; действуют пороги по умолчанию"
            )
        return loaded, None


@dataclass(frozen=True)
class Verdict:
    code: str
    why: str

    @property
    def text(self) -> str:
        return TEXTS[self.code]


def is_expired(window: LimitWindow, now: datetime) -> bool:
    """Окно уже сбросилось — процент относится к прошлому."""
    return window.resets_at is not None and window.resets_at <= now


def decide(
    windows: list[LimitWindow], *, now: datetime, model: str | None = None,
    stale: bool = False, thresholds: Thresholds | None = None,
) -> Verdict:
    """``stale`` — данные старые. Расход внутри окна только растёт, поэтому
    старый процент — нижняя граница: запрещать по нему можно, разрешать нет."""
    limits = thresholds or Thresholds()
    usable = [w for w in windows if w.used_percent is not None and _applies(w, model)]
    five = _worst(usable, FIVE_HOURS, now)
    weeks = [w for w in usable if w.seconds == SEVEN_DAYS and not is_expired(w, now)]

    spent = next((w for w in weeks if w.used_percent >= 100), None)
    if spent is not None:
        return Verdict(URGENT_ONLY, f"окно «{spent.name}» израсходовано полностью")
    if five is not None and five.used_percent > limits.urgent_from:
        return Verdict(
            URGENT_ONLY, f"5 часов: {five.used_percent:.0f}% — выше {limits.urgent_from:g}%",
        )
    if five is not None and five.used_percent >= limits.big_max:
        return Verdict(
            FINISH_ONLY,
            f"5 часов: {five.used_percent:.0f}% — от {limits.big_max:g}% "
            f"до {limits.urgent_from:g}%",
        )

    # Темп недели запрещает и без пятичасового окна: у Codex его может не быть.
    paces = [(w, _elapsed_percent(w, now)) for w in weeks]
    for week, elapsed in paces:
        if elapsed is not None and week.used_percent > elapsed + limits.week_slack:
            return Verdict(
                FINISH_ONLY,
                f"окно «{week.name}» впереди темпа: израсходовано "
                f"{week.used_percent:.0f}%, прошло {elapsed:.0f}% недели",
            )
    if five is None:
        return Verdict(UNKNOWN, _no_five_hours(usable))
    used = five.used_percent
    if not paces or any(elapsed is None for _, elapsed in paces):
        return Verdict(UNKNOWN, f"5 часов: {used:.0f}%, но недельный темп неизвестен")
    if stale:
        return Verdict(UNKNOWN, f"5 часов: {used:.0f}%, но данные старые — расход мог вырасти")
    return Verdict(
        BIG_OK,
        f"5 часов: {used:.0f}% — меньше {limits.big_max:g}%, недельный расход в темпе",
    )


def _applies(window: LimitWindow, model: str | None) -> bool:
    """Отдельное окно модели касается топика, только если он на этой модели."""
    return window.scope is None or window.scope.lower() in (model or "").lower()


def _worst(windows: list[LimitWindow], seconds: int, now: datetime) -> LimitWindow | None:
    fitting = [w for w in windows if w.seconds == seconds and not is_expired(w, now)]
    return max(fitting, key=lambda w: w.used_percent, default=None)


def _elapsed_percent(week: LimitWindow, now: datetime) -> float | None:
    """Прошедшая доля недели. Время сброса неизвестно: при нулевом расходе
    окно ещё не начато — это темп, иначе темп не посчитать."""
    if week.resets_at is None:
        return 0.0 if week.used_percent == 0 else None
    left = (week.resets_at - now).total_seconds()
    return min(100.0, max(0.0, 100 * (1 - left / SEVEN_DAYS)))


def _no_five_hours(usable: list[LimitWindow]) -> str:
    if not usable:
        return "данных о лимите нет"
    if any(w.seconds == FIVE_HOURS for w in usable):
        return "пятичасовое окно в сохранённых данных уже сбросилось"
    return "у движка нет пятичасового окна"
