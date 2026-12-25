"""Вывод по порогам лимита: границы, недельный темп, «неизвестно»."""

from __future__ import annotations

import unittest
from datetime import UTC, datetime, timedelta

from engines.limits import FIVE_HOURS, SEVEN_DAYS, LimitWindow
from engines.limits_verdict import (
    BIG_OK,
    FINISH_ONLY,
    UNKNOWN,
    URGENT_ONLY,
    Thresholds,
    decide,
)

NOW = datetime(2026, 12, 25, 12, 0, tzinfo=UTC)


def five(percent, left=timedelta(hours=2), **kw):
    return LimitWindow("5 часов", percent, NOW + left, seconds=FIVE_HOURS, **kw)


def week(percent, elapsed=50, **kw):
    left = timedelta(seconds=SEVEN_DAYS * (100 - elapsed) / 100)
    return LimitWindow("7 дней", percent, NOW + left, seconds=SEVEN_DAYS, **kw)


def code(*windows, **kw):
    return decide(list(windows), now=NOW, **kw).code


class VerdictTest(unittest.TestCase):
    def test_five_hour_thresholds(self) -> None:
        for percent, expected in (
            (0, BIG_OK), (59.9, BIG_OK), (60, FINISH_ONLY), (85, FINISH_ONLY),
            (85.1, URGENT_ONLY), (100, URGENT_ONLY),
        ):
            with self.subTest(percent=percent):
                self.assertEqual(code(five(percent), week(10)), expected)

    def test_week_pace_with_slack(self) -> None:
        self.assertEqual(code(five(10), week(55, elapsed=50)), BIG_OK)
        self.assertEqual(code(five(10), week(56, elapsed=50)), FINISH_ONLY)
        self.assertEqual(code(five(90), week(56, elapsed=50)), URGENT_ONLY)
        self.assertEqual(code(five(10), week(100, elapsed=99)), URGENT_ONLY)

    def test_unknown_is_never_permission(self) -> None:
        self.assertEqual(code(), UNKNOWN)
        self.assertEqual(code(week(10)), UNKNOWN)
        self.assertEqual(code(five(None), week(10)), UNKNOWN)
        self.assertEqual(code(five(10, left=timedelta(minutes=-1)), week(10)), UNKNOWN)
        self.assertEqual(code(five(10)), UNKNOWN)
        self.assertEqual(
            decide([], now=NOW).text, "неизвестно, действует правило двух крупных дел",
        )

    def test_week_ahead_of_pace_forbids_without_five_hours(self) -> None:
        """Codex с одним недельным окном."""
        self.assertEqual(code(week(99, elapsed=50)), FINISH_ONLY)
        self.assertEqual(code(week(99, elapsed=50), stale=True), FINISH_ONLY)
        self.assertEqual(code(week(100, elapsed=50)), URGENT_ONLY)
        self.assertEqual(code(week(55, elapsed=50)), UNKNOWN)
        expired = five(10, left=timedelta(minutes=-1))
        self.assertEqual(code(expired, week(99, elapsed=50)), FINISH_ONLY)
        self.assertNotIn("5 часов", decide([week(99)], now=NOW).why)

    def test_stale_data_can_forbid_but_not_permit(self) -> None:
        self.assertEqual(code(five(10), week(10), stale=True), UNKNOWN)
        self.assertEqual(code(five(70), week(10), stale=True), FINISH_ONLY)
        self.assertEqual(code(five(90), week(10), stale=True), URGENT_ONLY)

    def test_untouched_week_without_reset_time_is_in_pace(self) -> None:
        idle = LimitWindow("7 дней", 0.0, None, seconds=SEVEN_DAYS)
        used = LimitWindow("7 дней", 5.0, None, seconds=SEVEN_DAYS)
        self.assertEqual(code(five(0), idle), BIG_OK)
        self.assertEqual(code(five(0), used), UNKNOWN)

    def test_model_window_applies_only_to_its_model(self) -> None:
        opus = week(90, scope="opus")
        self.assertEqual(code(five(10), week(10), opus, model="claude-opus-5-6"), FINISH_ONLY)
        self.assertEqual(code(five(10), week(10), opus, model="claude-sonnet-5-6"), BIG_OK)


class ThresholdsTest(unittest.TestCase):
    def test_from_settings(self) -> None:
        env = {"JARVIS_LIMIT_BIG_MAX": "40", "JARVIS_LIMIT_URGENT_FROM": "70 # строже"}
        loaded, error = Thresholds.load(env.get)
        self.assertEqual((loaded, error), (Thresholds(40, 70, 5), None))
        self.assertEqual(code(five(50), week(10), thresholds=loaded), FINISH_ONLY)

    def test_bad_settings_fall_back_with_message(self) -> None:
        for env in (
            {"JARVIS_LIMIT_BIG_MAX": "много"}, {"JARVIS_LIMIT_BIG_MAX": "90"},
            {"JARVIS_LIMIT_WEEK_SLACK": "-1"}, {"JARVIS_LIMIT_WEEK_SLACK": "nan"},
        ):
            with self.subTest(env=env):
                loaded, error = Thresholds.load(env.get)
                self.assertEqual(loaded, Thresholds())
                self.assertIn("JARVIS_LIMIT_", error)


if __name__ == "__main__":
    unittest.main()
