"""Кэш лимитов: срок жизни, фолбэк при ошибке, изоляция аккаунтов, секреты."""

from __future__ import annotations

import io
import sqlite3
import time
import unittest
import urllib.error
from datetime import UTC, datetime, timedelta
from unittest.mock import patch

from engines import limits_cache
from engines.accounts import CURRENT_ACCOUNT
from engines.limits import EngineLimits, LimitWindow, cursor_limits
from engines.limits_cache import get_limits
from engines.limits_http import (
    API_ERROR,
    AUTH_EXPIRED,
    BLOCKED,
    NETWORK,
    NOT_TRACKED,
    fetch_json,
)

NOW = datetime(2026, 12, 25, 12, 0, tzinfo=UTC)


def live(percent=10.0, at=NOW, resets=NOW + timedelta(hours=2)):
    return EngineLimits(
        "claude", [LimitWindow("5 часов", percent, resets, seconds=18000)],
        fetched_at=at, live=True,
    )


def failed(windows=(), at=None):
    return EngineLimits(
        "claude", list(windows), fetched_at=at, reason=AUTH_EXPIRED,
        note="API отклонил токен (HTTP 401)",
    )


class LimitsCacheTest(unittest.TestCase):
    def setUp(self) -> None:
        self.conn = sqlite3.connect(":memory:")
        self.addCleanup(self.conn.close)

    def get(self, fetched, minutes=0.0, account="work"):
        """(снимок, был ли запрос)."""
        with patch.object(limits_cache.engine_limits, "claude_limits", return_value=fetched) as fetch:
            snapshot = get_limits(self.conn, "claude", account, NOW + timedelta(minutes=minutes))
        return snapshot, fetch.called

    def test_success_is_cached_for_five_minutes(self) -> None:
        first, _ = self.get(live())
        self.assertEqual(first.source, "api")
        second, called = self.get(live(99), 4.9)
        self.assertFalse(called)
        self.assertEqual((second.source, second.windows[0].used_percent), ("cache", 10))
        self.assertEqual(second.fetched_at, NOW)
        third, called = self.get(live(99), 5.1)
        self.assertTrue(called)
        self.assertEqual(third.windows[0].used_percent, 99)

    def test_reset_window_invalidates_cache(self) -> None:
        self.get(live(resets=NOW + timedelta(minutes=1)))
        _, called = self.get(live(), 2)
        self.assertTrue(called)

    def test_error_returns_last_data_with_reason_and_short_ttl(self) -> None:
        self.get(live())
        item, _ = self.get(failed(), 10)
        self.assertEqual((item.reason, item.source), (AUTH_EXPIRED, "cache"))
        self.assertEqual((item.fetched_at, item.windows[0].used_percent), (NOW, 10))
        _, called = self.get(live(), 10.9)
        self.assertFalse(called)
        item, called = self.get(live(50, NOW + timedelta(minutes=12)), 12)
        self.assertTrue(called)
        self.assertEqual((item.reason, item.windows[0].used_percent), (None, 50))

    def test_error_prefers_newer_cli_file(self) -> None:
        self.get(live())
        window = LimitWindow("5 часов", 33.0, NOW + timedelta(hours=1), seconds=18000)
        item, _ = self.get(failed([window], NOW + timedelta(minutes=8)), 10)
        self.assertEqual((item.source, item.windows[0].used_percent), ("cli_cache", 33))
        item, _ = self.get(failed([window], NOW - timedelta(days=1)), 20)
        self.assertEqual(item.windows[0].used_percent, 33)
        self.assertEqual(item.fetched_at, NOW + timedelta(minutes=8))

    def test_error_without_any_data(self) -> None:
        item, _ = self.get(failed())
        self.assertEqual((item.windows, item.source, item.reason), ([], None, AUTH_EXPIRED))

    def test_accounts_do_not_share_cache(self) -> None:
        seen = []

        def fetch():
            seen.append(CURRENT_ACCOUNT.get())
            return live()

        with patch.object(limits_cache.engine_limits, "claude_limits", side_effect=fetch):
            get_limits(self.conn, "claude", "work", NOW)
            get_limits(self.conn, "claude", None, NOW)
        self.assertEqual(seen, [("claude", "work"), None])

    def test_untracked_engine_has_reason(self) -> None:
        for engine in ("opencode", "kimi", "новый"):
            item = get_limits(self.conn, engine, None, NOW)
            self.assertEqual((item.reason, item.windows), (NOT_TRACKED, []))

    def test_hung_api_does_not_hold_answer(self) -> None:
        self.get(live())
        with (
            patch.object(limits_cache, "TOTAL_TIMEOUT", 0.05),
            patch.object(
                limits_cache.engine_limits, "claude_limits", side_effect=lambda: time.sleep(0.5),
            ),
        ):
            started = time.monotonic()
            item = get_limits(self.conn, "claude", "work", NOW + timedelta(minutes=9))
        self.assertLess(time.monotonic() - started, 0.4)
        self.assertEqual((item.reason, item.windows[0].used_percent), (NETWORK, 10))

    def test_crash_does_not_leak_exception_text(self) -> None:
        with (
            patch.object(
                limits_cache.engine_limits, "claude_limits",
                side_effect=ValueError("Bearer sekret"),
            ),
            self.assertLogs(limits_cache.logger, "WARNING") as logs,
        ):
            item = get_limits(self.conn, "claude", None, NOW)
        self.assertNotIn("sekret", " ".join(logs.output) + str(item))


class FetchJsonTest(unittest.TestCase):
    def fetch_error(self, exc):
        with patch("engines.limits_http.urllib.request.urlopen", side_effect=exc):
            return fetch_json("https://example.invalid", {})[1]

    def test_reasons(self) -> None:
        def http(code, body=b""):
            return urllib.error.HTTPError("u", code, "m", {}, io.BytesIO(body))

        for exc, reason in (
            (http(401), AUTH_EXPIRED), (http(403), AUTH_EXPIRED),
            (http(403, b"error code: 1010"), BLOCKED), (http(500), API_ERROR),
            (urllib.error.URLError("нет сети"), NETWORK), (TimeoutError(), NETWORK),
        ):
            with self.subTest(exc=repr(exc)):
                self.assertEqual(self.fetch_error(exc).reason, reason)

    def test_header_value_never_gets_into_error(self) -> None:
        error = fetch_json("https://example.invalid", {"Authorization": "Bearer sekret\nx"})[1]
        self.assertNotIn("sekret", error)

    def test_cursor_request_names_its_client(self) -> None:
        with (
            patch("engines.limits._cursor_token", return_value=("t", None)),
            patch("engines.limits._fetch_json", return_value=({}, None)) as fetch,
        ):
            cursor_limits()
        self.assertIn("Jarvis", fetch.call_args.args[1]["User-Agent"])


if __name__ == "__main__":
    unittest.main()
