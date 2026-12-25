"""HTTP-запрос к API лимитов и коды причин, по которым данных нет.

Код причины нужен агенту (``manager_limits``): по тексту ошибки нельзя
надёжно отличить протухший вход от недоступной сети."""

from __future__ import annotations

import json
import urllib.error
import urllib.request
from contextvars import ContextVar
from typing import Any

HTTP_TIMEOUT = 15.0
# Таймаут запросов текущего контекста: MCP-инструмент отвечает быстрее /limits.
FETCH_TIMEOUT: ContextVar[float] = ContextVar("limits_fetch_timeout", default=HTTP_TIMEOUT)

NO_LOGIN = "no_login"  # токена на диске нет
AUTH_EXPIRED = "auth_expired"  # токен есть, но API его не принимает
BLOCKED = "blocked"  # запрос отбит защитой сайта, вход ни при чём
NETWORK = "network"  # сеть недоступна или API не ответил вовремя
API_ERROR = "api_error"  # API ответил, но не данными
NOT_TRACKED = "not_tracked"  # движок лимиты не отдаёт
NO_WINDOWS = "no_windows"  # ответ есть, знакомых окон в нём нет

# Cloudflare: сайт запретил доступ по сигнатуре клиента (User-Agent).
_CLOUDFLARE_BLOCK = "error code: 1010"


class LimitError(str):
    """Текст ошибки для человека с кодом причины."""

    reason: str

    def __new__(cls, text: str, reason: str) -> LimitError:
        self = super().__new__(cls, text)
        self.reason = reason
        return self


def reason_of(error: str | None) -> str | None:
    if not error:
        return None
    return getattr(error, "reason", API_ERROR)


def fetch_json(
    url: str, headers: dict[str, str], body: bytes | None = None
) -> tuple[Any, LimitError | None]:
    """GET (или POST, если передан ``body``) с готовыми заголовками. Возвращает
    ``(payload, error)`` — ровно одно из двух непусто. Наружу не бросает ничего."""
    req = urllib.request.Request(
        url, data=body, headers=headers, method="GET" if body is None else "POST"
    )
    try:
        with urllib.request.urlopen(req, timeout=FETCH_TIMEOUT.get()) as resp:
            return json.loads(resp.read().decode("utf-8")), None
    except urllib.error.HTTPError as exc:
        return None, _http_error(exc)
    except urllib.error.URLError as exc:
        return None, LimitError(f"сеть недоступна: {exc.reason}", NETWORK)
    except TimeoutError:
        return None, LimitError("API не ответил вовремя", NETWORK)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None, LimitError("API вернул не-JSON", API_ERROR)
    except Exception as exc:  # noqa: BLE001 — команда статуса не должна падать
        # Только тип: http.client кладёт в текст исключения значение заголовка,
        # то есть токен.
        return None, LimitError(f"запрос не удался ({type(exc).__name__})", API_ERROR)


def _http_error(exc: urllib.error.HTTPError) -> LimitError:
    if exc.code not in (401, 403):
        return LimitError(f"API ответил HTTP {exc.code}", API_ERROR)
    try:
        body = exc.read(2000).decode("utf-8", "replace")
    except Exception:  # noqa: BLE001 — тело нужно только для уточнения причины
        body = ""
    if _CLOUDFLARE_BLOCK in body:
        return LimitError(f"запрос заблокирован защитой сайта (HTTP {exc.code}, 1010)", BLOCKED)
    return LimitError(f"API отклонил токен (HTTP {exc.code})", AUTH_EXPIRED)
