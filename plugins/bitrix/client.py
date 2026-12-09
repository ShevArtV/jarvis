"""Чтение Битрикс24 через установленный CLI ``jarvis-bitrix`` (subprocess).

CLI живёт в своём venv со своими зависимостями и конфигом порталов, поэтому его
не импортируем, а вызываем. Только методы чтения: ``im.recent.get``,
``im.notify.get``, ``im.dialog.messages.get``, ``profile`` — ни отправки, ни
отметок о прочтении."""

from __future__ import annotations

import json
import subprocess
from typing import Any

CALL_TIMEOUT_SECONDS = 60
NOTIFY_LIMIT = 50
MESSAGES_LIMIT = 50
MESSAGES_MAX_PAGES = 10


class BitrixError(RuntimeError):
    pass


class BitrixCli:
    def __init__(self, cli: str, account: str | None = None) -> None:
        self.cli = cli
        self.account = account
        self._self_id: int | None = None

    def _run(self, *args: str) -> Any:
        cmd = [self.cli, "--json"]
        if self.account:
            cmd += ["--account", self.account]
        cmd += list(args)
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True,
                                  encoding="utf-8", timeout=CALL_TIMEOUT_SECONDS)
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise BitrixError(f"{args[:2]}: {type(exc).__name__}: {exc}") from exc
        if proc.returncode != 0:
            raise BitrixError(f"{args[:2]}: exit {proc.returncode}: "
                              f"{(proc.stderr or proc.stdout).strip()[-300:]}")
        try:
            return json.loads(proc.stdout)
        except json.JSONDecodeError as exc:
            raise BitrixError(f"{args[:2]}: invalid JSON") from exc

    def call(self, method: str, **params: Any) -> Any:
        return self._run("call", method, *(f"{k}={v}" for k, v in params.items()))

    def self_id(self) -> int:
        """ID пользователя вебхука — его сообщения и действия не новость."""
        if self._self_id is None:
            profile = self._run("profile")
            self._self_id = int(profile["ID"])
        return self._self_id

    def recent(self) -> list[dict]:
        res = self.call("im.recent.get", SKIP_OPENLINES="Y")
        items = res.get("items") if isinstance(res, dict) else res
        return [i for i in items or [] if isinstance(i, dict)]

    def notifications(self) -> tuple[list[dict], dict[str, dict]]:
        res = self.call("im.notify.get", LIMIT=NOTIFY_LIMIT)
        if not isinstance(res, dict):
            return [], {}
        return list(res.get("notifications") or []), _users(res)

    def messages_after(self, dialog_id: str, first_id: int) -> tuple[list[dict], dict[str, dict]]:
        """Сообщения диалога с id > first_id, от старых к новым (страницами)."""
        msgs: list[dict] = []
        users: dict[str, dict] = {}
        for _ in range(MESSAGES_MAX_PAGES):
            res = self.call("im.dialog.messages.get", DIALOG_ID=dialog_id,
                            FIRST_ID=first_id, LIMIT=MESSAGES_LIMIT)
            page = res.get("messages") or [] if isinstance(res, dict) else []
            if not page:
                break
            users.update(_users(res))
            page = sorted(page, key=lambda m: int(m.get("id") or 0))
            msgs += page
            first_id = int(page[-1].get("id") or 0)
            if len(page) < MESSAGES_LIMIT:
                break
        return msgs, users


def _users(res: dict) -> dict[str, dict]:
    return {str(u.get("id")): u for u in res.get("users") or [] if isinstance(u, dict)}
