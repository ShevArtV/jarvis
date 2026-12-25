"""Токены topic-MCP не попадают в argv, временный файл живёт не дольше процесса."""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from engines import claude_engine, mcp_config_file, persistent_claude, persistent_codex, topic_mcp
from engines.claude_engine import ClaudeEngine
from engines.process_control import IS_WINDOWS, detached_kwargs

REPO = Path(__file__).resolve().parent.parent
TOKEN = "dummy-secret"
SPECS = [{"name": "tracker", "role": "agent", "url": "https://example.test/mcp",
          "headers": {"Authorization": f"Bearer {TOKEN}"}}]


class McpConfigTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)
        for patcher in (
            patch.object(tempfile, "tempdir", tmp.name),
            patch.object(topic_mcp, "servers_for_role", return_value=SPECS),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)
        mcp_config_file._live.clear()
        self.addCleanup(mcp_config_file._live.clear)
        self.cmd: list[str] = []

    def files(self) -> list[Path]:
        return sorted(self.tmp.glob("jarvis-mcp-*"))

    def check_command(self, cmd) -> None:
        """В момент запуска: файл на месте, токена в argv нет."""
        self.cmd = list(cmd)
        self.assertNotIn(TOKEN, " ".join(cmd))
        path = Path(cmd[cmd.index("--mcp-config") + 1])
        self.assertEqual(self.files(), [path])
        self.assertIn(TOKEN, path.read_text(encoding="utf-8"))

    async def one_shot(self, spawn):
        with patch.object(claude_engine, "spawn", spawn), \
             patch.object(claude_engine, "feed_stdin", AsyncMock()):
            return await ClaudeEngine().call_stream(
                session_id="11111111-1111-1111-1111-111111111111", prompt="привет",
                key=(1, 2), cwd=str(self.tmp), on_intermediate=AsyncMock(),
                active_procs={}, spawn_procs={}, mcp_topic_role="agent",
            )

    async def python(self, code: str):
        return await asyncio.create_subprocess_exec(
            sys.executable, "-c", code, stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            **detached_kwargs(),
        )

    @unittest.skipIf(IS_WINDOWS, "права POSIX")
    def test_only_owner_reads_file(self) -> None:
        path = Path(mcp_config_file.write_mcp_config({"a": {}}))
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)

    def test_file_is_outside_repository(self) -> None:
        path = Path(mcp_config_file.write_mcp_config({"a": {}}))
        self.assertFalse(path.resolve().is_relative_to(REPO))

    def test_write_failure_starts_without_servers(self) -> None:
        with patch.object(mcp_config_file.json, "dump", side_effect=OSError), \
             self.assertLogs(mcp_config_file.logger, "ERROR"):
            self.assertIsNone(mcp_config_file.write_mcp_config({"a": {}}))
        self.assertEqual(self.files(), [])

    async def test_one_shot_removes_file_after_exit(self) -> None:
        async def spawn(cmd, **_kwargs):
            self.check_command(cmd)
            return await self.python(
                'print("""{"type":"result","result":"ok"}""")')

        await self.one_shot(spawn)
        self.assertTrue(self.cmd)
        self.assertEqual(self.files(), [])

    async def test_one_shot_removes_file_when_cli_missing(self) -> None:
        async def spawn(cmd, **_kwargs):
            self.check_command(cmd)
            raise FileNotFoundError

        self.assertFalse((await self.one_shot(spawn))[0])
        self.assertTrue(self.cmd)
        self.assertEqual(self.files(), [])

    async def start_persistent(self, spawn):
        with patch.object(persistent_claude, "spawn", spawn):
            return await persistent_claude.start_persistent(
                (1, 2), "11111111-1111-1111-1111-111111111111", str(self.tmp),
                None, None, False, "agent",
            )

    async def test_persistent_keeps_file_until_exit(self) -> None:
        async def spawn(cmd, **_kwargs):
            self.check_command(cmd)
            return await self.python("input()")

        worker = await self.start_persistent(spawn)
        await asyncio.sleep(0)
        self.assertEqual(len(self.files()), 1)
        worker.proc.stdin.write(b"\n")
        await asyncio.wait_for(worker.reader_task, 20)
        await worker.proc.wait()
        self.assertEqual(self.files(), [])

    async def test_persistent_removes_file_when_start_fails(self) -> None:
        async def spawn(cmd, **_kwargs):
            self.check_command(cmd)
            raise FileNotFoundError

        with self.assertRaises(FileNotFoundError):
            await self.start_persistent(spawn)
        self.assertEqual(self.files(), [])

    def test_leftovers_of_dead_bot_are_swept(self) -> None:
        gone = subprocess.Popen([sys.executable, "-c", ""])
        gone.wait()
        other = subprocess.Popen([sys.executable, "-c", "input()"], stdin=subprocess.PIPE)
        self.addCleanup(other.communicate, b"\n")
        live = Path(mcp_config_file.write_mcp_config({"a": {}}))
        names = {
            "dead": f"jarvis-mcp-{gone.pid}-x.json",
            "same_pid": f"jarvis-mcp-{os.getpid()}-x.json",
            "other_bot": f"jarvis-mcp-{other.pid}-x.json",
            "foreign": "jarvis-mcp-99999999999999-x.json",
        }
        for name in names.values():
            (self.tmp / name).write_text("{}")
        new = Path(mcp_config_file.write_mcp_config({"a": {}}))
        self.assertEqual(
            {p.name for p in self.files()},
            {live.name, new.name, names["other_bot"], names["foreign"]},
        )

    async def test_persistent_codex_sends_servers_over_stdin(self) -> None:
        for exists, method in ((False, "thread/start"), (True, "thread/resume")):
            with self.subTest(method=method):
                requests: dict[str, dict] = {}

                async def request(_worker, name, params, requests=requests):
                    requests[name] = params
                    return {"threadId": "th"}

                async def spawn(cmd, **kwargs):
                    self.cmd = list(cmd)
                    self.assertNotIn(TOKEN, json.dumps([self.cmd, kwargs.get("env")]))
                    return await self.python("input()")

                with patch.object(persistent_codex, "spawn", spawn), \
                     patch.object(persistent_codex.PersistentCodexWorker, "_request", request), \
                     patch.object(persistent_codex.CodexEngine, "session_exists",
                                  return_value=exists):
                    worker = await persistent_codex.start_persistent(
                        (1, 2), "11111111-1111-1111-1111-111111111111", str(self.tmp),
                        None, None, False, "agent",
                    )
                worker.proc.stdin.write(b"\n")
                await asyncio.wait_for(worker.reader_task, 20)
                await worker.proc.wait()
                self.assertEqual(
                    requests[method]["config"]["mcp_servers.tracker.http_headers"],
                    {"Authorization": f"Bearer {TOKEN}"},
                )


if __name__ == "__main__":
    unittest.main()
