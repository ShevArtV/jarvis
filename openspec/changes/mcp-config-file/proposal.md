# MCP-токены не попадают в командную строку

## Why
Bearer-токены topic-MCP лежали открытым текстом в аргументе `--mcp-config` процесса claude и в `-c`-флагах живого `codex app-server`. Командную строку видно в `ps` и `systemctl status`.

## What Changes
- claude получает конфиг временным файлом с правами 0600 вне репозитория; файл удаляется после завершения процесса.
- Живой codex app-server получает серверы по stdin, в `config` запросов `thread/start` и `thread/resume`.
- Разовый codex (`--profile` 0600), opencode (`OPENCODE_CONFIG`, 0600), cursor и kimi (ACP по stdin) токены в argv не передают — без изменений.

## Impact
- Затронутая спека: `topic-mcp` (новая).
- Код: `engines/mcp_config_file.py` (новый), `engines/claude_cli.py`, `engines/claude_engine.py`, `engines/persistent_claude.py`, `engines/codex_engine.py`, `engines/persistent_codex.py`, `engines/topic_mcp.py`.
