# Порог ротации и набор инструментов claude у отдельного топика

## Why
Первый запрос нового сеанса топика «Тимлид» — около 59 тыс. токенов при общем пороге ротации 120 тыс.: на работу остаётся половина окна. Часть старта — MCP-серверы, которые этому топику не нужны, но подключены аккаунту целиком.

## What Changes
- `JARVIS_CONTEXT_ROTATE_TOPICS` — свой порог ротации у перечисленных топиков; у остальных общий `JARVIS_CONTEXT_ROTATE_TOKENS`.
- `JARVIS_CLAUDE_SETTINGS_TOPICS` — файл настроек Claude Code, который передаётся перечисленным топикам через `--settings`.
- `manager_limits`, строка об отложенном сбросе и предупреждение о большом контексте учитывают порог топика.

## Impact
- Затронутая спека: `topic-overrides` (новая).
- Код: `engines/topic_overrides.py` (новый), `bot/settings.py`, `bot/session_lanes.py`, `bot/rotate_notice.py`, `bot/handlers/toggles.py`, `engines/claude_cli.py`, `engines/claude_engine.py`, `engines/persistent_claude.py`, `mcp_server/tools/limits.py`.
- Без новых переменных поведение прежнее. Файл настроек действует только на claude и с нового процесса сеанса.
