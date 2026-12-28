# Ход прерывается по тишине, а не по общей длительности

## Why
Ход живёт не дольше `CLAUDE_TIMEOUT` (3600 с), даже если агент работает. 28.12.2026 так оборвался топик 109365: job 3489 начат в 12:31:40, процесс убит в 13:31:40, последний результат инструмента пришёл за 6 секунд до этого. При этом зависший агент держит топик целый час.

## What Changes
- **BREAKING**: ход прерывается после `JARVIS_TURN_SILENCE` (1200 с) без действий агента. `CLAUDE_TIMEOUT` больше не действует; если он задан, бот пишет об этом в лог при старте.
- Ожидание ответа на `ask_user` тишиной не считается.
- Ход дольше `JARVIS_TURN_LONG` (3600 с) продолжается, инициатору один раз уходит уведомление `turn_long`.
- Открытый вызов инструмента с известным сроком не считается зависанием до этого срока.
- Все ожидания хода идут через один модуль.
- `health_worker` больше не помечает `failed` job, который этот процесс бота ещё выполняет. Предупреждение на 15-й минуте (`JARVIS_HEARTBEAT_WARN`) остаётся.
- Ход, начатый живым процессом сам, при тишине убивает процесс. Сейчас ожидание бросается, а процесс остаётся занятым.
- Разовый opencode остаётся на общем пределе `OPENCODE_TIMEOUT`.

## Impact
- Затронутая спека: `turn-watch` (новая).
- Новое: `engines/turn_activity.py` (последнее действие и открытые вызовы), `engines/turn_wait.py` (ожидание), `bot/turn_watch.py` (`ask_user`, адресат и текст уведомления).
- Ожидания: `bot/jobs.py`, `bot/background_turns.py`, `bot/handlers/messages.py`, `engines/common.py`, `engines/persistent.py`.
- Признаки действия: `engines/persistent_claude.py`, `engines/persistent_codex.py`, `engines/acp_worker.py`, `engines/persistent_opencode.py`, `engines/claude_engine.py`, `engines/codex_engine.py`, `engines/cursor_engine.py`, `engines/kimi_engine.py`, `engines/kimi_events.py`.
- Прочее: `engines/claude_cli.py`, `bot/workers.py`, `bot/app.py`, `plugins/queuewarden/round.py` (комментарий), `README.md`, `.env.example`.
- Схема БД не меняется. Действует после перезапуска бота.
