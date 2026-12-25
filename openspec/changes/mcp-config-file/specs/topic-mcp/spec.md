## ADDED Requirements

### Requirement: Operator requirements — tokens out of argv
The system SHALL выполнять требование Тимлида (25.12.2026), дословно по смыслу: передавать конфиг MCP файлом с правами 0600 вне репозитория и удалять его после завершения процесса; значения токенов нигде не выводить.

#### Scenario: Запуск claude
- **WHEN** топику положен MCP-сервер с токеном и запускается claude, разово или живым процессом
- **THEN** в argv только путь к файлу 0600 вне репозитория, токена в argv нет (`tests/test_mcp_config_file.py::test_persistent_keeps_file_until_exit`, `test_one_shot_removes_file_after_exit`, `test_only_owner_reads_file`, `test_file_is_outside_repository`)

### Requirement: Config file lifetime
Файл конфига claude SHALL существовать, пока жив процесс, и удаляться при любом его завершении и при ошибке запуска. Файлы, оставшиеся после падения бота, SHALL удаляться при следующем запуске claude; файлы другого живого бота SHALL NOT затрагиваться.

#### Scenario: Процесс завершился
- **WHEN** живой процесс или разовый вызов закончился
- **THEN** файла нет (`test_persistent_keeps_file_until_exit`, `test_one_shot_removes_file_after_exit`)

#### Scenario: Запуск не удался
- **WHEN** CLI не найден
- **THEN** файла нет (`test_one_shot_removes_file_when_cli_missing`, `test_persistent_removes_file_when_start_fails`)

#### Scenario: Бот упал
- **WHEN** во временном каталоге лежат файлы умершего бота и файлы другого живого
- **THEN** следующий запуск удаляет только первые (`test_leftovers_of_dead_bot_are_swept`)

#### Scenario: Файл не записать
- **WHEN** запись конфига завершается ошибкой
- **THEN** ход идёт без этих серверов, причина в логе (`test_write_failure_starts_without_servers`)

### Requirement: Codex app-server credentials
Живому codex app-server the system SHALL передавать topic-MCP параметрами `thread/start` и `thread/resume` по stdin; токена SHALL NOT быть ни в argv, ни в окружении процесса.

#### Scenario: Новый и продолженный тред
- **WHEN** app-server открывает новый тред или продолжает прежний
- **THEN** серверы с заголовками приходят в `config` запроса, в argv и env токена нет (`test_persistent_codex_sends_servers_over_stdin`)
