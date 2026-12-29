# Tasks

- [x] 1. Разбор настройки: пусто, пробелы, пустые элементы (`tests/test_bitrix_plugin.py::WindowTest::test_ignore_dialogs_parsing`)
- [x] 2. Нет триггера и запроса сообщений (`PollTest::test_ignored_dialogs_no_triggers_no_requests`)
- [x] 3. Курсор идёт, старое не прилетает (`PollTest::test_ignored_cursor_moves_no_replay_after_unset`)
- [x] 4. Остальные диалоги и уведомления (`PollTest::test_ignore_keeps_other_dialogs_and_notifications`)
- [x] 5. Пустая настройка (`PollTest::test_empty_ignore_changes_nothing`)
- [x] 6. Воркер передаёт настройку в опрос (`PollTest::test_worker_passes_ignore_from_env`)
- [x] 7. `README.md`, `.env.example`
- [ ] 8. Мерж, строка в `.env` и перезапуск бота — момент назначает Тимлид
- [x] 9. `openspec archive bitrix-ignore-dialogs` перед мержем
