# Tasks

- [ ] 1. Учёт действий и открытых вызовов, `engines/turn_activity.py` (`tests/test_turn_wait.py`)
- [ ] 2. Общее ожидание `engines/turn_wait.py`: сброс, тишина, пауза, срок вызова, одно уведомление (`tests/test_turn_wait.py`)
- [ ] 3. Признаки действия в живых процессах и разовых запусках (`tests/test_turn_activity_engines.py`)
- [ ] 4. `bot/turn_watch.py`: пауза по `ask_requests`, адресат и текст уведомления (`tests/test_turn_watch.py`)
- [ ] 5. Перевод `bot/jobs.py`, `bot/background_turns.py`, `bot/handlers/messages.py`, `wait_stream` (`tests/test_background_turns.py`, `tests/test_engine_call_stream.py`)
- [ ] 6. `health_worker` не трогает выполняемые job'ы (`tests/test_turn_watch.py`)
- [ ] 7. `plugins/queuewarden/round.py`, `README.md`, `.env.example`
- [ ] 8. Проверка на настоящих CLI с коротким порогом: события субагента claude, долгая команда codex, субагенты cursor и kimi
- [ ] 9. Полный прогон тестов и линтера, PR
- [ ] 10. Мерж и перезапуск бота — момент назначает Тимлид
- [ ] 11. `openspec archive turn-silence` перед мержем
