# turn-watch Specification

## Purpose
Ход агента прерывается по тишине, а не по общей длительности: работающий агент не обрывается на полпути, а зависший не держит топик.

## Requirements

### Requirement: Operator requirement 1 — interrupt by silence
The system SHALL выполнять требование оператора (28.12.2026): ход прерывается, если 20 минут подряд нет ни одного действия агента: ни текста, ни вызова инструмента, ни результата инструмента. Любое действие сбрасывает счётчик. Срок — настройкой env.

#### Scenario: Работа и тишина
- **WHEN** один агент действует чаще, чем раз в 20 минут, а другой молчит 20 минут
- **THEN** первый ход жив, второй прерван (`tests/test_turn_wait.py::test_action_resets_silence`, `test_silence_interrupts`)

### Requirement: Operator requirement 2 — ask_user is not silence
The system SHALL выполнять требование оператора (28.12.2026): ожидание ответа оператора на `ask_user` тишиной не считается.

#### Scenario: Оператор долго не отвечает
- **WHEN** агент ждёт ответа дольше 20 минут
- **THEN** ход не прерван (`tests/test_turn_watch.py::test_pending_ask_pauses_silence`)

### Requirement: Operator requirement 3 — long turn is reported, not killed
The system SHALL выполнять требование оператора (28.12.2026): ход дольше часа не убивается; в топик-инициатор (нет его — в топик Тимлида 16376) один раз уходит уведомление «топик X работает больше часа, последнее действие — …». Решает Тимлид. Порог — настройкой env.

#### Scenario: Агент работает дольше часа
- **WHEN** ход идёт больше часа и действия следуют чаще, чем раз в 20 минут
- **THEN** ход жив, уведомление ушло ровно одно (`tests/test_turn_wait.py::test_long_turn_notifies_once_and_lives`)

### Requirement: Silence limit
Ход SHALL прерываться с остановкой процесса, когда от последнего действия агента прошло `JARVIS_TURN_SILENCE` секунд (по умолчанию 1200) и нет открытого вызова с неистёкшим сроком. Служебные события движка SHALL NOT считаться действием. Ответ о прерывании SHALL называть длительность тишины, последнее действие и сообщать, что сеанс можно продолжить следующим сообщением.

#### Scenario: Действие сбрасывает счётчик
- **WHEN** действия приходят с паузами короче порога, а в сумме ход длиннее порога
- **THEN** ход не прерван (`tests/test_turn_wait.py::test_action_resets_silence`)

#### Scenario: Тишина
- **WHEN** за порог не пришло ни одного действия
- **THEN** процесс остановлен, в ответе есть последнее действие (`tests/test_turn_wait.py::test_silence_interrupts`)

#### Scenario: Только служебные события
- **WHEN** движок шлёт служебные события без текста, вызовов и результатов
- **THEN** ход прерван по тишине (`tests/test_turn_activity_engines.py::test_service_events_are_not_actions`)

#### Scenario: Ход, начатый самим процессом
- **WHEN** ход без реплики пользователя замолчал
- **THEN** процесс остановлен, следующее сообщение начинает новый ход (`tests/test_background_turns.py::test_silent_background_turn_kills_worker`)

### Requirement: Waiting for the operator
Пока у топика есть незакрытый вопрос `ask_user`, который агент ещё ждёт, время SHALL NOT идти в счёт тишины. После ответа отсчёт SHALL начинаться заново. Брошенный вопрос SHALL NOT останавливать отсчёт.

#### Scenario: Вопрос без ответа дольше порога
- **WHEN** вопрос открыт дольше порога тишины и агент его опрашивает
- **THEN** ход не прерван (`tests/test_turn_watch.py::test_pending_ask_pauses_silence`)

#### Scenario: Брошенный вопрос
- **WHEN** вопрос в `pending`, но агент перестал его опрашивать
- **THEN** ход прерывается по тишине (`tests/test_turn_watch.py::test_abandoned_ask_does_not_pause`)

### Requirement: Long tool call without events
Открытый вызов с известным сроком SHALL NOT считаться зависанием до истечения срока. Срок SHALL браться из `timeout_seconds` вызова или `timeout` у Bash (не больше 3600 с, запас 60 с). Для команд codex и субагентов codex, cursor и kimi он SHALL быть равен прежнему пределу движка. Порог тишины SHALL быть не меньше 660 с.

#### Scenario: Ожидание со сроком больше порога
- **WHEN** открыт `manager_wait_reply` с `timeout_seconds=1800`, а порог тишины 1200 с
- **THEN** на 1201-й секунде ход жив, после 1860-й прерван (`tests/test_turn_wait.py::test_declared_wait_extends_deadline`)

#### Scenario: Вызов без срока
- **WHEN** открыт вызов без известного срока и результата нет дольше порога
- **THEN** ход прерван (`tests/test_turn_wait.py::test_open_call_without_deadline_is_interrupted`)

#### Scenario: Слишком малый порог
- **WHEN** `JARVIS_TURN_SILENCE=60`
- **THEN** действует 660 с, в логе предупреждение (`tests/test_turn_wait.py::test_silence_has_floor`)

### Requirement: Long turn notice
При длительности хода больше `JARVIS_TURN_LONG` секунд (по умолчанию 3600) бот SHALL один раз за ход отправить уведомление с названием топика и последним действием инициатору job'а, а без инициатора — Тимлиду. Уведомление о чужом ходе SHALL будить адресата, как остальные нотисы (auto-kick); о собственном ходе SHALL приходить только текст, без нового хода. Сетевые повторы хода SHALL NOT давать второго уведомления. Job, который бот выполняет, SHALL NOT помечаться `failed` по длительности.

#### Scenario: Адресат
- **WHEN** больше часа идёт job с инициатором или ход без инициатора
- **THEN** уведомление получает инициатор или Тимлид соответственно (`tests/test_turn_watch.py::test_long_notice_target`)

#### Scenario: Чужой и собственный ход
- **WHEN** больше часа идёт ход другого топика или ход самого адресата
- **THEN** в первом случае создан auto-kick, во втором ушёл только текст (`tests/test_turn_watch.py::test_notice_about_other_topic_wakes_initiator`, `test_notice_about_own_turn_is_text_only`)

#### Scenario: Сетевые повторы
- **WHEN** ход дольше часа состоит из нескольких попыток после сетевых ошибок
- **THEN** уведомление одно (`tests/test_turn_wait.py::test_retries_share_one_notice`)

#### Scenario: Долгий job
- **WHEN** job выполняется дольше `JARVIS_HEARTBEAT_FAIL`
- **THEN** он остаётся `in_progress`; job, которого бот не выполняет, помечается `failed` (`tests/test_turn_watch.py::test_health_worker_spares_running_job`)

### Requirement: Engines without a usable event stream
Разовый запуск opencode SHALL сохранять общий предел `OPENCODE_TIMEOUT`: его поток не показывает начало вызова инструмента. Остальные движки и живой opencode SHALL прерываться по тишине.

#### Scenario: Разовый opencode
- **WHEN** разовый вызов opencode длится дольше `OPENCODE_TIMEOUT`
- **THEN** процесс остановлен по общему пределу (`tests/test_engine_call_stream.py`, случай таймаута opencode)

#### Scenario: Признаки действия по движкам
- **WHEN** движок присылает текст, начало вызова или результат
- **THEN** счётчик тишины сброшен у каждого движка в живом режиме и у claude, codex, cursor, kimi в разовом (`tests/test_turn_activity_engines.py::test_actions_reset_per_engine`)
