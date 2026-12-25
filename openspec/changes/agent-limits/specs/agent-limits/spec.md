## ADDED Requirements

### Requirement: Operator requirements — limits tool
The system SHALL выполнять требования оператора (25.12.2026), дословно по смыслу: MCP-инструмент менеджера по топику (по умолчанию — вызывающему) отдаёт движок и аккаунт топика (именно топика, а не процесса MCP-сервера); окна лимита с процентом и временем сброса; живые это данные или кэш и их возраст; размер контекста, порог сброса, отложен ли сброс и почему.

#### Scenario: Агент спрашивает о себе
- **WHEN** агент вызывает `manager_limits` без параметров
- **THEN** ответ — о его топике, с выводом, лимитом и контекстом (`tests/test_manager_limits.py::ManagerLimitsTest.test_caller_topic_is_default`, `test_answer_for_topic_account`)

### Requirement: Operator requirements — unknown limit and secrets
The system SHALL выполнять требования оператора (25.12.2026), дословно по смыслу: движок без данных о лимите возвращает явное «неизвестно» с причиной, а не 0% и не ошибку; протухший вход — тоже явная причина. Токены и ключи нигде не выводить и не логировать. Запросы лимита кэшировать на несколько минут.

#### Scenario: Данных нет
- **WHEN** движок не отдаёт лимит или вход протух
- **THEN** `unknown` с причиной (`test_untracked_engine`, `test_expired_login_is_unknown_with_reason`)

### Requirement: Operator requirements — verdict
The system SHALL выполнять требования оператора (25.12.2026), дословно по смыслу. Готовый вывод по порогам, пороги — настройками: до 60% пятичасового окна и при недельном расходе в темпе — «можно брать крупное»; 60–85% — «только заканчивать начатое»; выше 85% — «только ответы оператору и срочное». Недельный темп — израсходованная доля против прошедшей доли недели. Лимит неизвестен — «неизвестно, действует правило двух крупных дел».

#### Scenario: Свободное окно
- **WHEN** пятичасовое окно до 60%, неделя в темпе
- **THEN** «можно брать крупное» (`test_answer_for_topic_account`)

### Requirement: Operator requirements — deferred reset
The system SHALL выполнять требования оператора (25.12.2026), дословно по смыслу: когда сброс контекста отложен из-за фоновых субагентов — короткая служебная строка в следующий ход агента (контекст N из M, новых субагентов не запускать, записать состояние), не чаще раза за сеанс, без сообщения оператору. Живых субагентов не убивать. Временные топики обслуживают `manager_archive_topic` и `manager_delete_topic`; если они годятся — ничего не менять.

#### Scenario: Отложенный сброс
- **WHEN** контекст выше порога, а субагенты ещё работают
- **THEN** следующий ход получает служебную строку, процесс жив (`tests/test_rotate_notice.py::test_sent_once_per_session`, `test_deferral_stores_reason_and_keeps_worker`)

### Requirement: Topic and account resolution
The system SHALL определять вызывающий топик по `JARVIS_TOPIC_CHAT_ID` и `JARVIS_TOPIC_THREAD_ID` своего процесса или его предков; если определить нельзя — отвечать ошибкой с просьбой передать `thread_id`. Лимит SHALL запрашиваться под аккаунтом топика. Аккаунт, которого нет в `JARVIS_ACCOUNTS`, SHALL давать причину `unknown_account`, а не данные `main`.

#### Scenario: Процесс MCP запущен под другим аккаунтом
- **WHEN** в окружении процесса каталоги другого аккаунта
- **THEN** они не влияют на ответ (`test_account_env_of_mcp_process_is_ignored`)

#### Scenario: Аккаунт удалён из настроек
- **WHEN** у топика аккаунт, которого нет в `JARVIS_ACCOUNTS`
- **THEN** запроса к API нет, причина `unknown_account` (`test_removed_account_is_not_replaced_by_main`)

### Requirement: Unknown limit is explicit
The system SHALL отвечать `status: unknown` с причиной (`no_login`, `auth_expired`, `blocked`, `network`, `api_error`, `no_windows`, `not_tracked`, `unknown_account`), когда текущего процента нет. Процент окна, время сброса которого прошло, SHALL NOT показываться.

#### Scenario: Протухший вход
- **WHEN** API отклонил токен и сохранённых данных нет
- **THEN** `unknown`, причина `auth_expired` (`test_expired_login_is_unknown_with_reason`)

#### Scenario: Движок без лимитов
- **WHEN** топик на движке, чей лимит не отслеживается
- **THEN** `unknown`, причина `not_tracked`, окон нет (`test_untracked_engine`)

### Requirement: Fast answer from cache
The system SHALL кэшировать ответ API на 5 минут, а ошибку на 1 минуту, отдельно по движку и аккаунту, и ждать API не дольше 6 секунд. При ошибке SHALL отдаваться последний известный ответ с возрастом и причиной.

#### Scenario: API недоступен
- **WHEN** запрос не удался, а сохранённый ответ есть
- **THEN** ответ из кэша с возрастом и причиной (`tests/test_limits_cache.py::test_error_returns_last_data_with_reason_and_short_ttl`)

#### Scenario: API завис
- **WHEN** API не отвечает
- **THEN** инструмент отвечает по таймауту (`test_hung_api_does_not_hold_answer`)

### Requirement: Verdict thresholds
The system SHALL выдавать один из выводов `big_ok`, `finish_only`, `urgent_only`, `unknown` по порогам `JARVIS_LIMIT_BIG_MAX` (60), `JARVIS_LIMIT_URGENT_FROM` (85), `JARVIS_LIMIT_WEEK_SLACK` (5 п.п.). Ровно 85% — `finish_only`. Неделя впереди темпа сверх допуска при свободном пятичасовом окне — `finish_only`, израсходованная полностью — `urgent_only`. Негодные пороги SHALL заменяться значениями по умолчанию с пояснением в ответе.

#### Scenario: Пороги пятичасового окна
- **WHEN** неделя в темпе, а пятичасовое окно пересекает 60% и 85%
- **THEN** вывод меняется на `finish_only` и `urgent_only` (`tests/test_limits_verdict.py::test_five_hour_thresholds`)

### Requirement: Verdict on incomplete data
Без пятичасового окна the system SHALL проверять недельное: впереди темпа — `finish_only`, израсходовано полностью — `urgent_only`, иначе `unknown`. Данные старше 30 минут SHALL NOT давать `big_ok`. Окно отдельной модели SHALL учитываться только для топика на этой модели.

#### Scenario: Только недельное окно
- **WHEN** у Codex одно недельное окно, израсходовано 99%, прошла половина недели
- **THEN** вывод `finish_only` (`test_week_ahead_of_pace_forbids_without_five_hours`)

#### Scenario: Старые данные
- **WHEN** данные старше 30 минут
- **THEN** они могут запретить крупное, но не разрешить (`test_stale_data_can_forbid_but_not_permit`)

### Requirement: Deferred reset notice
The system SHALL хранить причину отсрочки сброса и, если она в фоновой работе и та ещё идёт, добавлять служебную строку к следующему ходу. Отметка «предупреждён» SHALL ставиться только после успешного хода. Строка SHALL уходить не чаще раза за сеанс, оператору SHALL NOT отправляться ничего, процесс с субагентами SHALL NOT завершаться.

#### Scenario: Раз за сеанс
- **WHEN** сброс отложен и идут два успешных хода подряд
- **THEN** строка только в первом; в новом сеансе — снова (`tests/test_rotate_notice.py::test_sent_once_per_session`)

#### Scenario: Ход не состоялся
- **WHEN** ход со строкой отклонён, отменён или завершился ошибкой
- **THEN** строка уходит со следующим (`test_failed_turn_does_not_lose_notice`, `test_cancelled_turn_does_not_lose_notice`, `test_rejected_submit_does_not_lose_notice`)

#### Scenario: Субагенты живы
- **WHEN** сброс отложен из-за субагентов и приходит новое сообщение
- **THEN** ход идёт в тот же процесс, сообщений оператору нет (`test_deferral_stores_reason_and_keeps_worker`)

### Requirement: Session matches the live process
Пока у топика жив процесс движка, the system SHALL NOT менять `session_id` и снимать отсрочку сброса при постановке хода; сеанс переоткрывается только вместе с процессом.

#### Scenario: Job при отложенном сбросе
- **WHEN** сброс отложен из-за субагентов и в топик приходит job
- **THEN** `session_id` и отсрочка прежние, ход получает служебную строку (`test_job_does_not_drop_deferral_of_live_worker`)

### Requirement: Dialog replicas reach the first turn
Если при открытии нового сеанса топику обещаны последние реплики, the system SHALL отдавать их первым ходом нового сеанса — и сообщению, и job'у — ровно один раз.

#### Scenario: Отложенный сброс выполняет job
- **WHEN** субагенты закончили и первым в топик приходит job
- **THEN** реплики уходят с job'ом, следующему сообщению не достаются (`tests/test_rotate_worker.py::test_job_takes_dialog_seed`)

#### Scenario: Процесс умер до хода
- **WHEN** процесс завершился раньше, чем job получил ход
- **THEN** реплики ждут следующего хода (`test_dead_worker_returns_seed`)

### Requirement: Secrets stay private
The system SHALL NOT включать токены в ответ, ошибки и логи. Из `.env` в окружение MCP-процесса SHALL попадать только `JARVIS_ACCOUNTS`; пороги читаются без записи в окружение.

#### Scenario: Окружение MCP
- **WHEN** вызван `manager_limits`
- **THEN** в окружении добавился только `JARVIS_ACCOUNTS` (`test_only_accounts_leave_dotenv`, `test_mcp_process_does_not_load_dotenv`)

#### Scenario: Токен в тексте исключения
- **WHEN** сетевая библиотека вписала заголовок запроса в текст ошибки
- **THEN** в ответе только тип ошибки (`tests/test_limits_cache.py::test_header_value_never_gets_into_error`)
