# tg-business Specification

## Purpose
Плагин `tg_business`: личные переписки оператора через Telegram Business приходят Секретарю (бывший топик Менеджера), а он читает историю и отвечает от имени оператора по его команде.

## Requirements

### Requirement: Operator requirements
The system SHALL выполнять требования оператора (17.12.2026), дословно по смыслу: бот читает личные переписки оператора через Telegram Business; business-подключение работает только на топик Менеджера (Секретаря), другие топики его не получают.

#### Scenario: Входящее уходит только Секретарю
- **WHEN** собеседник пишет оператору в личку, бот подключён через Telegram Business
- **THEN** в `agent_triggers` одна строка с `source = tg_business` и chat_id/thread_id топика Секретаря (`JARVIS_SECRETARY_*`, иначе `JARVIS_MANAGER_*`) (`tests/test_tg_business_plugin.py::MessageTest`)

### Requirement: Connection ownership
The system SHALL сохранять business-подключение только пользователя из `ALLOWED_USER_IDS`; подключение другого пользователя и сообщения по нему SHALL игнорироваться. Неизвестное подключение SHALL запрашиваться у Telegram (`getBusinessConnection`) и проверяться так же.

#### Scenario: Подключение оператора
- **WHEN** приходит `business_connection` от пользователя из `ALLOWED_USER_IDS`
- **THEN** строка в `tg_business_connections` с `is_enabled` и `can_reply` из прав (`ConnectionTest`)

#### Scenario: Чужое подключение
- **WHEN** подключение или сообщение по подключению принадлежит пользователю не из `ALLOWED_USER_IDS`
- **THEN** ни подключения, ни сообщения, ни триггера (`ConnectionTest`, `UnknownConnectionTest`)

### Requirement: Business updates never reach core handlers
The system SHALL забирать business-апдейты обработчиком в группе -3 и прерывать дальнейшую обработку (`ApplicationHandlerStop`), чтобы ядро (в том числе `unauthorized_handler`) не отвечало собеседнику от имени оператора; прочие апдейты SHALL проходить дальше.

#### Scenario: Обработчик первым
- **WHEN** собрано приложение с плагином `tg_business`
- **THEN** первая группа обработчиков -3 с `handle_business_update` (`PluginTest`)

#### Scenario: Обычный апдейт
- **WHEN** приходит обычное сообщение без `business_connection_id`
- **THEN** плагин его не забирает (`ConnectionTest.test_ordinary_update_passes_through`)

### Requirement: Message journal and triggers
The system SHALL писать каждое сообщение лички в `tg_business_messages` (`in` — оператору, `out` — от оператора или бота от его имени); правку — новым текстом с отметкой `edited`, удаление — отметкой `deleted`. Триггер Секретарю SHALL ставиться только на входящие и их правки, повторная доставка SHALL NOT давать второй триггер. Триггеры SHALL собираться пачкой раз в `JARVIS_TG_BUSINESS_COALESCE_SECONDS` (60), агенту разрешено промолчать.

#### Scenario: Повторная доставка
- **WHEN** одно входящее сообщение пришло дважды
- **THEN** одна строка журнала и один триггер (`MessageTest.test_incoming_stored_and_triggers_secretary_once`)

#### Scenario: Исходящее оператора
- **WHEN** оператор пишет собеседнику сам
- **THEN** строка журнала `out`, триггера нет (`MessageTest.test_owner_outgoing_stored_without_trigger`)

#### Scenario: Правка и удаление
- **WHEN** входящее изменено, затем удалено
- **THEN** в журнале новый текст, `edited = 1`, затем `deleted = 1`; правка даёт второй триггер с пометкой «изменено» (`MessageTest`)

#### Scenario: Выключенное подключение
- **WHEN** оператор выключил бота в настройках Business
- **THEN** сообщения не пишутся и не будят Секретаря (`MessageTest.test_disabled_connection_ignores_messages`)

### Requirement: MCP tools
The system SHALL давать MCP-тулы `manager_tg_chats` (диалоги), `manager_tg_history` (история диалога) и `manager_tg_reply` (ответ от имени оператора через включённое подключение с правом отвечать); ответ без подключения или без права SHALL завершаться ошибкой, отправленный ответ SHALL попадать в журнал как `out`.

#### Scenario: Ответ от имени оператора
- **WHEN** есть включённое подключение с `can_reply`, вызван `manager_tg_reply(42, "ок", reply_to_message_id=10)`
- **THEN** `sendMessage` с `business_connection_id` и `reply_parameters`, в истории диалога строка `out` (`McpToolsTest`)

#### Scenario: Нет права отвечать
- **WHEN** подключения нет или у него нет `can_reply`
- **THEN** `RuntimeError`, в Telegram ничего не уходит (`McpToolsTest`)
