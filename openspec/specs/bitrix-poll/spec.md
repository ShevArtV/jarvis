# bitrix-poll Specification

## Purpose
Опрос Битрикс24 (плагин `bitrix`) будит Секретаря только теми диалогами, на которые он должен реагировать: тестовые исключаются настройкой.

## Requirements

### Requirement: Operator requirement 1 — content bot tests do not wake the Secretary
The system SHALL выполнять требование оператора (29.12.2026): «Нужно сделать так, чтобы секретарь больше не реагировал на сообщения от контент-бота при тестировании».

#### Scenario: Ответ бота в тестовом диалоге
- **WHEN** DIALOG_ID лички с ботом и тестового чата перечислены в `JARVIS_BITRIX_IGNORE_DIALOGS` и в них пришли новые сообщения
- **THEN** триггер Секретарю не поставлен (`tests/test_bitrix_plugin.py::PollTest::test_ignored_dialogs_no_triggers_no_requests`, `test_worker_passes_ignore_from_env`)

### Requirement: Ignored dialogs
Для диалогов из `JARVIS_BITRIX_IGNORE_DIALOGS` опрос SHALL двигать курсор и SHALL NOT ставить триггеры и запрашивать сообщения диалога. Остальные диалоги, упоминания и уведомления SHALL обрабатываться как без настройки.

#### Scenario: Настройку сняли
- **WHEN** сообщения пришли, пока диалог был в списке, и затем диалог из списка убран
- **THEN** старые сообщения триггера не дают, новые дают (`PollTest::test_ignored_cursor_moves_no_replay_after_unset`)

#### Scenario: Рабочие диалоги рядом с тестовыми
- **WHEN** в одном опросе новое есть в диалогах из списка, в других личке и чате (упоминание) и в уведомлениях
- **THEN** триггеры поставлены только по диалогам вне списка и уведомлению (`PollTest::test_ignore_keeps_other_dialogs_and_notifications`)

### Requirement: Tolerant ignore list
Пустая или не заданная настройка SHALL NOT менять поведение опроса. Пробелы вокруг DIALOG_ID и пустые элементы списка SHALL отбрасываться без ошибки.

#### Scenario: Пустая настройка
- **WHEN** список пуст
- **THEN** триггеры ставятся по всем новым событиям (`PollTest::test_empty_ignore_changes_nothing`)

#### Scenario: Пробелы и пустые элементы
- **WHEN** значение — ` 2163, chat30697 ,,chat30699,`
- **THEN** в списке ровно три DIALOG_ID (`WindowTest::test_ignore_dialogs_parsing`)
