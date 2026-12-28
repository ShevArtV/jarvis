# topic-overrides Specification

## Purpose
Отдельным топикам нужны свой порог ротации контекста и свой файл настроек claude — без правки общих значений для всех топиков.

## Requirements

### Requirement: Operator requirements — lean Teamlead topic
The system SHALL выполнять требования оператора (25.12.2026), дословно по смыслу: контекстное окно Тимлиду поднять до 160 тысяч, у остальных топиков оставить 120; браузер и Claude Docs Тимлиду не нужны, в «Разборах» — тоже; другим топикам и аккаунту в целом ничего не отключать.

#### Scenario: Топик со своими настройками и обычный
- **WHEN** в env перечислен один топик
- **THEN** свой порог и файл настроек получает только он (`tests/test_topic_overrides.py::test_own_threshold_only_for_listed_topic`, `test_flag_only_for_listed_topic`)

### Requirement: Rotation threshold per topic
Порог ротации топика SHALL браться из `JARVIS_CONTEXT_ROTATE_TOPICS`, а при отсутствии или негодном числе — из общего порога; `0` SHALL выключать ротацию топика. `manager_limits` SHALL показывать действующий порог топика, а предупреждение о большом контексте SHALL NOT приходить раньше этого порога.

#### Scenario: Размер между общим порогом и порогом топика
- **WHEN** контекст 130 тыс., порог топика 160 тыс., общий 120 тыс.
- **THEN** топик продолжает сеанс, остальные закрывают (`test_rotation_plan_uses_topic_threshold`)

#### Scenario: Предупреждение
- **WHEN** контекст 155 тыс. при пороге предупреждения 150 тыс.
- **THEN** топик с порогом 160 тыс. предупреждения не получает (`test_warning_waits_for_topic_threshold`)

#### Scenario: Показ порога
- **WHEN** `manager_limits` вызван для топика со своим порогом и для обычного
- **THEN** `reset_threshold` у каждого свой (`tests/test_manager_limits.py::test_topic_threshold_overrides_common`)

#### Scenario: Опечатка в env
- **WHEN** запись не разбирается или порог не число
- **THEN** она пропускается с предупреждением в логе, остальные действуют (`test_bad_entry_does_not_drop_others`, `test_zero_disables_and_garbage_falls_back`)

### Requirement: Claude settings file per topic
Процесс claude топика из `JARVIS_CLAUDE_SETTINGS_TOPICS` SHALL запускаться с `--settings <файл>`. Если файла нет или в нём не JSON-объект, ход SHALL идти без флага с предупреждением в логе.

#### Scenario: Файл негодный
- **WHEN** файл удалён или повреждён
- **THEN** claude запускается без `--settings` (`test_missing_or_broken_file_starts_without_flag`)
