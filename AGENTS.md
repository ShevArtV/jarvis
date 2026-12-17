# Jarvis — правила для агента

## Спецификации: OpenSpec (spec-driven development)

Требования к поведению лежат в `openspec/specs/<capability>/spec.md`, правка поведения
оформляется как change в `openspec/changes/<change-id>/` (`proposal.md`, `tasks.md`,
при нужде `design.md`, дельты `specs/<capability>/spec.md` с ADDED/MODIFIED/REMOVED).
CLI: `openspec` (`npm i -g @fission-ai/openspec`).

Проект переводится на спеки по мере доработки: первая нетривиальная правка части без
спеки заводит спеку на эту часть. Требования оператора попадают в спеку первыми и
дословно по смыслу; исполнитель их не переписывает. Перед мержем —
`openspec validate --all --strict --no-interactive`.
