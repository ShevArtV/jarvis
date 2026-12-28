"""Промпт: про чужое и опасное — спросить, созданное самим агентом — убрать сразу."""

from __future__ import annotations

import unittest

from bot.llm import build_system_prefix


class CleanupRuleTest(unittest.TestCase):
    def test_both_branches(self) -> None:
        for key in ((-100, 42), None):
            with self.subTest(key=key):
                text = build_system_prefix("/tmp/project", key=key)
                self.assertIn(
                    "(удаление чужого и того, что было до этой задачи, DELETE/DROP "
                    "чужих данных, sudo, push --force, что-либо ещё на проде)",
                    text,
                )
                self.assertIn(
                    "Созданное тобой в этой задаче (тестовые данные, временные файлы, "
                    "рабочие копии) убирай сразу и без вопроса, в том числе на "
                    "проде, если точно ясно, что это твоё; не уверен — не удаляй, а назови в отчёте.",
                    text,
                )
                self.assertNotIn("(удаления,", text)


if __name__ == "__main__":
    unittest.main()
