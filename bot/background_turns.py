"""Ходы, которые живой процесс начал сам, — без реплики пользователя.

Фоновый субагент дорабатывает после конца хода, CLI будит агента его
уведомлением, и тот отвечает новым ходом. Ответа никто не ждёт — без этого
модуля отчёт о работе субагента до топика не доходит."""

from __future__ import annotations

import logging
from asyncio import Future, create_task
from collections.abc import Awaitable, Callable

from bot.delivery import ProgressJournal
from bot.turn_watch import await_worker_turn, new_watch
from engines.turn_wait import watch_scope

logger = logging.getLogger(__name__)

# (chat, thread_id, journal, ok, final_text, engine_name, key) — _finish_turn_reply.
FinishReply = Callable[..., Awaitable[None]]


def attach_background_turns(
    worker, chat, thread_id: int, key: tuple[int, int],
    engine_name: str, finish: FinishReply,
) -> None:
    """Доставлять в топик ходы ``worker``, начатые без реплики пользователя."""
    if not hasattr(worker, "on_background_turn"):
        return

    async def _deliver(fut: Future) -> None:
        journal = ProgressJournal(chat, thread_id)
        await journal.start()
        worker.on_intermediate = journal.append
        try:
            # Своё наблюдение: задача унаследовала контекст прежнего хода.
            with watch_scope(new_watch(key)):
                ok, final_text = await await_worker_turn(worker, fut, key, engine_name)
        finally:
            worker.on_intermediate = None
        await finish(chat, thread_id, journal, ok, final_text, engine_name, key)
        logger.info("background turn done: key=%s engine=%s ok=%s", key, engine_name, ok)

    def _on_turn(fut: Future) -> None:
        logger.info("background turn started: key=%s engine=%s", key, engine_name)
        create_task(_deliver(fut))

    worker.on_background_turn = _on_turn
