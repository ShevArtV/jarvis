"""Сборка приложения: регистрация хендлеров и запуск фоновых задач.

``build_application`` намеренно отделён от ``main``: тест-снапшот проводки
строит приложение с фейковым токеном и проверяет, что каждая команда и каждый
callback-паттерн ведут в ту же функцию (``tests/test_wiring_snapshot.py``).
Порядок регистрации значим — PTB перебирает хендлеры по порядку, поэтому
``unauthorized_handler`` обязан оставаться последним.
"""

from __future__ import annotations

import asyncio
import logging

import httpx
from telegram import (
    BotCommand,
    BotCommandScopeAllGroupChats,
    BotCommandScopeAllPrivateChats,
    MenuButtonCommands,
    Update,
)
from telegram.ext import (
    AIORateLimiter,
    Application,
    CallbackQueryHandler,
    CommandHandler,
    MessageHandler,
    TypeHandler,
    filters,
)
from telegram.request import HTTPXRequest

from bot.asks import on_ask_answer
from bot.handlers.account import cmd_account, on_account_select
from bot.handlers.commands import (
    cmd_bind,
    cmd_close,
    cmd_reset,
    cmd_session,
    cmd_spawn,
    cmd_start,
    cmd_stop,
    cmd_tokens,
    cmd_unbind,
    cmd_usage,
    cmd_where,
    unauthorized_handler,
)
from bot.handlers.engine import cmd_engine, on_engine_carry, on_engine_select
from bot.handlers.messages import (
    handle_document,
    handle_photo,
    handle_rich_message,
    handle_text,
    handle_unhandled_message,
    log_incoming_update,
    on_cancel_queue,
)
from bot.handlers.model import cmd_model, on_model_page, on_model_select
from bot.handlers.toggles import (
    cmd_browser,
    cmd_persistent,
    on_browser_toggle,
    on_done_confirm,
    on_persistent_toggle,
)
from bot.plugins import load_plugins
from bot.rich_message import RICH_MESSAGE
from bot.turn_watch import setup as setup_turn_watch
from bot.workers import (
    agent_triggers_worker,
    cleanup_worker,
    close_requests_worker,
    health_worker,
    jobs_worker,
    notify_idle_reaper,
    persistent_reaper,
    polling_watchdog,
)
from config import ALLOWED_USER_IDS, TELEGRAM_TOKEN
from engines import prewarm_models

logger = logging.getLogger(__name__)

# Команды, выводимые в нативное меню Telegram (синяя кнопка слева от поля ввода).
# Описания короткие — Telegram обрезает длинные.
BOT_COMMANDS: list[BotCommand] = [
    BotCommand("engine", "движок: показать/переключить (claude|codex|opencode|cursor|kimi)"),
    BotCommand("model", "модель движка топика: список и выбор"),
    BotCommand("account", "аккаунт движка топика: список и выбор"),
    BotCommand("close", "закрыть сеанс (контекст сбрасывается)"),
    BotCommand("new", "закрыть сеанс и сразу открыть новый"),
    BotCommand("session", "session-id, cwd, движок и состояние сеанса"),
    BotCommand("tokens", "оценка размера текущей сессии"),
    BotCommand("usage", "остаток лимитов подписки claude и codex"),
    BotCommand("stop", "прервать текущий запрос"),
    BotCommand("spawn", "одноразовая параллельная сессия — /spawn <prompt>"),
    BotCommand("bind", "привязать топик к каталогу — /bind <abs path>"),
    BotCommand("unbind", "снять привязку cwd, вернуть дефолт"),
    BotCommand("where", "показать эффективный cwd"),
    BotCommand("persistent", "живой процесс агента: сообщения на лету"),
    BotCommand("start", "приветствие и состояние топика"),
]


def _bot_commands() -> list[BotCommand]:
    """Меню бота: команды ядра и включённых плагинов."""
    return BOT_COMMANDS + [
        BotCommand(c.name, c.description) for p in load_plugins() for c in p.commands
    ]

async def _post_init(application: Application) -> None:
    """Регистрируем команды для всех контекстов (default + private + group)
    и явно ставим MenuButtonCommands — иначе в форум-группах нативная кнопка
    меню часто не появляется без явной настройки."""
    bot = application.bot
    setup_turn_watch(application)
    commands = _bot_commands()
    scopes = [
        ("default", None),
        ("all_private_chats", BotCommandScopeAllPrivateChats()),
        ("all_group_chats", BotCommandScopeAllGroupChats()),
    ]
    for label, scope in scopes:
        try:
            if scope is None:
                await bot.set_my_commands(commands)
            else:
                await bot.set_my_commands(commands, scope=scope)
            logger.info("bot commands registered for scope=%s (%d entries)",
                        label, len(commands))
        except Exception:
            logger.exception("set_my_commands failed for scope=%s", label)
    try:
        await bot.set_chat_menu_button(menu_button=MenuButtonCommands())
        logger.info("default menu button set to MenuButtonCommands")
    except Exception:
        logger.exception("set_chat_menu_button failed (меню не критично)")

    # Списки моделей движков спрашиваются у их CLI (engines/model_cache.py).
    # Прогреваем в потоке, чтобы первый /engine не ждал `opencode models`.
    application.bot_data["models_prewarm_task"] = asyncio.create_task(
        asyncio.to_thread(prewarm_models)
    )

    # Запускаем worker для очереди jobs (delegations from Manager via MCP).
    # Хранить ссылку в bot_data на случай нужды в shutdown'е/тестах.
    task = asyncio.create_task(jobs_worker(application))
    application.bot_data["jobs_worker_task"] = task

    # Non-job external triggers (внешние интеграции): обычный LLM turn в топике
    # без job_id, health_worker и safety-notice Менеджеру.
    trigger_task = asyncio.create_task(agent_triggers_worker(application))
    application.bot_data["agent_triggers_worker_task"] = trigger_task

    # Гигиена: hourly cleanup старых записей messages_log + завершённых jobs.
    # TTL — env JARVIS_LOG_TTL_DAYS (дефолт 30, 0/none/off отключает).
    cleanup_task = asyncio.create_task(cleanup_worker(application))
    application.bot_data["cleanup_worker_task"] = cleanup_task

    # /persistent: убивает простаивающие живые процессы claude.
    persistent_reaper_task = asyncio.create_task(persistent_reaper(application))
    application.bot_data["persistent_reaper_task"] = persistent_reaper_task

    # Полоса notify (QW): закрыть сеанс уведомлений после короткого простоя.
    notify_reaper_task = asyncio.create_task(notify_idle_reaper(application))
    application.bot_data["notify_idle_reaper_task"] = notify_reaper_task

    # Закрытия сеансов, запрошенные Менеджером через manager_close_session:
    # MCP помечает строку в sessions, добивает процессы топика бот.
    close_requests_task = asyncio.create_task(close_requests_worker(application))
    application.bot_data["close_requests_worker_task"] = close_requests_task

    # Health: следит за долгими in_progress jobs, шлёт Менеджеру нотисы.
    # Параметры в env JARVIS_HEARTBEAT_INTERVAL/WARN/FAIL (300/900/3600с).
    health_task = asyncio.create_task(health_worker(application))
    application.bot_data["health_worker_task"] = health_task

    # Сторож опроса Telegram: если API подряд недоступен (VPN лёг, пул забит),
    # процесс завершается, и systemd/Restart поднимает бота заново — иначе он
    # висит «active», но фактически не получает апдейты.
    application.bot_data["polling_watchdog_task"] = asyncio.create_task(
        polling_watchdog(application)
    )

    # Фоновые задачи включённых плагинов (JARVIS_PLUGINS).
    for plugin in load_plugins():
        for worker in plugin.workers:
            application.bot_data[f"plugin_{plugin.name}_{worker.__name__}"] = (
                asyncio.create_task(worker(application))
            )


def _build_http_requests() -> tuple[HTTPXRequest, HTTPXRequest]:
    """HTTP-клиенты PTB с явными таймаутами и рециклом keep-alive.

    Штатный getUpdates-клиент у PTB — ``connection_pool_size=1``. Когда VPN
    рвёт соединение (флапающий сервер, прокси), единственный сокет залипает и
    опрос встаёт насмерть, хотя остальные вызовы живут. Поэтому: несколько
    соединений на пул, ограниченные таймауты и ``keepalive_expiry``, чтобы
    мёртвые keep-alive сокеты уходили сами.
    """
    request = HTTPXRequest(
        connection_pool_size=64,
        connect_timeout=10.0,
        read_timeout=20.0,
        write_timeout=20.0,
        pool_timeout=10.0,
        httpx_kwargs={
            "limits": httpx.Limits(
                max_connections=64,
                max_keepalive_connections=16,
                keepalive_expiry=30.0,
            )
        },
    )
    get_updates_request = HTTPXRequest(
        connection_pool_size=4,
        connect_timeout=10.0,
        read_timeout=15.0,
        write_timeout=20.0,
        pool_timeout=10.0,
        httpx_kwargs={
            "limits": httpx.Limits(
                max_connections=4,
                max_keepalive_connections=2,
                keepalive_expiry=30.0,
            )
        },
    )
    return request, get_updates_request


def build_application(
    token: str | None = None,
    allowed_user_ids: set[int] | None = None,
) -> Application:
    """Собрать Application со всеми хендлерами.

    Вынесено из main() ради теста-снапшота регистраций: он строит приложение с
    фейковым токеном и сверяет, что каждая команда и каждый callback-паттерн
    по-прежнему ведут в ту же функцию. Сети не требует.
    """
    # concurrent_updates=True: без этого PTB обрабатывает апдейты последовательно,
    # и per-key asyncio.Lock не даёт параллельности между разными топиками —
    # второй топик ждёт, пока освободится воркер PTB, а не сам lock.
    # rate_limiter: Telegram троттлит отправку в один чат (~20 сообщений в
    # минуту) и отвечает RetryAfter. Без лимитера PTB просто пробрасывал ошибку
    # наверх — и ответ агента терялся молча. AIORateLimiter выдерживает паузы
    # сам и повторяет запрос, а не роняет его.
    request, get_updates_request = _build_http_requests()
    app = (
        Application.builder()
        .token(token if token is not None else TELEGRAM_TOKEN)
        .concurrent_updates(True)
        .rate_limiter(AIORateLimiter(max_retries=3))
        .request(request)
        .get_updates_request(get_updates_request)
        .post_init(_post_init)
        .build()
    )

    allowed = filters.User(
        user_id=allowed_user_ids if allowed_user_ids is not None else ALLOWED_USER_IDS
    )

    plugins = load_plugins()
    for plugin in plugins:
        if plugin.setup is not None:
            plugin.setup(app)

    # Группа -1: журнал всех входящих до любых обработчиков (не блокирует их).
    app.add_handler(TypeHandler(Update, log_incoming_update), group=-1)

    app.add_handler(CommandHandler("start", cmd_start, filters=allowed))
    app.add_handler(CommandHandler("new", cmd_reset, filters=allowed))
    app.add_handler(CommandHandler("reset", cmd_reset, filters=allowed))
    app.add_handler(CommandHandler("stop", cmd_stop, filters=allowed))
    app.add_handler(CommandHandler("spawn", cmd_spawn, filters=allowed))
    app.add_handler(CommandHandler("session", cmd_session, filters=allowed))
    app.add_handler(CommandHandler("tokens", cmd_tokens, filters=allowed))
    app.add_handler(CommandHandler("usage", cmd_usage, filters=allowed))
    app.add_handler(CommandHandler("close", cmd_close, filters=allowed))
    app.add_handler(CommandHandler("engine", cmd_engine, filters=allowed))
    app.add_handler(CommandHandler("model", cmd_model, filters=allowed))
    app.add_handler(CommandHandler("account", cmd_account, filters=allowed))
    app.add_handler(CommandHandler("browser", cmd_browser, filters=allowed))
    app.add_handler(CommandHandler("persistent", cmd_persistent, filters=allowed))
    app.add_handler(CommandHandler("bind", cmd_bind, filters=allowed))
    app.add_handler(CommandHandler("unbind", cmd_unbind, filters=allowed))
    app.add_handler(CommandHandler("where", cmd_where, filters=allowed))
    for plugin in plugins:
        for command in plugin.commands:
            app.add_handler(CommandHandler(command.name, command.callback, filters=allowed))

    app.add_handler(MessageHandler(allowed & filters.PHOTO, handle_photo))
    app.add_handler(MessageHandler(allowed & filters.Document.ALL, handle_document))
    app.add_handler(MessageHandler(allowed & filters.TEXT & ~filters.COMMAND, handle_text))
    app.add_handler(MessageHandler(allowed & RICH_MESSAGE, handle_rich_message))
    app.add_handler(MessageHandler(allowed & filters.UpdateType.MESSAGE, handle_unhandled_message))
    app.add_handler(CallbackQueryHandler(on_cancel_queue, pattern=r"^cancel_queue:"))
    app.add_handler(CallbackQueryHandler(on_engine_select, pattern=r"^engine_select:"))
    app.add_handler(CallbackQueryHandler(on_model_select, pattern=r"^model_select:"))
    app.add_handler(CallbackQueryHandler(on_model_page, pattern=r"^model_page:"))
    app.add_handler(CallbackQueryHandler(on_engine_carry, pattern=r"^engine_carry:"))
    app.add_handler(CallbackQueryHandler(on_account_select, pattern=r"^account_select:"))
    app.add_handler(CallbackQueryHandler(on_ask_answer, pattern=r"^ask:"))
    app.add_handler(CallbackQueryHandler(on_browser_toggle, pattern=r"^browser_toggle:"))
    app.add_handler(CallbackQueryHandler(on_persistent_toggle, pattern=r"^persistent_toggle:"))
    app.add_handler(CallbackQueryHandler(on_done_confirm, pattern=r"^done_confirm:"))

    app.add_handler(MessageHandler(~allowed, unauthorized_handler))

    return app
