"""Telegram bot for WB Position Parser."""

import asyncio
from contextvars import ContextVar
import html
import json
import logging
import os
import re
import subprocess
import tempfile
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

from aiogram import Bot, Dispatcher, Router, F, BaseMiddleware
from aiogram.types import (
    Message, CallbackQuery, FSInputFile,
    InlineKeyboardMarkup, InlineKeyboardButton,
    ReplyKeyboardMarkup, KeyboardButton,
    TelegramObject, CopyTextButton,
)
from aiogram.filters import Command, StateFilter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.interval import IntervalTrigger

import config
import wb_sessions
import db
import parser
import charts
import alerts
import xlsx_loader
from wb_search_pacing import bot_priority_job
from wb_health import (
    ANTIBOT_HTTP_STATUSES,
    RATE_LIMIT_HTTP_STATUSES,
    WB_BROWSER_USER_AGENT,
    WB_CURL_IMPERSONATE,
    WbAntibotError,
    WbRateLimitError,
    build_antibot_error,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

if config.TELEGRAM_PROXY:
    from aiohttp import BasicAuth
    from aiogram.client.session.aiohttp import AiohttpSession
    _proxy_session = AiohttpSession(proxy=config.TELEGRAM_PROXY)
    bot = Bot(token=config.BOT_TOKEN, session=_proxy_session)
    logger.info("Telegram API via proxy: %s", config.TELEGRAM_PROXY.split("@")[-1] if "@" in config.TELEGRAM_PROXY else config.TELEGRAM_PROXY)
else:
    bot = Bot(token=config.BOT_TOKEN)
dp = Dispatcher()
router = Router()


class AuthMiddleware(BaseMiddleware):
    """Block unauthorized users. First /start user becomes owner."""

    async def __call__(self, handler, event: TelegramObject, data: dict):
        user = None
        if isinstance(event, Message):
            user = event.from_user
        elif isinstance(event, CallbackQuery):
            user = event.from_user

        if user:
            if not db.has_any_users():
                # First user becomes owner
                db.add_user(user.id, user.username or user.first_name or "", is_owner=True)
                logger.info(f"Owner set: {user.id} ({user.username})")
            elif not db.is_user_allowed(user.id):
                if isinstance(event, Message):
                    await event.answer(
                        f"⛔ <b>Доступ запрещён</b>\n\n"
                        f"Скопируйте ID и отправьте владельцу бота для получения доступа.",
                        parse_mode="HTML",
                        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                            [InlineKeyboardButton(
                                text=f"📋 Копировать ID: {user.id}",
                                copy_text=CopyTextButton(text=str(user.id)),
                            )],
                        ]),
                    )
                elif isinstance(event, CallbackQuery):
                    await event.answer("⛔ Доступ запрещён.", show_alert=True)
                return

        return await handler(event, data)


router.message.middleware(AuthMiddleware())
router.callback_query.middleware(AuthMiddleware())
dp.include_router(router)

scheduler = AsyncIOScheduler()
_background_tasks: set = set()
_wb_session_task_lock: asyncio.Lock | None = None


# --- FSM States ---

class AddArticle(StatesGroup):
    waiting_sku = State()

class AddQuery(StatesGroup):
    waiting_query = State()

class SetInterval(StatesGroup):
    waiting_value = State()

class SetDepth(StatesGroup):
    waiting_value = State()

class SetAlertThreshold(StatesGroup):
    waiting_value = State()

class RenameArticle(StatesGroup):
    waiting_name = State()

class AddUser(StatesGroup):
    waiting_id = State()

class AddCompetitor(StatesGroup):
    waiting_sku = State()

class UpdateWbSession(StatesGroup):
    waiting_phone = State()
    waiting_code = State()


# --- Menu button texts (used to prevent FSM handlers from intercepting keyboard presses) ---

MENU_TEXTS = frozenset({
    "Поиск", "Авто", "📈 Графики",
    "📋 Артикулы", "📂 Загрузить XLSX", "🔔 Уведомления",
    "🌍 Гео-сканер", "Полки", "⚙️ Настройки",
})

# --- Keyboards ---

MAIN_MENU_TEXT = (
    "📦 <b>WB Position Parser</b>\n\n"
    "Выбери нужный раздел:"
)


def main_kb() -> ReplyKeyboardMarkup:
    """Persistent main navigation above Telegram's input field."""
    return ReplyKeyboardMarkup(
        keyboard=[
            [KeyboardButton(text="Поиск"), KeyboardButton(text="Полки"), KeyboardButton(text="Авто")],
            [KeyboardButton(text="📈 Графики"), KeyboardButton(text="🌍 Гео-сканер")],
            [KeyboardButton(text="⚙️ Настройки")],
        ],
        resize_keyboard=True,
        is_persistent=True,
        one_time_keyboard=False,
    )


def section_nav_kb(section_callback: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="⬅️ К списку", callback_data=section_callback)],
    ])


async def answer_inline_screen(
    message: Message,
    text: str,
    reply_markup: InlineKeyboardMarkup | ReplyKeyboardMarkup,
    *,
    parse_mode: str | None = "HTML",
):
    """Send a section screen while keeping the persistent main keyboard visible."""
    return await message.answer(
        text,
        parse_mode=parse_mode,
        reply_markup=reply_markup,
    )



def articles_kb(uid: int, articles_list: list[dict]) -> InlineKeyboardMarkup:
    buttons = []
    for a in articles_list:
        queries = db.get_queries(uid, a["id"])
        name = a.get("name") or ""
        if name:
            label = f"{a['sku']} — {name} ({len(queries)} запр.)"
        else:
            label = f"{a['sku']} ({len(queries)} запр.)"
        buttons.append([InlineKeyboardButton(text=label, callback_data=f"art_{a['id']}")])
    buttons.append([InlineKeyboardButton(text="✏️ Переименовать", callback_data="rename_pick")])
    buttons.append([InlineKeyboardButton(text="➕ Добавить артикул", callback_data="add_article")])
    return InlineKeyboardMarkup(inline_keyboard=buttons)


def article_actions_kb(article_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="📋 Запросы", callback_data=f"queries_{article_id}")],
        [InlineKeyboardButton(text="➕ Добавить запрос", callback_data=f"addq_{article_id}")],
        [InlineKeyboardButton(text="✏️ Переименовать", callback_data=f"rename_{article_id}")],
        [InlineKeyboardButton(text="🗑 Удалить артикул", callback_data=f"delart_{article_id}")],
    ])


def escape(text: str) -> str:
    """Escape HTML special characters."""
    return html.escape(text)


# --- WB session refresh via Telegram ---

@dataclass
class WbSessionJob:
    phone: str
    chat_id: int
    session_id: str | None = None
    code_event: threading.Event = field(default_factory=threading.Event)
    cancel_event: threading.Event = field(default_factory=threading.Event)
    code: str = ""
    task: asyncio.Task | None = None
    started_at: float = field(default_factory=time.time)


_wb_session_jobs: dict[int, WbSessionJob] = {}
_wb_login_target = ContextVar("wb_login_target", default=None)


_WB_ACCOUNT_CHECK_DELAY = 10


class WbLoginError(RuntimeError):
    MESSAGES = {
        "code_rejected": "WB отклонил код или срок его действия истёк. Обновите сессию и введите новый код.",
        "completion_timeout": "WB не завершил авторизацию после кода: подтверждение доступа или выдача токенов не закончились. Повторите обновление сессии.",
        "account_unavailable": "WB не открыл личный кабинет после ввода кода. Проверка нового входа остановлена.",
        "storefront_incomplete": "После ввода кода WB открыл сайт, но не завершил подготовку сессии. Новый код автоматически не запрашивался.",
        "browser_closed": "Браузер на сервере закрылся до сохранения входа. Повторно отправлять тот же код не нужно.",
        "cancelled": "Обновление сессии отменено.",
    }

    def __init__(self, reason):
        self.reason = reason
        super().__init__(self.MESSAGES[reason])


def _get_wb_session_task_lock() -> asyncio.Lock:
    global _wb_session_task_lock
    if _wb_session_task_lock is None:
        _wb_session_task_lock = asyncio.Lock()
    return _wb_session_task_lock


def _normalize_ru_phone(raw: str) -> str | None:
    """Return WB-friendly Russian phone digits: 79151234567."""
    return wb_sessions.normalize_phone(raw)


def _format_ru_phone(phone: str) -> str:
    if len(phone) == 11 and phone.startswith("7"):
        return f"+7 {phone[1:4]} {phone[4:7]}-{phone[7:9]}-{phone[9:11]}"
    return phone


def _wb_session_label(value):
    return _format_ru_phone(value["phone"]) if value.get("phone") else value.get("name", "Сессия")


def _validate_wb_code(raw: str) -> str | None:
    digits = re.sub(r"\D+", "", raw or "")
    return digits if len(digits) == 6 else None


def _schedule_status(loop: asyncio.AbstractEventLoop, chat_id: int, text: str):
    safe_log_text = re.sub(r"\+?\d[\d\s()-]{7,}\d", "[phone]", text)
    logger.info("WB session status: %s", re.sub(r"<[^>]+>", "", safe_log_text))

    async def send():
        try:
            await bot.send_message(chat_id, text, parse_mode="HTML")
        except Exception as e:
            logger.warning("WB session status send failed: %s", e)

    asyncio.run_coroutine_threadsafe(send(), loop)


def _visible_button_by_text(page, needle: str):
    for button in page.query_selector_all("button"):
        try:
            if button.is_visible() and needle.lower() in button.inner_text().lower():
                return button
        except Exception:
            continue
    return None


def _wb_saved_login_action(page, *, account_selected: bool, consent_accepted: bool):
    """Return the next action needed to resume an already confirmed WB.ID login."""
    if not account_selected:
        account_button = page.locator("button.account-select-button").first
        if account_button.is_visible():
            return "account", account_button

    if not consent_accepted:
        consent_button = _visible_button_by_text(page, "Принять")
        if consent_button:
            return "consent", consent_button

    return None


def _safe_body_text(page, limit: int = 1000) -> str:
    try:
        return re.sub(r"\s+", " ", page.inner_text("body"))[:limit]
    except Exception:
        return ""


def _atomic_json_dump(path: str, data: dict):
    tmp_path = f"{path}.tmp.{os.getpid()}.{threading.get_ident()}"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)
    os.replace(tmp_path, path)


def _save_wb_login_debug(page, reason: str) -> dict:
    """Save the current WB login page for anti-bot/debug inspection."""
    debug_dir = os.path.join(config.DATA_DIR, "wb_login_debug")
    os.makedirs(debug_dir, mode=0o700, exist_ok=True)
    os.chmod(debug_dir, 0o700)

    safe_reason = re.sub(r"[^a-zA-Z0-9_-]+", "_", reason).strip("_")[:40] or "error"
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    base = os.path.join(debug_dir, f"{stamp}_{safe_reason}")
    html_path = base + ".html"
    screenshot_path = base + ".png"

    result = {
        "html": html_path,
        "screenshot": screenshot_path,
        "url": "",
        "title": "",
        "body": "",
    }

    try:
        result["url"] = page.url
    except Exception:
        pass
    try:
        result["title"] = page.title()
    except Exception:
        pass
    try:
        result["body"] = _safe_body_text(page, 1600)
    except Exception:
        pass
    try:
        fd = os.open(html_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(page.content())
    except Exception as e:
        logger.warning("WB login debug HTML save failed: %s", e)
        result["html"] = ""
    try:
        page.screenshot(path=screenshot_path, full_page=True)
        os.chmod(screenshot_path, 0o600)
    except Exception as e:
        logger.warning("WB login debug screenshot save failed: %s", e)
        result["screenshot"] = ""

    logger.info(
        "WB login debug saved: reason=%s url=%s title=%s html=%s screenshot=%s",
        reason,
        urlsplit(result["url"]).hostname,
        result["title"],
        result["html"],
        result["screenshot"],
    )
    return result


def _save_wb_session_from_context(ctx, page, captured=None) -> dict:
    from wb_session_runtime import _save_session
    job = _wb_login_target.get()
    if job and job.cancel_event.is_set():
        raise RuntimeError("Вход отменён.")
    return _save_session(ctx, page, session_id=job.session_id if job else None, captured=captured,
                         cancelled=job.cancel_event.is_set if job else None)


def _wb_context_has_auth_tokens(ctx, page, bound_phone=None, *, capture=None) -> tuple[bool, dict]:
    cookies_list = ctx.cookies()
    cookies = {c["name"]: c["value"] for c in cookies_list}
    ls_data = page.evaluate("""() => {
        var d = {};
        for (var i = 0; i < localStorage.length; i++) {
            var k = localStorage.key(i);
            d[k] = localStorage.getItem(k);
        }
        return d;
    }""")
    from wb_session_runtime import login_material
    job = _wb_login_target.get()
    ready, checks = login_material(page, cookies, ls_data, job.phone if job and job.session_id else bound_phone)
    if ready and capture is not None and job and job.session_id:
        capture.update(cookies=cookies_list, storage=ls_data, url=page.url)
    return ready, checks


def _complete_wb_login(ctx, page, job, status_cb, *, timeout=120, poll_ms=1000):
    """Finish WB.ID consent/redirect before reading the storefront credentials."""
    from playwright.sync_api import Error as BrowserError

    account_selected = consent_accepted = False
    checks = {}
    last_stage = None
    storefront_since = None
    account_checked = False
    http_errors = []
    captured = {}

    def response_received(response):
        host = urlsplit(response.url).hostname
        if host in ("id.wb.ru", "www.wildberries.ru", "wildberries.ru") and response.status >= 400:
            http_errors.append({"host": host, "status": response.status})
            del http_errors[:-8]

    page.on("response", response_received)
    started = time.monotonic()
    try:
        while time.monotonic() - started < timeout:
            if job.cancel_event.is_set():
                raise WbLoginError("cancelled")
            ready = False
            try:
                host = urlsplit(page.url).hostname
                body = _safe_body_text(page, 5000).lower()
                if any(phrase in body for phrase in ("неверный код", "неправильный код", "код неверен",
                                                     "код недействителен", "срок действия кода истёк", "срок действия кода истек")):
                    raise WbLoginError("code_rejected")
                if host in ("www.wildberries.ru", "wildberries.ru"):
                    ready, checks = _wb_context_has_auth_tokens(ctx, page, capture=captured)
                    stage = "storefront_tokens"
                    if last_stage != stage:
                        storefront_since = time.monotonic()
                elif host == "id.wb.ru":
                    stage = "wbid_redirect"
                    action = _wb_saved_login_action(page, account_selected=account_selected,
                                                   consent_accepted=consent_accepted)
                    if action:
                        name, button = action
                        status_cb("👤 Подтверждаю аккаунт WB.ID…" if name == "account" else
                                  "✅ Подтверждаю доступ Wildberries к WB.ID…")
                        button.click(timeout=10000)
                        account_selected |= name == "account"
                        consent_accepted |= name == "consent"
                        stage = "wbid_" + name
                else:
                    stage = "redirect"
                if stage != last_stage:
                    logger.info("WB login completion: stage=%s host=%s", stage, host)
                    last_stage = stage
            except BrowserError:
                if page.is_closed():
                    raise
                # Navigation can destroy the document while reading it.
                stage = "navigation"
            if ready:
                status_cb("💾 Авторизация завершена. Проверяю и сохраняю сессию WB…")
                return _save_wb_session_from_context(ctx, page, captured)
            # After a completed WB.ID redirect the homepage can stay open
            # indefinitely. Check the actual account once in this same browser.
            if (stage == "storefront_tokens" and not account_checked
                    and time.monotonic() - storefront_since >= _WB_ACCOUNT_CHECK_DELAY
                    and checks.get("sys_auth") not in ("", "unauth", None)
                    and all(checks.get(key) for key in ("bearer", "wbaas", "wbauid"))
                    and urlsplit(page.url).path in ("", "/")):
                from wb_health import is_antibot_response
                if is_antibot_response(None, body) or any(
                        e["status"] in ANTIBOT_HTTP_STATUSES | RATE_LIMIT_HTTP_STATUSES | {401}
                        for e in http_errors):
                    raise WbLoginError("account_unavailable")
                account_checked = True
                status_cb("WB открыл сайт после кода. Проверяю личный кабинет в этом же браузере…")
                try:
                    account = page.goto("https://www.wildberries.ru/lk", timeout=30000,
                                        wait_until="domcontentloaded")
                except BrowserError as error:
                    raise WbLoginError("account_unavailable") from error
                if not account or not account.ok or is_antibot_response(account.status, _safe_body_text(page)):
                    raise WbLoginError("account_unavailable")
            page.wait_for_timeout(poll_ms)
        if last_stage == "storefront_tokens" and checks.get("bearer"):
            raise WbLoginError("storefront_incomplete")
        raise WbLoginError("completion_timeout")
    except Exception as error:
        if isinstance(error, BrowserError) and page.is_closed():
            raise WbLoginError("browser_closed") from error
        reason = error.reason if isinstance(error, WbLoginError) else type(error).__name__
        logger.warning("WB login completion failed: reason=%s host=%s account_selected=%s consent_accepted=%s checks=%s http_errors=%s",
                       reason, urlsplit(page.url).hostname, account_selected, consent_accepted,
                       {key: bool(value) for key, value in checks.items()}, http_errors)
        if not job.cancel_event.is_set() and not page.is_closed():
            _save_wb_login_debug(page, reason)
        raise
    finally:
        page.remove_listener("response", response_received)


def _start_wb_virtual_display() -> tuple[subprocess.Popen | None, str | None]:
    """Start a private Xvfb display so Playwright can use non-headless Chromium."""
    base_display = 200 + (os.getpid() % 1000)
    for display_number in range(base_display, base_display + 20):
        process = subprocess.Popen(
            [
                "Xvfb",
                f":{display_number}",
                "-screen", "0", "1920x1080x24",
                "-nolisten", "tcp",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        time.sleep(0.2)
        if process.poll() is None:
            return process, f":{display_number}"
    return None, None


def _stop_wb_virtual_display(process: subprocess.Popen | None):
    if not process or process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=3)
    except subprocess.TimeoutExpired:
        process.kill()


def _load_clean_wb_login_state(path: str) -> dict | None:
    """Keep WB.ID authorization while dropping persisted anti-bot challenge state."""
    try:
        with open(path, encoding="utf-8") as f:
            state = json.load(f)
    except Exception:
        return None

    return _clean_wb_login_state(state)


def _clean_wb_login_state(state):
    allowed_cookie_names = {
        "wbid-refresh",
        "wbid-validation-key",
        "device_id",
        "_wbauid",
    }
    cookies = [
        cookie
        for cookie in state.get("cookies", [])
        if cookie.get("name") in allowed_cookie_names
        and str(cookie.get("domain", "")).lstrip(".") == "id.wb.ru"
    ]

    origins = []
    for origin in state.get("origins", []):
        if origin.get("origin") != "https://id.wb.ru":
            continue
        local_storage = [
            item
            for item in origin.get("localStorage", [])
            if item.get("name") == "wbIdAccessToken"
        ]
        if local_storage:
            origins.append({"origin": "https://id.wb.ru", "localStorage": local_storage})

    if not cookies and not origins:
        return None
    return {"cookies": cookies, "origins": origins}


def _run_wb_session_login_sync(phone: str, job: WbSessionJob, status_cb) -> dict:
    import fcntl
    token = _wb_login_target.set(job)
    try:
        if job and job.session_id:
            with wb_sessions.lock("slot_" + job.session_id, blocking=False):
                return _run_wb_session_login_unlocked(phone, job, status_cb)
        with open(os.path.join(config.DATA_DIR, "wb_session_refresh.lock"), "a+") as lock:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX)
            return _run_wb_session_login_unlocked(phone, job, status_cb)
    finally:
        _wb_login_target.reset(token)


def _run_wb_session_login_unlocked(phone: str, job: WbSessionJob,
                                  status_cb) -> dict:
    """Run WB buyer login in a blocking Playwright thread."""
    from playwright.sync_api import sync_playwright

    if job.session_id and wb_sessions.snapshot(job.session_id).get("phone") != phone:
        raise RuntimeError("Номер не совпадает с привязкой сессии. Откройте список заново.")
    status_cb("🖥 Запускаю полноценный Chromium для входа WB...")
    virtual_display, display = _start_wb_virtual_display()
    if not display:
        raise RuntimeError("Не удалось запустить виртуальный экран Xvfb для Chromium.")

    ctx = None
    try:
        with sync_playwright() as p:
            launch_env = {**os.environ, "DISPLAY": display}
            browser = p.chromium.launch(
                headless=False,
                args=["--disable-blink-features=AutomationControlled"],
                env=launch_env,
            )
            try:
                context_args = {
                    "user_agent": WB_BROWSER_USER_AGENT,
                    "viewport": {"width": 1920, "height": 1080},
                    "locale": "ru-RU",
                    "timezone_id": "Europe/Moscow",
                }
                # An explicit button press requests a fresh code for the bound
                # phone. Background WB.ID restoration remains in the monitor.
                ctx = browser.new_context(**context_args)
                ctx.add_init_script(
                    'Object.defineProperty(navigator, "webdriver", {get: () => undefined});'
                )
                page = ctx.new_page()
                status_cb("🌐 Открываю страницу входа WB...")
                page.goto("https://www.wildberries.ru/", timeout=30000)
                page.wait_for_timeout(3000)
                page.goto("https://www.wildberries.ru/security/login", timeout=30000)

                status_cb("🛡 Ожидаю завершения проверки браузера WB...")
                phone_selector = (
                    'input[name="phoneNumber"]:not([type="radio"]), '
                    'input[data-test-id="field_phone_input"], '
                    'input#wb-phone-number'
                )
                phone_ready = False
                wait_started = time.time()
                last_status_at = 0.0
                while time.time() - wait_started < 300:
                    if job.cancel_event.is_set():
                        raise RuntimeError("Обновление отменено.")
                    try:
                        if page.locator(phone_selector).first.is_visible():
                            phone_ready = True
                            break
                    except Exception:
                        pass
                    elapsed = time.time() - wait_started
                    if elapsed - last_status_at >= 60:
                        status_cb(
                            f"🛡 WB всё ещё проверяет браузер ({int(elapsed)} сек). "
                            "Chromium остаётся открытым."
                        )
                        last_status_at = elapsed
                    page.wait_for_timeout(2000)

                if not phone_ready:
                    current_url = page.url
                    title = page.title()
                    body = _safe_body_text(page, 1600)
                    debug = _save_wb_login_debug(page, "wait_phone_input")
                    raise RuntimeError(
                        "WB не показал поле ввода телефона за 5 минут. "
                        f"URL={debug.get('url') or current_url}; title={title!r}. "
                        f"Debug: html={debug.get('html') or '-'}, "
                        f"screenshot={debug.get('screenshot') or '-'}. "
                        f"Текст страницы: {body[:500]}"
                    )

                status_cb("✅ Проверка браузера пройдена. Ввожу номер телефона...")

                if job.cancel_event.is_set():
                    raise RuntimeError("Обновление отменено.")

                phone_input = page.locator(phone_selector).first
                phone_value = phone
                try:
                    input_id = phone_input.get_attribute("id") or ""
                    data_test_id = phone_input.get_attribute("data-test-id") or ""
                    if input_id == "wb-phone-number" or data_test_id == "field_phone_input":
                        phone_value = phone[1:] if len(phone) == 11 and phone.startswith("7") else phone
                except Exception:
                    pass
                phone_input.fill(phone_value)
                page.wait_for_timeout(800)

                rendered_phone = phone_input.input_value()
                status_cb(f"📱 Номер введён: <b>{escape(rendered_phone)}</b>")

                button = _visible_button_by_text(page, "Получить")
                if not button:
                    debug = _save_wb_login_debug(page, "no_get_code_button")
                    raise RuntimeError(
                        "Не нашёл кнопку «Получить код» на странице WB. "
                        f"Debug: html={debug.get('html') or '-'}, "
                        f"screenshot={debug.get('screenshot') or '-'}."
                    )
                button.click()

                status_cb("📨 Запрашиваю код WB...")
                code_screen = False
                last_text = ""
                for _ in range(90):
                    if job.cancel_event.is_set():
                        raise RuntimeError("Обновление отменено.")
                    page.wait_for_timeout(1000)
                    last_text = _safe_body_text(page, 1600)
                    if "Некорректный формат номера" in last_text:
                        raise RuntimeError(
                            "WB отклонил номер как некорректный. "
                            "Попробуй формат +7 999 123-45-67 или 79991234567."
                        )
                    if (
                        "Откройте уведомление" in last_text
                        or "Вам пришло уведомление" in last_text
                        or page.query_selector('input[inputmode="numeric"]')
                        or page.query_selector('input[data-test-id="field_code_input"]')
                    ):
                        code_screen = True
                        break

                if not code_screen:
                    debug = _save_wb_login_debug(page, "no_code_screen")
                    raise RuntimeError(
                        "WB не открыл экран ввода кода. Последний текст страницы: "
                        + last_text[:500]
                        + f" Debug: html={debug.get('html') or '-'}, "
                        + f"screenshot={debug.get('screenshot') or '-'}."
                    )

                status_cb(
                    "✅ WB запросил код. Проверь уведомления по значку «колокольчик» в приложении "
                    "или на сайте Wildberries под этим номером. Если WB выбрал SMS, проверь сообщения. "
                    "Введи 6 цифр в этом боте. Браузер остаётся открытым 15 минут."
                )

                if not job.code_event.wait(timeout=900):
                    raise RuntimeError("Истёк 15-минутный таймаут ожидания кода WB.")
                if job.cancel_event.is_set():
                    raise RuntimeError("Обновление отменено.")

                code = job.code
                status_cb("🔐 Ввожу код WB...")

                dedicated_code_inputs = page.query_selector_all(
                    'input[data-test-id="field_code_input"]'
                )
                if dedicated_code_inputs:
                    dedicated_code_inputs[0].click()
                    page.keyboard.type(code, delay=120)
                else:
                    code_inputs = page.query_selector_all('input[inputmode="numeric"]')
                    if not code_inputs:
                        code_inputs = page.query_selector_all('input[type="tel"]')
                    if not code_inputs:
                        code_inputs = page.query_selector_all('input[type="number"]')

                    if len(code_inputs) >= 4:
                        for i, ch in enumerate(code):
                            if i < len(code_inputs):
                                code_inputs[i].fill(ch)
                                page.wait_for_timeout(100)
                    elif len(code_inputs) == 1:
                        code_inputs[0].fill(code)
                    else:
                        page.keyboard.type(code, delay=120)

                status_cb("⏳ Завершаю вход WB.ID и ожидаю подтверждения авторизации…")
                return _complete_wb_login(ctx, page, job, status_cb)
            finally:
                browser.close()
    finally:
        _stop_wb_virtual_display(virtual_display)


def _verify_current_wb_session_sync() -> tuple[int, int]:
    """Return (HTTP status, products count) for current proxy_positions auth."""
    from curl_cffi import requests as curl_requests
    import proxy_positions

    proxy_positions._load_token_cache()
    proxy_positions._load_wb_session()
    headers = proxy_positions._build_headers("__direct__", with_bearer=True)
    params = {
        "ab_testing": "false",
        "appType": "1",
        "curr": "rub",
        "dest": config.WB_DEST,
        "hide_dflags": "131072",
        "hide_dtype": "10;14",
        "inheritFilters": "false",
        "lang": "ru",
        "query": "трусы женские",
        "resultset": "catalog",
        "sort": "popular",
        "spp": "31",
        "suppressSpellcheck": "false",
        "limit": "300",
        "page": "1",
    }
    resp = curl_requests.get(
        proxy_positions.SEARCH_URL,
        params=params,
        headers=headers,
        impersonate=WB_CURL_IMPERSONATE,
        timeout=10,
    )
    if resp.status_code != 200:
        return resp.status_code, 0
    products_count = len(resp.json().get("products", []))
    if products_count <= 0:
        return 200, 0

    session = curl_requests.Session(impersonate=WB_CURL_IMPERSONATE)
    try:
        parsed = proxy_positions._fetch_keyword_sync(
            "",
            params["query"],
            0,
            int(config.WB_DEST),
            session,
        )
    finally:
        session.close()
    if parsed.get("error"):
        return parsed.get("status_code") or 599, products_count

    return resp.status_code, products_count


async def _run_wb_session_job(uid: int, job: WbSessionJob):
    loop = asyncio.get_running_loop()
    def status(text):
        _schedule_status(loop, job.chat_id, text)
    try:
        result = await asyncio.to_thread(_run_wb_session_login_sync, job.phone, job, status)
        value = wb_sessions.snapshot(job.session_id)
        await bot.send_message(job.chat_id,
            "✅ <b>Сессия " + escape(_wb_session_label(value)) + " сохранена и проверена</b>\n\n"
            "Вход готов к работе. Статус доступен в разделе «WB-сессии».", parse_mode="HTML")
    except BlockingIOError:
        await bot.send_message(job.chat_id, "Эта сессия уже обслуживается. Повторите немного позже.")
    except WbAntibotError as error:
        logger.warning("WB session update failed: reason=search_rejected status=%s", error.status_code)
        await bot.send_message(job.chat_id,
            "⚠️ WB открыл сайт после ввода кода, но отклонил проверку поиска. "
            "Новый вход не опубликован. Прежняя авторизация сохранена.")
    except WbLoginError as error:
        logger.warning("WB session update failed: reason=%s", error.reason)
        await bot.send_message(job.chat_id,
            "⚠️ " + str(error) + "\nНовый вход не опубликован. Прежняя авторизация сохранена.")
    except Exception as error:
        logger.warning("WB session update failed: %s", type(error).__name__)
        await bot.send_message(job.chat_id,
            "⚠️ Новый вход не опубликован. Прежняя авторизация сохранена.\n"
            "Проверьте код или повторите вход позже. Причина: " + escape(type(error).__name__))
    finally:
        if _wb_session_jobs.get(uid) is job:
            _wb_session_jobs.pop(uid, None)


# --- /start ---

@router.message(Command("start"))
async def cmd_start(message: Message, state: FSMContext):
    await state.clear()
    await answer_inline_screen(message, MAIN_MENU_TEXT, main_kb())


@router.callback_query(F.data == "menu_main")
async def show_main_menu(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await callback.answer()
    await callback.message.answer(
        MAIN_MENU_TEXT,
        parse_mode="HTML",
        reply_markup=main_kb(),
    )


# --- FSM handlers (must be registered BEFORE the generic number handler) ---

@router.message(SetInterval.waiting_value, ~F.text.in_(MENU_TEXTS))
async def set_interval_process(message: Message, state: FSMContext):
    uid = message.from_user.id
    try:
        value = int(message.text.strip())
        if value < 1:
            raise ValueError
    except ValueError:
        await message.answer("Введи положительное число.")
        return

    db.set_setting(uid, "interval_minutes", str(value))
    reschedule_parser()
    await message.answer(f"✅ Интервал: {value} мин", reply_markup=main_kb())
    await state.clear()


@router.message(SetDepth.waiting_value, ~F.text.in_(MENU_TEXTS))
async def set_depth_process(message: Message, state: FSMContext):
    uid = message.from_user.id
    try:
        value = int(message.text.strip())
        if value < 1 or value > 10:
            raise ValueError
    except ValueError:
        await message.answer("Введи число от 1 до 10.")
        return

    db.set_setting(uid, "pages_depth", str(value))
    await message.answer(f"✅ Глубина: {value} стр. ({value * 100} позиций)", reply_markup=main_kb())
    await state.clear()


@router.message(SetAlertThreshold.waiting_value, ~F.text.in_(MENU_TEXTS))
async def set_threshold_process(message: Message, state: FSMContext):
    uid = message.from_user.id
    try:
        value = int(message.text.strip())
        if value < 0:
            raise ValueError
    except ValueError:
        await message.answer("Введи положительное число.")
        return

    data = await state.get_data()
    db.set_alert_threshold(uid, data["alert_type"], value)
    await message.answer(f"✅ Порог установлен: {value}", reply_markup=main_kb())
    await state.clear()


@router.message(AddArticle.waiting_sku, ~F.text.in_(MENU_TEXTS))
async def add_article_fsm(message: Message, state: FSMContext):
    uid = message.from_user.id
    sku = message.text.strip()
    if not sku.isdigit() or len(sku) < 5:
        await message.answer("Введи артикул (число, минимум 5 цифр).")
        return
    try:
        await message.delete()
    except Exception:
        pass
    result = db.add_article(uid, sku)
    article = db.get_article_by_sku(uid, sku)
    art_id = article["id"] if article else 0
    if result:
        await message.answer(
            f"✅ Артикул <b>{sku}</b> добавлен.",
            parse_mode="HTML",
            reply_markup=article_actions_kb(art_id),
        )
    else:
        await message.answer(
            f"Артикул {sku} уже существует.",
            reply_markup=article_actions_kb(art_id),
        )
    await state.clear()


@router.message(UpdateWbSession.waiting_phone, ~F.text.in_(MENU_TEXTS))
async def wb_session_phone_process(message: Message, state: FSMContext):
    uid = message.from_user.id
    if not db.is_owner(uid):
        await message.answer("⛔ Обновлять WB-сессию может только владелец бота.")
        await state.clear()
        return

    phone = _normalize_ru_phone(message.text)
    if not phone:
        await message.answer(
            "Введи российский номер в одном из форматов:\n"
            "<code>9159166999</code>\n"
            "<code>89159166999</code>\n"
            "<code>+7 915 916-69-99</code>",
            parse_mode="HTML",
        )
        return

    selected = (await state.get_data()).get("session_id")
    if not selected or not wb_sessions.snapshot(selected).get("id"):
        await state.clear()
        await message.answer("Откройте раздел «WB-сессии» и выберите сессию.")
        return
    await _start_wb_phone_login(message, state, uid, selected, phone)


async def _start_wb_phone_login(message, state, uid, selected, phone):
    if _wb_session_jobs.get(uid):
        await message.answer("Дождитесь текущего входа или отмените его.")
        return
    try:
        phone = wb_sessions.bind_phone(selected, phone)
    except (ValueError, BlockingIOError) as error:
        text = str(error) if isinstance(error, ValueError) else "Эта сессия уже обслуживается. Повторите позже."
        await message.answer(text)
        return
    job = WbSessionJob(phone=phone, chat_id=message.chat.id, session_id=selected)
    _wb_session_jobs[uid] = job
    await state.set_state(UpdateWbSession.waiting_code)
    await state.update_data(session_id=selected, phone=phone)
    task = asyncio.create_task(_run_wb_session_job(uid, job))
    job.task = task
    _background_tasks.add(task)
    task.add_done_callback(_background_tasks.discard)

    await message.answer(
        "▶️ <b>Запускаю обновление WB-сессии</b>\n\n"
        f"Номер: <b>{escape(_format_ru_phone(phone))}</b>\n\n"
        "Запрашиваю код для сохранённого номера. Когда WB пришлёт его в приложение или SMS, "
        "отправь сюда 6 цифр.",
        parse_mode="HTML",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="Отменить", callback_data="wb_session_cancel")],
        ]),
    )


@router.message(UpdateWbSession.waiting_code, ~F.text.in_(MENU_TEXTS))
async def wb_session_code_process(message: Message, state: FSMContext):
    uid = message.from_user.id
    if not db.is_owner(uid):
        await state.clear()
        return
    code = _validate_wb_code(message.text)
    if not code:
        await message.answer("Код должен состоять из 6 цифр. Пришли код ещё раз.")
        return

    job = _wb_session_jobs.get(uid)
    if not job:
        await message.answer("Активного обновления WB-сессии нет. Запусти обновление заново.")
        await state.clear()
        return

    try:
        await message.delete()
    except Exception:
        pass

    job.code = code
    job.code_event.set()
    await message.answer("✅ Код получен, передаю его WB...")
    await state.clear()


@router.message(AddQuery.waiting_query, ~F.text.in_(MENU_TEXTS))
async def add_query_process(message: Message, state: FSMContext):
    uid = message.from_user.id
    data = await state.get_data()
    art_id = data.get("art_id")
    article = db.get_article_by_id(uid, art_id) if art_id else None
    if not article:
        await message.answer("Артикул не найден.")
        await state.clear()
        return

    sku = article["sku"]
    lines = [line.strip() for line in message.text.split("\n") if line.strip()]
    added = 0
    for line in lines:
        if db.add_query(uid, article["id"], line):
            added += 1

    await message.answer(
        f"✅ Добавлено {added} запросов для {escape(sku)}.",
        parse_mode="HTML",
        reply_markup=article_actions_kb(article["id"]),
    )
    await state.clear()


# --- Articles ---

@router.message(F.text == "📋 Артикулы")
async def show_articles(message: Message, state: FSMContext):
    await state.clear()
    uid = message.from_user.id
    try:
        await message.delete()
    except Exception:
        pass
    try:
        arts = db.get_articles(uid)
        if not arts:
            await message.answer(
                "Артикулов нет.\n\nОтправь артикул (число) чтобы добавить,\n"
                "или загрузи XLSX файл.",
            )
            return
        text = "📋 <b>Артикулы:</b>\n\n"
        for a in arts:
            queries = db.get_queries(uid, a["id"])
            name = a.get("name") or ""
            if name:
                text += f"• <b>{a['sku']}</b> — {escape(name)} ({len(queries)} запросов)\n"
            else:
                text += f"• <b>{a['sku']}</b> — {len(queries)} запросов\n"
        text += "\n✏️ <i>Переименовать</i> — добавить название артикулу"
        await message.answer(text, parse_mode="HTML", reply_markup=articles_kb(uid, arts))
    except Exception as e:
        logger.error(f"show_articles error: {e}")
        await message.answer("⚠️ Ошибка. Попробуй ещё раз.", reply_markup=main_kb())


@router.callback_query(F.data == "add_article")
async def add_article_start(callback: CallbackQuery, state: FSMContext):
    uid = callback.from_user.id
    await state.set_state(AddArticle.waiting_sku)
    await callback.message.answer("Введи артикул (число):")
    await callback.answer()


@router.callback_query(F.data.startswith("art_"))
async def select_article(callback: CallbackQuery):
    uid = callback.from_user.id
    art_id = int(callback.data.replace("art_", ""))
    article = db.get_article_by_id(uid, art_id)
    if not article:
        await callback.answer("Артикул не найден")
        return
    sku = article["sku"]
    name = article.get("name") or ""
    queries = db.get_queries(uid, article["id"])
    text = f"📦 Артикул: <b>{escape(sku)}</b>\n"
    if name:
        text += f"📝 Название: <b>{escape(name)}</b>\n"
    text += f"📋 Запросов: {len(queries)}"
    if queries:
        text += "\n\n"
        for q in queries[:20]:
            text += f"• {escape(q['query'])}\n"
        if len(queries) > 20:
            text += f"... и ещё {len(queries) - 20}\n"
    await callback.message.edit_text(text, parse_mode="HTML", reply_markup=article_actions_kb(art_id))


@router.callback_query(F.data == "rename_pick")
async def rename_pick(callback: CallbackQuery):
    uid = callback.from_user.id
    await callback.answer()
    arts = db.get_articles(uid)
    if not arts:
        await callback.message.edit_text("Нет артикулов для переименования.")
        return
    buttons = []
    for a in arts:
        name = a.get("name") or ""
        label = f"{a['sku']} — {name}" if name else a['sku']
        buttons.append([InlineKeyboardButton(text=label, callback_data=f"rename_{a['id']}")])
    buttons.append([InlineKeyboardButton(text="⬅️ Назад", callback_data="go_articles")])
    await callback.message.edit_text(
        "✏️ Выбери артикул для переименования:",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons),
    )


@router.callback_query(F.data.startswith("rename_"))
async def rename_article_start(callback: CallbackQuery, state: FSMContext):
    art_id = int(callback.data.replace("rename_", ""))
    await state.set_state(RenameArticle.waiting_name)
    await state.update_data(article_id=art_id)
    await callback.message.answer("✏️ Введи название для этого артикула:")
    await callback.answer()


@router.message(RenameArticle.waiting_name, ~F.text.in_(MENU_TEXTS))
async def rename_article_process(message: Message, state: FSMContext):
    uid = message.from_user.id
    name = message.text.strip()
    if len(name) > 100:
        await message.answer("Слишком длинное название (макс. 100 символов).")
        return
    data = await state.get_data()
    art_id = data["article_id"]
    db.update_article_name(uid, art_id, name)
    article = db.get_article_by_id(uid, art_id)
    sku = article["sku"] if article else "?"
    await message.answer(
        f"✅ Артикул <b>{sku}</b> переименован в <b>{escape(name)}</b>",
        parse_mode="HTML",
        reply_markup=article_actions_kb(art_id),
    )
    await state.clear()


# Add article by sending a number (only when NOT in FSM state)
@router.message(F.text.regexp(r"^\d{5,15}$"), StateFilter(None))
async def add_article_by_number(message: Message):
    uid = message.from_user.id
    sku = message.text.strip()
    result = db.add_article(uid, sku)
    article = db.get_article_by_sku(uid, sku)
    art_id = article["id"] if article else 0
    if result:
        await message.answer(
            f"✅ Артикул <b>{sku}</b> добавлен.\n\n"
            f"Теперь добавь поисковые запросы или загрузи XLSX.",
            parse_mode="HTML",
            reply_markup=article_actions_kb(art_id),
        )
    else:
        await message.answer(
            f"Артикул {sku} уже существует.",
            reply_markup=article_actions_kb(art_id),
        )


@router.callback_query(F.data.startswith("delart_"))
async def delete_article(callback: CallbackQuery):
    uid = callback.from_user.id
    art_id = int(callback.data.replace("delart_", ""))
    article = db.get_article_by_id(uid, art_id)
    sku = article["sku"] if article else "?"
    db.remove_article_by_id(uid, art_id)
    await callback.message.edit_text(f"🗑 Артикул {escape(sku)} удалён.", parse_mode="HTML")
    await callback.answer()


# --- Queries ---

def _build_queries_view(uid: int, art_id: int) -> tuple[str, InlineKeyboardMarkup]:
    """Build text and keyboard for queries list."""
    article = db.get_article_by_id(uid, art_id)
    sku = article["sku"] if article else "?"
    queries = db.get_queries(uid, art_id) if article else []

    if not queries:
        return (
            f"📋 <b>Запросы для {escape(sku)}:</b>\n\nПусто",
            InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="➕ Добавить запрос", callback_data=f"addq_{art_id}")],
                [InlineKeyboardButton(text="⬅️ Назад", callback_data=f"art_{art_id}")],
            ]),
        )

    text = f"📋 <b>Запросы для {escape(sku)}:</b>\n\n"
    for i, q in enumerate(queries):
        text += f"{i+1}. {escape(q['query'])}\n"

    buttons = []
    for i, q in enumerate(queries):
        row = []
        if i > 0:
            row.append(InlineKeyboardButton(text=f"⬆️ {i+1}", callback_data=f"qup_{q['id']}_{art_id}"))
        row.append(InlineKeyboardButton(text=f"🗑 {i+1}", callback_data=f"delq_{q['id']}_{art_id}"))
        buttons.append(row)
    buttons.append([InlineKeyboardButton(text="➕ Добавить", callback_data=f"addq_{art_id}")])
    buttons.append([InlineKeyboardButton(text="⬅️ Назад", callback_data=f"art_{art_id}")])

    return text, InlineKeyboardMarkup(inline_keyboard=buttons)


@router.callback_query(F.data.startswith("queries_"))
async def show_queries(callback: CallbackQuery):
    uid = callback.from_user.id
    art_id = int(callback.data.replace("queries_", ""))
    if not db.get_article_by_id(uid, art_id):
        await callback.answer("Артикул не найден")
        return

    text, kb = _build_queries_view(uid, art_id)
    try:
        await callback.message.edit_text(text, parse_mode="HTML", reply_markup=kb)
    except Exception:
        await bot.send_message(callback.message.chat.id, text, parse_mode="HTML", reply_markup=kb)


async def _refresh_queries(callback: CallbackQuery, art_id: int):
    """Delete old message and send fresh queries list."""
    uid = callback.from_user.id
    chat_id = callback.message.chat.id
    try:
        await callback.message.delete()
    except Exception:
        pass

    text, kb = _build_queries_view(uid, art_id)
    await bot.send_message(chat_id, text, parse_mode="HTML", reply_markup=kb)


@router.callback_query(F.data.startswith("qup_"))
async def move_query_up(callback: CallbackQuery):
    uid = callback.from_user.id
    parts = callback.data.split("_")
    query_id = int(parts[1])
    art_id = int(parts[2])
    db.swap_query_order(uid, query_id, "up")
    await callback.answer("Перемещено")
    await _refresh_queries(callback, art_id)


@router.callback_query(F.data.startswith("delq_"))
async def delete_query(callback: CallbackQuery):
    uid = callback.from_user.id
    parts = callback.data.split("_")
    query_id = int(parts[1])
    art_id = int(parts[2])
    db.remove_query(uid, query_id)
    await callback.answer("Запрос удалён")
    await _refresh_queries(callback, art_id)


@router.callback_query(F.data.startswith("addq_"))
async def add_query_start(callback: CallbackQuery, state: FSMContext):
    art_id = int(callback.data.replace("addq_", ""))
    article = db.get_article_by_id(callback.from_user.id, art_id)
    sku = article["sku"] if article else "?"
    await state.set_state(AddQuery.waiting_query)
    await state.update_data(sku=sku, art_id=art_id)
    await callback.message.answer(
        f"Введи поисковые запросы для <b>{escape(sku)}</b>.\n"
        "Каждый запрос с новой строки:",
        parse_mode="HTML",
    )
    await callback.answer()


# --- XLSX Upload ---

@router.message(F.text == "📂 Загрузить XLSX")
async def xlsx_prompt(message: Message, state: FSMContext):
    await state.clear()
    uid = message.from_user.id
    try:
        await message.delete()
    except Exception:
        pass
    await message.answer(
        "📂 Отправь <b>.xlsx</b> файл.\n\n"
        "Формат:\n"
        "• Столбец A — артикул\n"
        "• Столбец B — поисковый запрос",
        parse_mode="HTML",
    )


@router.message(F.document)
async def handle_document(message: Message):
    uid = message.from_user.id
    doc = message.document
    if not doc.file_name or not doc.file_name.endswith(".xlsx"):
        await message.answer("Нужен файл .xlsx")
        return

    with tempfile.NamedTemporaryFile(suffix=".xlsx", delete=False) as tmp:
        tmp_path = tmp.name

    try:
        await bot.download(doc, destination=tmp_path)
        result = xlsx_loader.load_from_xlsx(uid, tmp_path)

        text = "📂 <b>Загрузка завершена:</b>\n\n"
        text += f"✅ Добавлено: {len(result['added'])}\n"
        text += f"⏭ Пропущено (дубли): {len(result['skipped'])}\n"

        if result["added"]:
            skus = sorted(set(sku for sku, _ in result["added"]))
            text += f"\nАртикулы: {', '.join(skus)}"

        await message.answer(text, parse_mode="HTML", reply_markup=main_kb())
    except Exception as e:
        logger.error(f"XLSX load error: {e}")
        await message.answer("Ошибка при загрузке файла.")
    finally:
        if os.path.exists(tmp_path):
            os.unlink(tmp_path)


# --- Parsing ---

def _build_search_view(uid: int) -> tuple[str, InlineKeyboardMarkup]:
    arts = db.get_articles(uid)
    buttons = []
    for a in arts:
        qcount = len(db.get_queries(uid, a["id"]))
        label = f"{a['sku']} — {a['name']}" if a.get("name") else a["sku"]
        buttons.append([InlineKeyboardButton(
            text=f"🔍 {label} ({qcount} запр.)",
            callback_data=f"evirma_{a['id']}",
        )])
    if arts:
        buttons.append([InlineKeyboardButton(text="🔍 Проверить ВСЕ", callback_data="evirma_all")])
        text = "🔍 <b>Поиск</b>\n\nВыбери артикул для проверки:"
    else:
        text = "🔍 <b>Поиск</b>\n\nНет артикулов для проверки."
    return text, InlineKeyboardMarkup(inline_keyboard=buttons)


@router.callback_query(F.data == "menu_search")
async def show_search_menu(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await callback.answer()
    text, kb = _build_search_view(callback.from_user.id)
    await callback.message.edit_text(text, parse_mode="HTML", reply_markup=kb)


@router.message(F.text == "Поиск")
async def parse_menu(message: Message, state: FSMContext):
    await state.clear()
    uid = message.from_user.id
    try:
        text, kb = _build_search_view(uid)
        await answer_inline_screen(message, text, kb)
    except Exception as e:
        logger.error(f"parse_menu error: {e}")
        await message.answer("⚠️ Ошибка. Попробуй ещё раз.", reply_markup=main_kb())


@router.callback_query(F.data.startswith("parsepos_"))
async def run_parse_handler(callback: CallbackQuery):
    uid = callback.from_user.id
    target = callback.data.replace("parsepos_", "")
    await callback.answer()

    # Run parsing in background so bot stays responsive
    chat_id = callback.message.chat.id
    msg_id = callback.message.message_id

    try:
        if target == "all":
            await callback.message.edit_text("⏳ Проверяю все артикулы...")
            task = asyncio.create_task(_do_parse_all(uid, chat_id, msg_id))
            _background_tasks.add(task)
            task.add_done_callback(_background_tasks.discard)
        else:
            art_id = int(target)
            article = db.get_article_by_id(uid, art_id)
            if not article:
                await callback.message.edit_text(
                    "Артикул не найден.", reply_markup=section_nav_kb("menu_search")
                )
                return
            sku = article["sku"]
            queries = db.get_queries(uid, article["id"])
            if not queries:
                await callback.message.edit_text(
                    f"У артикула {escape(sku)} нет запросов.",
                    parse_mode="HTML",
                    reply_markup=section_nav_kb("menu_search"),
                )
                return

            pages = int(db.get_setting(uid, "pages_depth") or 3)
            await callback.message.edit_text(
                f"⏳ Проверяю <b>{sku}</b> ({len(queries)} запросов, глубина {pages} стр.)...",
                parse_mode="HTML",
            )
            task = asyncio.create_task(_do_parse_one(uid, chat_id, msg_id, article, queries, pages))
            _background_tasks.add(task)
            task.add_done_callback(_background_tasks.discard)
    except Exception as e:
        logger.error(f"run_parse_handler error: {e}")
        try:
            await callback.message.edit_text(f"⚠️ Ошибка: {e}")
        except Exception:
            pass


async def _do_parse_one(uid: int, chat_id: int, msg_id: int, article: dict, queries: list, pages: int):
    """Background task: parse one article."""
    try:
        sku = article["sku"]
        start = time.time()
        results = await parser.run_parse(uid, article["id"], sku, queries, pages)
        elapsed = time.time() - start
        art_name = article.get("name") or ""
        text = format_results(sku, results, elapsed, name=art_name)
        await bot.edit_message_text(
            text,
            chat_id=chat_id,
            message_id=msg_id,
            parse_mode="HTML",
            reply_markup=section_nav_kb("menu_search"),
        )

        alert_msgs = alerts.check_alerts(uid, article["id"], sku, results)
        for msg in alert_msgs:
            await bot.send_message(chat_id, msg)
    except Exception as e:
        logger.error(f"Parse error: {e}")
        try:
            await bot.edit_message_text(
                f"Ошибка: {e}",
                chat_id=chat_id,
                message_id=msg_id,
                reply_markup=section_nav_kb("menu_search"),
            )
        except Exception:
            pass


async def _do_parse_all(uid: int, chat_id: int, msg_id: int):
    """Background task: parse all articles."""
    try:
        start = time.time()
        all_results = await parser.run_full_parse(uid)
        elapsed = time.time() - start
        if not all_results:
            await bot.edit_message_text("Нет данных для проверки.", chat_id=chat_id, message_id=msg_id)
            return

        text = format_results_all(all_results, elapsed, uid=uid)
        if len(text) <= 4096:
            await bot.edit_message_text(text, chat_id=chat_id, message_id=msg_id, parse_mode="HTML")
        else:
            await bot.edit_message_text(f"{datetime.now().strftime('%H:%M %d.%m')}{_elapsed_str(elapsed)}", chat_id=chat_id, message_id=msg_id)
            for sku, results in all_results.items():
                art = db.get_article_by_sku(uid, sku)
                art_name = art.get("name", "") if art else ""
                part = format_results(sku, results, name=art_name)
                await bot.send_message(chat_id, part, parse_mode="HTML")

        for sku, results in all_results.items():
            article = db.get_article_by_sku(uid, sku)
            if article:
                alert_msgs = alerts.check_alerts(uid, article["id"], sku, results)
                for a_msg in alert_msgs:
                    await bot.send_message(chat_id, a_msg)
    except Exception as e:
        logger.error(f"Parse all error: {e}")
        try:
            await bot.edit_message_text(f"Ошибка: {e}", chat_id=chat_id, message_id=msg_id)
        except Exception:
            pass


def _elapsed_str(elapsed: float = None) -> str:
    if elapsed is None:
        return ""
    if elapsed < 60:
        return f" | {elapsed:.0f} сек"
    return f" | {int(elapsed // 60)}м {int(elapsed % 60)}с"


def _format_sku_block(sku: str, results: list[dict], name: str = "") -> tuple[list[str], int]:
    """Build lines for one SKU block. Returns (lines, error_count)."""
    header = f"{sku} — {name}" if name else sku
    # Сначала собираем строки запросов
    query_lines = []
    errors = 0
    for r in results:
        query = r["query"]
        pos = r["position"]
        if r.get("error"):
            pos_str = "ERR"
            errors += 1
        elif pos is not None:
            pos_str = str(pos)
        else:
            pos_str = "—"
        padding = max(1, 32 - len(query))
        query_lines.append(f"{query}{' ' * padding}│ {pos_str}")
    # Центрируем заголовок по ширине самой длинной строки
    max_width = max((len(line) for line in query_lines), default=38)
    header = header.center(max_width)
    lines = [header, ""] + query_lines
    return lines, errors


def format_results(sku: str, results: list[dict], elapsed: float = None, name: str = "") -> str:
    """Format parse results for single SKU."""
    now = datetime.now().strftime("%H:%M %d.%m")
    text = f"<b>SKU {sku}</b> | {now}{_elapsed_str(elapsed)}\n\n"

    lines, errors = _format_sku_block(sku, results, name)
    text += f"<pre>{chr(10).join(lines)}</pre>"

    if errors:
        text += f"\n⚠️ {errors} запросов не выполнены (WB не ответил)"
    return text


def format_results_all(all_results: dict, elapsed: float = None, uid: int = None) -> str:
    """Format results for ALL articles in one message."""
    now = datetime.now().strftime("%H:%M %d.%m")
    text = f"{now}{_elapsed_str(elapsed)}\n\n"

    all_lines = []
    total_errors = 0
    skus = list(all_results.keys())

    for idx, (sku, results) in enumerate(all_results.items()):
        name = ""
        if uid:
            art = db.get_article_by_sku(uid, sku)
            name = art.get("name", "") if art else ""
        lines, errors = _format_sku_block(sku, results, name)
        all_lines.extend(lines)
        total_errors += errors
        if idx < len(skus) - 1:
            all_lines.append("────────────────────────────┴──────┴──────┘")

    text += f"<pre>{chr(10).join(all_lines)}</pre>"

    if total_errors:
        text += f"\n⚠️ {total_errors} запросов не выполнены (WB не ответил)"
    return text


# --- Organic/Promo positions ---

from queue_worker import position_queue


@router.callback_query(F.data.startswith("evirma_"))
async def run_evirma_handler(callback: CallbackQuery):
    uid = callback.from_user.id
    target = callback.data.replace("evirma_", "")
    await callback.answer()

    chat_id = callback.message.chat.id
    msg_id = callback.message.message_id

    try:
        if target == "all":
            await callback.message.edit_text("⏳ Проверяю все артикулы (Орг/Рекл)...")
            task = asyncio.create_task(_do_evirma_all(uid, chat_id, msg_id))
            _background_tasks.add(task)
            task.add_done_callback(_background_tasks.discard)
        else:
            art_id = int(target)
            article = db.get_article_by_id(uid, art_id)
            if not article:
                await callback.message.edit_text(
                    "Артикул не найден.", reply_markup=section_nav_kb("menu_search")
                )
                return
            sku = article["sku"]
            queries = db.get_queries(uid, article["id"])
            if not queries:
                await callback.message.edit_text(
                    f"У артикула {escape(sku)} нет запросов.",
                    parse_mode="HTML",
                    reply_markup=section_nav_kb("menu_search"),
                )
                return

            await callback.message.edit_text(
                f"⏳ Проверяю <b>{sku}</b> (Орг/Рекл, {len(queries)} запросов)...",
                parse_mode="HTML",
            )
            task = asyncio.create_task(_do_evirma_one(uid, chat_id, msg_id, article, queries))
            _background_tasks.add(task)
            task.add_done_callback(_background_tasks.discard)
    except Exception as e:
        logger.error(f"run_evirma_handler error: {e}")
        try:
            await callback.message.edit_text(
                f"⚠️ Ошибка: {e}", reply_markup=section_nav_kb("menu_search")
            )
        except Exception:
            pass


def _save_evirma_positions(uid: int, article: dict, queries: list, positions: dict):
    """Save valid positions only; transport/access errors must not become missing ranks."""
    for query in queries:
        pos_data = positions.get(query["query"], {})
        if pos_data.get("error"):
            logger.warning(
                "Skipping failed position result in history: sku=%s query=%r state=%s status=%s",
                article.get("sku"),
                query["query"],
                pos_data.get("error_state"),
                pos_data.get("status_code"),
            )
            continue
        promo_pos = pos_data.get("promo_pos")
        db.save_result(
            uid,
            article["id"],
            query["id"],
            promo_pos,
            1 if promo_pos and promo_pos <= 300 else 2,
            job_key=pos_data.get("_job_id"),
        )


def _position_pause_notifier(chat_id: int, msg_id: int, sku: str):
    async def notify(retry_at: float):
        until = datetime.fromtimestamp(retry_at, ZoneInfo("Europe/Moscow")).strftime("%H:%M:%S %d.%m")
        await bot.edit_message_text(
            f"⏳ Проверка {sku} временно приостановлена до {until} МСК.\n"
            "Продолжу автоматически с незавершённых запросов. Повторно нажимать кнопку не нужно.",
            chat_id=chat_id, message_id=msg_id,
        )
    return notify


@bot_priority_job
async def _do_evirma_one(uid: int, chat_id: int, msg_id: int, article: dict, queries: list):
    """Background task: get evirma positions for one article via queue."""
    try:
        sku = article["sku"]
        art_name = article.get("name") or ""
        nm_id = int(sku) if sku.isdigit() else 0

        if not nm_id:
            await bot.edit_message_text(
                f"⚠️ SKU {sku} не числовой — evirma требует nm_id.",
                chat_id=chat_id,
                message_id=msg_id,
                reply_markup=section_nav_kb("menu_search"),
            )
            return

        keywords = [q["query"] for q in queries]

        # Show queue position if there are pending tasks
        pending = position_queue.pending_count
        if pending > 0:
            pos, est = position_queue.queue_info(uid)
            await bot.edit_message_text(
                f"⏳ <b>{sku}</b> в очереди (позиция {pos}, ~{est:.0f} сек)...",
                chat_id=chat_id, message_id=msg_id, parse_mode="HTML"
            )

        start = time.time()
        future = await position_queue.submit(uid, nm_id, keywords, label=sku,
                                             on_pause=_position_pause_notifier(chat_id, msg_id, sku))
        positions = await future
        elapsed = time.time() - start

        _save_evirma_positions(uid, article, queries, positions)

        text = _format_evirma_results(sku, keywords, positions, elapsed, name=art_name)
        await bot.edit_message_text(
            text,
            chat_id=chat_id,
            message_id=msg_id,
            parse_mode="HTML",
            reply_markup=section_nav_kb("menu_search"),
        )
    except Exception as e:
        logger.error(f"Evirma parse error: {e}")
        try:
            await bot.edit_message_text(
                f"Ошибка: {e}",
                chat_id=chat_id,
                message_id=msg_id,
                reply_markup=section_nav_kb("menu_search"),
            )
        except Exception:
            pass


@bot_priority_job
async def _do_evirma_all(uid: int, chat_id: int, msg_id: int):
    """Background task: evirma positions for all articles via queue."""
    try:
        start = time.time()
        arts = db.get_articles(uid)

        # Build the local work list first, then submit one article at a time.
        # If WB rejects one real request, no remaining articles are sent.
        task_infos = []  # (article, queries, keywords)
        for article in arts:
            sku = article["sku"]
            nm_id = int(sku) if sku.isdigit() else 0
            if not nm_id:
                continue
            queries = db.get_queries(uid, article["id"])
            if not queries:
                continue
            keywords = [q["query"] for q in queries]
            task_infos.append((article, queries, keywords))

        if not task_infos:
            await bot.edit_message_text(
                "Нет данных.", chat_id=chat_id, message_id=msg_id,
                reply_markup=section_nav_kb("menu_search"),
            )
            return

        total = len(task_infos)
        await bot.edit_message_text(
            f"⏳ Проверяю {total} артикулов (очередь: {position_queue.pending_count})...",
            chat_id=chat_id, message_id=msg_id
        )

        all_blocks = []
        all_position_sets = []
        futures = [await position_queue.submit(uid, int(article["sku"]), keywords, label=article["sku"],
                   on_pause=_position_pause_notifier(chat_id, msg_id, article["sku"]))
                   for article, queries, keywords in task_infos]
        for i, (article, queries, keywords) in enumerate(task_infos):
            sku = article["sku"]
            art_name = article.get("name") or ""

            # Update status periodically
            if i > 0 and i % 2 == 0:
                try:
                    await bot.edit_message_text(
                        f"⏳ Проверяю {i+1}/{total}...",
                        chat_id=chat_id, message_id=msg_id
                    )
                except Exception:
                    pass

            positions = await futures[i]
            all_position_sets.append(positions)

            lines = _format_evirma_block(sku, keywords, positions, name=art_name)
            all_blocks.append(lines)

            _save_evirma_positions(uid, article, queries, positions)

        elapsed = time.time() - start
        now = datetime.now().strftime("%H:%M %d.%m")

        if not all_blocks:
            await bot.edit_message_text(
                "Нет данных.", chat_id=chat_id, message_id=msg_id,
                reply_markup=section_nav_kb("menu_search"),
            )
            return

        separator = ["────────────────────────────┴──────┴──────┘"]
        all_lines = []
        for i, block in enumerate(all_blocks):
            all_lines.extend(block)
            if i < len(all_blocks) - 1:
                all_lines.extend(separator); all_lines.append("")

        text = f"{now} | {elapsed:.1f}с\n\n<pre>{chr(10).join(all_lines)}</pre>"
        text += _evirma_error_notice(all_position_sets)

        if len(text) > 4000:
            # Split into chunks
            for i, block in enumerate(all_blocks):
                block_text = f"<pre>{chr(10).join(block)}</pre>"
                if i == 0:
                    await bot.edit_message_text(
                        block_text,
                        chat_id=chat_id,
                        message_id=msg_id,
                        parse_mode="HTML",
                        reply_markup=section_nav_kb("menu_search"),
                    )
                else:
                    await bot.send_message(chat_id, block_text, parse_mode="HTML")
            error_notice = _evirma_error_notice(all_position_sets)
            if error_notice:
                await bot.send_message(chat_id, error_notice.lstrip(), parse_mode="HTML")
        else:
            await bot.edit_message_text(
                text,
                chat_id=chat_id,
                message_id=msg_id,
                parse_mode="HTML",
                reply_markup=section_nav_kb("menu_search"),
            )
    except Exception as e:
        logger.error(f"Evirma all error: {e}")
        try:
            await bot.edit_message_text(
                f"Ошибка: {e}",
                chat_id=chat_id,
                message_id=msg_id,
                reply_markup=section_nav_kb("menu_search"),
            )
        except Exception:
            pass


def _format_evirma_block(sku: str, keywords: list[str], positions: dict, name: str = "") -> list[str]:
    """Build lines for one SKU block with organic + promo positions."""
    header = f"{sku} — {name}" if name else sku
    query_lines = []

    for kw in keywords:
        pos_data = positions.get(kw, {})
        promo = pos_data.get("promo_pos")
        organic = pos_data.get("organic_pos")
        is_ad = pos_data.get("is_advertised", False)
        is_error = pos_data.get("error", False)

        q_display = kw if len(kw) <= 26 else kw[:25] + "…"
        padding = max(1, 28 - len(q_display))

        if is_error:
            promo_str = "ERR"
            organic_str = {
                "antibot": "A-B",
                "rate_limited": "429",
                "auth_expired": "AUTH",
                "network_error": "NET",
            }.get(pos_data.get("error_state"), "ERR")
        elif is_ad:
            promo_str = str(promo) if promo is not None else "—"
            if organic is not None and promo is not None:
                organic_str = "+" + str(organic - promo)
            else:
                organic_str = "—"
        else:
            promo_str = str(promo) if promo is not None else "—"
            organic_str = "—"

        query_lines.append(f"{q_display}{' ' * padding}│ {promo_str:>4} │ {organic_str:>4} │")

    col_header = f"{'':28}│  поз │ буст │"
    col_sep    = f"{'':28}│------+------│"
    lines = [header, col_header, col_sep] + query_lines
    return lines


def _evirma_error_notice(position_sets: list[dict]) -> str:
    errors = [
        item
        for positions in position_sets
        for item in positions.values()
        if item.get("error")
    ]
    if not errors:
        return ""

    states = {item.get("error_state") for item in errors}
    statuses = sorted({item.get("status_code") for item in errors if item.get("status_code")})
    status_text = ", ".join(map(str, statuses)) or "—"
    if "antibot" in states:
        reason = "WB временно отклонил запрос"
    elif "rate_limited" in states:
        reason = "WB ограничил частоту запросов"
    elif "auth_expired" in states:
        reason = "WB-сессия истекла"
    else:
        reason = "WB не вернул полные данные"
    notice = f"\n⚠️ {len(errors)} запросов не выполнены: {reason} (HTTP {status_text})."
    if any(item.get("automatic_retries_exhausted") for item in errors):
        notice += " Автоматические повторы этой проверки завершены после повторных отказов."
    recovery_reasons = {item.get("recovery_reason") for item in errors}
    if "login_required" in recovery_reasons:
        notice += " WB запросил подтверждение входа. Откройте «WB-сессии» в настройках."
    elif "login_unconfirmed" in recovery_reasons:
        retry_after = max((item.get("retry_after") or 0 for item in errors), default=0)
        notice += f" Сохранённый вход пока не восстановился. Повторная попытка доступна через {(retry_after + 59) // 60} мин."
    elif "login_in_progress" in recovery_reasons:
        notice += " Обновление сессии уже выполняется; повторите проверку немного позже."
    else:
        retry_after = max((item.get("retry_after") or 0 for item in errors), default=0)
        if retry_after:
            notice += f" Повторная проверка доступна через {(retry_after + 59) // 60} мин."
    return notice


def _format_evirma_results(sku: str, keywords: list[str], positions: dict, elapsed: float = None, name: str = "") -> str:
    """Format evirma results for single SKU."""
    now = datetime.now().strftime("%H:%M %d.%m")
    lines = _format_evirma_block(sku, keywords, positions, name)
    text = f"<b>SKU {sku}</b> | {now}{_elapsed_str(elapsed)}\n\n"
    text += f"<pre>{chr(10).join(lines)}</pre>"
    text += _evirma_error_notice([positions])
    return text


# --- Auto Check ---

def _build_auto_view(uid: int) -> tuple[str, InlineKeyboardMarkup]:
    arts = db.get_articles(uid)
    interval = db.get_setting(uid, "interval_minutes")
    auto_arts = [a for a in arts if a.get("auto_check")]
    text = (
        "🔄 <b>Автопроверка</b>\n\n"
        f"⏱ Интервал: <b>{interval} мин</b>\n"
        f"📦 В авто: <b>{len(auto_arts)}</b> из {len(arts)}\n"
    )
    if not arts:
        text += "\nНет артикулов."
    return text, InlineKeyboardMarkup(inline_keyboard=_auto_buttons(uid, arts))


@router.callback_query(F.data == "menu_auto")
async def show_auto_menu(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await callback.answer()
    text, kb = _build_auto_view(callback.from_user.id)
    await callback.message.edit_text(text, parse_mode="HTML", reply_markup=kb)


@router.message(F.text == "Авто")
async def auto_menu(message: Message, state: FSMContext):
    await state.clear()
    uid = message.from_user.id
    try:
        text, kb = _build_auto_view(uid)
        await answer_inline_screen(message, text, kb)
    except Exception as e:
        logger.error(f"auto_menu error: {e}")
        await message.answer("⚠️ Ошибка. Попробуй ещё раз.", reply_markup=main_kb())


def _auto_buttons(uid, arts):
    buttons = []
    for a in arts:
        queries = db.get_queries(uid, a["id"])
        status = "✅" if a.get("auto_check") else "❌"
        buttons.append([InlineKeyboardButton(
            text=f"{status} {a['sku'] + ' — ' + a['name'] if a.get('name') else a['sku']} ({len(queries)} запр.)",
            callback_data=f"auto_toggle_{a['id']}",
        )])
    buttons.append([InlineKeyboardButton(text="⏱ Интервал", callback_data="set_interval")])
    return buttons


@router.callback_query(F.data.startswith("auto_toggle_"))
async def auto_toggle(callback: CallbackQuery):
    uid = callback.from_user.id
    art_id = int(callback.data.replace("auto_toggle_", ""))
    try:
        new_state = db.toggle_auto_check(uid, art_id)
        article = db.get_article_by_id(uid, art_id)
        sku = article["sku"] if article else "?"
        await callback.answer(f"{sku}: {'включён' if new_state else 'выключен'}")

        text, kb = _build_auto_view(uid)
        await callback.message.edit_text(text, parse_mode="HTML", reply_markup=kb)
    except Exception as e:
        logger.error(f"auto_toggle error: {e}")
        await callback.answer(f"Ошибка: {e}", show_alert=True)


# --- Charts ---

def _build_charts_view(uid: int) -> tuple[str, InlineKeyboardMarkup]:
    arts = db.get_articles(uid)
    buttons = []
    for a in arts:
        label = f"{a['sku']} — {a['name']}" if a.get("name") else a["sku"]
        buttons.append([InlineKeyboardButton(
            text=f"📈 {label}", callback_data=f"chart_{a['id']}"
        )])
    text = "📈 <b>Графики</b>\n\nВыбери артикул:" if arts else "📈 <b>Графики</b>\n\nНет артикулов."
    return text, InlineKeyboardMarkup(inline_keyboard=buttons)


@router.callback_query(F.data == "menu_charts")
async def show_charts_menu(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await callback.answer()
    text, kb = _build_charts_view(callback.from_user.id)
    await callback.message.edit_text(text, parse_mode="HTML", reply_markup=kb)


@router.message(F.text == "📈 Графики")
async def charts_menu(message: Message, state: FSMContext):
    await state.clear()
    uid = message.from_user.id
    try:
        text, kb = _build_charts_view(uid)
        await answer_inline_screen(message, text, kb)
    except Exception as e:
        logger.error(f"charts_menu error: {e}")
        await message.answer("⚠️ Ошибка. Попробуй ещё раз.", reply_markup=main_kb())


@router.callback_query(F.data.startswith("chart_"))
async def show_chart(callback: CallbackQuery):
    uid = callback.from_user.id
    art_id = int(callback.data.replace("chart_", ""))
    article = db.get_article_by_id(uid, art_id)
    if not article:
        await callback.answer("Артикул не найден")
        return
    sku = article["sku"]

    await callback.answer("Генерирую график...")

    try:
        path = await asyncio.to_thread(charts.generate_article_chart, uid, article["id"], sku, 7)
        if path and os.path.exists(path):
            await callback.message.answer_photo(
                FSInputFile(path),
                caption=f"📈 Динамика позиций: {sku} (7 дней)",
            )
        else:
            await callback.message.answer("Недостаточно данных для графика (нужно минимум 2 проверки).")
    except Exception as e:
        logger.error(f"show_chart error: {e}")
        await callback.message.answer(f"⚠️ Ошибка генерации графика: {e}")


# --- Settings ---

def _build_settings_view(uid: int) -> tuple[str, InlineKeyboardMarkup]:
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔍 Поиск", callback_data="settings_search"),
         InlineKeyboardButton(text="🏪 Полки", callback_data="settings_shelves")],
        [InlineKeyboardButton(text="🔔 Уведомления", callback_data="go_alerts")],
    ])
    if db.is_owner(uid):
        kb.inline_keyboard.append([
            InlineKeyboardButton(text="🔐 WB-сессии", callback_data="wb_sessions")
        ])
        kb.inline_keyboard.append([
            InlineKeyboardButton(text="👥 Пользователи", callback_data="users_menu")
        ])
    return "⚙️ <b>Настройки</b>\n\nВыбери раздел:", kb


@router.callback_query(F.data == "menu_settings")
async def show_settings_menu(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await callback.answer()
    text, kb = _build_settings_view(callback.from_user.id)
    await callback.message.edit_text(text, parse_mode="HTML", reply_markup=kb)


@router.message(F.text == "⚙️ Настройки")
async def show_settings(message: Message, state: FSMContext):
    await state.clear()
    uid = message.from_user.id
    try:
        text, kb = _build_settings_view(uid)
        await answer_inline_screen(message, text, kb)
    except Exception as e:
        logger.error(f"show_settings error: {e}")
        await message.answer("⚠️ Ошибка. Попробуй ещё раз.", reply_markup=main_kb())


@router.callback_query(F.data == "settings_search")
async def settings_search(callback: CallbackQuery):
    """Settings → Search: articles + queries management."""
    uid = callback.from_user.id
    await callback.answer()
    arts = db.get_articles(uid)
    if not arts:
        await callback.message.edit_text(
            "🔍 <b>Настройки поиска</b>\n\nАртикулов нет. Добавь первый.",
            parse_mode="HTML",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="➕ Добавить артикул", callback_data="add_article")],
                [InlineKeyboardButton(text="📂 Загрузить XLSX", callback_data="go_xlsx")],
                [InlineKeyboardButton(text="⬅️ Назад", callback_data="go_settings")],
            ]),
        )
        return
    text = "🔍 <b>Настройки поиска</b>\n\n"
    for a in arts:
        queries = db.get_queries(uid, a["id"])
        name = a.get("name") or ""
        if name:
            text += f"• <b>{a['sku']}</b> — {escape(name)} ({len(queries)} запросов)\n"
        else:
            text += f"• <b>{a['sku']}</b> — {len(queries)} запросов\n"
    buttons = []
    for a in arts:
        queries = db.get_queries(uid, a["id"])
        name = a.get("name") or ""
        label = f"{a['sku']} — {name} ({len(queries)} запр.)" if name else f"{a['sku']} ({len(queries)} запр.)"
        buttons.append([InlineKeyboardButton(text=label, callback_data=f"art_{a['id']}")])
    buttons.append([InlineKeyboardButton(text="✏️ Переименовать", callback_data="rename_pick")])
    buttons.append([InlineKeyboardButton(text="➕ Добавить артикул", callback_data="add_article")])
    buttons.append([InlineKeyboardButton(text="📂 Загрузить XLSX", callback_data="go_xlsx")])
    buttons.append([InlineKeyboardButton(text="⬅️ Назад", callback_data="go_settings")])
    await callback.message.edit_text(text, parse_mode="HTML",
                                      reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))


@router.callback_query(F.data == "settings_shelves")
async def settings_shelves(callback: CallbackQuery):
    """Settings → Shelves: articles + competitors management."""
    uid = callback.from_user.id
    await callback.answer()
    arts = db.get_articles(uid)
    if not arts:
        await callback.message.edit_text(
            "🏪 <b>Настройки полок</b>\n\nАртикулов нет. Сначала добавь артикулы в настройках поиска.",
            parse_mode="HTML",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="⬅️ Назад", callback_data="go_settings")],
            ]),
        )
        return
    text = "🏪 <b>Настройки полок</b>\n\n"
    buttons = []
    for a in arts:
        comp_count = db.count_competitors(uid, a["id"])
        name = a.get("name") or ""
        label = f"{a['sku']}"
        if name:
            label += f" — {name}"
        label += f" ({comp_count} конк.)"
        text += f"• <b>{a['sku']}</b>"
        if name:
            text += f" — {escape(name)}"
        text += f" ({comp_count} конкурентов)\n"
        buttons.append([InlineKeyboardButton(text=label, callback_data=f"shelf_{a['id']}")])
    buttons.append([InlineKeyboardButton(text="⬅️ Назад", callback_data="go_settings")])
    await callback.message.edit_text(text, parse_mode="HTML",
                                      reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))


@router.callback_query(F.data == "go_settings")
async def go_settings(callback: CallbackQuery):
    """Return to main settings menu."""
    uid = callback.from_user.id
    await callback.answer()
    text, kb = _build_settings_view(uid)
    await callback.message.edit_text(text, parse_mode="HTML", reply_markup=kb)


@router.callback_query(F.data == "go_articles")
async def go_articles(callback: CallbackQuery):
    uid = callback.from_user.id
    await callback.answer()
    arts = db.get_articles(uid)
    if not arts:
        await callback.message.edit_text(
            "📋 <b>Артикулы:</b>\n\nПусто. Добавь первый артикул.",
            parse_mode="HTML",
            reply_markup=InlineKeyboardMarkup(inline_keyboard=[
                [InlineKeyboardButton(text="➕ Добавить артикул", callback_data="add_article")],
                [InlineKeyboardButton(text="📂 Загрузить XLSX", callback_data="go_xlsx")],
            ]),
        )
        return
    text = "📋 <b>Артикулы:</b>\n\n"
    for a in arts:
        queries = db.get_queries(uid, a["id"])
        name = a.get("name") or ""
        if name:
            text += f"• <b>{a['sku']}</b> — {escape(name)} ({len(queries)} запросов)\n"
        else:
            text += f"• <b>{a['sku']}</b> — {len(queries)} запросов\n"
    text += "\n✏️ <i>Переименовать</i> — добавить название артикулу"
    await callback.message.edit_text(text, parse_mode="HTML", reply_markup=articles_kb(uid, arts))


@router.callback_query(F.data == "go_xlsx")
async def go_xlsx(callback: CallbackQuery):
    await callback.answer()
    await callback.message.answer(
        "📂 Отправь <b>.xlsx</b> файл.\n\n"
        "Формат:\n"
        "• Столбец A — артикул\n"
        "• Столбец B — поисковый запрос",
        parse_mode="HTML",
    )


@router.callback_query(F.data == "go_alerts")
async def go_alerts(callback: CallbackQuery):
    uid = callback.from_user.id
    await callback.answer()
    text, buttons = _build_alerts_view(uid)
    await callback.message.edit_text(text, parse_mode="HTML", reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))


def _build_alerts_view(uid):
    alert_list = db.get_alerts(uid)
    text = "🔔 <b>Уведомления</b>\n\n"
    buttons = []
    for a in alert_list:
        name = ALERT_NAMES.get(a["alert_type"], a["alert_type"])
        short = ALERT_SHORT.get(a["alert_type"], a["alert_type"])
        on = a["enabled"]
        status = "✅ Вкл" if on else "❌ Выкл"
        threshold = a["threshold"]

        if a["alert_type"] == "position_drop_below":
            text += f"{status} | {name}\n"
            text += f"     Порог: <b>{threshold}</b> (уведомление если позиция &gt; {threshold})\n\n"
        elif a["alert_type"] == "disappeared":
            text += f"{status} | {name}\n\n"
        elif a["alert_type"] == "position_change":
            text += f"{status} | {name}\n"
            text += f"     Порог: <b>±{threshold}</b> позиций\n\n"

        toggle_icon = "❌" if on else "✅"
        buttons.append([
            InlineKeyboardButton(text=f"{toggle_icon} {short}", callback_data=f"alert_toggle_{a['alert_type']}"),
            InlineKeyboardButton(text="⚙️ Порог", callback_data=f"alert_thresh_{a['alert_type']}"),
        ])
    buttons.append([InlineKeyboardButton(text="⬅️ Настройки", callback_data="go_settings")])
    return text, buttons


@router.callback_query(F.data == "set_interval")
async def set_interval_start(callback: CallbackQuery, state: FSMContext):
    await state.set_state(SetInterval.waiting_value)
    await callback.message.answer("Введи интервал автопроверки в минутах (число):")
    await callback.answer()


@router.callback_query(F.data == "set_depth")
async def set_depth_start(callback: CallbackQuery, state: FSMContext):
    await state.set_state(SetDepth.waiting_value)
    await callback.message.answer("Введи глубину поиска (кол-во страниц, 1-10):")
    await callback.answer()


_SESSION_STATES = {
    "healthy": "готова", "unknown": "ещё не проверена", "empty": "нужен первый вход",
    "login_required": "требуется вход", "auth_expired": "нужно восстановить вход",
    "antibot": "WB отклонил проверку", "network_error": "ошибка соединения",
    "invalid_response": "не удалось проверить ответ", "paused": "общая пауза WB",
    "rate_limited": "общая пауза WB", "busy": "уже обслуживается", "switched": "выбрана рабочей",
}


def _session_age(stamp):
    if not stamp:
        return "ещё не было"
    return datetime.fromtimestamp(stamp, ZoneInfo("Europe/Moscow")).strftime("%d.%m %H:%M МСК")


_WB_SESSIONS_PAGE_SIZE = 10


def _wb_sessions_page(rows, page):
    pages = max(1, (len(rows) + _WB_SESSIONS_PAGE_SIZE - 1) // _WB_SESSIONS_PAGE_SIZE)
    page = max(0, min(page, pages - 1))
    start = page * _WB_SESSIONS_PAGE_SIZE
    return rows[start:start + _WB_SESSIONS_PAGE_SIZE], page, pages


def _wb_sessions_navigation(page, pages, prefix):
    buttons = []
    if page > 0:
        buttons.append(InlineKeyboardButton(text="← Назад", callback_data=prefix + str(page - 1)))
    if page + 1 < pages:
        buttons.append(InlineKeyboardButton(text="Далее →", callback_data=prefix + str(page + 1)))
    return [buttons] if buttons else []


def _blocked_search_notice(rows):
    from wb_search_pool import settings
    blocked = wb_sessions.blocked_search_check(rows, settings(rows))
    if blocked:
        return ("⏸ Поиск приостановлен. WB отклонил запросы доступных поисковых сессий (498). "
                "Следующая фоновая проверка — не раньше " + _session_age(blocked[1]) + ".")
    return None


def _build_wb_sessions_view(page=0):
    import wb_search_recovery as recovery
    from wb_search_pool import settings
    rows = wb_sessions.list_sessions()
    pool = settings(rows)
    shared = pool and pool.get("all_sessions")
    now = time.time()
    visible, page, pages = _wb_sessions_page(rows, page)
    current_page = "wb_sessions" if page == 0 else "wb_sessions_page_" + str(page)
    lines = ["🔐 <b>WB-сессии</b>", "Автопереключение включено. Сессий: " + str(len(rows))]
    if shared:
        ready = sum(1 for row in rows if wb_sessions.search_ready(row, now))
        lines.append(f"Поиск ADS · готовы {ready} из {len(pool['working'])} подключённых")
    if pages > 1:
        lines.append(f"Страница {page + 1} из {pages}")
    lines.append("")
    buttons = []
    for row in visible:
        label = _SESSION_STATES.get(row["state"], "ожидает проверки")
        if row["state"] == "healthy" and row["checked_at"] <= now - 2 * wb_sessions.CHECK_INTERVAL:
            label = "давно не проверялась"
        if shared:
            role = "ADS" if row["revision"] else "вход не завершён"
            if row["active"]:
                role += " и бот"
            icon = "🟢" if wb_sessions.search_ready(row, now) else "⚪"
            action = "✅ Для бота" if row["active"] else "Выбрать для бота"
        else:
            role = "рабочая" if row["active"] else "резерв"
            icon = "🟢" if row["active"] and row["state"] == "healthy" else "🟡" if row["state"] == "healthy" else "⚪"
            action = "✅ Рабочая" if row["active"] else "Сделать рабочей"
        session_label = _wb_session_label(row)
        lines.extend([f"{icon} <b>{escape(session_label)}</b> — {role} · {label}",
                      "Проверена: " + _session_age(row["checked_at"]),
                      "Последний успех: " + _session_age(row["success_at"])])
        if row["status_code"] and row["status_code"] != 200:
            lines.append("Последний ответ WB: " + str(row["status_code"]))
        lines.append("")
        sid = row["id"]
        buttons.append([
            InlineKeyboardButton(text=session_label + " · Проверить", callback_data="wbslot_check_" + sid),
            InlineKeyboardButton(text="Обновить", callback_data="wbslot_login_" + sid),
            InlineKeyboardButton(text=action,
                                 callback_data=current_page if row["active"] else "wbslot_activate_" + sid),
        ])
    pause = recovery.cooldown_error(recovery.session_generation())
    if pause:
        if pause.get("error_state") == "parser_busy":
            lines.append("⏳ Проверки ожидают восстановления авторизации.")
        else:
            lines.append("⏳ Общая пауза до " + _session_age(pause.get("retry_at")))
    notice = _blocked_search_notice(rows)
    if notice:
        lines.append(notice)
    if position_queue._store:
        counts = position_queue._store.counts()
        waiting = sum(n for state, n in counts.items() if state not in ("done", "cancelled"))
        lines.append(f"Заданий в очереди: {waiting}")
    buttons.extend(_wb_sessions_navigation(page, pages, "wb_sessions_page_"))
    buttons.append([InlineKeyboardButton(text="➕ Добавить сессию", callback_data="wb_session_add")])
    if any(not row["active"] for row in rows):
        buttons.append([InlineKeyboardButton(text="Удалить сессию" if shared else "Удалить резервную сессию",
                                             callback_data="wb_session_delete_menu")])
    buttons.append([InlineKeyboardButton(text="Обновить список", callback_data=current_page),
                    InlineKeyboardButton(text="⬅️ Настройки", callback_data="go_settings")])
    return "\n".join(lines), InlineKeyboardMarkup(inline_keyboard=buttons)


async def _begin_wb_login(callback, state, sid):
    if _wb_session_jobs.get(callback.from_user.id):
        await callback.answer("Дождитесь текущего входа или отмените его.", show_alert=True)
        return
    value = wb_sessions.snapshot(sid)
    if not value.get("id"):
        await callback.answer("Сессия уже удалена. Обновите список.", show_alert=True)
        return
    if value.get("phone"):
        await callback.answer()
        await _start_wb_phone_login(callback.message, state, callback.from_user.id, sid, value["phone"])
        return
    await state.clear()
    await state.set_state(UpdateWbSession.waiting_phone)
    await state.update_data(session_id=sid)
    name = value.get("name", "Сессия")
    await callback.message.edit_text(
        "🔐 <b>" + escape(name) + " · Вход в WB</b>\n\n"
        "Пришли номер телефона аккаунта WB. Он сохранится за этой сессией; "
        "при следующих обновлениях потребуется только код из приложения или SMS.",
        parse_mode="HTML", reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="Отменить", callback_data="wb_session_cancel")]]))
    await callback.answer()


@router.callback_query(F.data.regexp(r"^(?:wb_sessions|wb_session_(?:update|add|delete_menu)|wb_sessions_page_\d+|wb_session_delete_page_\d+)$"))
async def wb_sessions_menu(callback: CallbackQuery, state: FSMContext):
    if not db.is_owner(callback.from_user.id):
        await callback.answer("Доступно только владельцу", show_alert=True)
        return
    wb_sessions.initialize()
    if callback.data == "wb_session_add":
        if _wb_session_jobs.get(callback.from_user.id):
            await callback.answer("Сначала завершите текущий вход.", show_alert=True)
            return
        try:
            sid = wb_sessions.create()
        except ValueError as error:
            await callback.answer(str(error), show_alert=True)
            return
        await _begin_wb_login(callback, state, sid)
        return
    await state.clear()
    page = int(callback.data.rsplit("_", 1)[1]) if "_page_" in callback.data else 0
    if callback.data == "wb_session_delete_menu" or callback.data.startswith("wb_session_delete_page_"):
        reserves = [row for row in wb_sessions.list_sessions() if not row["active"]]
        visible, page, pages = _wb_sessions_page(reserves, page)
        text = "Выбери сессию для удаления." if reserves else "Нет доступных для удаления сессий."
        if pages > 1:
            text += f"\nСтраница {page + 1} из {pages}"
        keyboard = InlineKeyboardMarkup(inline_keyboard=[
            *[[InlineKeyboardButton(text="Удалить · " + _wb_session_label(row),
                                   callback_data="wbslot_delete_" + row["id"])] for row in visible],
            *_wb_sessions_navigation(page, pages, "wb_session_delete_page_"),
            [InlineKeyboardButton(text="⬅️ WB-сессии", callback_data="wb_sessions")],
        ])
    else:
        text, keyboard = _build_wb_sessions_view(page)
    try:
        await callback.message.edit_text(text, parse_mode="HTML", reply_markup=keyboard)
    except Exception as error:
        if "message is not modified" not in str(error).lower():
            raise
    await callback.answer()


@router.callback_query(F.data.regexp(r"^wbslot_(check|activate|login|delete)_[a-f0-9]{12}$"))
async def wb_session_action(callback: CallbackQuery, state: FSMContext):
    if not db.is_owner(callback.from_user.id):
        await callback.answer("Доступно только владельцу", show_alert=True)
        return
    _, action, sid = callback.data.split("_")
    if not wb_sessions.snapshot(sid).get("id"):
        await callback.answer("Сессия уже удалена. Обновите список.", show_alert=True)
        return
    if action == "login":
        await _begin_wb_login(callback, state, sid)
        return
    page = next((index // _WB_SESSIONS_PAGE_SIZE for index, row in enumerate(wb_sessions.list_sessions())
                 if row["id"] == sid), 0)
    await callback.answer("Выполняю…")
    try:
        if action == "delete":
            await asyncio.to_thread(wb_sessions.remove, sid)
            result = "Сессия удалена."
        elif action == "activate":
            outcome = await asyncio.to_thread(wb_sessions.check_and_activate, sid)
            result = _SESSION_STATES.get(outcome["state"], "Проверка не пройдена")
        else:
            def check():
                with wb_sessions.lock("slot_" + sid, blocking=False):
                    return wb_sessions.probe(wb_sessions.snapshot(sid), emergency=True)
            outcome = await asyncio.to_thread(check)
            result = _SESSION_STATES.get(outcome["state"], "Проверка не пройдена")
    except BlockingIOError:
        result = "Сессия уже обслуживается. Повторите позже."
    except ValueError as error:
        result = str(error)
    text, keyboard = _build_wb_sessions_view(page)
    await callback.message.edit_text(text + "\n" + escape(result), parse_mode="HTML", reply_markup=keyboard)


@router.callback_query(F.data == "wb_session_cancel")
async def wb_session_cancel(callback: CallbackQuery, state: FSMContext):
    uid = callback.from_user.id
    if not db.is_owner(uid):
        await callback.answer("Доступно только владельцу", show_alert=True)
        return
    job = _wb_session_jobs.pop(uid, None)
    if job:
        job.cancel_event.set()
        job.code_event.set()
    await state.clear()
    await callback.message.edit_text(
        "Обновление WB-сессии отменено.",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="⬅️ Настройки", callback_data="go_settings")],
        ]),
    )
    await callback.answer()


# --- Users ---

@router.callback_query(F.data == "users_menu")
async def users_menu(callback: CallbackQuery):
    users = db.get_allowed_users()
    text = "👥 <b>Пользователи</b>\n\n"

    buttons = []
    for u in users:
        role = "👑" if u["is_owner"] else "👤"
        # Обновить username из Telegram
        try:
            chat = await bot.get_chat(u["telegram_id"])
            username = chat.username or ""
            if username:
                db.update_user_username(u["telegram_id"], username)
        except Exception:
            username = u.get("username") or ""
        if username:
            text += f"{role} <code>{u['telegram_id']}</code> — <a href=\"https://t.me/{username}\">@{username}</a>\n"
        else:
            text += f"{role} <code>{u['telegram_id']}</code>\n"
        display = f"@{username}" if username else str(u["telegram_id"])
        if not u["is_owner"]:
            buttons.append([InlineKeyboardButton(
                text=f"🗑 {display}",
                callback_data=f"user_del_{u['telegram_id']}",
            )])

    buttons.append([InlineKeyboardButton(text="➕ Добавить пользователя", callback_data="user_add")])

    await callback.message.edit_text(text, parse_mode="HTML",
                                      reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons),
                                      disable_web_page_preview=True)
    await callback.answer()


@router.callback_query(F.data == "user_add")
async def user_add_start(callback: CallbackQuery, state: FSMContext):
    await state.set_state(AddUser.waiting_id)
    await callback.message.answer("Введи Telegram ID пользователя (число):")
    await callback.answer()


@router.message(AddUser.waiting_id, ~F.text.in_(MENU_TEXTS))
async def user_add_process(message: Message, state: FSMContext):
    try:
        tid = int(message.text.strip())
    except ValueError:
        await message.answer("Введи число — Telegram ID.")
        return

    username = ""
    try:
        chat = await bot.get_chat(tid)
        username = chat.username or ""
    except Exception:
        pass
    result = db.add_user(tid, username)
    if result:
        display = f"@{username}" if username else str(tid)
        await message.answer(f"✅ Пользователь {display} (<code>{tid}</code>) добавлен.", parse_mode="HTML", reply_markup=main_kb())
    else:
        await message.answer(f"Пользователь уже добавлен.", reply_markup=main_kb())
    await state.clear()


@router.callback_query(F.data.startswith("user_del_"))
async def user_delete_confirm(callback: CallbackQuery):
    tid = int(callback.data.replace("user_del_", ""))
    await callback.answer()
    username = ""
    try:
        chat = await bot.get_chat(tid)
        username = chat.username or ""
    except Exception:
        pass
    display = f"@{username}" if username else str(tid)
    await callback.message.edit_text(
        f"⚠️ Удалить пользователя {display} (<code>{tid}</code>)?\n\nЭто действие нельзя отменить.",
        parse_mode="HTML",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="✅ Да, удалить", callback_data=f"user_confirm_del_{tid}")],
            [InlineKeyboardButton(text="❌ Отмена", callback_data="users_menu")],
        ]),
    )


@router.callback_query(F.data.startswith("user_confirm_del_"))
async def user_delete(callback: CallbackQuery):
    tid = int(callback.data.replace("user_confirm_del_", ""))
    removed = db.remove_user(tid)
    if removed:
        await callback.answer("Удалён")
    else:
        await callback.answer("Нельзя удалить владельца")
    await users_menu(callback)


# --- Alerts ---

ALERT_NAMES = {
    "position_drop_below": "⚠️ Позиция ниже порога",
    "disappeared": "🔴 Пропал из выдачи",
    "position_change": "📉 Резкое изменение позиции",
}

ALERT_SHORT = {
    "position_drop_below": "Ниже порога",
    "disappeared": "Пропал",
    "position_change": "Изменение",
}


@router.message(F.text == "🔔 Уведомления")
async def show_alerts(message: Message, state: FSMContext):
    await state.clear()
    uid = message.from_user.id
    try:
        await message.delete()
    except Exception:
        pass
    try:
        alert_list = db.get_alerts(uid)
        text = "🔔 <b>Уведомления</b>\n\n"

        buttons = []
        for a in alert_list:
            name = ALERT_NAMES.get(a["alert_type"], a["alert_type"])
            status = "✅" if a["enabled"] else "❌"
            threshold_text = f" (порог: {a['threshold']})" if a["threshold"] else ""
            text += f"{status} {name}{threshold_text}\n"

            toggle_text = "Выкл" if a["enabled"] else "Вкл"
            buttons.append([
                InlineKeyboardButton(
                    text=f"{toggle_text} {name}",
                    callback_data=f"alert_toggle_{a['alert_type']}",
                ),
                InlineKeyboardButton(
                    text="Порог",
                    callback_data=f"alert_thresh_{a['alert_type']}",
                ),
            ])

        await message.answer(text, parse_mode="HTML", reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))
    except Exception as e:
        logger.error(f"show_alerts error: {e}")
        await message.answer("⚠️ Ошибка. Попробуй ещё раз.", reply_markup=main_kb())


@router.callback_query(F.data.startswith("alert_toggle_"))
async def toggle_alert(callback: CallbackQuery):
    uid = callback.from_user.id
    alert_type = callback.data.replace("alert_toggle_", "")
    current = db.get_alerts(uid)
    for a in current:
        if a["alert_type"] == alert_type:
            db.toggle_alert(uid, alert_type, not a["enabled"])
            break
    await callback.answer("Изменено")
    text, buttons = _build_alerts_view(uid)
    await callback.message.edit_text(text, parse_mode="HTML", reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons))


@router.callback_query(F.data.startswith("alert_thresh_"))
async def set_threshold_start(callback: CallbackQuery, state: FSMContext):
    uid = callback.from_user.id
    alert_type = callback.data.replace("alert_thresh_", "")
    await state.set_state(SetAlertThreshold.waiting_value)
    await state.update_data(alert_type=alert_type)
    name = ALERT_NAMES.get(alert_type, alert_type)
    await callback.message.answer(f"Введи порог для \"{name}\" (число):")
    await callback.answer()


# --- Geo Scanner ---

def _build_geo_view(uid: int) -> tuple[str, InlineKeyboardMarkup]:
    arts = db.get_articles(uid)
    regions = config.GEO_REGIONS
    text = "🌍 <b>Гео-сканер</b>\n\n<b>Регионы сканирования:</b>\n"
    for region in regions:
        text += f"<b>{region['short']}</b> — {region['name']}\n"
    text += "\n<i>ПВЗ для сканирования находится в центре города</i>"
    text += "\n\nВыбери артикул:" if arts else "\n\nНет артикулов."

    buttons = []
    for a in arts:
        label = f"{a['sku']} — {a['name']}" if a.get("name") else a["sku"]
        buttons.append([InlineKeyboardButton(text=label, callback_data=f"geo_{a['id']}")])
    return text, InlineKeyboardMarkup(inline_keyboard=buttons)


@router.callback_query(F.data == "menu_geo")
async def show_geo_menu(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await callback.answer()
    text, kb = _build_geo_view(callback.from_user.id)
    await callback.message.edit_text(text, parse_mode="HTML", reply_markup=kb)


@router.message(F.text == "🌍 Гео-сканер")
async def show_geo_scanner(message: Message, state: FSMContext):
    await state.clear()
    uid = message.from_user.id
    text, kb = _build_geo_view(uid)
    await answer_inline_screen(message, text, kb)


@router.callback_query(F.data.startswith("geo_"))
async def geo_scan_start(callback: CallbackQuery):
    uid = callback.from_user.id
    art_id = int(callback.data.replace("geo_", ""))
    article = db.get_article_by_id(uid, art_id)
    if not article:
        await callback.answer("Артикул не найден")
        return
    queries = db.get_queries(uid, art_id)
    if not queries:
        await callback.answer("Нет запросов у этого артикула")
        return

    await callback.answer()
    sku = article["sku"]
    art_name = article.get("name") or ""
    header = f"{sku} — {art_name}" if art_name else sku
    regions = config.GEO_REGIONS

    msg = await callback.message.edit_text(
        f"⏳ Сканирую <b>{header}</b> по {len(regions)} регионам...\n"
        f"Запросов: {len(queries)} | Это займёт ~{len(queries) * 2} сек.",
        parse_mode="HTML",
    )

    # Scan all queries
    all_results = {}  # {query_text: [{short, position}, ...]}
    for q in queries:
        scan = await parser.geo_scan(sku, q["query"], regions)
        all_results[q["query"]] = scan

    # Build horizontal table
    shorts = [r["short"] for r in regions]
    # Header row
    col_w = 4  # width per city column
    query_w = 28  # width for query column
    header_row = " " * query_w + "".join(s.center(col_w) for s in shorts)
    lines = [header_row]

    for query_text, scan_results in all_results.items():
        q_label = query_text[:query_w - 1]
        padding = " " * max(1, query_w - len(q_label))
        cells = []
        for sr in scan_results:
            pos = sr["position"]
            cells.append(str(pos).center(col_w) if pos else "—".center(col_w))
        lines.append(f"{q_label}{padding}{''.join(cells)}")

    table = "\n".join(lines)
    text = f"🌍 <b>{header}</b>\n\n<pre>{table}</pre>"

    # Split if too long
    if len(text) <= 4096:
        await msg.edit_text(
            text, parse_mode="HTML", reply_markup=section_nav_kb("menu_geo")
        )
    else:
        # Split by queries
        half = len(queries) // 2
        items = list(all_results.items())

        for part_idx, part_items in enumerate([items[:half], items[half:]]):
            part_lines = [header_row]
            for query_text, scan_results in part_items:
                q_label = query_text[:query_w - 1]
                padding = " " * max(1, query_w - len(q_label))
                cells = []
                for sr in scan_results:
                    pos = sr["position"]
                    cells.append(str(pos).center(col_w) if pos else "—".center(col_w))
                part_lines.append(f"{q_label}{padding}{''.join(cells)}")

            part_table = "\n".join(part_lines)
            part_text = f"🌍 <b>{header}</b> ({part_idx + 1}/2)\n\n<pre>{part_table}</pre>"
            if part_idx == 0:
                await msg.edit_text(
                    part_text,
                    parse_mode="HTML",
                    reply_markup=section_nav_kb("menu_geo"),
                )
            else:
                await bot.send_message(callback.from_user.id, part_text, parse_mode="HTML")


# --- Shelf (Recommendation shelves) ---

# -- Main menu "Полки" button: select article → instant scan --

def _build_shelf_view(uid: int) -> tuple[str, InlineKeyboardMarkup]:
    arts = db.get_articles(uid)
    buttons = []
    for a in arts:
        comp_count = db.count_competitors(uid, a["id"])
        label = a["sku"]
        if a.get("name"):
            label += f" — {a['name']}"
        label += f" ({comp_count} конк.)"
        buttons.append([InlineKeyboardButton(
            text=label, callback_data=f"shelf_check_{a['id']}"
        )])
    if arts:
        buttons.append([InlineKeyboardButton(text="▶️ Проверить ВСЕ", callback_data="shelf_check_all")])
        text = "🏪 <b>Полки</b>\n\nВыбери артикул для проверки:"
    else:
        text = "🏪 <b>Полки</b>\n\nНет артикулов."
    return text, InlineKeyboardMarkup(inline_keyboard=buttons)


@router.callback_query(F.data == "menu_shelves")
async def show_shelf_menu(callback: CallbackQuery, state: FSMContext):
    await state.clear()
    await callback.answer()
    text, kb = _build_shelf_view(callback.from_user.id)
    await callback.message.edit_text(text, parse_mode="HTML", reply_markup=kb)


@router.message(F.text == "Полки")
async def shelf_menu(message: Message, state: FSMContext):
    await state.clear()
    uid = message.from_user.id
    text, kb = _build_shelf_view(uid)
    await answer_inline_screen(message, text, kb)


# -- Settings "Полки": shelf_{id} shows competitor management --

def _shelf_article_kb(article_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="➕ Добавить конкурента", callback_data=f"shelf_add_{article_id}")],
        [InlineKeyboardButton(text="🗑 Удалить конкурента", callback_data=f"shelf_dellist_{article_id}")],
        [InlineKeyboardButton(text="⬅️ Назад", callback_data="settings_shelves")],
    ])


@router.callback_query(F.data.startswith("shelf_") & ~F.data.startswith("shelf_check_")
                        & ~F.data.startswith("shelf_add_") & ~F.data.startswith("shelf_dellist_")
                        & ~F.data.startswith("shelf_rm_"))
async def shelf_article_settings(callback: CallbackQuery):
    """Settings → Shelves → article: manage competitors."""
    uid = callback.from_user.id
    art_id = int(callback.data.replace("shelf_", ""))
    article = db.get_article_by_id(uid, art_id)
    if not article:
        await callback.answer("Артикул не найден")
        return
    await callback.answer()

    sku = article["sku"]
    name = article.get("name") or ""
    competitors = db.get_competitors(uid, art_id)

    text = f"🏪 <b>Полки: {escape(sku)}</b>"
    if name:
        text += f" — {escape(name)}"
    text += f"\n\nКонкуренты ({len(competitors)}/{db.MAX_COMPETITORS_PER_ARTICLE}):"

    if competitors:
        for i, c in enumerate(competitors):
            cname = f" — {escape(c['competitor_name'])}" if c.get("competitor_name") else ""
            text += f"\n{i+1}. <b>{c['competitor_sku']}</b>{cname}"
    else:
        text += "\nПусто. Добавь конкурентов."

    await callback.message.edit_text(text, parse_mode="HTML", reply_markup=_shelf_article_kb(art_id))


@router.callback_query(F.data.startswith("shelf_add_"))
async def shelf_add_start(callback: CallbackQuery, state: FSMContext):
    art_id = int(callback.data.replace("shelf_add_", ""))
    uid = callback.from_user.id
    article = db.get_article_by_id(uid, art_id)
    if not article:
        await callback.answer("Артикул не найден")
        return

    comp_count = db.count_competitors(uid, art_id)
    if comp_count >= db.MAX_COMPETITORS_PER_ARTICLE:
        await callback.answer(f"Максимум {db.MAX_COMPETITORS_PER_ARTICLE} конкурентов", show_alert=True)
        return

    await state.set_state(AddCompetitor.waiting_sku)
    await state.update_data(art_id=art_id, our_sku=article["sku"])
    await callback.message.answer(
        f"Введи артикулы конкурентов для <b>{escape(article['sku'])}</b>.\n"
        f"Каждый артикул с новой строки (макс. {db.MAX_COMPETITORS_PER_ARTICLE - comp_count}):",
        parse_mode="HTML",
    )
    await callback.answer()


@router.message(AddCompetitor.waiting_sku, ~F.text.in_(MENU_TEXTS))
async def shelf_add_process(message: Message, state: FSMContext):
    uid = message.from_user.id
    data = await state.get_data()
    art_id = data.get("art_id")
    our_sku = data.get("our_sku")
    article = db.get_article_by_id(uid, art_id) if art_id else None
    if not article:
        await message.answer("Артикул не найден.")
        await state.clear()
        return

    lines = [line.strip() for line in message.text.split("\n") if line.strip()]
    added = []
    skipped = []
    for line in lines:
        sku = line.strip()
        if not sku.isdigit() or len(sku) < 5:
            skipped.append(f"{sku} (не число)")
            continue
        if sku == our_sku:
            skipped.append(f"{sku} (свой артикул)")
            continue
        # Fetch brand from WB
        brand = await parser.fetch_brand(sku)
        result = db.add_competitor(uid, article["id"], sku, name=brand)
        if result:
            added.append(f"{sku} — {brand}" if brand else sku)
        else:
            skipped.append(f"{sku} (дубликат/лимит)")

    text = f"✅ Добавлено: {len(added)}"
    if added:
        text += "\n" + "\n".join(added)
    if skipped:
        text += f"\n⏭ Пропущено: {', '.join(skipped)}"

    await message.answer(text, parse_mode="HTML", reply_markup=_shelf_article_kb(article["id"]))
    await state.clear()


@router.callback_query(F.data.startswith("shelf_dellist_"))

async def shelf_dellist(callback: CallbackQuery):
    uid = callback.from_user.id
    art_id = int(callback.data.replace("shelf_dellist_", ""))
    competitors = db.get_competitors(uid, art_id)
    if not competitors:
        await callback.answer("Нет конкурентов для удаления")
        return
    await callback.answer()

    buttons = []
    for c in competitors:
        label = c["competitor_sku"]
        if c.get("competitor_name"):
            label += f" — {c['competitor_name']}"
        buttons.append([InlineKeyboardButton(
            text=f"🗑 {label}",
            callback_data=f"shelf_rm_{c['id']}_{art_id}",
        )])
    buttons.append([InlineKeyboardButton(text="⬅️ Назад", callback_data=f"shelf_{art_id}")])

    await callback.message.edit_text(
        "Выбери конкурента для удаления:",
        reply_markup=InlineKeyboardMarkup(inline_keyboard=buttons),
    )


@router.callback_query(F.data.startswith("shelf_rm_"))
async def shelf_remove(callback: CallbackQuery):
    uid = callback.from_user.id
    parts = callback.data.split("_")
    comp_id = int(parts[2])
    art_id = int(parts[3])
    db.remove_competitor(uid, comp_id)
    await callback.answer("Удалён")

    # Refresh article view
    article = db.get_article_by_id(uid, art_id)
    if not article:
        await callback.message.edit_text("Артикул не найден.")
        return

    sku = article["sku"]
    name = article.get("name") or ""
    competitors = db.get_competitors(uid, art_id)

    text = f"🏪 <b>Полки: {escape(sku)}</b>"
    if name:
        text += f" — {escape(name)}"
    text += f"\n\nКонкуренты ({len(competitors)}/{db.MAX_COMPETITORS_PER_ARTICLE}):"
    if competitors:
        for i, c in enumerate(competitors):
            cname = f" — {escape(c['competitor_name'])}" if c.get("competitor_name") else ""
            text += f"\n{i+1}. <b>{c['competitor_sku']}</b>{cname}"
    else:
        text += "\nПусто."

    await callback.message.edit_text(text, parse_mode="HTML", reply_markup=_shelf_article_kb(art_id))


@router.callback_query(F.data == "shelf_check_all")
async def shelf_check_all(callback: CallbackQuery):
    uid = callback.from_user.id
    arts = db.get_articles(uid)
    # Filter articles that have competitors
    arts_with_comps = []
    for a in arts:
        comps = db.get_competitors(uid, a["id"])
        if comps:
            arts_with_comps.append((a, comps))
    if not arts_with_comps:
        await callback.answer("Нет артикулов с конкурентами. Добавь в ⚙️ Настройки → Полки.", show_alert=True)
        return

    await callback.answer()
    await callback.message.edit_text(
        f"⏳ Сканирую полки для {len(arts_with_comps)} артикулов...",
        parse_mode="HTML",
    )

    chat_id = callback.message.chat.id
    msg_id = callback.message.message_id
    task = asyncio.create_task(_do_shelf_check_all(uid, chat_id, msg_id, arts_with_comps))
    _background_tasks.add(task)
    task.add_done_callback(_background_tasks.discard)


@router.callback_query(F.data.startswith("shelf_check_"))
async def shelf_check(callback: CallbackQuery):
    uid = callback.from_user.id
    art_id = int(callback.data.replace("shelf_check_", ""))
    article = db.get_article_by_id(uid, art_id)
    if not article:
        await callback.answer("Артикул не найден")
        return

    competitors = db.get_competitors(uid, art_id)
    if not competitors:
        await callback.answer("Добавь конкурентов в ⚙️ Настройки → Полки", show_alert=True)
        return

    await callback.answer()
    sku = article["sku"]
    art_name = article.get("name") or ""

    await callback.message.edit_text(
        f"⏳ Сканирую полки для <b>{sku}</b> ({len(competitors)} конкурентов)...",
        parse_mode="HTML",
    )

    chat_id = callback.message.chat.id
    msg_id = callback.message.message_id
    task = asyncio.create_task(_do_shelf_check(uid, chat_id, msg_id, article, competitors))
    _background_tasks.add(task)
    task.add_done_callback(_background_tasks.discard)


async def _do_shelf_check(uid: int, chat_id: int, msg_id: int, article: dict, competitors: list):
    """Background task: scan recommendation shelves."""
    try:
        sku = article["sku"]
        art_name = article.get("name") or ""

        # Fill missing brand names
        for c in competitors:
            if not c.get("competitor_name"):
                brand = await parser.fetch_brand(c["competitor_sku"])
                if brand:
                    c["competitor_name"] = brand
                    db.update_competitor_name(uid, c["id"], brand)

        comp_skus = [c["competitor_sku"] for c in competitors]

        start = time.time()
        results = await parser.recom_scan_all(sku, comp_skus)
        elapsed = time.time() - start

        text = _format_shelf_results(sku, competitors, results, elapsed, name=art_name)
        await bot.edit_message_text(
            text,
            chat_id=chat_id,
            message_id=msg_id,
            parse_mode="HTML",
            reply_markup=section_nav_kb("menu_shelves"),
        )
    except Exception as e:
        logger.error(f"Shelf check error: {e}")
        try:
            await bot.edit_message_text(
                f"Ошибка: {e}",
                chat_id=chat_id,
                message_id=msg_id,
                reply_markup=section_nav_kb("menu_shelves"),
            )
        except Exception:
            pass


async def _do_shelf_check_all(uid: int, chat_id: int, msg_id: int, arts_with_comps: list):
    """Background task: scan shelves for all articles."""
    try:
        start = time.time()
        all_texts = []

        for article, competitors in arts_with_comps:
            sku = article["sku"]
            art_name = article.get("name") or ""

            # Fill missing brand names
            for c in competitors:
                if not c.get("competitor_name"):
                    brand = await parser.fetch_brand(c["competitor_sku"])
                    if brand:
                        c["competitor_name"] = brand
                        db.update_competitor_name(uid, c["id"], brand)

            comp_skus = [c["competitor_sku"] for c in competitors]
            results = await parser.recom_scan_all(sku, comp_skus)
            block = _format_shelf_block(sku, competitors, results, name=art_name)
            all_texts.append(block)

        elapsed = time.time() - start
        now = datetime.now().strftime("%H:%M %d.%m")
        full_text = f"{now}{_elapsed_str(elapsed)}\n\n" + "\n\n".join(all_texts)

        if len(full_text) <= 4000:
            await bot.edit_message_text(
                full_text,
                chat_id=chat_id,
                message_id=msg_id,
                parse_mode="HTML",
                reply_markup=section_nav_kb("menu_shelves"),
            )
        else:
            await bot.edit_message_text(
                f"{now}{_elapsed_str(elapsed)}",
                chat_id=chat_id,
                message_id=msg_id,
                reply_markup=section_nav_kb("menu_shelves"),
            )
            for block in all_texts:
                await bot.send_message(chat_id, block, parse_mode="HTML")
    except Exception as e:
        logger.error(f"Shelf check all error: {e}")
        try:
            await bot.edit_message_text(
                f"Ошибка: {e}",
                chat_id=chat_id,
                message_id=msg_id,
                reply_markup=section_nav_kb("menu_shelves"),
            )
        except Exception:
            pass


def _format_shelf_block(sku: str, competitors: list, results: dict, name: str = "") -> str:
    """Format shelf results as a <pre> block (no timestamp header)."""
    header = f"{sku} — {name}" if name else sku
    query_lines = []
    for c in competitors:
        comp_sku = c["competitor_sku"]
        comp_name = c.get("competitor_name") or ""
        r = results.get(comp_sku, {})
        if r.get("error"):
            pos_str = "ERR"
        elif r.get("position") is not None:
            pos_str = str(r["position"])
        else:
            pos_str = "—"
        label = comp_sku
        if comp_name:
            label += f" {comp_name}"
        if len(label) > 26:
            label = label[:25] + "…"
        padding = max(1, 28 - len(label))
        query_lines.append(f"{label}{' ' * padding}│ {pos_str:>4} │")
    col_header = f"{'':28}│  поз │"
    col_sep = f"{'':28}│------│"
    lines = [header, col_header, col_sep] + query_lines
    return f"<pre>{chr(10).join(lines)}</pre>"


def _format_shelf_results(sku: str, competitors: list, results: dict,
                          elapsed: float = None, name: str = "") -> str:
    """Format shelf scan results."""
    now = datetime.now().strftime("%H:%M %d.%m")
    header = f"{sku} — {name}" if name else sku

    query_lines = []
    errors = 0
    for c in competitors:
        comp_sku = c["competitor_sku"]
        comp_name = c.get("competitor_name") or ""
        r = results.get(comp_sku, {})

        if r.get("error"):
            pos_str = "ERR"
            errors += 1
        elif r.get("position") is not None:
            pos_str = str(r["position"])
        else:
            pos_str = "—"

        label = comp_sku
        if comp_name:
            label += f" {comp_name}"
        if len(label) > 26:
            label = label[:25] + "…"
        padding = max(1, 28 - len(label))
        query_lines.append(f"{label}{' ' * padding}│ {pos_str:>4} │")

    col_header = f"{'':28}│  поз │"
    col_sep = f"{'':28}│------│"
    lines = [header, col_header, col_sep] + query_lines

    text = f"<b>🏪 {escape(sku)}</b> | {now}{_elapsed_str(elapsed)}\n\n"
    text += f"<pre>{chr(10).join(lines)}</pre>"

    if errors:
        text += f"\n⚠️ {errors} запросов не выполнены"
    return text


# --- Scheduler ---

@bot_priority_job
async def scheduled_parse():
    """Auto-parse only articles that users explicitly enabled."""
    logger.info("Scheduled auto-parse started")
    users = db.get_allowed_users()

    async def parse_user(uid):
        try:
            all_arts = db.get_articles(uid)
            arts = [a for a in all_arts if a.get("auto_check")]
            if not arts:
                return

            all_blocks = []
            all_position_sets = []
            start = time.time()

            task_infos = []
            for article in arts:
                sku = article["sku"]
                nm_id = int(sku) if sku.isdigit() else 0
                if not nm_id:
                    continue
                queries_list = db.get_queries(uid, article["id"])
                if not queries_list:
                    continue
                keywords = [q["query"] for q in queries_list]
                task_infos.append((article, queries_list, keywords))

            futures = [await position_queue.submit(uid, int(article["sku"]), keywords, label=article["sku"])
                       for article, queries_list, keywords in task_infos]
            for (article, queries_list, keywords), future in zip(task_infos, futures):
                sku = article["sku"]
                art_name = article.get("name") or ""
                positions = await future
                all_position_sets.append(positions)
                lines = _format_evirma_block(sku, keywords, positions, name=art_name)
                all_blocks.append(lines)

                _save_evirma_positions(uid, article, queries_list, positions)

            elapsed = time.time() - start

            if not all_blocks:
                return

            now = datetime.now().strftime("%H:%M %d.%m")
            separator = ["────────────────────────────┴──────┴──────┘"]
            all_lines = []
            for i, block in enumerate(all_blocks):
                all_lines.extend(block)
                if i < len(all_blocks) - 1:
                    all_lines.extend(separator); all_lines.append("")

            text = f"{now} | {elapsed:.1f}с\n\n<pre>{chr(10).join(all_lines)}</pre>"
            text += _evirma_error_notice(all_position_sets)

            if len(text) > 4000:
                for i, block in enumerate(all_blocks):
                    block_text = f"<pre>{chr(10).join(block)}</pre>"
                    await bot.send_message(uid, block_text, parse_mode="HTML")
                error_notice = _evirma_error_notice(all_position_sets)
                if error_notice:
                    await bot.send_message(uid, error_notice.lstrip(), parse_mode="HTML")
            else:
                await bot.send_message(uid, text, parse_mode="HTML")

        except Exception as e:
            logger.error(f"Scheduled parse error for {uid}: {e}")

    for u in users:
        await parse_user(u["telegram_id"])


def reschedule_parser():
    """Update scheduler interval."""
    # Use owner's interval as global
    users = db.get_allowed_users()
    owner = next((u for u in users if u["is_owner"]), None)
    uid = owner["telegram_id"] if owner else 0
    interval = int(db.get_setting(uid, "interval_minutes") or 15) if uid else 15

    if scheduler.get_job("auto_parse"):
        scheduler.remove_job("auto_parse")

    scheduler.add_job(
        scheduled_parse,
        trigger=IntervalTrigger(minutes=interval),
        id="auto_parse",
        replace_existing=True,
        max_instances=1,
        coalesce=True,
    )
    logger.info(f"Scheduler set to {interval} min interval")


async def _save_queue_progress(task, keyword, value):
    if not db.is_user_allowed(task.uid):
        return
    article = next((a for a in db.get_articles(task.uid) if a["sku"] == str(task.nm_id)), None)
    if article:
        queries = [q for q in db.get_queries(task.uid, article["id"]) if q["query"] == keyword]
        _save_evirma_positions(task.uid, article, queries, {keyword: value})


async def _deliver_restored_job(task, results):
    if not db.is_user_allowed(task.uid):
        return
    text = "♻️ Проверка восстановлена после перезапуска.\n\n" + _format_evirma_results(
        str(task.nm_id), task.keywords, results)
    # Large restored jobs are split by keyword to preserve valid HTML boundaries.
    if len(text) <= 4000:
        await bot.send_message(task.uid, text, parse_mode="HTML")
    else:
        for keyword in task.keywords:
            await bot.send_message(task.uid, _format_evirma_results(str(task.nm_id), [keyword], results), parse_mode="HTML")


async def _maintain_wb_sessions():
    try:
        await asyncio.to_thread(wb_sessions.maintain)
        events = wb_sessions.pending_events()
        if not events:
            return
        owners = [u for u in db.get_allowed_users() if u["is_owner"]]
        lines = []
        for event in events:
            name = _wb_session_label(wb_sessions.snapshot(event["session_id"]))
            if event["kind"] == "unavailable":
                state = event["detail"].rsplit(": ", 1)[-1]
                line = name + ": " + _SESSION_STATES.get(state, "нужна проверка")
            elif event["kind"] == "switched":
                line = "Рабочая сессия: " + name
            elif event["kind"] == "restored":
                line = name + ": сессия восстановлена"
            else:
                line = event["detail"]
            if line not in lines:
                lines.append(line)
        rows = wb_sessions.list_sessions()
        notice = _blocked_search_notice(rows)
        if notice:
            lines.append(notice)
        elif rows and not any(r["state"] == "healthy" for r in rows):
            lines.append("Нет подтверждённых рабочих сессий. Задания сохраняются; проверьте вход.")
        text = "🔐 WB-сессии\n" + "\n".join(lines) + "\nПодробности — в настройках бота."
        for owner in owners:
            await bot.send_message(owner["telegram_id"], text)
        if owners:
            wb_sessions.acknowledge_events([e["id"] for e in events])
    except Exception as error:
        logger.warning("WB session maintenance: %s", type(error).__name__)


# --- Main ---

async def main():
    wb_sessions.initialize()
    position_queue.authorize = db.is_user_allowed
    position_queue.on_progress = _save_queue_progress
    position_queue.on_restored_complete = _deliver_restored_job
    scheduler.add_job(_maintain_wb_sessions, "interval", seconds=60, id="wb_sessions",
                      max_instances=1, coalesce=True, replace_existing=True)
    reschedule_parser()
    scheduler.start()
    await position_queue.start()

    logger.info("Bot starting...")
    logger.info("Start polling")
    try:
        await dp.start_polling(bot, polling_timeout=1)
    finally:
        scheduler.shutdown(wait=False)
        await position_queue.stop()


if __name__ == "__main__":
    db.init_db()
    asyncio.run(main())
