"""
GDE.WTF — бот проекта для управления сообществами и модерации в Telegram.
Python 3.11+, aiogram 3, PostgreSQL.
Set TELEGRAM_BOT_TOKEN and DATABASE_URL in environment.
"""
from __future__ import annotations

import asyncio
import aiohttp
import ast
import difflib
import json
import platform
import random
import sys
from io import BytesIO
from html import escape
import logging
import os
import re
import time
import threading
import weakref
import signal
from concurrent.futures import ThreadPoolExecutor
from collections import defaultdict, deque
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
from typing import Any

from pear_core import (
    acknowledge_activity, activity_spool_size, check_schema, format_panel,
    parse_duration_prefix as _shared_parse_duration_prefix,
    pending_activity, spool_activity, spool_activity_batch,
)

from aiogram import Bot, Dispatcher, F, Router, BaseMiddleware
from aiogram.client.default import DefaultBotProperties
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.methods import GetUpdates
from aiogram.enums import ChatMemberStatus, ChatType, ParseMode
from aiogram.exceptions import TelegramBadRequest, TelegramConflictError, TelegramForbiddenError, TelegramNetworkError, TelegramRetryAfter, TelegramServerError
from aiogram.filters import Command, CommandStart
from aiogram.types import (
    BotCommand, BotCommandScopeAllGroupChats, BotCommandScopeAllPrivateChats,
    BotCommandScopeChat, ChatPermissions, KeyboardButton, Message, CallbackQuery, BufferedInputFile,
    ReplyKeyboardMarkup, ReplyKeyboardRemove, InlineKeyboardButton, InlineKeyboardMarkup, WebAppInfo, MenuButtonWebApp,
)
from postgres_adapter import PostgresClient, create_client_from_env
from gdewtf_reliability import (
    PersistentUpdateDeduplicationMiddleware, LatencyProfiler, ensure_reliability_schema,
    begin_gdewtf_operation, finish_gdewtf_operation,
)

try:
    import fcntl
except ImportError:  # pragma: no cover - flock is available on the Linux bot runner
    fcntl = None

_PROCESS_LOCK_HANDLE = None

def acquire_single_instance_lock() -> None:
    """Prevent two local polling processes from using the same bot token."""
    global _PROCESS_LOCK_HANDLE
    if fcntl is None:
        log.warning("Process lock unavailable on this platform; rely on deployment concurrency controls")
        return
    lock_path = os.getenv("BOT_LOCK_PATH", "/tmp/pear_cm_polling.lock")
    handle = open(lock_path, "w", encoding="utf-8")
    # Fail fast instead of hanging indefinitely when a second local process starts.
    # A blocking flock(handle.fileno(), fcntl.LOCK_EX) would wait forever here;
    # this lock only coordinates processes sharing this filesystem and cannot prevent
    # a second container/host from polling the same Telegram token.
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError as exc:
        handle.close()
        raise RuntimeError(
            f"Another GDE.WTF process already holds {lock_path}; refusing duplicate polling"
        ) from exc
    _PROCESS_LOCK_HANDLE = handle  # Keep the descriptor open for the entire process lifetime.
    log.info("Single-instance polling lock acquired: %s", lock_path)


# ── Configuration ────────────────────────────────────────────────────────────
OWNER_ID = int(os.getenv("BOT_OWNER_ID", "6652898792"))
BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
MOSCOW_TZ = ZoneInfo("Europe/Moscow")
MINI_APP_URL = "https://awesome371828.github.io/gdewtfmanager/?v=20261024-direct-embed"

def moscow_now() -> datetime:
    """Current aware Moscow time (MSK, UTC+3), updated from system time."""
    return datetime.now(MOSCOW_TZ)

def format_moscow_time(value: datetime) -> str:
    """Format an aware/UTC datetime in Moscow time."""
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    dt = value.astimezone(MOSCOW_TZ)
    return dt.strftime("%d.%m.%Y в %H:%M:%S") + f".{dt.microsecond // 1000:03d} МСК"

logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
log = logging.getLogger("pear_cm")

# Self-contained GDE.WTF integration: Relax Dev may deploy iris.py without extra modules.
log_gdewtf = logging.getLogger("pear_cm.gdewtf")
gdewtf_router = Router(name="gdewtf_moder_api")

API_BASE = os.getenv("GDEWTF_API_BASE", "https://map.gde.wtf/api/ext").rstrip("/")
API_KEY = os.getenv("GDEWTF_API_KEY", "").strip()
try:
    OWNER_ID = int(os.getenv("BOT_OWNER_ID", "6652898792"))
except ValueError:
    OWNER_ID = 0

# Bound ordinary API reads so a degraded upstream cannot freeze a command for
# several seconds. Endpoints that mutate data or authorize privileged actions
# pass an explicit, larger timeout at the call site.
_TIMEOUT = aiohttp.ClientTimeout(total=4.0, connect=1.0, sock_read=3.0)
# Reuse keep-alive connections to avoid a fresh DNS/TCP/TLS handshake on every
# command. The API session is closed cleanly with the bot during shutdown.
_API_SESSION: aiohttp.ClientSession | None = None
_API_SESSION_LOCK = asyncio.Lock()
_SHUTDOWN_EVENT: asyncio.Event | None = None

# Short TTL cache for idempotent reads: prevents bursts of identical API
# requests from piling up behind network latency. Mutation responses invalidate it.
_GDEWTF_API_CACHE: dict[tuple[str, str], tuple[float, dict[str, Any]]] = {}
_GDEWTF_API_CACHE_TTL = {"/mods": 4.0, "/cities": 900.0, "/ping": 2.0, "/mod": 10.0}
_GDEWTF_API_CACHE_LOCK = asyncio.Lock()


class _GDEWTFAPICircuitBreaker:
    """Fail fast during upstream outages and allow one probe after cooldown."""
    def __init__(self, threshold: int = 3, cooldown: float = 15.0) -> None:
        self.threshold = threshold
        self.cooldown = cooldown
        self.failures = 0
        self.open_until = 0.0
        self.probe_in_flight = False

    def allow(self) -> bool:
        now = time.monotonic()
        if self.open_until > now:
            return False
        if self.open_until:
            if self.probe_in_flight:
                return False
            self.probe_in_flight = True
        return True

    def success(self) -> None:
        self.failures = 0
        self.open_until = 0.0
        self.probe_in_flight = False

    def failure(self) -> None:
        now = time.monotonic()
        # Several requests may already be in flight when the threshold is hit.
        # Count only the transition into OPEN once; late failures must not keep
        # extending the cooldown or flood the logs.
        if self.open_until > now:
            return
        self.probe_in_flight = False
        self.failures += 1
        if self.failures >= self.threshold:
            self.open_until = now + self.cooldown
            log_gdewtf.warning(
                "GDE.WTF API circuit opened for %.1fs after %s consecutive transport failures",
                self.cooldown, self.failures,
            )


_GDEWTF_API_CIRCUIT = _GDEWTFAPICircuitBreaker()
_GDEWTF_CITY_API_CIRCUIT = _GDEWTFAPICircuitBreaker()
# A slow profile endpoint must not prevent a controller from using a healthy
# moderator directory, diagnostics, or a separately journaled mutation.
_GDEWTF_PROFILE_API_CIRCUIT = _GDEWTFAPICircuitBreaker()
# Directory timeouts must not open the circuit for unrelated reads/writes.
_GDEWTF_MODS_API_CIRCUIT = _GDEWTFAPICircuitBreaker()
# Unresponsive mutations must not cut off healthy GET diagnostics.
_GDEWTF_WRITE_API_CIRCUIT = _GDEWTFAPICircuitBreaker()


def _gdewtf_cache_key(path: str, params: dict[str, Any] | None) -> tuple[str, str]:
    normalized_path = "/" + path.lstrip("/")
    normalized_params = json.dumps(params or {}, sort_keys=True, ensure_ascii=False, default=str)
    return normalized_path, normalized_params


def _gdewtf_invalidate_api_cache(*, preserve_access: bool = False) -> None:
    # Clear all read snapshots after writes so profiles, warns and lists don't stay stale.
    _GDEWTF_API_CACHE.clear()
    if not preserve_access:
        _GDEWTF_ACCESS_CACHE.clear()


def _gdewtf_stale_read(
    cache_key: tuple[str, str] | None, path: str
) -> dict[str, Any] | None:
    """Return a briefly stale, read-only public list during a short upstream outage.

    Never use stale moderator profiles for permission checks or mutations.
    Only /mods and /cities are safe to serve from this fallback.
    """
    if cache_key is None or path not in {"/mods", "/cities"}:
        return None
    cached = _GDEWTF_API_CACHE.get(cache_key)
    if cached is None:
        return None
    max_age = 30.0 if path == "/mods" else 86400.0
    age = time.monotonic() - cached[0]
    if age > max_age or not cached[1].get("ok"):
        return None
    result = dict(cached[1])
    result["stale_cache"] = True
    log_gdewtf.warning("Serving briefly cached read-only API result for %s (age=%.1fs)", path, age)
    return result


async def _api_request(method: str, path: str, *, params: dict[str, Any] | None = None,
               body: dict[str, Any] | None = None,
               request_timeout: aiohttp.ClientTimeout | None = None,
               skip_cache: bool = False) -> dict[str, Any]:
    if not API_KEY:
        return {"ok": False, "error": "api_key_not_configured"}
    headers = {
        "Authorization": f"Bearer {API_KEY}",
        "X-API-Key": API_KEY,
        "Accept": "application/json",
    }
    global _API_SESSION
    normalized_path = "/" + path.lstrip("/")
    if method.upper() != "GET":
        circuit = _GDEWTF_WRITE_API_CIRCUIT
    elif normalized_path == "/cities":
        circuit = _GDEWTF_CITY_API_CIRCUIT
    elif method.upper() == "GET" and normalized_path == "/mod":
        circuit = _GDEWTF_PROFILE_API_CIRCUIT
    elif method.upper() == "GET" and normalized_path == "/mods":
        circuit = _GDEWTF_MODS_API_CIRCUIT
    else:
        circuit = _GDEWTF_API_CIRCUIT
    cache_ttl = _GDEWTF_API_CACHE_TTL.get(normalized_path, 0.0) if method == "GET" and not skip_cache else 0.0
    cache_key = _gdewtf_cache_key(normalized_path, params) if cache_ttl else None
    if cache_key is not None:
        cached = _GDEWTF_API_CACHE.get(cache_key)
        if cached and time.monotonic() - cached[0] < cache_ttl:
            return dict(cached[1])
    if not circuit.allow():
        return {"ok": False, "error": "api_unavailable", "detail": "circuit_open"}
    request_started = time.monotonic()
    try:
        if _API_SESSION is None or _API_SESSION.closed:
            async with _API_SESSION_LOCK:
                if _API_SESSION is None or _API_SESSION.closed:
                    _API_SESSION = aiohttp.ClientSession(
                        timeout=_TIMEOUT,
                        headers=headers,
                        connector=aiohttp.TCPConnector(
                            limit=100, limit_per_host=80, ttl_dns_cache=600,
                            keepalive_timeout=20, enable_cleanup_closed=True,
                        ),
                    )
        async with _API_SESSION.request(
            method, f"{API_BASE}/{path.lstrip('/')}",
            params=params if method == "GET" else None,
            json=body if method != "GET" else None,
            timeout=request_timeout or _TIMEOUT,
        ) as response:
                # Be tolerant of API gateways that return a list, a nested
                # {data: ...} envelope, plain text, or a successful empty body.
                # Keep the HTTP status authoritative for transport-level success.
                raw_text = await response.text()
                elapsed = time.monotonic() - request_started
                if elapsed >= 0.75:
                    log_gdewtf.warning(
                        "GDE.WTF API slow response (%s %s, status=%s, duration_ms=%.0f)",
                        method, normalized_path, response.status, elapsed * 1000,
                    )
                try:
                    parsed = json.loads(raw_text) if raw_text.strip() else None
                except (json.JSONDecodeError, UnicodeDecodeError):
                    parsed = None

                if isinstance(parsed, dict):
                    data = parsed
                    nested = data.get("data")
                    if isinstance(nested, dict):
                        # Merge common {ok/success, data: {...}} envelopes even
                        # when the envelope already contains an "ok" field.
                        data = {**{k: v for k, v in data.items() if k != "data"}, **nested}
                    elif isinstance(nested, list):
                        list_key = "cities" if normalized_path == "/cities" else (
                            "mods" if normalized_path == "/mods" else (
                                "log" if normalized_path == "/log" else "items"
                            )
                        )
                        data = {**data, list_key: nested}
                        data.pop("data", None)
                    if response.status >= 400:
                        data["ok"] = False
                    elif "ok" not in data:
                        success = data.get("success")
                        data["ok"] = success if isinstance(success, bool) else not bool(data.get("error"))
                elif isinstance(parsed, list):
                    key = "cities" if path.rstrip("/") == "/cities" else (
                        "mods" if path.rstrip("/") == "/mods" else (
                            "log" if path.rstrip("/") == "/log" else "items"
                        )
                    )
                    data = {"ok": response.status < 400, key: parsed}
                elif response.status < 400 and normalized_path == "/ping":
                    # Only the health endpoint may legitimately return plain "pong".
                    data = {"ok": True, "message": (raw_text.strip()[:180] or "HTTP response without body")}
                else:
                    # A non-JSON response from a data endpoint is not an empty success.
                    data = {"ok": False, "error": "invalid_api_response"}
                if response.status >= 500:
                    circuit.failure()
                    data["ok"] = False
                    data.setdefault("error", "api_unavailable")
                    data.setdefault("detail", "upstream_server_error")
                elif response.status == 429:
                    circuit.failure()
                    data["ok"] = False
                    data.setdefault("error", "rate_limited")
                    retry_after = response.headers.get("Retry-After")
                    if retry_after:
                        data.setdefault("retry_after", retry_after[:40])
                else:
                    circuit.success()
                if response.status >= 400:
                    data.setdefault("ok", False)
                    data.setdefault("http_status", response.status)
                if not data.get("ok") and cache_key is not None:
                    stale = _gdewtf_stale_read(cache_key, normalized_path)
                    if stale is not None:
                        return stale
                # Cache only successful GET responses. Error states and writes are never cached.
                if cache_key is not None and data.get("ok"):
                    _GDEWTF_API_CACHE[cache_key] = (time.monotonic(), dict(data))
                    # Bound memory if many different profile IDs are queried.
                    if len(_GDEWTF_API_CACHE) > 500:
                        cutoff = time.monotonic() - 30.0
                        for old_key, (stored_at, _) in list(_GDEWTF_API_CACHE.items()):
                            if stored_at < cutoff:
                                _GDEWTF_API_CACHE.pop(old_key, None)
                        while len(_GDEWTF_API_CACHE) > 500:
                            _GDEWTF_API_CACHE.pop(next(iter(_GDEWTF_API_CACHE)))
                elif method != "GET" and data.get("ok"):
                    _gdewtf_invalidate_api_cache(preserve_access=path in {"/mod/set", "/warn"})
                return data
    except asyncio.TimeoutError as exc:
        circuit.failure()
        log_gdewtf.warning(
            "GDE.WTF API timeout (%s %s, base=%s, total=%.1fs)",
            method, path, API_BASE, (request_timeout or _TIMEOUT).total,
        )
        stale = _gdewtf_stale_read(cache_key, normalized_path) if cache_key is not None else None
        if stale is not None:
            return stale
        return {"ok": False, "error": "api_unavailable", "detail": "timeout"}
    except aiohttp.ClientConnectorError as exc:
        circuit.failure()
        # This distinguishes DNS/TCP/TLS connection failures from a slow API response.
        log_gdewtf.warning(
            "GDE.WTF API connection failed (%s %s, base=%s): %s: %s",
            method, path, API_BASE, type(exc).__name__, str(exc)[:240],
        )
        stale = _gdewtf_stale_read(cache_key, normalized_path) if cache_key is not None else None
        if stale is not None:
            return stale
        return {"ok": False, "error": "api_unavailable", "detail": "connection"}
    except aiohttp.ClientError as exc:
        circuit.failure()
        log_gdewtf.warning(
            "GDE.WTF API client error (%s %s, base=%s): %s: %s",
            method, path, API_BASE, type(exc).__name__, str(exc)[:240],
        )
        stale = _gdewtf_stale_read(cache_key, normalized_path) if cache_key is not None else None
        if stale is not None:
            return stale
        return {"ok": False, "error": "api_unavailable", "detail": "client_error"}
    except (OSError, RuntimeError, ValueError) as exc:
        circuit.failure()
        log_gdewtf.exception(
            "GDE.WTF API request setup/transport failed (%s %s, base=%s): %s",
            method, path, API_BASE, type(exc).__name__,
        )
        stale = _gdewtf_stale_read(cache_key, normalized_path) if cache_key is not None else None
        if stale is not None:
            return stale
        return {"ok": False, "error": "api_unavailable", "detail": "unexpected_client_error"}


# Coalesce concurrent identical GETs. The cache prevents repeated calls after a
# response; this in-flight map also prevents a burst of simultaneous commands
# from all issuing the same upstream request before the first response arrives.
_GDEWTF_API_INFLIGHT: dict[tuple[str, str, str], asyncio.Future] = {}


async def _api(method: str, path: str, *, params: dict[str, Any] | None = None,
               body: dict[str, Any] | None = None,
               request_timeout: aiohttp.ClientTimeout | None = None,
               skip_cache: bool = False) -> dict[str, Any]:
    normalized_path = "/" + path.lstrip("/")
    cache_ttl = (
        _GDEWTF_API_CACHE_TTL.get(normalized_path, 0.0)
        if method.upper() == "GET" and not skip_cache else 0.0
    )
    if cache_ttl <= 0:
        return await _api_request(
            method, path, params=params, body=body,
            request_timeout=request_timeout, skip_cache=skip_cache,
        )

    cache_key = _gdewtf_cache_key(normalized_path, params)
    timeout_total = request_timeout.total if request_timeout is not None else _TIMEOUT.total
    inflight_key = (cache_key[0], cache_key[1], str(timeout_total))
    now = time.monotonic()
    cached = _GDEWTF_API_CACHE.get(cache_key)
    if cached and now - cached[0] < cache_ttl:
        return dict(cached[1])

    owner = False
    async with _GDEWTF_API_CACHE_LOCK:
        # Re-check under the lock: another request may have populated the cache
        # while this coroutine was waiting to enter the critical section.
        cached = _GDEWTF_API_CACHE.get(cache_key)
        if cached and time.monotonic() - cached[0] < cache_ttl:
            return dict(cached[1])
        future = _GDEWTF_API_INFLIGHT.get(inflight_key)
        if future is None:
            future = asyncio.get_running_loop().create_future()
            _GDEWTF_API_INFLIGHT[inflight_key] = future
            owner = True

    if not owner:
        # Shield the shared request from cancellation of an individual waiter.
        return dict(await asyncio.shield(future))

    result: dict[str, Any] | None = None
    try:
        result = await _api_request(
            method, path, params=params, body=body,
            request_timeout=request_timeout, skip_cache=skip_cache,
        )
        return result
    finally:
        async with _GDEWTF_API_CACHE_LOCK:
            if not future.done():
                future.set_result(dict(result or {
                    "ok": False, "error": "api_unavailable",
                    "detail": "shared_request_interrupted",
                }))
            if _GDEWTF_API_INFLIGHT.get(inflight_key) is future:
                _GDEWTF_API_INFLIGHT.pop(inflight_key, None)


async def _gdewtf_write(
    message: Message, action: str, target: str, path: str,
    body: dict[str, Any], *,
    request_timeout: aiohttp.ClientTimeout | None = None,
) -> dict[str, Any]:
    """Journal a mutation before sending it; never blindly replay an ambiguous write."""
    database = globals().get("db")
    actor = getattr(getattr(message, "from_user", None), "id", 0) or 0
    chat_id = int(getattr(getattr(message, "chat", None), "id", 0) or 0)
    message_id = int(getattr(message, "message_id", 0) or 0)
    if database is None or not chat_id or not message_id:
        return {"ok": False, "error": "operation_journal_unavailable"}
    event_key = f"gdewtf:{chat_id}:{message_id}:{action.casefold()}"
    try:
        claimed = await asyncio.to_thread(
            begin_gdewtf_operation, database,
            event_key=event_key, chat_id=chat_id, message_id=message_id,
            actor_id=int(actor), action=action, target=target,
            request_payload=body,
        )
    except Exception as exc:
        log_gdewtf.exception(
            "Could not persist GDE.WTF operation intent (action=%s chat=%s message=%s)",
            action, chat_id, message_id,
        )
        return {"ok": False, "error": "operation_journal_unavailable", "detail": type(exc).__name__}
    if not claimed:
        log_gdewtf.warning(
            "Duplicate GDE.WTF mutation suppressed (action=%s chat=%s message=%s)",
            action, chat_id, message_id,
        )
        return {"ok": False, "error": "duplicate_operation"}

    try:
        result = await _api("POST", path, body=body, request_timeout=request_timeout)
    except BaseException as exc:
        try:
            await asyncio.shield(asyncio.to_thread(
                finish_gdewtf_operation, database, event_key, "uncertain",
                f"{type(exc).__name__}: {str(exc)[:700]}",
            ))
        except Exception:
            log.exception("Could not mark interrupted GDE.WTF operation uncertain: %s", event_key)
        raise

    error = str(result.get("error") or "")
    detail = str(result.get("detail") or "")
    status_code = int(result.get("http_status") or 0)
    ambiguous = (
        (error == "api_unavailable" and detail in {
            "timeout", "connection", "client_error", "unexpected_client_error",
        })
        or status_code >= 500
    )
    final_status = "succeeded" if result.get("ok") else ("uncertain" if ambiguous else "failed")
    try:
        await asyncio.to_thread(
            finish_gdewtf_operation, database, event_key, final_status,
            None if result.get("ok") else f"{error or 'unknown_error'}:{detail}"[:700],
        )
    except Exception:
        # The upstream response remains authoritative, but the journal must show
        # an unfinished intent so an operator can reconcile it after a restart.
        log.exception(
            "Could not finalize GDE.WTF operation journal (action=%s key=%s status=%s)",
            action, event_key, final_status,
        )
    if ambiguous:
        result = {**result, "operation_uncertain": True}
    return result


async def _gdewtf_mark_operation(
    message: Message, action: str, status: str, error: str | None = None,
) -> None:
    database = globals().get("db")
    if database is None:
        return
    chat_id = int(getattr(getattr(message, "chat", None), "id", 0) or 0)
    message_id = int(getattr(message, "message_id", 0) or 0)
    if not chat_id or not message_id:
        return
    event_key = f"gdewtf:{chat_id}:{message_id}:{action.casefold()}"
    try:
        await asyncio.to_thread(finish_gdewtf_operation, database, event_key, status, error)
    except Exception:
        log.exception("Could not update GDE.WTF operation journal key=%s", event_key)


def _clean(value: Any, default: str = "—") -> str:
    if value is None or value == "":
        return default
    return escape(str(value))


def _mod_line(mod: dict[str, Any]) -> str:
    """Compact, non-pinging moderator row with a clickable profile name."""
    display = str(mod.get("nick") or mod.get("name") or mod.get("username") or mod.get("pub") or "?").strip()
    username = str(mod.get("username") or "").strip().lstrip("@")
    tg_id = mod.get("tg_id") or mod.get("telegram_id") or mod.get("user_id")
    safe_name = _clean(display)
    try:
        numeric_id = int(tg_id or 0)
    except (TypeError, ValueError):
        numeric_id = 0
    if username and re.fullmatch(r"[A-Za-z0-9_]{5,32}", username):
        linked_name = f'<a href="https://t.me/{escape(username, quote=True)}">{safe_name}</a>'
    else:
        linked_name = safe_name
    city = mod.get("city_name") or mod.get("city") or "—"
    role = mod.get("role_label") or mod.get("role") or "—"
    pub = mod.get("pub") or "—"
    # One compact line per person; usernames are deliberately plain text to avoid pings.
    username_label = f" · <code>@{_clean(username)}</code>" if username else ""
    return (
        f"• <b>{_clean(role)}</b> ({linked_name}){username_label}"
        f" · {_clean(city)} · <code>{_clean(pub)}</code>"
    )


def _error_text(data: dict[str, Any]) -> str:
    err = str(data.get("error") or "unknown_error")
    detail = str(data.get("detail") or "")
    if data.get("operation_uncertain"):
        return (
            "Результат операции неизвестен: запрос мог быть выполнен GDE.WTF, "
            "но ответ не дошёл. НЕ повторяй команду сейчас — сначала проверь профиль/журнал."
        )
    if err == "api_unavailable" and detail == "connection":
        return "Не удалось подключиться к GDE.WTF (DNS/TCP/TLS). Проверь доступность домена с хоста Relax Dev."
    if err == "api_unavailable" and detail == "timeout":
        return "GDE.WTF API не ответил в отведённое время. Проверь доступность внешнего сервиса; бот продолжит обрабатывать другие команды."
    if err == "api_unavailable" and detail == "upstream_server_error":
        return "GDE.WTF вернул серверную ошибку. Для изменения статуса запрос мог быть принят — проверь профиль, не отправляй команду повторно."
    if err == "rate_limited":
        return "GDE.WTF ограничил частоту запросов. Подожди и повтори только после проверки результата предыдущего изменения."
    messages = {
        "api_key_not_configured": "Не задан секрет GDEWTF_API_KEY в окружении хоста.",
        "operation_journal_unavailable": "Не удалось надёжно записать операцию в PostgreSQL. Изменение в GDE.WTF НЕ отправлялось.",
        "duplicate_operation": "Эта операция с данного сообщения уже была отправлена или начата. Повтор заблокирован.",
        "api_unavailable": "GDE.WTF API временно недоступен или не ответил вовремя.",
        "rate_limited": "GDE.WTF временно ограничил частоту запросов.",
        "unauthorized": "Ключ GDE.WTF отклонён. Проверь GDEWTF_API_KEY.",
        "not_found": "Модератор не найден.",
        "not_a_moderator": "Этот аккаунт не является модератором.",
        "unknown_city": "Неизвестный город. Посмотри список командой «!города».",
        "cannot_manage_admin": "Через API нельзя изменять аккаунт администратора.",
        "reason_required": "Для предупреждения укажи причину.",
        "bad_nick": "Ник должен быть длиной 2–20 символов: буквы, цифры, _ или -.",
        "nick_reserved": "Этот ник зарезервирован.",
        "nick_taken": "Этот ник уже занят.",
        "bad_index": "Неверный номер предупреждения.",
        "invalid_api_response": "API вернул ответ в неожиданном формате.",
    }
    return messages.get(err, f"Ошибка GDE.WTF API: <code>{_clean(err)}</code>")


def _gdewtf_people_count(data: dict[str, Any]) -> int | None:
    """Extract an authoritative total from known count fields or a returned user list."""
    count_fields = (
        "people", "users", "members", "total_people", "total_users",
        "users_count", "people_count", "members_count", "user_count",
        "total", "count",
    )
    candidates: list[dict[str, Any]] = [data]
    for key in ("stats", "counts", "data", "project", "meta", "pagination"):
        nested = data.get(key)
        if isinstance(nested, dict):
            candidates.append(nested)
    for candidate in candidates:
        for field in count_fields:
            value = candidate.get(field)
            if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
                return value
            if isinstance(value, str) and value.strip().isdigit():
                return int(value.strip())
    # Do not use len(list) as a project total: endpoints may return only one page.
    return None


async def _gdewtf_fetch_people_count() -> tuple[int | None, str | None]:
    """Return only a total the documented API actually provides; never guess."""
    ping = await _api("GET", "/ping")
    if not ping.get("ok"):
        return None, _error_text(ping)

    count = _gdewtf_people_count(ping)
    if count is not None:
        return count, None

    # The documented moderator API exposes /ping, /mods and /cities, but does
    # not document a project-wide people-count endpoint. Do not probe guessed
    # routes (/stats, /people, /users): that creates extra timeouts and can turn
    # an unsupported HTML/404 response into a misleading "unexpected format".
    available: list[str] = []
    mods_count = ping.get("mods")
    cities_count = ping.get("cities")
    if isinstance(mods_count, (int, str)) and str(mods_count).isdigit():
        available.append(f"модераторов: {int(mods_count)}")
    if isinstance(cities_count, (int, str)) and str(cities_count).isdigit():
        available.append(f"городов: {int(cities_count)}")
    detail = (
        "Доступный API GDE.WTF не возвращает общее число всех участников; "
        "поддерживаемого метода для этого показателя нет."
    )
    if available:
        detail += " При этом API сообщает " + ", ".join(available) + "."
    return None, detail

def _profile(mod: dict[str, Any]) -> str:
    """Render only GDE.WTF data; local chat activity belongs to plain /profile."""
    warns = mod.get("warns") or []
    perms = mod.get("perms") or []
    body = (
        f"{_mod_line(mod)}\n"
        f"🆔 Telegram ID: <code>{_clean(mod.get('tg_id') or mod.get('telegram_id'))}</code>\n"
        f"🎖 Роль: {_clean(mod.get('role_label') or mod.get('role'))}\n"
        f"🏙 Город: {_clean(mod.get('city_name') or mod.get('city'))}\n"
        f"🗺 Регион: {_clean(mod.get('region'))}\n"
        f"⭐ Рейтинг GDE.WTF: <b>{_clean(mod.get('rating', 0))}</b> · варнов GDE.WTF: <b>{_clean(mod.get('warns_count', len(warns)))}</b>\n"
        f"🟢 Онлайн: {_clean('да' if mod.get('online') else 'нет')} · смена: {_clean('да' if mod.get('on_shift') else 'нет')}\n"
        f"⛔ Бан GDE.WTF: <b>{_clean('да' if mod.get('banned') else 'нет')}</b>\n"
        f"🔐 Права: {_clean(', '.join(map(str, perms)) or '—')}\n"
        f"💬 О себе: {_clean(mod.get('about'))}"
    )
    return format_panel("ПРОФИЛЬ GDE.WTF", body, "GDE.WTF · данные API")



def _help() -> str:
    body = (
        "<b>Просмотр</b>\n"
        "<code>!профиль</code> · профиль и статистика GDE.WTF; <code>!профиль q</code> · профиль @username/ID/RND\n"
        "<code>!кто q</code> · <code>!статус q</code> · <code>!права q</code>\n"
        "<code>!варны q</code> · <code>!журнал [q] [кол-во]</code> · <code>!поиск слово</code>\n"
        "<code>!модераторы [city_id]</code> · <code>!модеры</code> · <code>!города</code> · <code>!топ [city_id]</code> · <code>!ping</code>\n"
        "<code>!люди</code> · общее число участников, если API GDE.WTF публикует его в ответе /ping\n\n"
        "<b>Модерация</b>\n"
        "<code>!варн q [причина]</code> · <code>!снятьварн [q] [номер]</code> · <code>!снятьварны q</code>\n"
        "<code>!бан q [причина]</code> · <code>!разбан q</code> / <code>!анбан q</code> · <code>!снять q</code>\n\n"
        "<b>Управление командой</b>\n"
        "<code>!назначить q [город] [права]</code> · <code>!ник q новый_ник</code> / <code>!ник q -</code>\n"
        "<code>!амб q город</code> · <code>!модер q город</code> · <code>!рег q регион</code>\n"
        "<code>!город q city_id</code> / <code>!город q -</code> · <code>!rgov q регион [city1,city2]</code>\n\n"
        "<b>Ответ на сообщение</b>\n"
        "Ответь на сообщение модератора командой без q: <code>!профиль</code>, <code>!варны</code>, "
        "<code>!варн причина</code>, <code>!снять</code>, <code>!бан причина</code>, "
        "<code>!разбан</code>, <code>!снятьварн [номер]</code>, <code>!снятьварны</code>, "
        "<code>!ник новый_ник</code>, <code>!амб город</code>, <code>!модер город</code>, <code>!рег регион</code>, <code>!город city_id</code>, <code>!амб</code>, <code>!назначить</code>.\n"
        "Вместо q можно указать @username, Telegram ID или RND-код. Доступ определяется ролью и правами GDE.WTF."
    )
    return format_panel("КОМАНДЫ GDE.WTF", body, "GDE.WTF · справочник")

def _gdewtf_panel_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="👥 Состав", callback_data="gdepanel:mods"),
         InlineKeyboardButton(text="🏙 Города", callback_data="gdepanel:cities")],
        [InlineKeyboardButton(text="🏆 Рейтинг", callback_data="gdepanel:top"),
         InlineKeyboardButton(text="📜 Журнал", callback_data="gdepanel:logs")],
        [InlineKeyboardButton(text="🛰 Состояние API", callback_data="gdepanel:ping"),
         InlineKeyboardButton(text="👤 Участники", callback_data="gdepanel:people")],
        [InlineKeyboardButton(text="⚠️ Выдать варн", callback_data="gdepanel:warn"),
         InlineKeyboardButton(text="↩️ Снять варн", callback_data="gdepanel:clearwarn")],
        [InlineKeyboardButton(text="⛔ Заблокировать", callback_data="gdepanel:ban"),
         InlineKeyboardButton(text="🔓 Разблокировать", callback_data="gdepanel:unban")],
        [InlineKeyboardButton(text="➕ Назначить", callback_data="gdepanel:setmod"),
         InlineKeyboardButton(text="➖ Снять", callback_data="gdepanel:remove")],
        [InlineKeyboardButton(text="📖 Справка", callback_data="gdepanel:help")],
    ])

# Short-lived permission cache: avoids an extra GDE.WTF API lookup on every command.
_GDEWTF_ACCESS_CACHE: dict[int, tuple[float, dict[str, Any]]] = {}
# A verified profile is reused briefly to avoid making every command depend on
# the external API. Revocations still take effect within this short window.
_GDEWTF_ACCESS_CACHE_TTL = 30.0
_GDEWTF_AUTH_LOCKS: weakref.WeakValueDictionary[int, asyncio.Lock] = weakref.WeakValueDictionary()
_GDEWTF_AUTH_FAILURE_CACHE: dict[int, tuple[float, str]] = {}
_GDEWTF_AUTH_FAILURE_TTL = 30.0
_GDEWTF_KNOWN_PERMS = {
    "events", "marks", "users", "beta", "pvo", "maint", "stats", "support", "notice"
}

def _gdewtf_action_from_message(raw: str) -> str:
    body = raw.strip()
    if body.startswith("!"):
        body = body[1:].strip()
    else:
        body = re.sub(r"(?i)^[/.]?(?:gde|gdewtf)\s*", "", body).strip()
    if re.match(r"(?i)^gde(?:wtf)?\s+", body):
        body = re.sub(r"(?i)^gde(?:wtf)?\s+", "", body, count=1).strip()
    token = body.split(maxsplit=1)[0].casefold() if body else "help"
    return token

def _gdewtf_perms(profile: dict[str, Any]) -> set[str]:
    raw = profile.get("perms", profile.get("permissions", []))
    if isinstance(raw, str):
        values = re.split(r"[,;\s]+", raw.strip().casefold())
    elif isinstance(raw, (list, tuple, set)):
        values = [str(v).strip().casefold() for v in raw]
    else:
        values = []
    return {v for v in values if v}

def _gdewtf_public_code(profile: dict[str, Any]) -> str | None:
    """Return the canonical public RND code from a GDE.WTF moderator profile."""
    for key in ("pub", "public_code", "rnd", "rnd_code", "code"):
        value = str(profile.get(key) or "").strip().upper()
        if re.fullmatch(r"RND-[A-Z0-9]{4}", value):
            return value
    return None


_GDEWTF_ACTION_PERMISSIONS: dict[str, str] = {
    "варн": "marks", "warn": "marks", "снятьварн": "marks",
    "снять-варн": "marks", "анварн": "marks", "unwarn": "marks",
    "снятьварны": "marks", "снять-варны": "marks", "warnclear": "marks", "варны": "marks", "warns": "marks",
    "бан": "users", "ban": "users", "разбан": "users",
    "unban": "users", "анбан": "users", "снять": "users",
    "modremove": "users", "поиск": "users", "search": "users",
    "кто": "users", "who": "users", "статус": "users", "status": "users",
    "права": "users",
    "модераторы": "maint", "модеры": "maint", "mods": "maint",
    "назначить": "maint", "modset": "maint", "амб": "maint", "amb": "maint",
    "модер": "maint", "модератор": "maint", "рег": "maint", "rgov": "maint",
    "регион": "maint", "региональный": "maint", "ник": "maint",
    "nick": "maint", "город": "maint", "city": "maint",
    "журнал": "events", "лог": "events", "log": "events",
    "топ": "stats", "top": "stats", "рейтинг": "stats", "rating": "stats",
    "люди": "stats", "people": "stats", "users": "stats",
    "участники": "stats", "города": "stats", "cities": "stats",
}


def _gdewtf_required_permission(action: str) -> str | None:
    return _GDEWTF_ACTION_PERMISSIONS.get(str(action or "").casefold())


def _gdewtf_identity_normalize(value: Any) -> str:
    raw = str(value or "").strip().casefold()
    if raw.startswith("https://t.me/"):
        raw = raw.rsplit("/", 1)[-1]
    raw = raw.lstrip("@")
    return raw


def _gdewtf_profile_identity_values(profile: dict[str, Any]) -> set[str]:
    """Collect Telegram IDs, usernames, and RND codes from API profile variants."""
    keys = {
        "id", "tg_id", "telegram_id", "user_id", "telegram_user_id",
        "username", "telegram_username", "login", "pub", "public_code",
        "rnd", "rnd_code", "code", "nick", "name", "display_name",
    }
    values: set[str] = set()
    def walk(obj: Any, depth: int = 0) -> None:
        if depth > 4 or not isinstance(obj, dict):
            return
        for key, value in obj.items():
            normalized = str(key).strip().casefold()
            if normalized in keys and value is not None and not isinstance(value, (dict, list)):
                raw = _gdewtf_identity_normalize(value)
                if raw:
                    values.add(raw)
            elif isinstance(value, dict):
                walk(value, depth + 1)
    walk(profile)
    return values


def _gdewtf_extract_mods(data: dict[str, Any]) -> list[dict[str, Any]]:
    """Normalize documented/legacy /mods response envelopes and deduplicate entries."""
    found: list[dict[str, Any]] = []
    visited: set[int] = set()

    def walk(value: Any, depth: int = 0) -> None:
        if depth > 4 or not isinstance(value, (dict, list)):
            return
        marker_id = id(value)
        if marker_id in visited:
            return
        visited.add(marker_id)
        if isinstance(value, list):
            found.extend(row for row in value if isinstance(row, dict))
            return
        for key in ("mods", "moderators", "items", "results", "data"):
            nested = value.get(key)
            if isinstance(nested, (dict, list)):
                walk(nested, depth + 1)

    walk(data)
    unique: dict[str, dict[str, Any]] = {}
    for row in found:
        identity = ""
        for fields in (
            ("pub", "public_code", "rnd_code", "code"),
            ("tg_id", "telegram_id", "telegram_user_id", "telegramId", "telegramUserId", "user_id"),
            ("username", "telegram_username", "tg_username"),
        ):
            identity = next((str(row.get(field)).strip().casefold()
                             for field in fields if row.get(field) not in (None, "")), "")
            if identity:
                break
        if not identity:
            identity = json.dumps(row, sort_keys=True, ensure_ascii=False, default=str)
        previous = unique.get(identity)
        unique[identity] = ({**previous, **row} if previous else dict(row))
    return list(unique.values())


async def _gdewtf_resolve_mod(query: str) -> tuple[dict[str, Any] | None, dict[str, Any]]:
    """Resolve a target consistently by @username, Telegram ID, or RND-XXXX."""
    q = query.strip()
    if not q:
        return None, {"ok": False, "error": "not_found"}
    variants: list[str] = [q]
    bare = q.lstrip("@")
    if bare != q:
        variants.append(bare)
    elif re.fullmatch(r"[A-Za-z0-9_]{5,32}", q) and not q.upper().startswith("RND-"):
        variants.append("@" + q)
    # Prefer the API's exact lookup, trying common representations first.
    seen: set[str] = set()
    last: dict[str, Any] = {"ok": False, "error": "not_found"}
    for variant in variants:
        key = variant.casefold()
        if key in seen:
            continue
        seen.add(key)
        last = await _api("GET", "/mod", params={"q": variant})
        candidate = last.get("mod") if isinstance(last.get("mod"), dict) else None
        if last.get("ok") and candidate:
            return candidate, last
        # A transport/authentication failure is not a definitive miss. Stop
        # immediately instead of trying another spelling of the same identity;
        # that second request only repeats the same upstream timeout.
        if str(last.get("error") or "") in {"api_unavailable", "unauthorized", "invalid_api_response", "circuit_open"}:
            return None, last


    # API versions may support only one identifier type on /mod. Search the
    # complete directory and compare all known identity fields locally.
    directory = await _api("GET", "/mods")
    if directory.get("ok"):
        entries = _gdewtf_extract_mods(directory)
        wanted = _gdewtf_identity_normalize(q)
        for candidate in entries:
            if isinstance(candidate, dict) and wanted in _gdewtf_profile_identity_values(candidate):
                # Directory records may be abbreviated; fetch full profile by
                # canonical RND code, Telegram ID, and username where available.
                canonical = candidate.get("pub") or candidate.get("public_code") or candidate.get("rnd_code") or candidate.get("code")
                tg_id = candidate.get("tg_id") or candidate.get("telegram_id") or candidate.get("user_id")
                username = candidate.get("username") or candidate.get("telegram_username")
                for identity in (canonical, tg_id, ("@" + str(username).lstrip("@")) if username else None):
                    if identity is None or not str(identity).strip():
                        continue
                    detail = await _api("GET", "/mod", params={"q": str(identity)})
                    full = detail.get("mod") if detail.get("ok") and isinstance(detail.get("mod"), dict) else None
                    if full:
                        return full, detail
                return candidate, {"ok": True, "mod": candidate}
    return None, last



def _gdewtf_location_key(value: Any) -> str:
    return re.sub(r"\s+", " ", str(value or "").strip().casefold().replace("ё", "е"))


def _gdewtf_extract_city_rows(data: dict[str, Any]) -> list[dict[str, Any]]:
    """Normalize common GDE.WTF directory response envelopes without dropping rows."""
    candidates: list[Any] = []
    for key in ("cities", "items", "results", "locations", "towns"):
        value = data.get(key)
        if isinstance(value, list):
            candidates = value
            break
        if isinstance(value, dict):
            for nested_key in ("cities", "items", "results", "locations"):
                nested = value.get(nested_key)
                if isinstance(nested, list):
                    candidates = nested
                    break
            if candidates:
                break
    return [row for row in candidates if isinstance(row, dict)]


# The city directory is a shared read snapshot. Never make a Telegram handler
# wait for this slow external endpoint: refresh it in the background and serve
# the last known complete snapshot while the upstream is degraded.
_GDEWTF_CITY_DIRECTORY_CACHE: tuple[float, list[dict[str, Any]]] | None = None
_GDEWTF_CITY_DIRECTORY_TASK: asyncio.Task | None = None
_GDEWTF_CITY_DIRECTORY_LOCK = asyncio.Lock()
_GDEWTF_CITY_DIRECTORY_MAX_STALE = 86400.0 * 30
_GDEWTF_CITY_DIRECTORY_RETRY_AT = 0.0
_GDEWTF_CITY_DIRECTORY_FILE = os.getenv('GDEWTF_CITY_CACHE_FILE', 'gdewtf_cities.json')


def _gdewtf_load_city_snapshot():
    try:
        with open(_GDEWTF_CITY_DIRECTORY_FILE, encoding='utf-8') as f:
            rows = json.load(f)
        if isinstance(rows, list) and rows and all(isinstance(row, dict) and row.get('id') and row.get('name') for row in rows):
            return rows
    except (OSError, ValueError):
        pass
    return []


def _gdewtf_save_city_snapshot(rows):
    try:
        tmp = _GDEWTF_CITY_DIRECTORY_FILE + '.tmp'
        with open(tmp, 'w', encoding='utf-8') as f:
            json.dump(rows, f, ensure_ascii=False)
        os.replace(tmp, _GDEWTF_CITY_DIRECTORY_FILE)
    except OSError:
        log_gdewtf.warning('Could not persist city directory', exc_info=True)


async def _gdewtf_public_city_directory():
    from html.parser import HTMLParser

    class CityParser(HTMLParser):
        def __init__(self):
            super().__init__()
            self.rows = {}

        def handle_starttag(self, tag, attrs):
            values = dict(attrs)
            if tag != "a" or "city" not in (values.get("class") or "").split():
                return
            city_id = values.get("data-id")
            name = values.get("data-name")
            region = values.get("data-region")
            if city_id and name and region:
                self.rows[city_id] = {"id": city_id, "name": name, "region": region}

    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=4.0, connect=1.0, sock_read=3.0)) as session:
            async with session.get("https://gde.wtf/cities") as response:
                response.raise_for_status()
                parser = CityParser()
                parser.feed(await response.text())
        if len(parser.rows) >= 1000:
            return list(parser.rows.values())
    except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
        log_gdewtf.warning("Public city directory unavailable")
    return []


async def _gdewtf_refresh_city_directory() -> tuple[list[dict[str, Any]], dict[str, Any]]:
    global _GDEWTF_CITY_DIRECTORY_CACHE
    data = await _api(
        "GET", "/cities",
        request_timeout=aiohttp.ClientTimeout(total=4.0, connect=1.0, sock_read=3.0),
    )
    if not data.get("ok"):
        public_rows = await _gdewtf_public_city_directory()
        if public_rows:
            _GDEWTF_CITY_DIRECTORY_CACHE = (time.monotonic(), public_rows)
            await asyncio.to_thread(_gdewtf_save_city_snapshot, public_rows)
            return public_rows, {"ok": True, "cities": public_rows, "city_count": len(public_rows)}
        cached = _GDEWTF_CITY_DIRECTORY_CACHE
        if cached and time.monotonic() - cached[0] <= _GDEWTF_CITY_DIRECTORY_MAX_STALE:
            return cached[1], {"ok": True, "cities": cached[1], "city_count": len(cached[1]), "stale_cache": True}
        return [], data
    cities = _gdewtf_extract_city_rows(data)
    if not cities:
        return [], {"ok": False, "error": "invalid_api_response", "detail": "cities_missing_or_empty"}
    _GDEWTF_CITY_DIRECTORY_CACHE = (time.monotonic(), cities)
    await asyncio.to_thread(_gdewtf_save_city_snapshot, cities)
    return cities, {**data, "cities": cities, "city_count": len(cities)}


async def _gdewtf_city_directory_refresh_task() -> None:
    global _GDEWTF_CITY_DIRECTORY_TASK, _GDEWTF_CITY_DIRECTORY_RETRY_AT
    try:
        cities, data = await _gdewtf_refresh_city_directory()
        if data.get("ok"):
            log_gdewtf.info(
                "GDE.WTF city directory ready: %s cities%s",
                len(cities), " (stale snapshot)" if data.get("stale_cache") else "",
            )
        else:
            log_gdewtf.warning(
                "GDE.WTF city directory refresh failed: %s",
                data.get("detail") or data.get("error") or "unknown_error",
            )
    except asyncio.CancelledError:
        raise
    except Exception:
        log_gdewtf.exception("Unexpected GDE.WTF city directory refresh failure")
    finally:
        _GDEWTF_CITY_DIRECTORY_RETRY_AT = time.monotonic() + 60.0
        _GDEWTF_CITY_DIRECTORY_TASK = None


async def _gdewtf_city_directory() -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Return a local snapshot immediately; trigger a non-blocking refresh if needed."""
    global _GDEWTF_CITY_DIRECTORY_TASK, _GDEWTF_CITY_DIRECTORY_CACHE
    cached = _GDEWTF_CITY_DIRECTORY_CACHE
    now = time.monotonic()
    if cached is None:
        rows = await asyncio.to_thread(_gdewtf_load_city_snapshot)
        if rows and _GDEWTF_CITY_DIRECTORY_CACHE is None:
            _GDEWTF_CITY_DIRECTORY_CACHE = (now - 900.0, rows)
        cached = _GDEWTF_CITY_DIRECTORY_CACHE
    if cached and now - cached[0] <= _GDEWTF_CITY_DIRECTORY_MAX_STALE:
        age = now - cached[0]
        if age >= 900.0 and _GDEWTF_CITY_DIRECTORY_TASK is None and now >= _GDEWTF_CITY_DIRECTORY_RETRY_AT:
            async with _GDEWTF_CITY_DIRECTORY_LOCK:
                if _GDEWTF_CITY_DIRECTORY_TASK is None and now >= _GDEWTF_CITY_DIRECTORY_RETRY_AT:
                    _GDEWTF_CITY_DIRECTORY_TASK = asyncio.create_task(
                        _gdewtf_city_directory_refresh_task(),
                        name="gdewtf-city-directory-refresh",
                    )
        result = {
            "ok": True, "cities": cached[1], "city_count": len(cached[1]),
            "stale_cache": age >= 900.0,
        }
        return cached[1], result

    async with _GDEWTF_CITY_DIRECTORY_LOCK:
        if _GDEWTF_CITY_DIRECTORY_TASK is None and now >= _GDEWTF_CITY_DIRECTORY_RETRY_AT:
            _GDEWTF_CITY_DIRECTORY_TASK = asyncio.create_task(
                _gdewtf_city_directory_refresh_task(),
                name="gdewtf-city-directory-refresh",
            )
    # Cold start: tell the command to retry shortly instead of holding the
    # update open for eight seconds. The background task fills the snapshot.
    return [], {"ok": False, "error": "directory_loading", "detail": "refresh_started"}


async def _gdewtf_resolve_city_name(value: str) -> tuple[dict[str, Any] | None, dict[str, Any]]:
    """Resolve a human city name or ID to the exact API city record."""
    query = _gdewtf_location_key(value)
    if not query:
        return None, {"ok": False, "error": "city_required"}
    cities, data = await _gdewtf_city_directory()
    if not data.get("ok"):
        return None, data
    matches = [
        city for city in cities
        if str(city.get("id") or "").strip()
        and query in {
            _gdewtf_location_key(city.get("name")),
            _gdewtf_location_key(city.get("id")),
        }
    ]
    if len(matches) == 1:
        return matches[0], {"ok": True, "city": matches[0]}
    if len(matches) > 1:
        names = sorted({str(row.get("name") or row.get("id")) for row in matches})
        return None, {"ok": False, "error": "ambiguous_city", "candidates": names}
    return None, {"ok": False, "error": "city_not_found", "query": value}


async def _gdewtf_resolve_region_name(value: str) -> tuple[str | None, list[str], dict[str, Any]]:
    """Resolve an exact region name and its city IDs from the public directory."""
    query = _gdewtf_location_key(value)
    if not query:
        return None, [], {"ok": False, "error": "region_required"}
    cities, data = await _gdewtf_city_directory()
    if not data.get("ok"):
        return None, [], data
    regions: dict[str, tuple[str, set[str]]] = {}
    for city in cities:
        region_value = (
            city.get("region") or city.get("region_name") or city.get("oblast")
            or city.get("area")
        )
        if isinstance(region_value, dict):
            region_value = (
                region_value.get("name") or region_value.get("title")
                or region_value.get("label") or region_value.get("value")
            )
        raw_region = str(region_value or "").strip()
        city_id = str(city.get("id") or city.get("city_id") or "").strip()
        if not raw_region:
            continue
        key = _gdewtf_location_key(raw_region)
        if key not in regions:
            regions[key] = (raw_region, set())
        if city_id:
            regions[key][1].add(city_id)
    match = regions.get(query)
    if not match:
        return None, [], {"ok": False, "error": "region_not_found", "query": value}
    canonical, city_ids = match
    return canonical, sorted(city_ids), {"ok": True, "region": canonical}

def _gdewtf_profile_matches_telegram(profile: dict[str, Any], user_id: int, username: str | None) -> bool:
    values = _gdewtf_profile_identity_values(profile)
    # If the API gives an explicit Telegram ID, it is authoritative. Never let
    # a recycled username override a different linked Telegram account.
    explicit_ids = {
        str(profile.get(key)).strip()
        for key in ("tg_id", "telegram_id", "telegram_user_id", "user_id", "telegramId", "telegramUserId")
        if profile.get(key) is not None and str(profile.get(key)).strip().isdigit()
    }
    if explicit_ids:
        return str(user_id) in explicit_ids
    if str(user_id) in values:
        return True
    return bool(username and username.strip().casefold().lstrip("@") in values)


# These exact public profile codes receive the full controller override; other moderators use per-action API permissions.
_GDEWTF_CONTROLLER_CODES = frozenset({"RND-LJKD", "RND-8VWA"})
# Stable Telegram account of the RND-8VWA controller. This identity fallback
# is required for recovery when GDE.WTF hides/omits the public code on a
# banned profile response. It is safe only after the Telegram identity check.
_GDEWTF_CONTROLLER_TELEGRAM_IDS = frozenset({"6652898792", "7086128174"})
# Informational actions without a dedicated permission mapping remain available to linked active moderators.
_GDEWTF_READONLY_ACTIONS = frozenset({
    "gde", "gdewtf", "профиль", "profile", "who", "кто", "статус", "status", "права",
    "варны", "warns", "поиск", "search", "модеры", "сверка", "модераторы", "mods", "города",
    "cities", "топ", "top", "рейтинг", "rating", "ping", "пинг", "help",
    "помощь", "команды", "панель", "panel", "меню", "люди", "people",
    "users", "участники",
})

# Exact first-token allowlist for the GDE.WTF command router. This prevents
# arbitrary !-prefixed sentences (for example "!я выдал бан") from triggering
# authorization lookups or being interpreted as commands.
_GDEWTF_COMMAND_ACTIONS = _GDEWTF_READONLY_ACTIONS | frozenset({
    "gde", "gdewtf", "варн", "warn", "снятьварн", "снять-варн", "анварн", "unwarn",
    "снятьварны", "снять-варны", "warnclear", "ник", "nick", "город", "city",
    "амб", "amb", "модер", "модератор", "рег", "rgov", "регион", "региональный", "назначить", "modset",
    "снять", "modremove", "бан", "ban", "разбан", "unban", "анбан",
    "журнал", "лог", "log",
})


def _gdewtf_is_designated_controller(profile: dict[str, Any], telegram_id: int | str | None = None) -> bool:
    """Trust approved GDE.WTF codes or a separately verified controller Telegram ID."""
    values = {value.upper() for value in _gdewtf_profile_identity_values(profile)}
    if values & _GDEWTF_CONTROLLER_CODES:
        return True
    return telegram_id is not None and str(telegram_id) in _GDEWTF_CONTROLLER_TELEGRAM_IDS


def _gdewtf_is_owner_or_chief(profile: dict[str, Any]) -> bool:
    """Allow only explicit project-owner/chief flags, role identifiers, or permission codes."""
    for field in ("is_owner", "is_project_owner", "project_owner", "is_admin",
                  "is_chief", "is_chief_moderator", "chief_moderator",
                  "is_head_moderator", "is_project_chief"):
        value = profile.get(field)
        if value is True or (isinstance(value, (int, str)) and str(value).strip().casefold() in {"1", "true", "yes"}):
            return True
    roles = (profile.get(k) for k in ("role", "role_id", "role_key", "role_label", "title", "position", "rank", "type"))
    markers = ("owner", "project owner", "site owner", "admin", "administrator", "администратор", "chief", "chief moderator",
               "head moderator", "главный модератор", "главмод", "владелец проекта",
               "создатель проекта")
    for raw in roles:
        if raw is None:
            continue
        role = re.sub(r"[_-]+", " ", str(raw).strip().casefold())
        role = re.sub(r"\s+", " ", role)
        if role in {"владелец", "owner", "admin", "administrator", "администратор", "chief", "главмод"} or any(m in role for m in markers):
            return True
    permissions: list[Any] = []
    for field in ("perms", "permissions", "permission_codes", "rights", "capabilities"):
        value = profile.get(field)
        if isinstance(value, dict):
            permissions.extend(k for k, enabled in value.items() if enabled is True or str(enabled).casefold() in {"1", "true", "yes"})
        elif isinstance(value, (list, tuple, set)):
            permissions.extend(value)
        elif isinstance(value, str):
            permissions.extend(re.split(r"[,;\s]+", value))
    tokens = {re.sub(r"[_-]+", " ", str(v).strip().casefold()) for v in permissions}
    return bool(tokens & {
        "owner", "project owner", "owner all", "project manage", "manage project",
        "chief", "chief moderator", "head moderator", "главный модератор",
        "главмод", "владелец проекта", "создатель проекта",
    })


async def _gdewtf_authorize(user_id: int, action: str, username: str | None = None) -> tuple[bool, str]:
    """Authorize public profile reads, configured controllers, and linked moderators."""
    # Public profile viewing is read-only and available to every Telegram user.
    if action in {"профиль", "profile", "who", "mod", "города", "cities"}:
        return True, ""
    # Explicitly provisioned controller identities are local authorization,
    # independent of external API availability. Never trust usernames here.
    if action in _GDEWTF_COMMAND_ACTIONS and str(user_id) in _GDEWTF_CONTROLLER_TELEGRAM_IDS:
        return True, ""
    lock = _GDEWTF_AUTH_LOCKS.setdefault(user_id, asyncio.Lock())
    async with lock:
        failed = _GDEWTF_AUTH_FAILURE_CACHE.get(user_id)
        if failed and time.monotonic() - failed[0] < _GDEWTF_AUTH_FAILURE_TTL:
            return False, failed[1]
        _GDEWTF_AUTH_FAILURE_CACHE.pop(user_id, None)
        result = await _gdewtf_authorize_locked(user_id, action, username)
        if len(_GDEWTF_AUTH_FAILURE_CACHE) > 2000:
            cutoff = time.monotonic() - _GDEWTF_AUTH_FAILURE_TTL
            for cached_id, (stamp, _) in list(_GDEWTF_AUTH_FAILURE_CACHE.items()):
                if stamp < cutoff:
                    _GDEWTF_AUTH_FAILURE_CACHE.pop(cached_id, None)
            while len(_GDEWTF_AUTH_FAILURE_CACHE) > 2000:
                _GDEWTF_AUTH_FAILURE_CACHE.pop(next(iter(_GDEWTF_AUTH_FAILURE_CACHE)))
        return result


def _gdewtf_auth_unavailable(user_id: int, message: str) -> tuple[bool, str]:
    # Cache only an unavailable verification, not a confirmed permission denial.
    # Do not infer the result from a translated message or an emoji prefix.
    _GDEWTF_AUTH_FAILURE_CACHE[user_id] = (time.monotonic(), message)
    return False, message


async def _gdewtf_authorize_locked(user_id: int, action: str, username: str | None = None) -> tuple[bool, str]:
    """Resolve identity quickly, caching only a successfully verified profile briefly."""
    mod: dict[str, Any] | None = None
    cached_profile = False
    api_errors: list[str] = []
    transport_failure: dict[str, Any] | None = None

    # Positive-only short cache avoids repeated lookups for command bursts.
    # Authorization rules are still evaluated for every command.
    cached = _GDEWTF_ACCESS_CACHE.get(user_id)
    if cached and time.monotonic() - cached[0] < _GDEWTF_ACCESS_CACHE_TTL:
        candidate = cached[1]
        if _gdewtf_profile_matches_telegram(candidate, user_id, username):
            mod = candidate
            cached_profile = True
        else:
            _GDEWTF_ACCESS_CACHE.pop(user_id, None)
    elif cached:
        _GDEWTF_ACCESS_CACHE.pop(user_id, None)

    # Authorization must fail quickly when the external service is unhealthy;
    # the circuit breaker prevents every command from paying this timeout.
    # A sub-second auth deadline caused false denials on ordinary upstream jitter.
    # Cache/coalescing keeps the common path fast; allow one bounded 6s lookup
    # rather than making healthy but briefly busy profiles appear unlinked.
    timeout = aiohttp.ClientTimeout(total=6.0, connect=2.0, sock_read=4.5)

    async def lookup(query: str) -> dict[str, Any]:
        # Do not reuse the generic profile GET cache for permission checks.
        # The separate short-lived, verified access cache above handles bursts.
        return await _api("GET", "/mod", params={"q": query}, request_timeout=timeout, skip_cache=True)

    # Query the stable Telegram ID first. Try username only after a definitive
    # miss; a timeout must not trigger a second request to the same API.
    if mod is None:
        query = str(user_id)
        response = await lookup(query)
        candidate = response.get("mod") if isinstance(response.get("mod"), dict) else None
        error = str(response.get("error") or ("not_found" if response.get("ok") else "unknown_error"))
        if response.get("ok") and candidate:
            if _gdewtf_profile_matches_telegram(candidate, user_id, username):
                mod = candidate
            else:
                api_errors.append(f"{query}:telegram_identity_mismatch")
        else:
            api_errors.append(f"{query}:{error}")
            if error not in {"not_found", "not_a_moderator"}:
                transport_failure = response

    if mod is None and transport_failure is None and username:
        query = "@" + username.lstrip("@")
        response = await lookup(query)
        candidate = response.get("mod") if isinstance(response.get("mod"), dict) else None
        error = str(response.get("error") or ("not_found" if response.get("ok") else "unknown_error"))
        if response.get("ok") and candidate:
            if _gdewtf_profile_matches_telegram(candidate, user_id, username):
                mod = candidate
            else:
                api_errors.append(f"{query}:telegram_identity_mismatch")
        else:
            api_errors.append(f"{query}:{error}")
            if error not in {"not_found", "not_a_moderator"}:
                transport_failure = response

    # Only a definitive miss permits a directory fallback; outages fail closed quickly.
    if mod is None and transport_failure is None:
        # Keep the short-lived /mods snapshot: repeatedly evicting it here made
        # every authorization fallback perform another full directory request.
        # The cache is invalidated after successful mutations and expires quickly.
        directory = await _api(
            "GET", "/mods",
            request_timeout=aiohttp.ClientTimeout(total=6.0, connect=2.0, sock_read=4.5),
        )
        if not directory.get("ok") or directory.get("stale_cache"):
            transport_failure = directory
        else:
            entries = _gdewtf_extract_mods(directory)
            for candidate in entries:
                if isinstance(candidate, dict) and _gdewtf_profile_matches_telegram(candidate, user_id, username):
                    mod = candidate
                    break

    # A transport failure is not a definitive identity miss. Do not chain
    # another external request after a timeout: fail closed within the bounded
    # profile lookup deadline and let the next command retry after recovery.

    if transport_failure is not None and mod is None:
        log_gdewtf.warning(
            "GDE.WTF authorization lookup unavailable: telegram_id=%s action=%s errors=%s",
            user_id, action, ";".join(api_errors)[:400],
        )
        detail = str(transport_failure.get("detail") or "")
        if detail == "timeout":
            return _gdewtf_auth_unavailable(user_id,
                "⛔ Нет подтверждённых прав на эту команду: GDE.WTF не ответил на проверку доступа. "
                "Команда не выполнена. Это не доказывает отсутствие прав — повтори позже."
            )
        if detail == "connection":
            return _gdewtf_auth_unavailable(user_id,
                "⛔ Нет подтверждённых прав на эту команду: нет соединения с GDE.WTF. "
                "Команда не выполнена; доступ не предоставлен без проверки."
            )
        return _gdewtf_auth_unavailable(user_id,
            "⛔ Нет подтверждённых прав на эту команду: проверка GDE.WTF не завершилась. "
            "Команда не выполнена; доступ не предоставлен без проверки. "
            + _error_text(transport_failure)
        )
    if not mod:
        log_gdewtf.info(
            "GDE.WTF identity not linked: telegram_id=%s username=%r action=%s api=%s",
            user_id, username, action, ";".join(api_errors)[:500],
        )
        return False, (
            "⛔ Не удалось найти профиль GDE.WTF для твоего Telegram. "
            "Проверены Telegram ID, username и список модераторов. "
            "Убедись, что Telegram привязан к профилю с кодом RND-XXXX."
        )
    # Resolve every moderator through their canonical public RND-XXXX code.
    # Telegram ID/username is used only to discover the linked profile; all
    # permissions below come from a second authoritative lookup by RND code.
    public_code = _gdewtf_public_code(mod)
    if not public_code:
        directory = await _api(
            "GET", "/mods",
            request_timeout=aiohttp.ClientTimeout(total=6.0, connect=2.0, sock_read=4.5),
        )
        if directory.get("ok") and not directory.get("stale_cache"):
            entries = _gdewtf_extract_mods(directory)
            for entry in entries:
                if isinstance(entry, dict) and _gdewtf_profile_matches_telegram(entry, user_id, username):
                    public_code = _gdewtf_public_code(entry)
                    if public_code:
                        break
        else:
            log_gdewtf.warning(
                "GDE.WTF RND mapping unavailable: telegram_id=%s action=%s error=%s",
                user_id, action, directory.get("error"),
            )
            return _gdewtf_auth_unavailable(user_id,
                "⛔ Не удалось проверить права: GDE.WTF не предоставил привязку Telegram к RND-коду. "
                "Команда не выполнена."
            )
    if not public_code:
        return False, (
            "⛔ У Telegram-аккаунта не найден подтверждённый профиль RND-XXXX в GDE.WTF. "
            "Привяжи Telegram к профилю модератора."
        )

    # Reject non-controller codes before making a second network request.
    if action not in _GDEWTF_READONLY_ACTIONS and public_code not in _GDEWTF_CONTROLLER_CODES:
        return False, "⛔ Нет прав: команда доступна только контроллерам GDE.WTF."

    # A positive cache entry is stored only after the canonical RND lookup
    # and Telegram identity verification below. Reuse it for its short TTL:
    # re-fetching the same RND profile on every command defeated the cache.
    if cached_profile or (action not in _GDEWTF_READONLY_ACTIONS and _gdewtf_public_code(mod) == public_code and not transport_failure and any(str(mod.get(k, "")).strip() == str(user_id) for k in ("tg_id", "telegram_id", "telegram_user_id", "telegramId", "telegramUserId"))):
        rnd_profile = mod
    else:
        rnd_response = await _api(
            "GET", "/mod", params={"q": public_code},
            # The RND profile is the authoritative permission source. Do not
            # serve a potentially stale cached snapshot for this security check.
            skip_cache=True,
            request_timeout=aiohttp.ClientTimeout(total=6.0, connect=2.0, sock_read=4.5),
        )
        rnd_profile = rnd_response.get("mod") if rnd_response.get("ok") and isinstance(rnd_response.get("mod"), dict) else None
    if not rnd_profile:
        log_gdewtf.warning(
            "GDE.WTF RND permission lookup failed: telegram_id=%s rnd=%s action=%s error=%s",
            user_id, public_code, action, rnd_response.get("error"),
        )
        message = (
            "⛔ Не удалось подтвердить права профиля "
            f"<code>{_clean(public_code)}</code> через GDE.WTF. Команда не выполнена."
        )
        if not rnd_response.get("ok") and rnd_response.get("error") not in {"not_found", "not_a_moderator"}:
            return _gdewtf_auth_unavailable(user_id, message)
        return False, message
    verified_code = _gdewtf_public_code(rnd_profile)
    if verified_code != public_code or not _gdewtf_profile_matches_telegram(rnd_profile, user_id, username):
        log_gdewtf.warning(
            "GDE.WTF RND identity mismatch: telegram_id=%s requested_rnd=%s returned_rnd=%s",
            user_id, public_code, verified_code,
        )
        return False, (
            "⛔ Проверка RND-XXXX не совпала с Telegram-аккаунтом. "
            "Команда не выполнена; доступ не предоставлен."
        )
    mod = rnd_profile

    # Every privileged command requires a live canonical code and explicit
    # Telegram binding. Roles, usernames and deployment owner IDs cannot bypass it.
    if action not in _GDEWTF_READONLY_ACTIONS:
        linked_ids = {
            str(mod.get(key)).strip()
            for key in ("tg_id", "telegram_id", "telegram_user_id", "telegramId", "telegramUserId")
            if mod.get(key) is not None and str(mod.get(key)).strip().isdigit()
        }
        if verified_code not in _GDEWTF_CONTROLLER_CODES or linked_ids != {str(user_id)}:
            return False, "⛔ Нет прав: команда доступна только подтверждённым контроллерам GDE.WTF."
        if mod.get("banned") is True or mod.get("active") is False:
            return False, "⛔ Аккаунт отключён или заблокирован в GDE.WTF."
        if not cached_profile:
            _GDEWTF_ACCESS_CACHE[user_id] = (time.monotonic(), mod)
        return True, ""

    # Only the configured owner/controllers bypass their own profile status.
    is_designated_controller = _gdewtf_is_designated_controller(mod, user_id)
    if (mod.get("banned") is True or mod.get("active") is False) and not is_designated_controller:
        return False, "⛔ Аккаунт отключён или заблокирован в GDE.WTF. Обратись к контроллеру проекта для восстановления."

    # The canonical RND profile is the sole source of per-command permissions.
    if not cached_profile:
        _GDEWTF_ACCESS_CACHE[user_id] = (time.monotonic(), mod)
    if (
        is_designated_controller
        or str(user_id) == str(OWNER_ID)
        or _gdewtf_is_owner_or_chief(mod)
    ):
        return True, ""

    required_permission = _gdewtf_required_permission(action)
    actual_permissions = _gdewtf_perms(mod)
    if required_permission and required_permission not in actual_permissions:
        role = str(mod.get("role_label") or mod.get("role") or mod.get("role_id") or "не указана")
        log_gdewtf.info(
            "Denied GDE.WTF permission: telegram_id=%s rnd=%s role=%r required=%s actual=%r action=%s",
            user_id, public_code, role, required_permission, sorted(actual_permissions), action,
        )
        return False, (
            f"⛔ Нет права <code>{_clean(required_permission)}</code> для команды "
            f"<code>!{_clean(action)}</code>.\n"
            f"Профиль: <code>{_clean(public_code)}</code> · роль: <code>{_clean(role)}</code>. "
            "Права проверены по профилю GDE.WTF."
        )

    if action in _GDEWTF_READONLY_ACTIONS:
        return True, ""
    if _gdewtf_is_owner_or_chief(mod):
        return True, ""
    role = str(mod.get("role_label") or mod.get("role") or mod.get("role_id") or "не указана")
    return False, (
        "⛔ Для этой команды требуется право контроллера проекта или соответствующее разрешение GDE.WTF.\n"
        f"Профиль: <code>{_clean(public_code)}</code> · роль: <code>{_clean(role)}</code>."
    )

async def _gdewtf_safe_answer(message: Message, *args: Any, **kwargs: Any) -> bool:
    """Send one bounded reply; never retry an ambiguous sendMessage timeout."""
    # Telegram may have accepted sendMessage even if the response was lost.
    # Retrying here can create duplicate replies, so fail fast and log instead.
    # Keep every API response in the same visual card; already formatted cards
    # from the profile/help builders are left untouched.
    if args and isinstance(args[0], str) and not args[0].startswith("✦ <b>"):
        args = (format_panel("ОТВЕТ GDE.WTF", args[0], "GDE.WTF · внешний API"), *args[1:])
    kwargs["request_timeout"] = 10
    send_started = time.monotonic()
    try:
        await message.answer(*args, **kwargs)
        send_elapsed = time.monotonic() - send_started
        if send_elapsed >= 0.75:
            log_gdewtf.warning(
                "Telegram reply delivery slow (chat_id=%s, duration_ms=%.0f)",
                getattr(getattr(message, "chat", None), "id", None),
                send_elapsed * 1000,
            )
        return True
    except (asyncio.TimeoutError, TelegramNetworkError) as exc:
        log_gdewtf.warning(
            "Could not confirm delivery of GDE.WTF command reply; not retrying "
            "(chat_id=%s, message_id=%s, error=%s)",
            getattr(getattr(message, "chat", None), "id", None),
            getattr(message, "message_id", None),
            type(exc).__name__,
        )
        return False
    except Exception:
        log_gdewtf.exception(
            "Could not deliver GDE.WTF command reply (chat_id=%s, message_id=%s)",
            getattr(getattr(message, "chat", None), "id", None),
            getattr(message, "message_id", None),
        )
        return False


# The GDE.WTF router is mounted before the general command router.
# Register the bare .дк menu here as well, so it cannot be shadowed by
# handlers registered on the later router.
@gdewtf_router.message(F.text.regexp(r"(?i)^\s*\.дк\s*$"))
async def dispatch_dot_dk_menu_before_gdewtf(message: Message) -> None:
    await command_rank_rule_cmd(message)


@gdewtf_router.message(F.text.regexp(r"(?i)^\s*!(?:gde(?:wtf)?|профиль|profile|who|кто|статус|status|права|варны|warns|поиск|search|модеры|сверка|модераторы|mods|города|cities|топ|top|рейтинг|rating|ping|пинг|help|помощь|команды|панель|panel|меню|люди|people|users|участники|варн|warn|снятьварн|снять-варн|анварн|unwarn|снятьварны|снять-варны|warnclear|ник|nick|город|city|амб|amb|модер|модератор|рег|rgov|регион|региональный|назначить|modset|снять|modremove|бан|ban|разбан|unban|анбан|журнал|лог|log)(?:\s|$)"))
async def gdewtf_command(message: Message) -> None:
    if not message.from_user:
        return
    text = (message.text or "").strip()
    # Any explicit reply is a target, including the command author's own
    # account: self-management/recovery commands are intentionally supported.
    reply_user = (
        message.reply_to_message.from_user
        if message.reply_to_message and message.reply_to_message.from_user
        else None
    )
    has_reply_target = reply_user is not None
    action_for_auth = _gdewtf_action_from_message(text)
    # Ignore unknown !-prefixed prose before authorization or any API access.
    # Only a recognized command in the first token is executable.
    if action_for_auth not in _GDEWTF_COMMAND_ACTIONS:
        return
    try:
        authorized, denial = await _gdewtf_authorize(message.from_user.id, action_for_auth, message.from_user.username)
    except Exception:
        log_gdewtf.exception("Could not verify GDE.WTF project permissions for user=%s", message.from_user.id)
        await _gdewtf_safe_answer(message, "⛔ Нет подтверждённых прав на эту команду: проверка доступа завершилась ошибкой. Команда не выполнена.")
        return
    if not authorized:
        await _gdewtf_safe_answer(message, denial)
        return
    # Check permissions before usage hints: unauthorized users must receive
    # the same explicit denial for every recognized command, including bare
    # !бан/!варн without a target.
    if re.fullmatch(r"!\s*(?:варн|warn|бан|ban)\s*", text, re.IGNORECASE) and not has_reply_target:
        await _gdewtf_safe_answer(
            message,
            "Укажи @username/Telegram ID или ответь на сообщение участника командой "
            "`!варн` или `!бан`. Причина необязательна.",
        )
        return
    if text.startswith("!"):
        command_body = text[1:].strip()
        if not re.match(r"(?i)^(?:gde|gdewtf)(?:\s|$)", command_body):
            text = "gde " + command_body
        else:
            text = command_body
    parts = text.split(maxsplit=3)
    if len(parts) == 1 or parts[1].lower() in {"help", "помощь", "команды"}:
        await _gdewtf_safe_answer(message, _help(), reply_markup=_gdewtf_panel_keyboard())
        return

    if parts[1].lower() in {"панель", "panel", "меню"}:
        await _gdewtf_safe_answer(
            message,
            format_panel(
                "ПАНЕЛЬ GDE.WTF",
                "Выбери раздел ниже. Для действий над конкретным модератором можно ответить на его сообщение.",
                "GDE.WTF · управление командой",
            ),
            reply_markup=_gdewtf_panel_keyboard(),
        )
        return

    action = parts[1].lower()
    # Friendly aliases for the same read-only rating view.
    if action in {"рейтинг", "rating"}:
        action = "топ"
    rest = parts[2:] if len(parts) > 2 else []

    # A reply is an unambiguous target: use the sender's Telegram ID and let
    # GDE.WTF resolve it through the project's existing Telegram account link.
    replied_user = reply_user
    target_actions = {
        "профиль", "who", "mod", "варны", "кто", "статус", "права",
        "варн", "warn", "снять", "modremove", "снятьварн", "снять-варн", "анварн", "unwarn",
        "снятьварны", "снять-варны", "warnclear", "ник", "nick", "город", "city", "журнал", "лог", "log",
        "амб", "amb", "модер", "модератор", "рег", "rgov", "регион", "региональный", "назначить", "modset",
        "бан", "ban", "разбан", "unban", "анбан",
    }
    if replied_user and action in target_actions:
        reply_id = str(replied_user.id)
        single_warn_remove = action in {"снятьварн", "снять-варн", "анварн", "unwarn"}
        numeric_warn_index = single_warn_remove and bool(rest) and rest[0].isdigit() and len(rest[0]) < 7
        explicit_target = bool(rest and (
            rest[0].startswith("@")
            or (rest[0].isdigit() and not numeric_warn_index)
            or re.fullmatch(r"(?i)RND-[A-Z0-9]{4}", rest[0])
        ))
        if not explicit_target:
            rest = [reply_id] + rest

    # Bare !профиль means the sender's own GDE.WTF profile. Replies still
    # take precedence and explicit @username/ID/RND targets remain supported.
    if action in {"профиль", "who", "mod"} and not rest and not replied_user:
        rest = [str(message.from_user.id)]

    # Normalize target commands through one resolver so @username, Telegram
    # numeric ID, and RND-XXXX work the same way across reads and mutations.
    target_actions_for_resolution = {
        "профиль", "who", "mod", "варны", "кто", "статус", "права",
        "снятьварн", "снять-варн", "анварн", "unwarn",
        "снятьварны", "снять-варны", "warnclear",
    }
    # Mutation endpoints resolve the supplied identifier themselves.
    # Avoid a redundant GET /mod before warn/ban writes: it can time out even
    # though the direct mutation endpoint is healthy and accepts Telegram IDs.
    resolved_target_profile: dict[str, Any] | None = None
    if action in target_actions_for_resolution and rest and action not in {"бан", "ban", "разбан", "unban", "анбан"}:
        is_warn_index = action in {"снятьварн", "снять-варн", "анварн", "unwarn"} and rest[0].isdigit() and len(rest[0]) < 7
        raw_target = rest[0]
        if not is_warn_index:
            resolved, resolved_data = await _gdewtf_resolve_mod(raw_target)
            if resolved:
                resolved_target_profile = resolved
                canonical = (
                    resolved.get("pub") or resolved.get("public_code") or resolved.get("rnd_code")
                    or resolved.get("code") or resolved.get("tg_id") or resolved.get("telegram_id")
                    or resolved.get("user_id") or resolved.get("username") or raw_target
                )
                rest[0] = str(canonical)
            elif action in {"профиль", "who", "mod", "варны", "кто", "статус", "права"}:
                await _gdewtf_safe_answer(message, "⚠️ " + _error_text(resolved_data))
                return

    data: dict[str, Any]
    try:
        if action in {"люди", "people", "users", "участники"}:
            count, problem = await _gdewtf_fetch_people_count()
            if count is None:
                await _gdewtf_safe_answer(message, 
                    "⚠️ <b>Статистика участников GDE.WTF</b>\n"
                    "API не предоставил общее количество людей.\n"
                    f"<i>{_clean(problem or 'Нет данных')}</i>"
                )
            else:
                digits = f"{count:,}".replace(",", " ")
                await _gdewtf_safe_answer(message, 
                    "🌐 <b>GDE.WTF · статистика проекта</b>\n"
                    "━━━━━━━━━━━━━━━━━━━━\n"
                    "👤 <b>Всего участников</b>\n"
                    f"　<code>{digits}</code> человек\n"
                    "━━━━━━━━━━━━━━━━━━━━\n"
                    "📊 Данные получены через API проекта."
                )
            return

        if action in {"ping", "пинг"}:
            # Independent, concurrent probes: slow upstream reads must never
            # hide the fact that Telegram Bot API is healthy (or vice versa).
            async def ping_gdewtf() -> str:
                started = time.monotonic()
                try:
                    data = await _api(
                        "GET", "/ping", skip_cache=True,
                        request_timeout=aiohttp.ClientTimeout(total=2.0, connect=0.8, sock_read=1.5),
                    )
                    elapsed = (time.monotonic() - started) * 1000
                    if data.get("ok"):
                        return f"✅ GDE.WTF API: {elapsed:.0f} мс"
                    return f"⚠️ GDE.WTF API: {_clean(data.get('detail') or data.get('error'))} ({elapsed:.0f} мс)"
                except Exception as exc:
                    log_gdewtf.warning("GDE.WTF ping probe failed: %s", type(exc).__name__)
                    return "⚠️ GDE.WTF API: соединение недоступно"

            async def ping_telegram() -> str:
                started = time.monotonic()
                try:
                    await bot.get_me(request_timeout=1.5)
                    return f"✅ Telegram Bot API: {(time.monotonic() - started) * 1000:.0f} мс"
                except Exception as exc:
                    log_gdewtf.warning("Telegram ping probe failed: %s", type(exc).__name__)
                    return "⚠️ Telegram Bot API: соединение недоступно"

            gde_status, tg_status = await asyncio.gather(ping_gdewtf(), ping_telegram())
            await _gdewtf_safe_answer(message,
                "📡 <b>Состояние соединений</b>\n" + gde_status + "\n" + tg_status)
            return

        if action in {"профиль", "who", "mod", "варны", "кто", "статус", "права"}:
            if not rest:
                await _gdewtf_safe_answer(message, "Укажи модератора: <code>!варны @username</code>")
                return
            if action in {"профиль", "who", "mod"} and resolved_target_profile is not None:
                mod, data = resolved_target_profile, {"ok": True, "mod": resolved_target_profile}
            else:
                mod, data = await _gdewtf_resolve_mod(rest[0])
            if data.get("ok") and isinstance(mod, dict):

                if action == "варны":
                    warns = mod.get("warns") or []
                    rows = []
                    for i, warn in enumerate(warns[:25], start=1):
                        if isinstance(warn, dict):
                            ts = warn.get("ts")
                            try:
                                when = datetime.fromtimestamp(float(ts), timezone.utc).strftime("%d.%m.%Y %H:%M UTC") if ts else "дата неизвестна"
                            except (ValueError, TypeError, OSError):
                                when = "дата неизвестна"
                            rows.append(f"<b>{i}.</b> {escape(when)} · {_clean(warn.get('reason'), 'без причины')}\nВыдал: {_clean(warn.get('by'))}")
                    await _gdewtf_safe_answer(message, 
                        f"⚠️ <b>Варны · {_clean(mod.get('nick') or mod.get('username') or mod.get('pub'))}</b>\n"
                        f"Всего: <b>{_clean(mod.get('warns_count', len(warns)))}</b>\n\n" +
                        ("\n\n".join(rows) if rows else "Предупреждений нет.")
                    )
                elif action == "кто":
                    await _gdewtf_safe_answer(message, 
                        f"👤 <b>Карточка модератора</b>\n\n{_mod_line(mod)}\n"
                        f"Рейтинг: <b>{_clean(mod.get('rating', 0))}</b> · варны: <b>{_clean(mod.get('warns_count', 0))}</b>\n"
                        f"Онлайн: <b>{'да' if mod.get('online') else 'нет'}</b> · смена: <b>{'да' if mod.get('on_shift') else 'нет'}</b>"
                    )
                elif action == "статус":
                    await _gdewtf_safe_answer(message, 
                        f"🛰 <b>Статус модератора</b>\n\n{_mod_line(mod)}\n"
                        f"Онлайн: <b>{'да' if mod.get('online') else 'нет'}</b>\n"
                        f"На смене: <b>{'да' if mod.get('on_shift') else 'нет'}</b>\n"
                        f"Бан: <b>{'да' if mod.get('banned') else 'нет'}</b>\n"
                        f"Рейтинг: <b>{_clean(mod.get('rating', 0))}</b>"
                    )
                elif action == "права":
                    await _gdewtf_safe_answer(message, 
                        f"🔐 <b>Права модератора</b>\n\n{_mod_line(mod)}\n"
                        f"Роль: {_clean(mod.get('role_label') or mod.get('role'))}\n"
                        f"Права: <code>{_clean(', '.join(map(str, mod.get('perms') or [])) or '—')}</code>"
                    )
                else:
                    await _gdewtf_safe_answer(message, _profile(mod))
            else:
                await _gdewtf_safe_answer(message, "⚠️ " + _error_text(data))
            return

        if action in {"топ", "поиск"}:
            if action == "поиск" and not rest:
                await _gdewtf_safe_answer(message, "Формат: <code>!поиск слово</code>")
                return
            params = {"city": rest[0]} if action == "топ" and rest else None
            data = await _api("GET", "/mods", params=params)
            if not data.get("ok"):
                await _gdewtf_safe_answer(message, "⚠️ " + _error_text(data))
                return
            mods = _gdewtf_extract_mods(data)
            if action == "топ":
                mods.sort(key=lambda m: float(m.get("rating") or 0), reverse=True)
                rows = [
                    f"{i}. {_mod_line(m)} · рейтинг <b>{_clean(m.get('rating', 0))}</b>"
                    for i, m in enumerate(mods[:15], start=1)
                ]
                title = "🏆 <b>Рейтинг модераторов</b>"
            else:
                query = " ".join(rest).casefold().lstrip("@")
                mods = [m for m in mods if query in " ".join(str(m.get(k) or "") for k in ("pub", "username", "name", "nick", "city_name", "city")).casefold()]
                rows = [_mod_line(m) for m in mods[:20]]
                title = f"🔎 <b>Поиск · найдено {len(mods)}</b>"
            await _gdewtf_safe_answer(message, title + "\n\n" + ("\n\n".join(rows) if rows else "Ничего не найдено.")[:3700])
            return

        if action in {"модеры", "сверка"}:
            # Reverse audit: identify Telegram chat members who are not present
            # in the live GDE.WTF moderator directory. Telegram has no API to list
            # every ordinary group member, so combine durable history, recent
            # updates, admins and the command sender, then verify membership live.
            if message.chat.type not in {ChatType.GROUP, ChatType.SUPERGROUP}:
                await _gdewtf_safe_answer(message, "ℹ️ Команду <code>!модеры</code> нужно запускать в Telegram-группе.")
                return
            data = await _api(
                "GET", "/mods",
                # The earlier 3-second deadline rejected healthy but slow
                # moderator directories. Keep this read bounded but allow
                # upstream processing time; never use stale data for an audit.
                request_timeout=aiohttp.ClientTimeout(
                    total=max(3.0, min(20.0, float(os.getenv("GDEWTF_MODS_AUDIT_TIMEOUT", "10")))),
                    connect=2.0, sock_read=9.0,
                ),
            )
            if not data.get("ok"):
                await _gdewtf_safe_answer(message, "⚠️ Сверка не выполнена: " + _error_text(data))
                return
            if data.get("stale_cache"):
                await _gdewtf_safe_answer(message, "⚠️ Сверка не выполнена: GDE.WTF не предоставил актуальный список модераторов. Повтори позже.")
                return
            mods = _gdewtf_extract_mods(data)
            # Deduplicate the API directory in case the response wraps the same
            # list in both "data" and "mods".
            unique_mods: dict[str, dict[str, Any]] = {}
            for mod in mods:
                code = str(mod.get("pub") or mod.get("public_code") or mod.get("rnd_code") or mod.get("code") or "").strip().casefold()
                identity = str(mod.get("tg_id") or mod.get("telegram_id") or mod.get("telegram_user_id") or mod.get("user_id") or mod.get("username") or mod.get("telegram_username") or code)
                if identity:
                    unique_mods[identity.casefold()] = mod
            mods = list(unique_mods.values())
            if not mods:
                await _gdewtf_safe_answer(message, "⚠️ API вернул пустой список модераторов; сверка не выполнена.")
                return

            # API identity sets deliberately use only explicit Telegram IDs and
            # usernames. Site nicknames / RND codes are not assumed to be Telegram IDs.
            project_ids: set[str] = set()
            project_usernames: set[str] = set()
            for mod in mods:
                for field in ("tg_id", "telegram_id", "telegram_user_id", "telegramId", "telegramUserId", "telegram_user_id"):
                    raw = mod.get(field)
                    if raw is not None and str(raw).strip().isdigit():
                        project_ids.add(str(raw).strip())
                for field in ("username", "telegram_username", "tg_username", "telegramUsername"):
                    raw = str(mod.get(field) or "").strip().lstrip("@")
                    if raw and re.fullmatch(r"[A-Za-z0-9_]{5,32}", raw):
                        project_usernames.add(raw.casefold())

            # Load as much durable chat history as possible. These tables are
            # observations, not a canonical Telegram roster; stale records are
            # filtered by getChatMember below.
            known: dict[int, dict[str, Any]] = {}
            def add_known(row: dict[str, Any]) -> None:
                try:
                    uid = int(row.get("user_id") or row.get("telegram_user_id") or 0)
                except (TypeError, ValueError):
                    return
                if uid <= 0:
                    return
                old_row = known.get(uid, {})
                known[uid] = {
                    **old_row,
                    "user_id": uid,
                    "username": row.get("username") or old_row.get("username"),
                    "first_name": row.get("first_name") or row.get("display_name") or old_row.get("first_name") or "Участник",
                    "sources": set(old_row.get("sources", set())) | {str(row.get("_source") or "история бота")},
                    "gdewtf_user_key": row.get("gdewtf_user_key") or old_row.get("gdewtf_user_key"),
                    "gdewtf_pub": row.get("gdewtf_pub") or old_row.get("gdewtf_pub"),
                }
            db_available = db is not None
            if db_available:
                def load_audit_chat_page(table: str, offset: int) -> list[dict[str, Any]]:
                    return (
                        db.table(table).select("user_id,username,first_name,chat_id")
                        .eq("chat_id", message.chat.id)
                        .range(offset, offset + 999).execute().data or []
                    )

                for table, label in (("bot_users", "профили бота"), ("bot_activity_events", "история сообщений")):
                    try:
                        offset = 0
                        while offset < 10000:
                            page = await asyncio.to_thread(load_audit_chat_page, table, offset)
                            for row in page:
                                row["_source"] = label
                                add_known(row)
                            if len(page) < 1000:
                                break
                            offset += 1000
                    except Exception:
                        log_gdewtf.warning("Could not load %s for moderator audit chat=%s", table, message.chat.id, exc_info=True)
                # Explicit links are stronger than username guesses. Keep them as
                # extra evidence when the table exists in the deployed schema.
                try:
                    links = await asyncio.to_thread(
                        db_rows, "bot_gdewtf_project_links", 1000,
                        chat_id=message.chat.id,
                    )
                    for row in links:
                        add_known({"user_id": row.get("telegram_user_id"), "username": row.get("telegram_username"), "first_name": row.get("gdewtf_pub") or "Связанный профиль", "_source": "связь GDE.WTF"})
                        uid = int(row.get("telegram_user_id") or 0)
                        if uid > 0:
                            known[uid]["gdewtf_user_key"] = row.get("gdewtf_user_key")
                            known[uid]["gdewtf_pub"] = row.get("gdewtf_pub")
                except Exception:
                    log_gdewtf.debug("Optional project-link table unavailable", exc_info=True)

            # Admin list is directly queryable from Telegram, unlike ordinary members.
            try:
                admins = await bot.get_chat_administrators(message.chat.id)
                for item in admins:
                    u = item.user
                    add_known({"user_id": u.id, "username": u.username, "first_name": u.full_name, "_source": "администраторы Telegram"})
            except Exception:
                log_gdewtf.warning("Could not fetch Telegram admins for moderator audit chat=%s", message.chat.id, exc_info=True)
            if message.from_user:
                add_known({"user_id": message.from_user.id, "username": message.from_user.username, "first_name": message.from_user.full_name, "_source": "запуск команды"})
            for (cid, uid), (username, first_name, _stamp) in list(_RECENT_CHAT_USERS.items()):
                if cid == message.chat.id:
                    add_known({"user_id": uid, "username": username, "first_name": first_name, "_source": "последние сообщения"})

            # Verify every candidate against Telegram in parallel, bounded to avoid
            # request bursts. Only confirmed current members are compared below.
            current: list[dict[str, Any]] = []
            not_current = 0
            semaphore = asyncio.Semaphore(12)
            async def verify_member(row: dict[str, Any]) -> tuple[dict[str, Any], bool | None]:
                async with semaphore:
                    try:
                        member = await bot.get_chat_member(message.chat.id, row["user_id"], request_timeout=1.5)
                        status = getattr(member, "status", None)
                        return row, status not in {ChatMemberStatus.LEFT, ChatMemberStatus.KICKED}
                    except TelegramBadRequest as exc:
                        err = str(exc).casefold()
                        if any(marker in err for marker in ("user not found", "participant_id_invalid", "user_id_invalid", "participant not found")):
                            return row, False
                        return row, None
                    except Exception:
                        return row, None
            # Keep the Telegram update bounded even for a very large historic roster.
            # Unfinished checks must never be treated as confirmed departures.
            member_tasks = [asyncio.create_task(verify_member(row)) for row in known.values()]
            done, pending = await asyncio.wait(member_tasks, timeout=4.0) if member_tasks else (set(), set())
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            verified = [
                (row, None) if task not in done or task.cancelled() or task.exception() else task.result()
                for row, task in zip(known.values(), member_tasks)
            ]
            unknown_membership = 0
            membership_by_id: dict[int, bool | None] = {}
            for row, is_current in verified:
                membership_by_id[int(row["user_id"])] = is_current
                if is_current is True:
                    current.append(row)
                elif is_current is False:
                    not_current += 1
                else:
                    unknown_membership += 1

            def project_match(row: dict[str, Any]) -> tuple[bool, str]:
                uid = str(row["user_id"])
                username = str(row.get("username") or "").strip().lstrip("@").casefold()
                # Explicit Telegram ID is the strongest possible match.
                if uid in project_ids:
                    return True, "Telegram ID"
                # An administrator may have explicitly linked a Telegram account
                # to a public RND profile. Trust that mapping only if the linked
                # project code/key exists in the live moderator directory.
                linked_values = {
                    str(row.get("gdewtf_pub") or "").strip().casefold(),
                    str(row.get("gdewtf_user_key") or "").strip().casefold(),
                } - {""}
                if linked_values:
                    for mod in mods:
                        codes = {
                            str(mod.get(k) or "").strip().casefold()
                            for k in ("pub", "public_code", "rnd_code", "code", "id")
                            if mod.get(k)
                        }
                        if linked_values & codes:
                            return True, "сохранённая связь профиля"
                # If the API has an explicit ID for this same username but it
                # differs, don't let a recycled username override that mismatch.
                for mod in mods:
                    names = {
                        str(mod.get(k) or "").strip().lstrip("@").casefold()
                        for k in ("username", "telegram_username", "tg_username", "telegramUsername")
                        if mod.get(k)
                    }
                    if username and username in names:
                        explicit = {
                            str(mod.get(k)).strip()
                            for k in ("tg_id", "telegram_id", "telegram_user_id", "telegramId", "telegramUserId")
                            if mod.get(k) is not None and str(mod.get(k)).strip().isdigit()
                        }
                        if explicit and uid not in explicit:
                            continue
                        return True, "username"
                return False, ""

            # Reverse direction: the panel directory can contain moderators who
            # are not in this Telegram moderator chat. Query Telegram for every
            # explicit Telegram ID supplied by the panel, not only people already
            # observed in the bot's local chat history.
            panel_only: list[str] = []
            panel_ids: dict[int, dict[str, Any]] = {}
            for mod in mods:
                raw_id = next((
                    mod.get(field) for field in (
                        "tg_id", "telegram_id", "telegram_user_id",
                        "telegramId", "telegramUserId", "user_id",
                    ) if mod.get(field) is not None and str(mod.get(field)).strip().isdigit()
                ), None)
                if raw_id is None:
                    continue
                uid = int(raw_id)
                if uid > 0:
                    panel_ids.setdefault(uid, mod)

            # Reuse the current-member checks already made above; query only
            # panel identities not present in the known-chat candidate set.
            panel_unknown = 0
            panel_semaphore = asyncio.Semaphore(12)
            async def verify_panel_member(uid: int, mod: dict[str, Any]) -> tuple[int, dict[str, Any], bool | None]:
                if uid in known:
                    return uid, mod, membership_by_id.get(uid)
                async with panel_semaphore:
                    try:
                        member = await bot.get_chat_member(message.chat.id, uid, request_timeout=1.5)
                        status = getattr(member, "status", None)
                        return uid, mod, status not in {ChatMemberStatus.LEFT, ChatMemberStatus.KICKED}
                    except TelegramBadRequest as exc:
                        err = str(exc).casefold()
                        if any(marker in err for marker in ("user not found", "participant_id_invalid", "user_id_invalid", "participant not found")):
                            return uid, mod, False
                        return uid, mod, None
                    except Exception:
                        return uid, mod, None

            panel_tasks = [
                asyncio.create_task(verify_panel_member(uid, mod))
                for uid, mod in panel_ids.items()
            ]
            panel_done, panel_pending = await asyncio.wait(panel_tasks, timeout=4.0) if panel_tasks else (set(), set())
            for task in panel_pending:
                task.cancel()
            if panel_pending:
                await asyncio.gather(*panel_pending, return_exceptions=True)
            panel_checks = [
                (uid, mod, None) if task not in panel_done or task.cancelled() or task.exception() else task.result()
                for (uid, mod), task in zip(panel_ids.items(), panel_tasks)
            ]
            for uid, mod, is_member in panel_checks:
                if is_member is False:
                    display = str(mod.get("nick") or mod.get("name") or mod.get("username") or mod.get("pub") or "Без имени")
                    pub = str(mod.get("pub") or mod.get("public_code") or mod.get("rnd_code") or mod.get("code") or "RND не указан")
                    username = str(mod.get("username") or mod.get("telegram_username") or "").strip().lstrip("@")
                    line = f"{_clean(display)} · <code>{_clean(pub)}</code> · <code>ID {uid}</code>"
                    if username and re.fullmatch(r"[A-Za-z0-9_]{5,32}", username):
                        line += f" · <code>@{_clean(username)}</code>"
                    panel_only.append(line)
                elif is_member is None:
                    panel_unknown += 1

            in_project: list[str] = []
            not_in_project: list[str] = []
            uncertain: list[str] = []
            for row in current:
                username = str(row.get("username") or "").strip().lstrip("@")
                name = _clean(str(row.get("first_name") or "Участник")[:60])
                identity = f"{name} · <code>ID {row['user_id']}</code>"
                if username and re.fullmatch(r"[A-Za-z0-9_]{5,32}", username):
                    identity += f" · <code>@{_clean(username)}</code>"
                match, method = project_match(row)
                if match:
                    in_project.append(identity + f" — совпадение: {method}")
                else:
                    # No match is a strong candidate, but not absolute proof if
                    # the project profile has no Telegram linkage (e.g. MAX).
                    not_in_project.append(identity + " — профиль модератора не найден")
            def section(title: str, rows: list[str], limit: int = 18) -> str:
                if not rows:
                    return f"\n\n<b>{title}: 0</b>"
                body = "\n".join("• " + item for item in rows[:limit])
                if len(rows) > limit:
                    body += f"\n…и ещё {len(rows) - limit}"
                return f"\n\n<b>{title}: {len(rows)}</b>\n{body}"
            output = (
                "🔎 <b>СВЕРКА МОДЕРАТОРСКОЙ: TELEGRAM ↔ GDE.WTF</b>\n"
                "━━━━━━━━━━━━━━━━━━━━\n"
                f"Модераторов в панели GDE.WTF: <b>{len(mods)}</b>\n"
                f"Известных Telegram-пользователей проверено: <b>{len(known)}</b>\n"
                f"Участников чата подтверждено: <b>{len(current)}</b>\n"
                f"Совпали в обеих системах: <b>{len(in_project)}</b>\n"
                f"В чате, но не в панели: <b>{len(not_in_project)}</b>\n"
                f"В панели, но не в чате: <b>{len(panel_only)}</b>\n"
                f"Не удалось проверить членство: <b>{unknown_membership + panel_unknown}</b>"
                + section("🚩 ЕСТЬ В МОДЕРСКОМ ЧАТЕ, НО НЕТ В ПАНЕЛИ", not_in_project)
                + section("🟠 ЕСТЬ В ПАНЕЛИ, НО НЕТ В МОДЕРСКОМ ЧАТЕ", panel_only)
                + section("✅ ЕСТЬ И В ЧАТЕ, И В ПАНЕЛИ", in_project, 10)
                + "\n\n<i>Ограничение Telegram: бот не может получить полный список всех обычных участников группы. Для стороны чата используются сохранённая история, последние авторы сообщений, администраторы и автор команды. Для стороны панели проверяются все модераторы, у которых API возвращает Telegram ID. Если у профиля нет Telegram ID или Telegram не отвечает на проверку, он попадёт в неопределённые, а не будет ошибочно объявлен отсутствующим.</i>"
            )
            await _gdewtf_safe_answer(message, output[:3900], parse_mode=ParseMode.HTML, disable_web_page_preview=True)
            return

        if action in {"модераторы", "mods"}:
            params = {"city": rest[0]} if rest else None
            data = await _api("GET", "/mods", params=params)
            if not data.get("ok"):
                await _gdewtf_safe_answer(message, "⚠️ " + _error_text(data))
                return
            mods = _gdewtf_extract_mods(data)
            # Compact directory: one line per moderator, remove duplicated city/role
            # labels and the redundant @username. Keep the display name clickable.
            title = f"🌐 <b>Модераторы GDE.WTF · {len(mods)}</b>\n"
            rows: list[str] = []
            for mod in mods:
                display = str(mod.get("nick") or mod.get("name") or mod.get("username") or mod.get("pub") or "?").strip()
                username = str(mod.get("username") or "").strip().lstrip("@")
                tg_id = mod.get("tg_id") or mod.get("telegram_id") or mod.get("user_id")
                try:
                    uid = int(tg_id or 0)
                except (TypeError, ValueError):
                    uid = 0
                if len(display) > 22:
                    display = display[:21] + "…"
                safe_display = _clean(display)
                if username and re.fullmatch(r"[A-Za-z0-9_]{5,32}", username):
                    linked = f'<a href="https://t.me/{escape(username, quote=True)}">{safe_display}</a>'
                else:
                    linked = safe_display
                raw_role = str(mod.get("role_label") or mod.get("role") or "модератор").strip()
                city = str(mod.get("city_name") or mod.get("city") or "").strip()
                # Short role labels keep 61+ entries within Telegram's message limit.
                role_lower = raw_role.casefold()
                if "региональ" in role_lower or "rgov" in role_lower:
                    role = "рег.упр."
                elif "амбассадор" in role_lower or "amb" == role_lower:
                    role = "амб."
                elif "админ" in role_lower or "admin" in role_lower or "chief" in role_lower:
                    role = "админ"
                elif "модератор" in role_lower or role_lower == "mod":
                    role = "мод."
                else:
                    role = raw_role[:16]
                # Role labels often repeat the city already shown in the city field.
                role = re.sub(r"\s*[·—-]\s*(?:амбассадор|модератор|региональный управляющий)?\s*(?:г\.?\s*)?" + re.escape(city) + r"\s*$", "", role, flags=re.I) if city else role
                bits = [f"<b>{_clean(role)}</b>", linked]
                if city and city != "—":
                    bits.append(_clean(city[:15] + "…" if len(city) > 16 else city))
                rows.append("• " + " · ".join(bits))
            if not rows:
                await _gdewtf_safe_answer(message, "Список пуст.")
                return
            output = title + "\n".join(rows)
            # Split the directory into multiple Telegram messages at row boundaries.
            # Never slice HTML markup: truncating an <a> tag made Telegram reject the
            # whole answer and triggered the generic "command failed" response.
            chunks: list[str] = []
            current_rows: list[str] = []
            current_length = len(title)
            for row in rows:
                row_length = len(row) + 1
                if current_rows and current_length + row_length > 3500:
                    chunks.append(title + "\n".join(current_rows))
                    current_rows = []
                    current_length = len(title)
                current_rows.append(row)
                current_length += row_length
            if current_rows:
                chunks.append(title + "\n".join(current_rows))
            for index, chunk in enumerate(chunks, start=1):
                if len(chunks) > 1:
                    chunk = chunk.replace(title, title.rstrip() + f" · часть {index}/{len(chunks)}\n", 1)
                await _gdewtf_safe_answer(message, 
                    chunk,
                    parse_mode=ParseMode.HTML,
                    disable_web_page_preview=True,
                )
            return

        if action in {"города", "cities"}:
            cities, data = await _gdewtf_city_directory()
            if not data.get("ok"):
                if data.get("error") == "directory_loading":
                    detail = "Загружаю справочник городов GDE.WTF в фоне. Справочник городов загружается в фоне — повтори команду через 5–10 секунд."
                else:
                    detail = _error_text(data)
                await _gdewtf_safe_answer(message, "⚠️ " + detail)
                return
            rows = []
            for city in cities[:100]:
                if isinstance(city, dict):
                    rows.append(f"• <b>{_clean(city.get('name'))}</b> — <code>{_clean(city.get('id'))}</code> · регион: {_clean(city.get('region'))} · команда: {_clean(city.get('team', 0))}")
            await _gdewtf_safe_answer(message, f"🌐 <b>Города GDE.WTF · {len(data.get('cities') or [])}</b>\n\n" + ("\n".join(rows) or "Список пуст.")[:3700])
            return

        if action in {"журнал", "лог", "log"}:
            params: dict[str, Any] = {"limit": 50}
            if rest:
                if rest[-1].isdigit():
                    params["limit"] = max(1, min(200, int(rest[-1])))
                    if len(rest) > 1:
                        params["q"] = rest[0]
                else:
                    params["q"] = rest[0]
            data = await _api("GET", "/log", params=params)
            if not data.get("ok"):
                await _gdewtf_safe_answer(message, "⚠️ " + _error_text(data))
                return
            lines = []
            for item in (data.get("log") or [])[:40]:
                if isinstance(item, dict):
                    lines.append(f"• {_clean(item.get('act'))} · {_clean(item.get('who'))} → {_clean(item.get('target'))}\n  {_clean(item.get('detail') or item.get('reason'))}")
            await _gdewtf_safe_answer(message, f"📜 <b>Журнал GDE.WTF · {data.get('count', len(lines))}</b>\n\n" + ("\n".join(lines) or "Записей нет.")[:3700])
            return

        if action in {"варн", "warn"}:
            # Target can be supplied explicitly or injected from a replied-to
            # Telegram message. Reason is optional; bare !варн on a reply warns
            # the replied-to user with an empty reason.
            if not rest:
                await _gdewtf_safe_answer(message, "Укажи @username/Telegram ID или ответь на сообщение участника командой <code>!варн</code>. Причина необязательна.")
                return
            q, reason = rest[0], " ".join(rest[1:]).strip()
            # Capture the count before the write. If the API commits the warning
            # but its POST response times out, read-after-write verification avoids
            # falsely reporting failure and avoids blindly repeating a non-idempotent POST.
            before_mod = resolved_target_profile if isinstance(resolved_target_profile, dict) else {}
            before_count_known = bool(
                "warns_count" in before_mod or isinstance(before_mod.get("warns"), list)
            )
            try:
                before_count = int(before_mod.get("warns_count") or len(before_mod.get("warns") or []))
            except (TypeError, ValueError):
                before_count_known = False
                before_count = 0
            # Reason is optional in the command. The external API requires a
            # non-empty reason, so use a default only in the API payload.
            api_reason = reason or "Выдал варн"
            data = await _gdewtf_write(message, action, q, "/warn", body={"q": q, "reason": api_reason, "by": f"GDE.WTF / {message.from_user.id}", "expires_in_days": 14})
            if not data.get("ok") and data.get("error") == "api_unavailable" and data.get("detail") == "timeout":
                _gdewtf_invalidate_api_cache()
                verify = await _api(
                    "GET", "/mod", params={"q": q},
                    request_timeout=aiohttp.ClientTimeout(total=6.0, connect=2.0, sock_read=4.5),
                )
                verify_mod = verify.get("mod") if verify.get("ok") and isinstance(verify.get("mod"), dict) else {}
                after_count_known = bool(
                    verify.get("ok")
                    and isinstance(verify_mod, dict)
                    and ("warns_count" in verify_mod or isinstance(verify_mod.get("warns"), list))
                )
                try:
                    after_count = int(verify_mod.get("warns_count") or len(verify_mod.get("warns") or []))
                except (TypeError, ValueError):
                    after_count_known = False
                    after_count = 0
                if before_count_known and after_count_known and after_count > before_count:
                    await _gdewtf_mark_operation(message, action, "succeeded", "confirmed_by_read_after_timeout")
                    data = {"ok": True, "pub": verify_mod.get("pub") or q, "mod": verify_mod, "warns_count": after_count, "verified_after_timeout": True}
                else:
                    await _gdewtf_mark_operation(message, action, "uncertain", "warn_timeout_not_confirmed_by_profile_read")
                    log_gdewtf.warning(
                        "GDE.WTF /warn timed out; warning not confirmed for q=%r "
                        "(before=%s known=%s after=%s known=%s)",
                        q, before_count, before_count_known, after_count, after_count_known,
                    )
        elif action in {"снятьварн", "снять-варн", "анварн", "unwarn"}:
            if not rest:
                await _gdewtf_safe_answer(message, "Формат: <code>!снятьварн @username [номер]</code> или ответь на сообщение командой <code>!снятьварн [номер]</code>. Без номера снимается первый варн.")
                return
            q = rest[0]
            profile_data = await _api("GET", "/mod", params={"q": q})
            profile = profile_data.get("mod") if profile_data.get("ok") and isinstance(profile_data.get("mod"), dict) else None
            if profile is None:
                await _gdewtf_safe_answer(message, "⚠️ " + _error_text(profile_data))
                return
            warns = profile.get("warns") or []
            if not isinstance(warns, list) or not warns:
                await _gdewtf_safe_answer(message, f"ℹ️ У <code>{_clean(profile.get('pub') or q)}</code> нет предупреждений — снимать нечего.")
                return
            visible_index = 1
            if len(rest) > 1:
                try:
                    visible_index = int(rest[1])
                except ValueError:
                    await _gdewtf_safe_answer(message, "Номер варна должен быть целым числом от 1.")
                    return
            if visible_index < 1 or visible_index > len(warns):
                await _gdewtf_safe_answer(message, f"Номер должен быть от 1 до {len(warns)}. Укажи <code>!варны {escape(str(q))}</code>.")
                return
            data = await _gdewtf_write(message, action, q, "/warn/clear", body={"q": q, "index": visible_index - 1})
        elif action in {"снятьварны", "снять-варны", "warnclear"}:
            if not rest:
                await _gdewtf_safe_answer(message, "Формат: <code>!снятьварны @username</code> — снять все предупреждения.")
                return
            q = rest[0]
            profile_data = await _api("GET", "/mod", params={"q": q})
            profile = profile_data.get("mod") if profile_data.get("ok") and isinstance(profile_data.get("mod"), dict) else None
            if profile is None:
                await _gdewtf_safe_answer(message, "⚠️ " + _error_text(profile_data))
                return
            warns = profile.get("warns") or []
            if not warns and not int(profile.get("warns_count") or 0):
                await _gdewtf_safe_answer(message, f"ℹ️ У <code>{_clean(profile.get('pub') or q)}</code> нет предупреждений — снимать нечего.")
                return
            data = await _gdewtf_write(message, action, q, "/warn/clear", body={"q": q})
        elif action in {"ник", "nick"}:
            if len(rest) < 2:
                await _gdewtf_safe_answer(message, "Формат: <code>!ник @username новый_ник</code> или <code>!ник @username -</code>")
                return
            data = await _gdewtf_write(message, action, rest[0], "/nick", body={"q": rest[0], "nick": "" if rest[1] == "-" else " ".join(rest[1:])})
        elif action in {"город", "city"}:
            if len(rest) < 2:
                await _gdewtf_safe_answer(message, "Формат: <code>!город @username city_id</code> (для удаления укажи -)")
                return
            data = await _gdewtf_write(message, action, rest[0], "/city", body={"q": rest[0], "city": "" if rest[1] == "-" else rest[1]})
        elif action in {"амб", "amb", "модер", "модератор"}:
            if len(rest) < 2:
                syntax = "!амб Омск" if action in {"амб", "amb"} else "!модер Тула"
                await _gdewtf_safe_answer(message, f"Формат: <code>{syntax}</code> или ответь на сообщение: <code>!{action} город</code>.")
                return
            city_name = " ".join(rest[1:]).strip()
            city, city_data = await _gdewtf_resolve_city_name(city_name)
            if city is None and city_data.get("error") == "directory_loading":
                refresh = _GDEWTF_CITY_DIRECTORY_TASK
                if refresh is not None:
                    await asyncio.shield(refresh)
                city, city_data = await _gdewtf_resolve_city_name(city_name)
            if city is None:
                if city_data.get("error") == "city_not_found":
                    detail = "Город не найден в справочнике GDE.WTF: " + _clean(city_name)
                elif city_data.get("error") == "ambiguous_city":
                    detail = "Несколько городов совпадают. Укажи ID из !города."
                else:
                    detail = "Справочник городов GDE.WTF пока недоступен. Назначение не выполнено."
                await _gdewtf_safe_answer(message, "⚠️ " + detail)
                return
            body = {"q": rest[0], "city": str(city["id"]), "perms": "Лента", "rgov": False, "amb": False}
            if action in {"амб", "amb"}:
                body["amb"] = True
            data = await _gdewtf_write(
                message, action, rest[0], "/mod/set", body=body,
                request_timeout=aiohttp.ClientTimeout(total=8.0, connect=2.0, sock_read=6.0),
            )
        elif action in {"рег", "rgov", "регион", "региональный"}:
            if len(rest) < 2:
                await _gdewtf_safe_answer(message, "Формат: <code>!рег @username Ростовская область</code> или ответь на сообщение: <code>!рег Ростовская область</code>.")
                return
            # Both !рег and legacy !rgov accept multi-word region names.
            # A trailing comma/semicolon-separated token remains the optional city list.
            region_parts = rest[1:]
            if action != "рег" and len(region_parts) > 1 and re.search(r"[,;]", region_parts[-1]):
                region_parts = region_parts[:-1]
            region_name = " ".join(region_parts).strip()
            region, region_city_ids, region_data = await _gdewtf_resolve_region_name(region_name)
            if region is None:
                if region_data.get("error") == "region_not_found":
                    detail = f"Регион «{_clean(region_name)}» отсутствует в справочнике GDE.WTF. Проверь <code>!города</code>."
                    await _gdewtf_safe_answer(message, "⚠️ " + detail)
                    return
                if region_data.get("error") in {"directory_loading", "api_unavailable"}:
                    # The directory is an enrichment source, not an authorization
                    # dependency. Let GDE.WTF validate the supplied region name;
                    # never hold !рег open waiting for the slow /cities endpoint.
                    region = region_name
                    region_city_ids = []
                    log_gdewtf.warning(
                        "Assigning region without city-directory enrichment: region=%r directory_error=%s",
                        region_name, region_data.get("error"),
                    )
                else:
                    await _gdewtf_safe_answer(message, "⚠️ " + _error_text(region_data))
                    return
            body = {"q": rest[0], "rgov": True, "amb": False, "region": region, "perms": "Старший"}
            if action == "рег":
                if region_city_ids:
                    body["cities"] = region_city_ids
            elif len(rest) > 2:
                # Keep the legacy !rgov q region city1,city2 form working.
                body["cities"] = [city.strip() for city in re.split(r"[,;]+", " ".join(rest[2:])) if city.strip()]
            elif region_city_ids:
                body["cities"] = region_city_ids
            data = await _gdewtf_write(
                message, action, rest[0], "/mod/set", body=body,
                request_timeout=aiohttp.ClientTimeout(total=8.0, connect=2.0, sock_read=6.0),
            )
        elif action in {"назначить", "modset"}:
            if not rest:
                await _gdewtf_safe_answer(message, "Формат: <code>!назначить @username [city_id] [права]</code>")
                return
            body = {"q": rest[0]}
            options = rest[1].split() if len(rest) > 1 else []
            if options and options[0] != "-":
                body["city"] = options[0]
            if len(options) > 1:
                permission_text = " ".join(options[1:])
                body["perms"] = permission_text if permission_text.lower() in {"all", "full", "*", "лента", "старший"} else [p for p in re.split(r"[,; ]+", permission_text) if p]
            data = await _gdewtf_write(message, action, rest[0], "/mod/set", body=body)
        elif action in {"снять", "modremove"}:
            if not rest:
                await _gdewtf_safe_answer(message, "Формат: <code>!снять @username</code>")
                return
            remove_q = rest[0]
            data = await _gdewtf_write(
                message, action, remove_q, "/mod/remove", body={"q": remove_q},
                # /mod/remove is a state-changing request. The previous 1.2s deadline
                # produced avoidable ambiguous outcomes on ordinary upstream jitter.
                # Match the bounded mutation budget used by ban/unban.
                request_timeout=aiohttp.ClientTimeout(total=8.0, connect=2.0, sock_read=6.0),
            )
            # Never chain a second slow request inside the Telegram update handler.
            # A timed-out write has an ambiguous outcome; report it honestly and do
            # not retry automatically because the first request may have committed.
            if not data.get("ok") and data.get("error") == "api_unavailable" and data.get("detail") == "timeout":
                log_gdewtf.warning(
                    "GDE.WTF /mod/remove outcome is unknown after timeout; automatic retry suppressed (q=%r)",
                    remove_q,
                )
        elif action in {"бан", "ban"}:
            if not rest:
                await _gdewtf_safe_answer(message, "Формат: <code>!бан @username [причина]</code>")
                return
            body = {"q": rest[0], "ban": True}
            if len(rest) > 1:
                body["reason"] = " ".join(rest[1:])
            data = await _gdewtf_write(
                message, action, rest[0], "/ban", body=body,
                request_timeout=aiohttp.ClientTimeout(total=8.0, connect=2.0, sock_read=6.0),
            )
        elif action in {"разбан", "unban", "анбан"}:
            if not rest:
                await _gdewtf_safe_answer(message, "Формат: <code>!разбан @username</code>")
                return
            # Send the original @username/RND-code straight to the API so the
            # server can unban even when the target is absent from /mods.
            data = await _gdewtf_write(
                message, action, rest[0], "/ban", body={"q": rest[0], "ban": False},
                request_timeout=aiohttp.ClientTimeout(total=8.0, connect=2.0, sock_read=6.0),
            )
        else:
            await _gdewtf_safe_answer(message, _help())
            return

        if data.get("ok"):
            mod = data.get("mod") if isinstance(data.get("mod"), dict) else {}
            pub = data.get("pub") or mod.get("pub") or "—"
            if action in {"варн", "warn"}:
                reason = " ".join(rest[1:]).strip()
                if reason:
                    warn_text = f"Выдал варн по причине: <b>{_clean(reason)}</b>"
                else:
                    warn_text = "Выдал варн"
                result = f"✅ {warn_text} · <code>{_clean(pub)}</code> · всего: <b>{_clean(data.get('warns_count', 0))}</b>"
            elif action in {"снятьварн", "снять-варн", "анварн", "unwarn"}:
                result = f"✅ Варн №{visible_index} снят · <code>{_clean(pub)}</code> · осталось: <b>{_clean(data.get('warns_count', mod.get('warns_count', 0)))}</b>"
            elif action in {"снятьварны", "снять-варны", "warnclear"}:
                result = f"✅ Все предупреждения сняты · <code>{_clean(pub)}</code> · осталось: <b>{_clean(data.get('warns_count', 0))}</b>"
            elif action in {"ник", "nick"}:
                result = f"✅ Ник обновлён: <b>{_clean(data.get('nick'))}</b> · <code>{_clean(pub)}</code>"
            elif action in {"город", "city", "амб", "amb", "модер", "модератор", "рег", "rgov", "регион", "региональный", "назначить", "modset"}:
                result = "✅ Изменения сохранены.\n" + (_profile(mod) if mod else f"Модератор: <code>{_clean(pub)}</code>")
            elif action in {"снять", "modremove"}:
                result = f"✅ Модератор снят с должности · <code>{_clean(pub)}</code>"
            elif action in {"бан", "ban"}:
                result = f"🚫 Аккаунт заблокирован · <code>{_clean(pub)}</code>"
                if len(rest) > 1:
                    result += f" · причина: <b>{_clean(' '.join(rest[1:]))}</b>"
            elif action in {"разбан", "unban", "анбан"}:
                result = f"♻️ Бан снят · <code>{_clean(pub)}</code>"
            else:
                result = f"✅ Статус бана обновлён · <code>{_clean(pub)}</code> · banned: <b>{_clean(data.get('banned'))}</b>"
            await _gdewtf_safe_answer(message, result)
        else:
            if str(data.get("error") or "") == "not_found":
                await _gdewtf_safe_answer(message, 
                    "⚠️ В GDE.WTF не найден аккаунт по указанному Telegram ID/@username. "
                    "Если пользователь входил в проект через MAX и Telegram не был привязан, "
                    "его Telegram-аккаунт не найден — сначала нужна привязка в проекте."
                )
            else:
                await _gdewtf_safe_answer(message, "⚠️ " + _error_text(data))
    except Exception:
        log_gdewtf.exception(
            "Unhandled GDE.WTF command failure (action=%s, user_id=%s, chat_id=%s)",
            action_for_auth, message.from_user.id if message.from_user else None,
            message.chat.id,
        )
        try:
            await _gdewtf_safe_answer(message, "⚠️ Не удалось выполнить команду GDE.WTF. Подробности записаны в лог.")
        except Exception:
            log_gdewtf.exception("Could not send GDE.WTF command error reply")


@gdewtf_router.callback_query(F.data.startswith("gdepanel:"))
async def gdewtf_panel_callback(callback: CallbackQuery) -> None:
    if not callback.from_user or not callback.message:
        await callback.answer()
        return
    key = (callback.data or "").split(":", 1)[1].casefold()
    auth_action = {
        "mods": "модераторы", "cities": "города", "top": "топ",
        "logs": "журнал", "ping": "ping", "people": "люди", "help": "help",
        "warn": "варн", "clearwarn": "снятьварн", "ban": "бан",
        "unban": "разбан", "setmod": "назначить", "remove": "снять",
    }.get(key, "help")
    try:
        # Recheck the live RND profile on every button click and apply the same
        # per-command permission mapping used by text commands.
        authorized, denial = await _gdewtf_authorize(callback.from_user.id, auth_action, callback.from_user.username)
        if not authorized:
            # Reject the callback without sending a chat message; unauthorized users
            # cannot use the panel to trigger actions or spam its chat.
            await callback.answer("⛔ Нет прав в проекте GDE.WTF", show_alert=True)
            return
        if key == "help":
            await callback.message.edit_text(_help(), reply_markup=_gdewtf_panel_keyboard())
        elif key in {"warn", "clearwarn", "ban", "unban", "setmod", "remove"}:
            examples = {
                "warn": "Ответь на сообщение модератора: <code>!варн причина</code>\nИли: <code>!варн @username причина</code>",
                "clearwarn": "Ответь на сообщение: <code>!снятьварн [номер]</code> или <code>!снятьварны</code> для всех варнов.",
                "ban": "Ответь на сообщение: <code>!бан причина</code>\nИли: <code>!бан @username причина</code>",
                "unban": "Ответь на сообщение: <code>!разбан</code> или укажи <code>!разбан @username</code>.",
                "setmod": "Ответь на сообщение: <code>!назначить [город] [права]</code> или укажи q явно.",
                "remove": "Ответь на сообщение: <code>!снять</code> или укажи <code>!снять @username</code>.",
            }
            await callback.message.edit_text("🛡 <b>Модерация GDE.WTF</b>\n\n" + examples[key], reply_markup=_gdewtf_panel_keyboard())
        elif key == "people":
            count, problem = await _gdewtf_fetch_people_count()
            if count is None:
                output = (
                    "⚠️ <b>Статистика участников GDE.WTF</b>\n"
                    "API не предоставил общее количество людей.\n"
                    f"<i>{_clean(problem or 'Нет данных')}</i>"
                )
            else:
                digits = f"{count:,}".replace(",", " ")
                output = (
                    "🌐 <b>GDE.WTF · статистика проекта</b>\n"
                    "━━━━━━━━━━━━━━━━━━━━\n"
                    "👤 <b>Всего участников</b>\n"
                    f"　<code>{digits}</code> человек\n"
                    "━━━━━━━━━━━━━━━━━━━━\n"
                    "📊 Данные получены через API проекта."
                )
            await callback.message.edit_text(output, reply_markup=_gdewtf_panel_keyboard())
        elif key == "ping":
            data = await _api("GET", "/ping")
            output = (f"🟢 <b>GDE.WTF API доступен</b>\nМодераторов: {_clean(data.get('mods'))} · городов: {_clean(data.get('cities'))}"
                      if data.get("ok") else "⚠️ " + _error_text(data))
            await callback.message.edit_text(output, reply_markup=_gdewtf_panel_keyboard())
        elif key == "mods":
            data = await _api("GET", "/mods")
            if not data.get("ok"):
                await callback.message.edit_text("⚠️ " + _error_text(data), reply_markup=_gdewtf_panel_keyboard())
            else:
                mods = [m for m in (data.get("mods") or []) if isinstance(m, dict)]
                rows = [_mod_line(m) for m in mods[:45]]
                await callback.message.edit_text(
                    f"👥 <b>Модераторы GDE.WTF · {len(mods)}</b>\n\n" + ("\n".join(rows) or "Список пуст.")[:3600],
                    reply_markup=_gdewtf_panel_keyboard(),
                )
        elif key == "cities":
            cities, data = await _gdewtf_city_directory()
            if not data.get("ok"):
                await callback.message.edit_text("⚠️ " + _error_text(data), reply_markup=_gdewtf_panel_keyboard())
            else:
                rows = [f"• <b>{_clean(c.get('name'))}</b> · <code>{_clean(c.get('id'))}</code> · команда: {_clean(c.get('team', 0))}" for c in cities[:70]]
                await callback.message.edit_text(
                    f"🏙 <b>Города GDE.WTF · {len(cities)}</b>\n\n" + ("\n".join(rows) or "Список пуст.")[:3600],
                    reply_markup=_gdewtf_panel_keyboard(),
                )
        elif key == "top":
            data = await _api("GET", "/mods")
            if not data.get("ok"):
                await callback.message.edit_text("⚠️ " + _error_text(data), reply_markup=_gdewtf_panel_keyboard())
            else:
                mods = _gdewtf_extract_mods(data)
                mods.sort(key=lambda m: float(m.get("rating") or 0), reverse=True)
                rows = [f"{i}. {_mod_line(m)} · рейтинг <b>{_clean(m.get('rating', 0))}</b>" for i, m in enumerate(mods[:15], 1)]
                await callback.message.edit_text("🏆 <b>Рейтинг GDE.WTF</b>\n\n" + ("\n".join(rows) or "Нет данных.")[:3600], reply_markup=_gdewtf_panel_keyboard())
        elif key == "logs":
            data = await _api("GET", "/log", params={"limit": 20})
            if not data.get("ok"):
                await callback.message.edit_text("⚠️ " + _error_text(data), reply_markup=_gdewtf_panel_keyboard())
            else:
                logs = [item for item in (data.get("log") or []) if isinstance(item, dict)]
                rows = [f"• {_clean(item.get('act'))} · {_clean(item.get('who'))} → {_clean(item.get('target'))}\n  {_clean(item.get('detail') or item.get('reason'))}" for item in logs[:20]]
                await callback.message.edit_text("📜 <b>Журнал GDE.WTF</b>\n\n" + ("\n".join(rows) or "Записей нет.")[:3600], reply_markup=_gdewtf_panel_keyboard())
        else:
            await callback.message.edit_text(_help(), reply_markup=_gdewtf_panel_keyboard())
        await callback.answer()
    except TelegramBadRequest as exc:
        # Clicking the currently selected section can result in identical text.
        # Telegram rejects a no-op edit; that's not a panel failure.
        if "message is not modified" in str(exc).casefold():
            await callback.answer()
            return
        log_gdewtf.warning("GDE.WTF panel edit rejected: action=%s user_id=%s error=%s", key, callback.from_user.id, str(exc)[:240])
        await callback.answer("Не удалось обновить раздел", show_alert=True)
    except Exception:
        log_gdewtf.exception("GDE.WTF panel callback failed: action=%s user_id=%s", key, callback.from_user.id)
        await callback.answer("Ошибка панели", show_alert=True)


if not BOT_TOKEN:
    raise RuntimeError("Не задан TELEGRAM_BOT_TOKEN в Secrets / переменных окружения.")

db: PostgresClient | None = None
# Result of the startup schema check; diagnostics must not issue ~20 extra DB
# requests on every /diag and compete with real commands.
_SCHEMA_PROBLEMS: list[str] | None = None
if DATABASE_URL:
    try:
        db = create_client_from_env()
        # Verify PostgreSQL connectivity before polling starts.
        with db.connect() as _startup_conn:
            with _startup_conn.cursor() as _startup_cur:
                _startup_cur.execute("SELECT 1")
                _startup_cur.fetchone()
        log.info("PostgreSQL client configured via DATABASE_URL (TLS disabled)")
    except Exception as db_exc:
        log.exception("PostgreSQL initialization failed")
        raise RuntimeError(f"Не удалось подключиться к PostgreSQL из DATABASE_URL: {type(db_exc).__name__}") from db_exc
else:
    raise RuntimeError("Запуск без постоянной БД запрещён: не задан DATABASE_URL. Проверь PostgreSQL в переменных окружения RelaxDev.")

# Bound ordinary Telegram API calls so a stalled send cannot block a command
# for 6–7 seconds. Keep polling's transport timeout longer than Telegram's
# 25-second long-poll wait; otherwise the session default can abort every poll.
_TELEGRAM_API_TIMEOUT = 10
_TELEGRAM_POLLING_REQUEST_TIMEOUT = 60

class LowLatencyBot(Bot):
    async def __call__(self, method, request_timeout=None):
        if request_timeout is None:
            if isinstance(method, GetUpdates):
                request_timeout = _TELEGRAM_POLLING_REQUEST_TIMEOUT
            else:
                request_timeout = _TELEGRAM_API_TIMEOUT
        if isinstance(method, GetUpdates):
            request_timeout = max(request_timeout, _TELEGRAM_POLLING_REQUEST_TIMEOUT)
        if not isinstance(method, GetUpdates):
            started = time.monotonic()
            try:
                return await super().__call__(method, request_timeout=request_timeout)
            finally:
                elapsed = time.monotonic() - started
                if elapsed >= 0.75:
                    log.warning(
                        "Telegram Bot API slow call (%s, duration_ms=%.0f)",
                        type(method).__name__, elapsed * 1000,
                    )

        # Honour Telegram's GetUpdates flood-control delay at the transport
        # boundary; do not let the dispatcher issue another poll too early.
        network_failures = 0
        while True:
            try:
                return await super().__call__(method, request_timeout=request_timeout)
            except TelegramRetryAfter as exc:
                delay = max(1.0, min(60.0, float(exc.retry_after))) + 0.25
                log.warning("Telegram getUpdates rate limited; pausing polling for %.2fs", delay)
                await asyncio.sleep(delay)
            except (TelegramNetworkError, TelegramServerError) as exc:
                network_failures += 1
                if network_failures % 3 == 0:
                    # Recycle the transport after repeated failures, including stale sockets.
                    try:
                        await self.session.close()
                    except Exception:
                        log.exception("Telegram transport recycle failed; polling will retry")
                delay = min(30.0, float(2 ** min(network_failures - 1, 5))) + random.uniform(0, 0.5)
                log.warning(
                    "Telegram getUpdates transport failure (%s); retrying in %.1fs",
                    type(exc).__name__, delay,
                )
                await asyncio.sleep(delay)

# Long polling needs an HTTP timeout longer than Telegram's server-side wait.
# A short GetUpdates transport timeout causes repeated polls and delays updates.
bot = LowLatencyBot(
    BOT_TOKEN,
    session=AiohttpSession(timeout=30, limit=100),
    default=DefaultBotProperties(parse_mode=ParseMode.HTML, link_preview_is_disabled=True),
)
dp = Dispatcher()
router = Router()
_LATENCY_PROFILER = LatencyProfiler()
if db is not None:
    dp.update.outer_middleware(PersistentUpdateDeduplicationMiddleware(db))



class UpdateLatencyMiddleware(BaseMiddleware):
    """Measure end-to-end update handling without adding network round trips."""
    async def __call__(self, handler, event, data):
        started = time.monotonic()
        try:
            return await handler(event, data)
        finally:
            elapsed = time.monotonic() - started
            if elapsed >= 0.75:
                update = event
                update_id = getattr(update, "update_id", None)
                _LATENCY_PROFILER.observe("telegram.update", elapsed)
                log.warning(
                    "Slow Telegram update (update_id=%s, duration_ms=%.0f, profile=%s)",
                    update_id, elapsed * 1000, _LATENCY_PROFILER.snapshot().get("telegram.update"),
                )


dp.update.outer_middleware(UpdateLatencyMiddleware())
dp.include_router(gdewtf_router)
dp.include_router(router)

# Reuse the bot identity across handlers instead of making a Telegram API call for
# every moderation command. The cached identity is refreshed every five minutes.
_BOT_ME_CACHE: Any | None = None
_BOT_ME_CACHE_AT = 0.0
_BOT_ME_CACHE_LOCK = asyncio.Lock()

async def get_bot_me_cached(max_age: float = 300.0) -> Any:
    global _BOT_ME_CACHE, _BOT_ME_CACHE_AT
    now = time.monotonic()
    if _BOT_ME_CACHE is not None and now - _BOT_ME_CACHE_AT < max_age:
        return _BOT_ME_CACHE
    async with _BOT_ME_CACHE_LOCK:
        now = time.monotonic()
        if _BOT_ME_CACHE is not None and now - _BOT_ME_CACHE_AT < max_age:
            return _BOT_ME_CACHE
        try:
            fetched = await asyncio.wait_for(bot.get_me(), timeout=5.0)
            _BOT_ME_CACHE = fetched
            _BOT_ME_CACHE_AT = time.monotonic()
            return fetched
        except Exception:
            # A previous successful identity is safe to reuse during a brief outage.
            if _BOT_ME_CACHE is not None:
                return _BOT_ME_CACHE
            raise


_BOT_COMMAND_TOPIC_TOGGLES = re.compile(r"^\s*([+-])боткоманд\s*$", re.IGNORECASE)


async def bot_commands_topic_toggle(message: Message) -> None:
    """Enable/disable GDE.WTF commands for the current Telegram forum topic."""
    match = _BOT_COMMAND_TOPIC_TOGGLES.fullmatch(message.text or "")
    if not match or not message.from_user or not is_group(message):
        return

    try:
        member = await get_chat_member_cached(bot, message.chat.id, message.from_user.id)
        if not member or member.status not in {ChatMemberStatus.CREATOR, ChatMemberStatus.ADMINISTRATOR}:
            await message.answer("⛔ Включать и отключать команды GDE.WTF в теме могут только администраторы чата.")
            return
    except Exception:
        log.exception("Could not verify topic-toggle permissions chat=%s user=%s", message.chat.id, message.from_user.id)
        await message.answer("⚠️ Не удалось проверить права. Попробуй ещё раз.")
        return

    if match.group(1) == "+":
        await message.answer(
            "✅ <b>GDE.WTF работает во всех темах этой группы.</b>\\n"
            "Команды, модерация и ответы доступны одинаково во всех разделах. "
            "Эта команда больше не ограничивает другие темы."
        )
    else:
        await message.answer(
            "ℹ️ <b>GDE.WTF продолжает работать во всех темах.</b>\\n"
            "Отключение команд по отдельным темам убрано, чтобы команды не пропадали "
            "в «Общалке», «Новостях» и других разделах."
        )


@router.message(F.text.regexp(r"(?i)^\s*[+-]боткоманд\s*$"))
async def bot_commands_topic_toggle_dispatch(message: Message) -> None:
    await bot_commands_topic_toggle(message)


def _normalize_natural_moderation_phrase(raw: str) -> str:
    """Deterministically normalize common Russian inflections to existing command aliases.

    This is rule-based command understanding, not an LLM: only the beginning of a
    message is normalized, and ordinary conversation text is left untouched.
    """
    value = (raw or "").strip()
    if not value:
        return value
    # .дк is its own command namespace. Preserve it byte-for-byte so the
    # middleware does not turn ".дк бан 5" into ". дк бан 5".
    if re.match(r"(?i)^\.дк(?:\s|$)", value):
        return value
    # Keep command prefixes, Telegram bot mentions, and all arguments intact.
    prefix = ""
    match = re.match(r"^([.!]?)(.*)$", value, flags=re.S)
    if match:
        prefix, value = match.group(1), match.group(2).lstrip()
    # «варны» is a read-only chat-wide list command, not the singular
    # moderation action «варн». Keep the exact standalone command unchanged so
    # it reaches chat_warns instead of being rewritten into warn_cmd.
    if value.casefold().strip() == "варны":
        return (prefix + " " if prefix else "") + value
    # Multi-word requests must be handled before single-word stems.
    multiword = (
        (r"^(?:снять|сними|снимите|убрать|убери|уберите)\s+(?:мут(?:а|у|ом|е|ы|ов|ам|ами|ах)?|заглушку)\b", "анмут"),
        (r"^(?:снять|сними|снимите|убрать|убери|уберите)\s+(?:варн(?:а|у|ом|е|ы|ов|ам|ами|ах)?|предупреждени(?:е|я|ю|ем|и|й|ями|ях))\b", "анварн"),
        (r"^(?:снять|сними|снимите|убрать|убери|уберите)\s+бан\b", "разбан"),
        (r"^(?:дать|дай|дайте|выдать|выдай|выдайте|поставить|поставь|поставьте)\s+(?:мут(?:а|у|ом|е|ы|ов|ам|ами|ах)?)\b", "мут"),
        (r"^(?:дать|дай|дайте|выдать|выдай|выдайте|поставить|поставь|поставьте)\s+(?:варн(?:а|у|ом|е|ы|ов|ам|ами|ах)?|предупреждени(?:е|я|ю|ем|и|й|ями|ях))\b", "варн"),
        (r"^(?:дать|дай|дайте|выдать|выдай|выдайте|поставить|поставь|поставьте)\s+бан\b", "бан"),
    )
    for pattern, canonical in multiword:
        found = re.match(pattern, value, flags=re.I)
        if found:
            value = canonical + value[found.end():]
            return (prefix + " " if prefix else "") + value.lstrip()
    aliases = {
        "мут": r"мут(?:а|у|ом|е|ы|ов|ам|ами|ах|ить|ь|и|ьте|ите)?",
        "анмут": r"(?:анмут(?:ить|и|ь|ьте|ите)?|размут(?:ить|и|ь|ьте|ите|а|у|ом|е)?|унмут|снятьмут(?:а|у)?|убратьмут)",
        "варн": r"(?:варн(?:а|у|ом|е|ы|ов|ам|ами|ах|ить)?|предупреждени(?:е|я|ю|ем|и|й|ями|ях)|предупред(?:ить|и|ите))",
        "анварн": r"(?:анварн|разварн|снятьварн|убратьварн|снятьпредупреждени(?:е|я|е)?|убратьпредупреждени(?:е|я|е)?)",
        "бан": r"(?:бан(?:а|у|ом|е|ы|ов|ами|ах|ить)?|забан(?:ить|ь|ьте|ьтe)?|забань|забаньте)",
        "разбан": r"(?:разбан(?:ить|а|у|ь|ьте)?|анбан)",
        "кик": r"(?:кик(?:нуть|ни|нись|а|у|ом|е|и|ов|ами)?|выгнать|выгони|выгоните|исключить|исключи|исключите)",
        "повысить": r"(?:повысить(?:\s*[- ]?\s*ранг)?|повышени(?:е|я|ю|ем|и)|повышай|повышайся|поднять\s+ранг|продвинуть)",
        "понизить": r"(?:понизить(?:\s*[- ]?\s*ранг)?|понижени(?:е|я|ю|ем|и)|понижай|понизь|снять\s+ранг|разжаловать)",
        "анпин": r"(?:анпин|открепить|снять\s+закреп|убрать\s+закреп)",
        "пин": r"(?:пин(?:ить|а|у|ом|е)?|закрепить|закрепи|закрепите)",
    }
    for canonical, pattern in aliases.items():
        found = re.match(r"(?i)^" + pattern + r"(?=\s|$)", value)
        if found:
            value = canonical + value[found.end():]
            break
    return (prefix + " " if prefix else "") + value.lstrip()


_RANK_CHECKED_TEXT_COMMANDS = {
    "варн", "анварн", "мут", "анмут", "размут", "бан", "разбан",
    "кик", "ник", "ники", "никнейм", "никнеймы", "топ", "топы",
    "стата", "статистика", "команды", "помощь", "админы", "админ",
    "кто", "профиль",
    "варны", "история", "заметка", "заметки", "жалоба", "репорт",
    "апелляция", "сбор", "калл", "колл", "call", "антифлуд",
    "антиспам", "антиссылка", "приветствие", "калькулятор", "рандом",
    "кубик", "время", "дата", "экономика", "клан", "награды",
    "онлайн", "активность", "ктоя", "ктоятакой",
}


async def normalize_dot_dk_prefix(handler, event, data):
    """Let .дк prefix reuse existing command handlers without duplicating command logic.

    A final rank digit is kept for .дк <command> <rank> configuration, e.g. .дк ник 4.
    Commands beginning with + or - are never mistaken for access-rule configuration.
    """
    # Message updates without text (photos, stickers, service events) still pass
    # through outer middleware; initialize this before the text-only branch.
    raw = ""
    if isinstance(event, Message) and event.text:
        # Telegram clients may prepend invisible bidi/isolation marks to copied
        # or replied command text. They are formatting controls, not command
        # characters; remove only leading controls before command normalization
        # so filters such as -смс and moderation aliases still match.
        command_text = re.sub(r"^[\u200e\u200f\u202a-\u202e\u2066-\u2069\ufeff]+", "", event.text)
        # aiogram Message is frozen (Pydantic); never assign to event.text.
        # Work on a shallow model copy so ordinary chat messages cannot crash middleware.
        event = event.model_copy(update={"text": _normalize_natural_moderation_phrase(command_text)})
        raw = event.text.strip()

        # Commands are enabled uniformly across every topic in every group.
        # Legacy per-topic settings are intentionally ignored; they must never
        # silently disable moderation or other commands in a topic.
        if raw.casefold() == ".дк":
            # Keep the original message and let aiogram dispatch it normally.
            return await handler(event, data)

        match = re.match(r"(?is)^\.дк\s+(.+)$", raw)
        if match:
            body = match.group(1).strip()
            parts = body.split()
            # Explicitly route nickname rank rules before regular nickname handlers.
            nick_rule = (
                len(parts) >= 2
                and parts[-1] in {"1", "2", "3", "4", "5"}
                and re.sub(r"^[+\-]+", "", parts[0]).casefold()
                    in {"ник", "ники", "никнейм", "никнеймы"}
            )
            is_rule = nick_rule or (
                len(parts) >= 2
                and parts[-1].isdigit()
                and parts[-1] in {"1", "2", "3", "4", "5"}
                and not parts[0].startswith("/")
            )
            if is_rule:
                # Keep the original .дк text and let aiogram select its handler.
                return await handler(event, data)
            if not is_rule:
                if event.from_user and is_group(event) and event.from_user.id != OWNER_ID:
                    command_token = re.sub(r"^[.!/]+", "", parts[0].lower())
                    # Generic per-command rank rule: .дк топ 3 -> .дк топ вся requires rank 3.
                    generic_key = "modrank_cmd_" + re.sub(r"[^a-zа-яё0-9]+", "_", command_token).strip("_")
                    try:
                        settings = await asyncio.to_thread(get_chat_settings, event.chat.id)
                        required = int(settings.get(generic_key, settings.get("modrank_default", 1)) or 1)
                        required = max(1, min(5, required))
                        actual = await asyncio.to_thread(user_rank, event.chat.id, event.from_user.id)
                    except (TypeError, ValueError):
                        required, actual = 1, 0
                    if actual < required:
                        await event.answer(
                            f"⛔ Для этой команды нужен ранг <b>{required} — {role_name(required)}</b>. "
                            f"Твой ранг: <b>{actual} — {role_name(actual)}</b>."
                        )
                        return
                first_token = parts[0] if parts else ""
                routed_body = "/" + body if first_token.isascii() and first_token else body
                event = event.model_copy(update={"text": routed_body})

        # Enforce generic .дк rules on ordinary commands too. This is only
        # activated for explicitly configured command keys, so unrelated chat
        # messages and commands keep their existing access behavior.
        if (
            not raw.casefold().startswith(".дк")
            and event.from_user
            and is_group(event)
            and event.from_user.id != OWNER_ID
        ):
            token_match = re.match(r"(?is)^\s*([.!/]?[a-zа-яё0-9_+-]+)", raw)
            if token_match:
                command_token = re.sub(r"^[.!/]+", "", token_match.group(1).casefold())
                # Keep ordinary chat traffic off the thread pool and database path.
                # Explicit prefixes always count as commands; common text aliases
                # preserve .дк rank enforcement without processing every chat sentence.
                explicit_command = bool(re.match(r"^[/!.+-]", raw))
                if explicit_command or command_token in _RANK_CHECKED_TEXT_COMMANDS:
                    generic_key = "modrank_cmd_" + re.sub(
                        r"[^a-zа-яё0-9]+", "_", command_token
                    ).strip("_")
                    try:
                        settings = await asyncio.to_thread(get_chat_settings, event.chat.id)
                        configured = settings.get(generic_key)
                        if configured is not None:
                            required = max(1, min(5, int(configured)))
                            actual = await asyncio.to_thread(
                                user_rank, event.chat.id, event.from_user.id
                            )
                            if actual < required:
                                await event.answer(
                                    f"⛔ Для команды <b>{escape(command_token)}</b> нужен ранг "
                                    f"<b>{required} — {role_name(required)}</b>. "
                                    f"Твой ранг: <b>{actual} — {role_name(actual)}</b>."
                                )
                                return
                    except (TypeError, ValueError):
                        # Invalid settings must not crash dispatch; normal command
                        # authorization still runs in its own handler.
                        pass

    # Support both Russian text aliases and English aiogram commands with
    # the familiar dot/bang prefix. Russian aliases are passed to their text
    # handlers; Latin command names become Telegram-style /commands so existing
    # Command(...) filters continue to work. Slash commands are left untouched.
    if not raw.casefold().startswith(".дк"):
        prefixed = re.match(r"(?is)^([.!])([a-zа-яё][\w-]*)(.*)$", raw)
        if prefixed:
            prefix, command, tail = prefixed.groups()
            normalized_command = (
                "/" + command + tail if command.isascii()
                else command + tail
            )
            event = event.model_copy(update={"text": normalized_command})

    return await handler(event, data)


# CRITICAL: register the .дк router as an OUTER middleware. Without this, the
# regular `ник` handler captures `.дк ник 3` first and treats `3` as a nickname.
# This middleware routes rank-rule syntax before any command-specific handler.
router.message.outer_middleware(normalize_dot_dk_prefix)


# Keep the bare .дк access menu ahead of broad text handlers. Some feature
# routers register catch-all text filters before the legacy command definition;
# this explicit early route guarantees that ".дк" always reaches its handler.
@router.message(F.text.regexp(r"(?i)^\s*\.дк\s*$"))
async def dispatch_dot_dk_menu_first(message: Message) -> None:
    await command_rank_rule_cmd(message)

# Register participant-call aliases before all feature handlers. aiogram stops at
# the first matching handler, so this must precede broad text/command handlers.
@router.message(Command("sbor"))
@router.message(F.text.regexp(r"(?i)^\s*/sbor(?:@pear_cm_bot)?(?:\s|$)"))
@router.message(F.text.regexp(r"(?i)^\s*(?:калл|колл|call|сбор|общий сбор|вызов участников)(?:\s+.*|$)"))
@router.message(F.caption.regexp(r"(?i)^\s*(?:калл|колл|call|сбор|общий сбор|вызов участников)(?:\s+.*|$)"))
async def participant_call_dispatch_first(message: Message) -> None:
    await gather_cmd(message)

@router.message(F.text.regexp(r"(?i)^\s*анрег\s*$"))
async def participant_call_unregister_dispatch_first(message: Message) -> None:
    await participant_call_unregister(message)

# In private chats, /ban and /unban are global bot restrictions for the owner/operators.
# In groups, the existing moderation handlers retain their normal chat-ban semantics.
@router.message(Command("ban"), F.chat.type == ChatType.PRIVATE)
async def private_global_ban_command(message: Message) -> None:
    if not await _owner_or_operator(message):
        return
    await _global_moderation_command(message, remove=False)

@router.message(Command("unban"), F.chat.type == ChatType.PRIVATE)
async def private_global_unban_command(message: Message) -> None:
    if not await _owner_or_operator(message):
        return
    await _global_moderation_command(message, remove=True)

# Rate-limit only rapid repeats of the SAME command. Different commands remain usable back-to-back.
_COMMAND_LATENCIES: deque[tuple[float, str]] = deque(maxlen=2000)
_COMMAND_LAST: dict[tuple[int, int, str], float] = {}
_COMMAND_NOTICE_LAST: dict[tuple[int, int, str], float] = {}

class CommandRateLimitMiddleware(BaseMiddleware):
    async def __call__(self, handler, event, data):
        if not isinstance(event, Message) or not event.from_user or event.from_user.is_bot:
            return await handler(event, data)
        text_value = (event.text or event.caption or "").strip()
        # Global restrictions are relevant to bot commands, not ordinary chat messages.
        # Avoid a cache miss / PostgreSQL lookup for every regular message in a busy group.
        command_like = bool(
            re.match(r"^[/!.][\w]+(?:@\w+)?", text_value, re.I)
            or re.match(
                r"(?i)^(?:мут|бан|кик|варн|размут|анмут|разбан|анварн|снять варн|очистить|"
                r"профиль|команды|помощь|топ|стата|статистика|админы|кто админ|варны|"
                r"калл|колл|call|сбор|общий сбор|"
                r"антифлуд|антиспам|антиссылка|приветствие|заметка|заметки|жалоба|репорт|"
                r"апелляция|калькулятор|рандом|кубик|время|дата)(?:\s|$)",
                text_value,
            )
        )
        # /start and help must remain responsive even when PostgreSQL is cold or slow.
        # They only display basic information and do not perform privileged actions.
        start_or_help = bool(re.match(r"(?i)^/(?:start|help|commands)(?:@\w+)?(?:\s|$)", text_value))
        # The helper has a TTL cache; only check command-like updates and keep DB I/O
        # off the asyncio event loop.
        if command_like and not start_or_help and event.from_user.id != OWNER_ID and await asyncio.to_thread(_is_globally_banned, event.from_user.id):
            now = time.monotonic()
            notice_at = _GLOBAL_BAN_NOTICE_LAST.get(event.from_user.id, 0.0)
            if event.chat.type == ChatType.PRIVATE and now - notice_at >= 10:
                _GLOBAL_BAN_NOTICE_LAST[event.from_user.id] = now
                try:
                    await event.answer("⛔ Доступ к функциям GDE.WTF для этого аккаунта ограничен.")
                except Exception:
                    pass
            return None
        command_match = re.match(r"^([/!.][\w]+)(?:@\w+)?", text_value, re.I)
        plain_match = re.match(
            r"^(мут|бан|кик|варн|размут|анмут|разбан|очистить|профиль|команды|помощь)(?:\s|$)",
            text_value, re.I,
        )
        if not command_match and not plain_match:
            return await handler(event, data)
        command_name = (command_match.group(1) if command_match else plain_match.group(1)).lower()
        # Keep help/start responsive in groups even after repeated taps.
        if command_name in {"/help", "/commands", "/start", "/помощь", "/команды"}:
            return await handler(event, data)
        key = (event.chat.id, event.from_user.id, command_name)
        now = time.monotonic()
        previous = _COMMAND_LAST.get(key, 0.0)
        if now - previous < 0.8:
            last_notice = _COMMAND_NOTICE_LAST.get(key, 0.0)
            if now - last_notice >= 3.0:
                _COMMAND_NOTICE_LAST[key] = now
                try:
                    await event.answer("⏳ Повтори эту же команду чуть позже.")
                except Exception:
                    pass
            return None
        _COMMAND_LAST[key] = now
        if len(_COMMAND_LAST) > 10000:
            cutoff = now - 3600
            for old_key, stamp in list(_COMMAND_LAST.items()):
                if stamp < cutoff:
                    _COMMAND_LAST.pop(old_key, None)
                    _COMMAND_NOTICE_LAST.pop(old_key, None)
        return await handler(event, data)

class GlobalBanCallbackMiddleware(BaseMiddleware):
    """Apply global account restrictions to inline-button actions as well as messages."""
    async def __call__(self, handler, event, data):
        user = getattr(event, "from_user", None)
        if user is None or user.is_bot or user.id == OWNER_ID:
            return await handler(event, data)
        if not await asyncio.to_thread(_is_globally_banned, user.id):
            return await handler(event, data)
        try:
            await event.answer(
                "⛔ Доступ к функциям GDE.WTF для этого аккаунта ограничен.",
                show_alert=True,
            )
        except Exception:
            log.debug("Could not notify globally banned callback user=%s", user.id, exc_info=True)
        return None


router.message.middleware(CommandRateLimitMiddleware())
router.callback_query.outer_middleware(GlobalBanCallbackMiddleware())

# Track observed message IDs by chat AND forum topic. Telegram message IDs are
# shared across topics in a supergroup, so a chat-wide purge can otherwise delete
# messages from unrelated topics (e.g. "Флудилка"). Bot API has no history endpoint.
_RECENT_MESSAGE_IDS: dict[int, deque[int]] = defaultdict(lambda: deque(maxlen=5000))
_RECENT_TOPIC_MESSAGE_IDS: dict[tuple[int, int], deque[int]] = defaultdict(lambda: deque(maxlen=5000))

def _message_topic_key(message: Message) -> tuple[int, int]:
    # 0 is the regular non-topic chat context; forum messages carry their thread ID.
    return (message.chat.id, int(getattr(message, "message_thread_id", None) or 0))

async def _remember_message_id(handler, event: Message, data):
    started = time.monotonic()
    if isinstance(event, Message):
        _RECENT_MESSAGE_IDS[event.chat.id].append(event.message_id)
        _RECENT_TOPIC_MESSAGE_IDS[_message_topic_key(event)].append(event.message_id)
    raw = (event.text or event.caption or "").strip() if isinstance(event, Message) else ""
    # Avoid one PostgreSQL INSERT for every slash command: under active chat traffic
    # these fire-and-forget writes can saturate asyncio's shared thread pool and make
    # unrelated handlers wait behind database I/O. Keep durable command_received
    # audit entries for security/moderation actions only; all slow handlers are still
    # measured below and exceptions are persisted separately.
    critical_command = bool(re.match(
        r"(?i)^(?:[/.!]?(?:мут|бан|кик|варн|анварн|снять\s+варн|размут|анмут|разбан|очистить|пин|анпин)|-смс|\+чат|-чат)(?:\s|$)",
        raw,
    ))
    if isinstance(event, Message) and event.from_user and critical_command:
        try:
            asyncio.get_running_loop().create_task(asyncio.to_thread(
                db_insert, "bot_audit", _audit_payload(
                    event.chat.id, event.from_user.id, "command_received",
                    details=f"command={raw[:500]!r}; chat_type={event.chat.type}; message_id={event.message_id}",
                )
            ))
        except Exception:
            log.exception("Could not queue command audit event")
    try:
        return await handler(event, data)
    except Exception as exc:
        if isinstance(event, Message) and event.from_user and raw:
            log.exception("Unhandled handler error chat=%s user=%s text=%r", event.chat.id, event.from_user.id, raw[:300])
            try:
                asyncio.get_running_loop().create_task(asyncio.to_thread(
                    db_insert, "bot_audit", _audit_payload(
                        event.chat.id, event.from_user.id, "command_exception",
                        details=f"command={raw[:300]!r}; error={type(exc).__name__}: {str(exc)[:1200]}",
                    )
                ))
            except Exception:
                log.exception("Could not queue command exception audit")
        raise
    finally:
        elapsed = time.monotonic() - started
        _COMMAND_LATENCIES.append((elapsed, type(event).__name__))
        if elapsed >= 1.0:
            raw_text = (getattr(event, "text", None) or getattr(event, "caption", None) or "").replace("\n", " ")[:100]
            log.warning(
                "Slow update handler (target <1s): %.3fs type=%s chat=%s user=%s message=%s text=%r",
                elapsed, type(event).__name__,
                getattr(getattr(event, "chat", None), "id", "?"),
                getattr(getattr(event, "from_user", None), "id", "?"),
                getattr(event, "message_id", "?"), raw_text,
            )
        if len(_RECENT_MESSAGE_IDS) > 1000:
            for old_chat in list(_RECENT_MESSAGE_IDS.keys())[:200]:
                _RECENT_MESSAGE_IDS.pop(old_chat, None)

router.message.outer_middleware(_remember_message_id)

# Runtime cache is used if PostgreSQL is temporarily unavailable. Settings are also
# persisted in bot_chat_settings when the table from schema.sql exists.
FILTER_DEFAULTS = {
    "antilink": False, "antiinvite": False, "antimat": False,
    "antiflood": False, "anticaps": False, "antireklama": False,
    "antikripta": False, "antifishing": False, "antiall": False,
    "antibot": False, "antisticker": False, "antigif": False, "antispam": False, "antiraid": False,
    "antiphoto": False, "antivideo": False, "antivoice": False,
    "antidocument": False, "filter_action": "monitor", "flood_limit": 8, "flood_window": 10,
    "caps_percent": 70, "filter_mute_minutes": 10, "raid_threshold": 8, "raid_window": 30, "raid_restrict_minutes": 2,
    "warn_3_action": "ban", "warn_3_time": "7д",
    "warn_5_action": "ban", "warn_5_time": "7д",
    "warn_7_action": "ban", "warn_7_time": "7д",
    "warn_10_action": "ban", "warn_10_time": "навсегда",
}
_CHAT_SETTINGS_CACHE: dict[int, dict[str, Any]] = {}
_CHAT_SETTINGS_CACHE_TIME: dict[int, float] = {}
# Settings change infrequently. A longer cache avoids one PostgREST read per chat burst.
_CHAT_SETTINGS_CACHE_TTL = 300.0
_CHAT_SETTINGS_LOCKS: dict[int, threading.Lock] = {}
_CHAT_SETTINGS_LOCKS_GUARD = threading.Lock()

def _chat_settings_lock(chat_id: int) -> threading.Lock:
    with _CHAT_SETTINGS_LOCKS_GUARD:
        lock = _CHAT_SETTINGS_LOCKS.get(chat_id)
        if lock is None:
            lock = threading.Lock()
            _CHAT_SETTINGS_LOCKS[chat_id] = lock
        return lock

_FLOOD_TIMES: dict[tuple[int, int], deque[float]] = defaultdict(deque)
_SPAM_LAST: dict[tuple[int, int], tuple[str, float]] = {}
_SPAM_HISTORY: dict[tuple[int, int], deque[tuple[float, str, int]]] = defaultdict(lambda: deque(maxlen=30))
_RAID_JOINS: dict[int, deque[float]] = defaultdict(deque)
_RAID_RESTRICTED: dict[tuple[int, int], float] = {}
BAD_WORDS = ("хуй", "пизд", "бляд", "ебал", "ебат", "сука", "мраз", "fuck", "shit", "bitch", "asshole")
AD_WORDS = ("купить", "продам", "продаю", "скидка", "акция", "распродажа", "заработок", "инвестиции", "крипта", "bitcoin", "ethereum", "usdt", "казино", "ставки", "букмекер", "промокод", "реферал", "подпишись")
FISHING_RE = re.compile(r"(?:bit\.ly|tinyurl|goo\.gl|t\.me/joinchat|verify.{0,20}wallet|seed.{0,20}phrase)", re.I)
URL_RE = re.compile(r"(?:https?://|www\.|t\.me/|telegram\.me/)", re.I)
INVITE_RE = re.compile(r"(?:t\.me/\+|t\.me/joinchat|telegram\.me/joinchat)", re.I)

# ── Keyboards ────────────────────────────────────────────────────────────────
def main_keyboard(
    user_id: int | None = None,
    chat_type: ChatType = ChatType.PRIVATE,
    privileged: bool = False,
) -> InlineKeyboardMarkup:
    # Inline navigation only. In groups, never expose owner/operator controls.
    return welcome_inline_keyboard(user_id, chat_type, privileged)

def welcome_inline_keyboard(
    user_id: int | None = None,
    chat_type: ChatType = ChatType.PRIVATE,
    privileged: bool = False,
) -> InlineKeyboardMarkup:
    # The owner panel is private-only and never shown to operators or groups.
    if chat_type != ChatType.PRIVATE:
        return InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="📚 Команды", callback_data="home:help"),
             InlineKeyboardButton(text="🛡 Кто админ", callback_data="menu:admins")],
            [InlineKeyboardButton(text="⚠️ Мои варны", callback_data="menu:warns")],
        ])

    rows = [
        [InlineKeyboardButton(text="➕ Добавить в чат", url="https://t.me/pear_cm_bot?startgroup=true")],
        [InlineKeyboardButton(text="📚 Команды", callback_data="home:help"),
         InlineKeyboardButton(text="💠 Профиль", callback_data="home:profile")],
        [InlineKeyboardButton(text="⚠️ Мои варны", callback_data="menu:warns")],
        [InlineKeyboardButton(text="🛠 Установка", callback_data="menu:installation"),
         InlineKeyboardButton(text="🌐 Открыть приложение", url=MINI_APP_URL)],
    ]
    if user_id == OWNER_ID or privileged:
        rows.insert(1, [InlineKeyboardButton(text="🛠 Админ-панель", callback_data="admin:open")])
    return InlineKeyboardMarkup(inline_keyboard=rows)

def admin_inline_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🚫 Бан пользователя", callback_data="admin:ban"),
         InlineKeyboardButton(text="♻️ Разбан", callback_data="admin:unban")],
        [InlineKeyboardButton(text="👮 Операторы", callback_data="admin:operators"),
         InlineKeyboardButton(text="📊 Статистика", callback_data="admin:stats")],
        [InlineKeyboardButton(text="📡 Статус", callback_data="admin:status"),
         InlineKeyboardButton(text="🧪 Диагностика", callback_data="admin:diag")],
        [InlineKeyboardButton(text="📜 Логи", callback_data="admin:logs"),
         InlineKeyboardButton(text="📈 Общая статистика", callback_data="admin:globalstats")],
        [InlineKeyboardButton(text="🧩 Модули", callback_data="admin:modules"),
         InlineKeyboardButton(text="👥 Список операторов", callback_data="admin:operators_list")],
        [InlineKeyboardButton(text="🛠 Обслуживание", callback_data="admin:maintenance"),
         InlineKeyboardButton(text="🧰 Фильтры", callback_data="admin:filters")],
        [InlineKeyboardButton(text="⬅️ Главное меню", callback_data="admin:home")],
    ])

def profile_link(user_id: int, name: str, username: str | None = None) -> str:
    """Clickable non-pinging profile link when a public Telegram username is known."""
    raw = str(name or "пользователь").strip()
    safe = escape(raw)
    candidate = str(username or "").strip().lstrip("@")
    if not candidate and raw.startswith("@"):
        candidate = raw.lstrip("@")
    if candidate and re.fullmatch(r"[A-Za-z0-9_]{5,32}", candidate):
        return f'<a href="https://t.me/{escape(candidate, quote=True)}">{safe}</a>'
    # A tg://user?id link can notify users. Without a username, plain text is safer.
    return safe

def mention(user_id: int, name: str, username: str | None = None) -> str:
    """Render a clickable non-pinging profile link when a username is available."""
    return profile_link(user_id, name, username)

def call_mention(user_id: int, name: str) -> str:
    """Notifying mention reserved exclusively for the explicit mass-call command."""
    safe = escape(str(name or "Участник"))
    if int(user_id or 0) > 0:
        return f'<a href="tg://user?id={int(user_id)}">{safe}</a>'
    return safe

# ── Database helpers ─────────────────────────────────────────────────────────
def _is_transient_db_error(exc: Exception) -> bool:
    """Identify temporary network/server failures; schema errors should fail immediately."""
    value = f"{type(exc).__name__} {exc}".casefold()
    return any(token in value for token in (
        "timeout", "timed out", "connection", "temporarily unavailable",
        "temporary failure", "network", "429", "502", "503", "504",
        "server disconnected", "rate limit",
    ))

def _db_read_with_retry(table: str, operation: str, build_query):
    """Keep transient database trouble bounded; never let retries pile up behind busy workers."""
    started = time.monotonic()
    for attempt in range(2):
        try:
            result = build_query()
            elapsed = time.monotonic() - started
            if elapsed >= 0.35:
                log.warning("Slow PostgreSQL operation: table=%s operation=%s elapsed_ms=%.0f attempts=%s",
                            table, operation, elapsed * 1000, attempt + 1)
            return result
        except Exception as exc:
            elapsed = time.monotonic() - started
            # Retry only quick transient failures. Retrying a request that already
            # consumed most of its timeout doubles the delay and starves worker threads.
            if attempt < 1 and elapsed < 1.5 and _is_transient_db_error(exc):
                # Never sleep/retry synchronously on the asyncio event-loop thread.
                try:
                    asyncio.get_running_loop()
                    on_event_loop = True
                except RuntimeError:
                    on_event_loop = False
                if on_event_loop:
                    log.warning("Temporary PostgreSQL %s failure for %s on event loop; skipping blocking retry: %s",
                                operation, table, exc)
                    return None
                delay = 0.15
                log.warning("Temporary PostgreSQL %s failure for %s (attempt %s/2); retrying once in %.2fs: %s",
                            operation, table, attempt + 1, delay, exc)
                time.sleep(delay)
                continue
            log.exception("PostgreSQL %s failed: %s", operation, table)
            return None
    return None

def db_one(table: str, **filters: Any) -> dict | None:
    if db is None:
        return None
    def query():
        q = db.table(table).select("*")
        for key, value in filters.items():
            q = q.eq(key, value)
        rows = q.limit(1).execute().data or []
        return rows[0] if rows else None
    return _db_read_with_retry(table, "select", query)

def _chat_profile_stats(chat_id: int, user_id: int) -> dict[str, Any]:
    """Fetch only the three counters needed for the local profile."""
    if db is None:
        return {}
    def query():
        rows = (
            db.table("bot_users")
            .select("messages,rank,warns")
            .eq("chat_id", int(chat_id))
            .eq("user_id", int(user_id))
            .limit(1)
            .execute()
            .data or []
        )
        return rows[0] if rows else {}
    return _db_read_with_retry("bot_users", "profile_stats", query) or {}

def db_rows(table: str, limit: int = 20, order: str | None = None, **filters: Any) -> list[dict]:
    if db is None:
        return []
    def query():
        q = db.table(table).select("*")
        for key, value in filters.items():
            q = q.eq(key, value)
        if order:
            q = q.order(order, desc=True)
        return q.limit(limit).execute().data or []
    result = _db_read_with_retry(table, "query", query)
    return result if result is not None else []

def db_insert(table: str, payload: dict) -> dict | None:
    if db is None:
        return None
    try:
        # Do not retry inserts: a timeout may occur after the server committed, duplicating rows.
        result = db.table(table).insert(payload).execute()
        return (result.data or [None])[0]
    except Exception:
        log.exception("PostgreSQL insert failed: %s", table)
        return None

def db_upsert(table: str, payload: dict, on_conflict: str) -> dict | None:
    if db is None:
        return None
    def query():
        # username_lower is GENERATED ALWAYS in the current PostgreSQL schema.
        # Never send it in INSERT/UPSERT payloads; PostgreSQL computes it from username.
        safe_payload = dict(payload)
        if table == "bot_users":
            safe_payload.pop("username_lower", None)
        # Request the persisted row explicitly. Without select(), PostgreSQL/PostgREST
        # may return an empty data array for a successful upsert (return=minimal),
        # which callers incorrectly interpret as a failed write.
        result = db.table(table).upsert(safe_payload, on_conflict=on_conflict).select("*").execute()
        rows = result.data or []
        if rows:
            return rows[0]
        # Some compatible gateways may still return no representation. The
        # successful execute itself means the write was accepted; return the
        # submitted payload as a success sentinel so callers don't report a false
        # failure after a committed update.
        return dict(payload)
    return _db_read_with_retry(table, "upsert", query)

# Audit writes must exist for every moderation command. Keep non-critical audit calls
# off the event loop; commands that need confirmation can await audit_wait().
def _audit_payload(chat_id: int, actor_id: int, action: str, target_id: int | None = None,
                   details: str | None = None) -> dict[str, Any]:
    return {
        "chat_id": int(chat_id),
        "actor_id": int(actor_id or 0),
        "action": str(action)[:100],
        "target_id": int(target_id) if target_id is not None else None,
        "details": str(details)[:2000] if details is not None else None,
        "created_at": datetime.now(timezone.utc).isoformat(),
    }

def audit(chat_id: int, actor_id: int, action: str, target_id: int | None = None,
          details: str | None = None) -> None:
    payload = _audit_payload(chat_id, actor_id, action, target_id, details)
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        db_insert("bot_audit", payload)
        return
    # Audit logging must not add a PostgreSQL round-trip to unrelated commands.
    loop.create_task(asyncio.to_thread(db_insert, "bot_audit", payload))

async def audit_wait(chat_id: int, actor_id: int, action: str, target_id: int | None = None,
                     details: str | None = None) -> bool:
    """Persist an audit event without blocking Telegram update processing."""
    payload = _audit_payload(chat_id, actor_id, action, target_id, details)
    return bool(await asyncio.to_thread(db_insert, "bot_audit", payload))

def ensure_user(user_id: int, chat_id: int, username: str | None, first_name: str) -> dict:
    current = db_one("bot_users", user_id=user_id, chat_id=chat_id)
    if current:
        try:
            stored_rank = max(0, min(5, int(current.get("rank", 0) or 0)))
        except (TypeError, ValueError):
            stored_rank = 0
        rank = 5 if user_id == OWNER_ID else stored_rank
        db_upsert("bot_users", {
            "user_id": user_id, "chat_id": chat_id, "username": username,
            "first_name": first_name or "Пользователь", "rank": rank,
            "last_seen": datetime.now(timezone.utc).isoformat(),
        }, "user_id,chat_id")
        current.update({"username": username, "first_name": first_name or "Пользователь", "rank": rank})
        invalidate_user_rank(chat_id, user_id)
        return current
    rank = 5 if user_id == OWNER_ID else 0
    row = db_upsert("bot_users", {
        "user_id": user_id, "chat_id": chat_id, "username": username,
        "first_name": first_name or "Пользователь", "warns": 0, "rank": rank,
        "messages": 0, "last_seen": datetime.now(timezone.utc).isoformat(),
    }, "user_id,chat_id")
    invalidate_user_rank(chat_id, user_id)
    return row or {"user_id": user_id, "chat_id": chat_id, "warns": 0, "rank": rank, "messages": 0}

def set_warns(chat_id: int, user_id: int, amount: int) -> int:
    user = db_one("bot_users", user_id=user_id, chat_id=chat_id) or {
        "user_id": user_id, "chat_id": chat_id, "username": None,
        "first_name": "Пользователь", "rank": 0, "messages": 0,
    }
    new_count = max(0, int(user.get("warns", 0)) + amount)
    db_upsert("bot_users", {**user, "user_id": user_id, "chat_id": chat_id, "warns": new_count}, "user_id,chat_id")
    return new_count

_WARN_RECENT: dict[tuple[int, int, int], float] = {}
_WARN_DURATION_DAYS = 14
_WARN_DURATION_SCHEMA_READY = False


def _ensure_warn_duration_schema(database: PostgresClient) -> None:
    """Upgrade only the warning RPC, safely preserving other PostgreSQL objects.

    The bot will fail closed for chat warnings if this migration is unavailable.
    """
    schema_path = os.path.join(os.path.dirname(__file__), "schema.sql")
    with open(schema_path, "r", encoding="utf-8") as handle:
        schema_source = handle.read()
    match = re.search(
        r"create or replace function public\.pear_issue_warning\([\s\S]*?\n\$\$;",
        schema_source, flags=re.IGNORECASE,
    )
    if not match or "expires_in_days=14" not in match.group(0):
        raise RuntimeError("The 14-day warning SQL migration is missing")
    with database.connect() as conn:
        with conn.cursor() as cur:
            cur.execute(match.group(0))
            cur.execute(
                "SELECT pg_get_functiondef('public.pear_issue_warning(bigint,bigint,bigint,text)'::regprocedure) AS definition"
            )
            row = cur.fetchone()
            definition = row.get("definition", "") if isinstance(row, dict) else row[0]
            if "expires_in_days=14" not in definition:
                raise RuntimeError("The 14-day warning function could not be verified")


def _warn_expiration_days(details: Any) -> int:
    """New issued warnings last 14 days; historical warnings remain 7."""
    return 14 if re.search(r"expires_in_days=14(?:\b|$)", str(details or "")) else 7


def _clean_warning_reason(details: Any) -> str:
    """Remove legacy storage metadata and a duplicated target token from warning reasons."""
    value = str(details or "").strip()
    named = re.search(r"(?:^|[;\s])reason\s*=\s*(.*)", value, flags=re.IGNORECASE)
    if named:
        value = named.group(1).strip()
    value = re.sub(r";?\s*expires_in_days\s*=\s*\d+\b", "", value, flags=re.IGNORECASE)
    value = re.sub(r";?\s*expires_at\s*=\S+", "", value, flags=re.IGNORECASE)
    value = value.strip(" ;\t\r\n")
    value = re.sub(r"^@[A-Za-z0-9_]{5,32}\s+", "", value)
    value = re.sub(r"^(?:id\s*[:=]?\s*)?\d{7,}\s+", "", value, flags=re.IGNORECASE)
    return value.strip(" ;") or "не указана"


def active_warn_entries(chat_id: int, user_id: int | None = None) -> list[dict[str, Any]]:
    """Rebuild active warnings; new 14-day and legacy 7-day periods coexist."""
    cutoff = datetime.now(timezone.utc) - timedelta(days=_WARN_DURATION_DAYS)
    filters: dict[str, Any] = {"chat_id": chat_id}
    if user_id is not None:
        filters["target_id"] = user_id
    rows = db_rows("bot_audit", limit=1000, order="created_at", **filters)
    timeline: list[tuple[datetime, dict[str, Any]]] = []
    for row in rows:
        action = str(row.get("action") or "").lower()
        if action not in {"warn", "unwarn", "clearwarns"}:
            continue
        try:
            stamp = datetime.fromisoformat(str(row.get("created_at") or "").replace("Z", "+00:00"))
            if stamp.tzinfo is None:
                stamp = stamp.replace(tzinfo=timezone.utc)
        except (TypeError, ValueError):
            continue
        if stamp >= cutoff:
            timeline.append((stamp, row))
    timeline.sort(key=lambda item: item[0])
    active: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for stamp, row in timeline:
        # Expired events must not affect later removals of active warnings.
        for uid in list(active):
            active[uid] = [entry for entry in active[uid] if entry["expires_at"] > stamp]
        target_id = row.get("target_id")
        if target_id is None:
            continue
        try:
            uid = int(target_id)
        except (TypeError, ValueError):
            continue
        action = str(row.get("action") or "").lower()
        if action == "warn":
            details = str(row.get("details") or "")
            active[uid].append({
                "user_id": uid, "actor_id": int(row.get("actor_id") or 0),
                "created_at": stamp, "expires_at": stamp + timedelta(days=_warn_expiration_days(details)),
                "reason": _clean_warning_reason(details),
            })
        elif action == "unwarn":
            if active[uid]:
                active[uid].pop()
        elif action == "clearwarns":
            active[uid].clear()
    now = datetime.now(timezone.utc)
    result = [entry for entries in active.values() for entry in entries if entry["expires_at"] > now]
    if user_id is not None:
        result = [entry for entry in result if entry["user_id"] == user_id]
    result.sort(key=lambda entry: (entry["created_at"], entry["user_id"]), reverse=True)
    return result


def active_warn_count(chat_id: int, user_id: int) -> int:
    """Count active warnings from the audit ledger."""
    return len(active_warn_entries(chat_id, user_id))

# ── Shared helpers ───────────────────────────────────────────────────────────
def is_group(message: Message) -> bool:
    return message.chat.type in (ChatType.GROUP, ChatType.SUPERGROUP)

async def is_owner(user_id: int) -> bool:
    return user_id == OWNER_ID

_CHAT_MEMBER_CACHE: dict[tuple[int, int], tuple[Any | None, float]] = {}
_CHAT_MEMBER_CACHE_TTL = 60.0
_CHAT_MEMBER_FAILURE_TTL = 2.0
_CHAT_MEMBER_REQUEST_TIMEOUT = 1.5
_CHAT_MEMBER_LOCKS: dict[tuple[int, int], asyncio.Lock] = {}

async def get_chat_member_cached(bot: Bot, chat_id: int, user_id: int) -> Any | None:
    """Reuse membership snapshots and coalesce concurrent cold checks for one user."""
    key = (chat_id, user_id)
    now = time.monotonic()
    cached = _CHAT_MEMBER_CACHE.get(key)
    if cached:
        ttl = _CHAT_MEMBER_CACHE_TTL if cached[0] is not None else _CHAT_MEMBER_FAILURE_TTL
        if now - cached[1] < ttl:
            return cached[0]
    lock = _CHAT_MEMBER_LOCKS.setdefault(key, asyncio.Lock())
    async with lock:
        now = time.monotonic()
        cached = _CHAT_MEMBER_CACHE.get(key)
        if cached:
            ttl = _CHAT_MEMBER_CACHE_TTL if cached[0] is not None else _CHAT_MEMBER_FAILURE_TTL
            if now - cached[1] < ttl:
                return cached[0]
        try:
            member = await bot.get_chat_member(
                chat_id, user_id, request_timeout=_CHAT_MEMBER_REQUEST_TIMEOUT
            )
        except (TelegramBadRequest, TelegramForbiddenError):
            _CHAT_MEMBER_CACHE[key] = (None, time.monotonic())
            return None
        except Exception as exc:
            log.warning(
                "Telegram getChatMember failed fast; refusing unverified member check chat=%s user=%s error=%s: %s",
                chat_id, user_id, type(exc).__name__, str(exc)[:180],
            )
            _CHAT_MEMBER_CACHE[key] = (None, time.monotonic())
            return None
        _CHAT_MEMBER_CACHE[key] = (member, time.monotonic())
        if len(_CHAT_MEMBER_CACHE) > 5000:
            cutoff = time.monotonic() - _CHAT_MEMBER_CACHE_TTL * 3
            for old_key, (_, stamp) in list(_CHAT_MEMBER_CACHE.items()):
                if stamp < cutoff:
                    _CHAT_MEMBER_CACHE.pop(old_key, None)
                    _CHAT_MEMBER_LOCKS.pop(old_key, None)
        return member
async def is_current_chat_member(chat_id: int, user_id: int) -> bool:
    """Return True only when Telegram confirms the account is currently in this chat."""
    if int(user_id or 0) <= 0:
        return False
    member = await get_chat_member_cached(bot, int(chat_id), int(user_id))
    if member is None:
        # Unknown/unverifiable users are excluded from current-member-only lists.
        return False
    return member.status not in {ChatMemberStatus.LEFT, ChatMemberStatus.KICKED}

async def filter_current_chat_members(chat_id: int, rows: list[dict], user_id_key: str = "user_id") -> list[dict]:
    """Filter known departed users without network requests from read-only list commands."""
    now = time.monotonic()
    result = []
    for row in rows:
        try:
            uid = int(row.get(user_id_key) or 0)
        except (TypeError, ValueError):
            continue
        if uid <= 0:
            continue
        cached = _CHAT_MEMBER_CACHE.get((int(chat_id), uid))
        # Unknown membership is not a reason to stall a leaderboard or directory.
        # Rows come from activity/profiles recorded in this chat.
        if cached and cached[0] is not None and now - cached[1] < _CHAT_MEMBER_CACHE_TTL:
            if cached[0].status in {ChatMemberStatus.LEFT, ChatMemberStatus.KICKED}:
                continue
        result.append(row)
    return result

async def is_admin(bot: Bot, chat_id: int, user_id: int) -> bool:
    if user_id == OWNER_ID:
        return True
    member = await get_chat_member_cached(bot, chat_id, user_id)
    return bool(member and member.status in (ChatMemberStatus.CREATOR, ChatMemberStatus.ADMINISTRATOR))

async def await_bot_rights_hint(chat_id: int) -> str:
    """Report actual bot permissions instead of always claiming it is not an admin."""
    try:
        me = await get_bot_me_cached()
        member = await bot.get_chat_member(chat_id, me.id)
        if member.status not in (ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.CREATOR):
            return "⚠️ <b>GDE.WTF пока не администратор.</b> Назначь его администратором для команд модерации."
        missing = []
        if not getattr(member, "can_delete_messages", False):
            missing.append("удаление сообщений")
        if not getattr(member, "can_restrict_members", False):
            missing.append("ограничение/блокировка участников")
        if missing:
            return "⚠️ <b>GDE.WTF уже администратор</b>, но не хватает прав: " + ", ".join(missing) + "."
        return "✅ <b>GDE.WTF уже администратор</b>; основные права модерации включены."
    except Exception:
        return "⚠️ Не удалось проверить права автоматически. Напиши /checkrights в группе."

_USER_RANK_CACHE: dict[tuple[int, int], tuple[int, float]] = {}
_USER_RANK_CACHE_TTL = 300.0

def user_rank(chat_id: int, user_id: int) -> int:
    if user_id == OWNER_ID:
        return 5
    key = (chat_id, user_id)
    now = time.monotonic()
    cached = _USER_RANK_CACHE.get(key)
    if cached and now - cached[1] < _USER_RANK_CACHE_TTL:
        return cached[0]
    row = db_one("bot_users", user_id=user_id, chat_id=chat_id) or {}
    try:
        rank = max(0, min(5, int(row.get("rank", 0))))
    except (TypeError, ValueError):
        rank = 0
    _USER_RANK_CACHE[key] = (rank, now)
    if len(_USER_RANK_CACHE) > 10000:
        cutoff = now - _USER_RANK_CACHE_TTL * 3
        for old_key, (_, stamp) in list(_USER_RANK_CACHE.items()):
            if stamp < cutoff:
                _USER_RANK_CACHE.pop(old_key, None)
    return rank

def invalidate_user_rank(chat_id: int, user_id: int) -> None:
    _USER_RANK_CACHE.pop((chat_id, user_id), None)

async def nickname_rank_allowed(message: Message) -> bool:
    """Enforce the .дк ник N rank threshold for both setting and clearing nicknames."""
    if not message.from_user or not is_group(message):
        await message.answer("Эта команда работает в группе.")
        return False
    if message.from_user.id == OWNER_ID:
        return True
    settings = await asyncio.to_thread(get_chat_settings, message.chat.id)
    try:
        required = int(settings.get("modrank_nick", settings.get("modrank_default", 1)) or 1)
    except (TypeError, ValueError):
        required = 1
    required = max(1, min(5, required))
    actual = await asyncio.to_thread(user_rank, message.chat.id, message.from_user.id)
    if actual < required:
        await message.answer(
            f"⛔ Для изменения или сброса ников нужен ранг "
            f"<b>{required} — {role_name(required)}</b>. Твой ранг: <b>{actual} — {role_name(actual)}</b>."
        )
        return False
    return True

async def require_admin(message: Message, min_rank: int = 1) -> bool:
    if not message.from_user or not is_group(message):
        await message.answer("Эта команда работает в группе.")
        return False
    # The configured bot owner and separately verified GDE.WTF controller
    # are trusted emergency operators in every group. Resolve them before any
    # per-chat PostgreSQL or Telegram membership lookup; a cold settings read
    # must never add a second to the owner's moderation commands.
    if (
        message.from_user.id == OWNER_ID
        or str(message.from_user.id) in _GDEWTF_CONTROLLER_TELEGRAM_IDS
    ):
        return True
    # .дк must actually restrict a command even for Telegram admins; the chat
    # creator and configured bot owner remain emergency overrides.
    key = moderation_command_key(message)
    try:
        # Fast path for hot chats; a cache miss stays off the event loop.
        now = time.monotonic()
        cached_settings = _CHAT_SETTINGS_CACHE.get(message.chat.id)
        cached_at = _CHAT_SETTINGS_CACHE_TIME.get(message.chat.id, 0.0)
        if cached_settings is not None and now - cached_at < _CHAT_SETTINGS_CACHE_TTL:
            settings = dict(cached_settings)
        else:
            settings = await asyncio.to_thread(get_chat_settings, message.chat.id)
        custom_rank = settings.get(f"modrank_{key}") if key else None
        if custom_rank is None and key:
            custom_rank = settings.get("modrank_default")
        personal = settings.get("personal_command_access", {})
        per_command = personal.get(key, {}) if isinstance(personal, dict) and key else {}
        personal_rule = per_command.get(str(message.from_user.id)) if isinstance(per_command, dict) else None
        if personal_rule == "deny":
            if message.from_user.id == OWNER_ID:
                return True
            denied_member = await get_chat_member_cached(bot, message.chat.id, message.from_user.id)
            if denied_member and denied_member.status == ChatMemberStatus.CREATOR:
                return True
            await message.answer("⛔ Для тебя отдельно запрещена эта команда администратором.")
            return False
        if personal_rule == "allow":
            if message.from_user.id == OWNER_ID:
                return True
            return True
        if custom_rank is not None:
            min_rank = max(1, min(5, int(custom_rank)))
    except (TypeError, ValueError):
        custom_rank = None
    if message.from_user.id == OWNER_ID:
        return True
    try:
        member = await get_chat_member_cached(bot, message.chat.id, message.from_user.id)
        is_creator = bool(member and member.status == ChatMemberStatus.CREATOR)
        is_telegram_admin = bool(member and member.status == ChatMemberStatus.ADMINISTRATOR)
    except Exception:
        is_creator = False
        is_telegram_admin = False
    rank = await asyncio.to_thread(user_rank, message.chat.id, message.from_user.id)
    if custom_rank is not None:
        if is_creator or rank >= min_rank:
            return True
        role = role_name(min_rank)
        await message.answer(f"⛔ Для этой команды нужен ранг не ниже {min_rank} — {role}.")
        return False
    if is_creator or is_telegram_admin:
        return True
    if rank >= min_rank:
        return True
    await message.answer(f"⛔ Для этой команды нужен ранг не ниже {min_rank} — {role_name(min_rank)} или права администратора Telegram.")
    return False

async def require_real_admin(message: Message) -> bool:
    if not message.from_user or not is_group(message):
        await message.answer("Эта команда работает в группе.")
        return False
    if message.from_user.id == OWNER_ID:
        return True
    try:
        if await is_admin(bot, message.chat.id, message.from_user.id):
            return True
    except asyncio.CancelledError:
        raise
    except Exception:
        # Telegram getChatMember can time out or fail transiently. Never leave
        # privileged settings commands (including the bare .дк menu) silent.
        log.exception(
            "Could not verify Telegram administrator for .дк/settings command "
            "(chat=%s, user=%s)",
            message.chat.id,
            message.from_user.id,
        )
        await message.answer(
            "⚠️ Не удалось проверить права администратора Telegram. "
            "Попробуй ещё раз через несколько секунд."
        )
        return False
    await message.answer("⛔ Назначать ранги и менять настройки могут только администраторы Telegram.")
    return False

_TIME_UNITS = {
    "с": 1, "сек": 1, "секунда": 1, "секунды": 1, "секунд": 1, "секунду": 1,
    "секундами": 1, "секундах": 1, "секундочку": 1, "секундочка": 1,
    "s": 1, "sec": 1, "secs": 1, "second": 1, "seconds": 1,
    "м": 60, "мин": 60, "минута": 60, "минуты": 60, "минут": 60, "минуту": 60,
    "минутами": 60, "минутах": 60, "минуточку": 60, "минуточка": 60,
    "m": 60, "min": 60, "mins": 60, "minute": 60, "minutes": 60,
    "ч": 3600, "час": 3600, "часа": 3600, "часов": 3600, "часе": 3600, "часу": 3600,
    "часами": 3600, "часах": 3600, "часик": 3600, "часика": 3600, "часиков": 3600,
    "h": 3600, "hr": 3600, "hrs": 3600, "hour": 3600, "hours": 3600,
    "д": 86400, "дн": 86400, "день": 86400, "дня": 86400, "дней": 86400, "денька": 86400,
    "днём": 86400, "днем": 86400, "днями": 86400, "днях": 86400, "дню": 86400,
    "сутки": 86400, "суток": 86400, "сутками": 86400, "сутках": 86400, "сутку": 86400,
    "day": 86400, "days": 86400, "d": 86400,
    "н": 604800, "нед": 604800, "неделя": 604800, "недели": 604800, "неделю": 604800,
    "недель": 604800, "неделями": 604800, "неделях": 604800,
    "week": 604800, "weeks": 604800, "w": 604800,
    "мес": 2592000, "месяц": 2592000, "месяца": 2592000, "месяцев": 2592000, "месяцу": 2592000,
    "месяцами": 2592000, "месяцах": 2592000,
    "month": 2592000, "months": 2592000,
    "г": 31536000, "год": 31536000, "года": 31536000, "лет": 31536000, "году": 31536000,
    "годом": 31536000, "годами": 31536000, "годах": 31536000,
    "полминуты": 30, "полминутки": 30, "полчаса": 1800, "полчасика": 1800, "полдня": 43200,
    "years": 31536000, "year": 31536000, "y": 31536000,
}

def _unit_seconds(unit: str) -> int | None:
    unit = unit.lower().strip().rstrip(".,")
    if unit in _TIME_UNITS:
        return _TIME_UNITS[unit]
    # Resolve Russian cases/plurals: секундами, минутами, часами, днями,
    # неделями, месяцами, годами, годами/годах, and common English forms.
    for key, seconds in sorted(_TIME_UNITS.items(), key=lambda item: len(item[0]), reverse=True):
        if len(key) >= 3 and unit.startswith(key):
            return seconds
    stems = (
        (("секунд", "секунд", "секунд"), 1),
        (("минут", "минут", "минут"), 60),
        (("час", "час", "час"), 3600),
        (("дн", "день", "дня", "дней", "днями", "днях", "сут"), 86400),
        (("недел", "недель", "неделями", "неделях"), 604800),
        (("месяц", "месяц", "месяцами", "месяцах", "месяцев"), 2592000),
        (("год", "года", "годами", "годах", "лет"), 31536000),
    )
    for prefixes, seconds in stems:
        if any(unit.startswith(prefix) for prefix in prefixes):
            return seconds
    return None

def parse_duration(value: str) -> timedelta | None:
    """Parse one or more duration units: '1 час 30 минут', '2д', '1 год'."""
    parsed = parse_duration_prefix((value or "").split())
    return parsed[0] if parsed else None

def parse_duration_prefix(tokens: list[str]) -> tuple[timedelta, int, str] | None:
    """Shared parser for compact durations and Russian grammatical forms."""
    return _shared_parse_duration_prefix(tokens)

def split_duration_reason(tokens: list[str]) -> tuple[timedelta | None, str | None, str | None]:
    """Return duration, human-readable duration, and the remaining reason."""
    result = parse_duration_prefix(tokens)
    if not result:
        return None, None, " ".join(tokens).strip() or None
    duration, consumed, label = result
    reason = " ".join(tokens[consumed:]).strip(" ,.;:-") or None
    return duration, label, reason

def is_target_token(token: str) -> bool:
    """Recognize explicit Telegram targets without confusing numeric reasons for IDs."""
    return token.startswith("@") or re.fullmatch(r"\d{7,}", token) is not None


def remove_explicit_target(tokens: list[str]) -> tuple[list[str], str | None]:
    """Remove exactly one explicit @username/Telegram ID from moderation arguments."""
    for index, token in enumerate(tokens):
        if is_target_token(token):
            return tokens[:index] + tokens[index + 1:], token
    return list(tokens), None

_RECENT_CHAT_USERS: dict[tuple[int, int], tuple[str | None, str, float]] = {}
_RECENT_CHAT_USERS_TTL = 6 * 60 * 60

async def resolve_target(message: Message, args: list[str]) -> tuple[int, str] | None:
    def display_name(user_id: int, username: str | None, first_name: str | None, fallback: str) -> str:
        if username:
            return f"@{username.lstrip('@')}"
        return first_name or fallback or f"ID {user_id}"

    # In reply-based moderation the replied-to human is the default target.
    # A reason/duration/rank token (for example "111", "1ч", or "нарушение")
    # must never disable reply targeting. Only a clearly explicit Telegram target
    # (@username, long numeric ID, id:123, tg://user?id=123, or t.me link)
    # overrides the reply.
    has_explicit_target = any(
        (
            str(value).strip().startswith("@")
            or re.fullmatch(r"\d{7,}", str(value).strip().strip(",;:"))
            or re.match(r"^(?:id\s*[:=]?\s*\d+|tg://user\?id=\d+)$", str(value).strip(), flags=re.I)
            or re.match(r"^(?:https?://)?t\.me/\w+", str(value).strip(), flags=re.I)
        )
        for value in args
    )
    if message.reply_to_message and not has_explicit_target:
        replied_user = message.reply_to_message.from_user
        if replied_user and not replied_user.is_bot:
            return (
                replied_user.id,
                display_name(
                    replied_user.id, replied_user.username,
                    replied_user.full_name, str(replied_user.id)
                ),
            )

    # Accept a numeric ID, @username, plain username, or exact displayed name.
    # Numeric rank/duration arguments are ignored rather than mistaken for user IDs.
    for raw_value in args:
        raw = raw_value.strip().strip(",;:")
        explicit_id = bool(re.match(r"^(?:id\s*[:=]?\s*|tg://user\?id=)", raw, flags=re.I))
        raw = re.sub(r"^(?:id\s*[:=]?\s*|tg://user\?id=)", "", raw, flags=re.I)
        if raw.isdigit() and (len(raw) >= 7 or explicit_id):
            uid = int(raw)
            row = await asyncio.to_thread(db_one, "bot_users", user_id=uid, chat_id=message.chat.id)
            if row:
                return uid, display_name(uid, row.get("username"), row.get("first_name"), raw)
            return uid, f"ID {uid}"

    candidates = []
    for raw_value in args:
        raw = raw_value.strip().strip(",;:")
        if not raw or raw.isdigit():
            continue
        raw = re.sub(r"^(?:https?://)?t\.me/", "", raw, flags=re.I)
        candidates.append(raw.lstrip("@").casefold())
    # Exact full-name match supports display names containing spaces, without
    # treating arbitrary reason text as a target unless it matches a real user.
    joined = " ".join(str(value).strip().strip(",;:") for value in args).strip()
    if joined and not joined.isdigit():
        candidates.append(joined.lstrip("@").casefold())
    if not candidates:
        return None

    now = time.monotonic()
    for (chat_id, uid), (username, first_name, stamp) in list(_RECENT_CHAT_USERS.items()):
        if now - stamp > _RECENT_CHAT_USERS_TTL:
            _RECENT_CHAT_USERS.pop((chat_id, uid), None)
            continue
        if chat_id != message.chat.id:
            continue
        user_name = (username or "").lstrip("@").casefold()
        first = (first_name or "").casefold()
        if any(candidate == user_name or candidate == first for candidate in candidates):
            return uid, display_name(uid, username, first_name, candidates[0])

    # Username targets are the hot path for moderation (e.g. "кик @name").
    # The old implementation loaded up to 1,000 chat profiles for every cold
    # username lookup, making a single command pay for a table scan and Python
    # iteration. username_lower has a composite (chat_id, username_lower) index.
    # Query it directly; keep the bounded name scan only for display-name aliases.
    username_candidates = [
        candidate for candidate in candidates
        if re.fullmatch(r"[a-z0-9_]{5,32}", candidate, flags=re.I)
    ]
    for candidate in dict.fromkeys(username_candidates):
        row = await asyncio.to_thread(
            db_one, "bot_users", chat_id=message.chat.id, username_lower=candidate
        )
        if not row:
            continue
        try:
            uid = int(row.get("user_id", 0) or 0)
        except (TypeError, ValueError):
            continue
        if uid > 0:
            return uid, display_name(
                uid, row.get("username"), row.get("first_name"), candidate
            )

    # Exact first-name matching is a legacy fallback only. It is not used for
    # @username or plain username commands that have already been resolved.
    name_candidates = [
        candidate for candidate in candidates
        if candidate not in username_candidates
    ]
    if name_candidates:
        rows = await asyncio.to_thread(
            db_rows, "bot_users", limit=1000, chat_id=message.chat.id
        )
        for row in rows:
            try:
                uid = int(row.get("user_id", 0) or 0)
            except (TypeError, ValueError):
                continue
            if uid <= 0:
                continue
            username = str(row.get("username") or "")
            first_name = str(row.get("first_name") or "")
            first = first_name.casefold()
            if any(candidate == first for candidate in name_candidates):
                return uid, display_name(uid, username, first_name, name_candidates[0])

    # Only use a replied-to user if no explicit target was supplied. Never
    # substitute the actor when the reply is to a bot or has no Telegram user.
    if not has_explicit_target and message.reply_to_message:
        replied_user = message.reply_to_message.from_user
        if replied_user and not replied_user.is_bot:
            return (
                replied_user.id,
                display_name(replied_user.id, replied_user.username, replied_user.full_name, str(replied_user.id)),
            )
    return None

def args_after_command(message: Message) -> list[str]:
    text_value = (message.text or "").strip()
    if not text_value:
        return []
    # Remove /command@botname before parsing arguments.
    text_value = re.sub(r"^/[A-Za-z_]\w*(?:@\w+)?\s*", "", text_value, count=1)
    # Multi-word commands first, including declensions of «предупреждение» and «мут».
    aliases = (
        r"^(?:снять|сними|снимите|снимайте|убрать|убери|уберите|удалить|удали|удалите)\s+(?:варн(?:а|у|ом|е|ы|ов|ам|ами|ах)?|предупреждени(?:е|я|ю|ем|и|й|ями|ях)|мут(?:а|у|ом|е|ы|ов|ам|ами|ах)?|бан(?:а|у|ом|е|ы|ов|ам|ами|ах)?)\s*",
        r"^(?:дать|дай|дайте|выдать|выдай|выдайте|поставить|поставь|поставьте)\s+(?:мут|варн(?:а|у|ом|е|ы|ов|ам|ами|ах)?|бан|кик|предупреждени(?:е|я|ю|ем|и|й|ями|ях))\s*",
    )
    for pattern in aliases:
        stripped = re.sub(pattern, "", text_value, flags=re.I)
        if stripped != text_value:
            return stripped.split()
    text_value = re.sub(
        r"^[.!/]?(?:анмут|размут|унмут|снятьмут|снятьмуту|убратьмут|анмутить|анварн|разварн|снятьварн|убратьварн|мут(?:ить|а|у|ом|е|ы|ов|ами|ах)?|замут(?:ить|и|ь|ьте|ите|а|у|ом|е)?|замуч(?:ить|и|ь|ьте|ите)?|заглуш(?:ить|и|ь|ьте|ите)?|размут(?:ить|и|ь|ьте|ите|а|у)?|анмут(?:ить|и|ь|ьте|ите)?|унмут|бан(?:ить|а|у|ом|е|ы|ов|ами|ах)?|забан(?:ить|ь|ьте|ьте|ьте)?|блок(?:ировать|ируй|ируйте|ни|нуть)?|заблок(?:ировать|ируй|ируйте|ируйте)?|разбан(?:ить|а|у|ь|ьте)?|кик(?:нуть|ни|нись|а|у|ом|е|и|ов|ами)?|исключ(?:ить|и|ите)|выгнать|выгони|выгоните|выдвор(?:ить|и|ите)|изгнать|изгони|варн(?:ить|а|у|ом|е|ы|ов|ами)?|предупред(?:ить|и|ите|и́)|предупреждени(?:е|я|ю|ем|и)|предупреждай|предупреждайте|анварн|снятьварн|убратьварн|повысить(?:\s*[- ]?\s*ранг)?|повышени(?:е|я|ю|ем|и)|повышай|поднять(?:\s+ранг)?|продвинуть|назначить\s+(?:ранг|чин)|присвоить\s+ранг|понизить\s+в\s+должности|понизить(?:\s*[- ]?\s*ранг)?|понижени(?:е|я|ю|ем|и)|понижай|понизь|снять\s+(?:ранг|чин|админ(?:а|у|ом|е)?|администратор(?:а|у|ом|е)?|модератор(?:а|у|ом|е)?)|убрать\s+(?:ранг|чин)|разжаловать|лишить\s+ранга|очистить|чистка|пин(?:ить|а|у|ом|е)?|закрепить|анпин|открепить)\s*",
        "", text_value, count=1, flags=re.I
    )
    return text_value.split()


def role_name(rank: int) -> str:
    return {0: "Участник", 1: "Младший модератор", 2: "Старший модератор",
            3: "Младший администратор", 4: "Старший администратор",
            5: "Создатель"}.get(max(0, min(5, int(rank))), "Участник")

def moderation_command_key(message: Message) -> str | None:
    text_value = re.sub(r"^[.!/]+", "", (message.text or message.caption or "").strip().lower())
    text_value = re.sub(r"@\w+", "", text_value)
    words = text_value.split()
    if not words:
        return None
    first = words[0]
    # Also recognize «@user мут 1 час» and multi-word forms like «снять варн».
    if first.startswith("@") and len(words) > 1:
        first = words[1]
        words = words[1:]
    if first in {"снять", "убрать", "удалить"} and len(words) > 1:
        second = words[1]
        if second in {"варн", "предупреждение"}:
            return "unwarn"
        if second in {"мут", "муту"}:
            return "unmute"
        first = second
    elif first in {"дать", "выдать"} and len(words) > 1:
        first = words[1]
    if re.fullmatch(r"варн(?:а|у|ом|е|ы|ов|ам|ами|ах)?", first):
        first = "варн"
    elif re.fullmatch(r"предупреждени(?:е|я|ю|ем|и|й|ями|ях)", first):
        first = "предупреждение"
    return {"мут":"mute", "замутить":"mute", "замуть":"mute", "замут":"mute",
            "бан":"ban", "забанить":"ban", "забан":"ban", "кик":"kick", "кикнуть":"kick", "выгнать":"kick",
            "варн":"warn", "предупредить":"warn", "предупреждение":"warn",
            "анварн":"unwarn", "снятьварн":"unwarn", "убратьварн":"unwarn",
            "размут":"unmute", "анмут":"unmute", "унмут":"unmute", "снятьмут":"unmute", "убратьмут":"unmute",
            "разбан":"unban", "повысить":"promote", "повыситьранг":"promote", "понизить":"demote",
            "понизитьранг":"demote", "очистить":"purge", "-смс":"delete", "пин":"pin", "анпин":"unpin",
            "калл":"call", "колл":"call", "call":"call", "сбор":"call", "вызов":"call", "созыв":"call"}.get(first,
            first if first in {"mute","unmute","ban","unban","kick","warn","unwarn","clearwarns","promote","demote","purge","delete","pin","unpin","call"} else None)

def required_rank_for(message: Message, default_rank: int) -> int:
    key = moderation_command_key(message)
    if not key:
        return default_rank
    try:
        settings = get_chat_settings(message.chat.id)
        configured = settings.get(f"modrank_{key}")
        if configured is None:
            configured = settings.get("modrank_default", default_rank)
        return max(1, min(5, int(configured)))
    except (TypeError, ValueError):
        return default_rank

async def bot_can_restrict(message: Message) -> bool:
    try:
        me = await get_bot_me_cached()
        member = await get_chat_member_cached(bot, message.chat.id, me.id)
        return member.status in (ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.CREATOR)
    except Exception:
        return False

_ERROR_NOTICE_LAST: dict[tuple[int, str], float] = {}
_COMMAND_LATENCIES: deque[tuple[float, str]] = deque(maxlen=500)
_ERROR_NOTICE_TTL = 30.0

async def safe_error(message: Message, exc: Exception) -> None:
    detail = str(exc or "").strip()
    lowered = detail.lower()
    if isinstance(exc, TelegramForbiddenError):
        user_text = "⛔ Telegram запретил действие: у бота нет доступа к чату или необходимых прав. Проверьте, что GDE.WTF — администратор и у него включено «Ограничение участников»."
    elif isinstance(exc, TelegramBadRequest) and ("administrator" in lowered or "chat owner" in lowered):
        user_text = "⛔ Цель — администратор или создатель чата. Telegram не разрешает ограничивать её этим действием."
    elif isinstance(exc, TelegramBadRequest) and any(term in lowered for term in ("not enough rights", "have no rights", "can't restrict", "cannot restrict", "not an admin")):
        user_text = "⛔ У GDE.WTF не хватает прав. Назначьте его администратором и включите право «Ограничение участников»."
    elif isinstance(exc, TelegramBadRequest) and any(term in lowered for term in ("user not found", "participant_id_invalid", "chat not found")):
        user_text = "⛔ Не удалось найти участника в этом чате. Ответьте на его сообщение или укажите ID участника, которого бот знает."
    elif isinstance(exc, TelegramBadRequest):
        user_text = f"⚠️ Telegram отклонил действие: <code>{escape(detail[:220] or 'неизвестная причина')}</code>"
    else:
        user_text = f"⚠️ Техническая ошибка <code>{type(exc).__name__}</code>. Подробности записаны в журнал."
    log.warning("Moderation action failed (%s): %s", type(exc).__name__, detail[:500])
    now = time.monotonic()
    notice_key = (message.chat.id, f"{type(exc).__name__}:{detail[:180]}")
    last_notice = _ERROR_NOTICE_LAST.get(notice_key, 0.0)
    if now - last_notice < _ERROR_NOTICE_TTL:
        return
    _ERROR_NOTICE_LAST[notice_key] = now
    if len(_ERROR_NOTICE_LAST) > 2000:
        for key, stamp in list(_ERROR_NOTICE_LAST.items()):
            if now - stamp > _ERROR_NOTICE_TTL * 4:
                _ERROR_NOTICE_LAST.pop(key, None)
    try:
        await message.answer(format_panel(
            "ДЕЙСТВИЕ НЕ ВЫПОЛНЕНО",
            user_text,
            "GDE.WTF · проверка прав и состояния Telegram",
        ))
    except Exception:
        log.exception("Could not send moderation error response")

# ── Welcome and menu ─────────────────────────────────────────────────────────
@router.message(CommandStart())
@router.message(F.text == "🚀 Начать пользоваться ботом")
async def start(message: Message) -> None:
    user_id = message.from_user.id if message.from_user else None
    if message.chat.type == ChatType.PRIVATE:
        text = (
            "👋 <b>Привет! Я бот проекта GDE.WTF</b> — помощник для управления сообществами и модерации в Telegram.\n\n"
            "🌐 Сайт проекта: <a href=\"https://gde.wtf/\">gde.wtf</a>.\n\n"
            "Добавьте меня в группу, чтобы пользоваться инструментами модерации. Для мутов, банов, удаления сообщений и закрепления выдайте необходимые права администратора.\n\n"
            "Откройте <b>🔗 Команды</b>, чтобы посмотреть возможности.\n\n"
            "💚 Хотите поддержать разработку? Попробуйте мой VPN: "
            '<a href="https://t.me/awesomeproxyvpn_bot">@awesomeproxyvpn_bot</a>. Спасибо за поддержку!'
        )
    else:
        # Keep /start fast: do not wait for an extra Telegram getChatMember
        # request just to render the welcome message.
        text = (
            f"👋 Бот проекта GDE.WTF подключён к чату <b>{message.chat.title or 'группа'}</b>!\n\n"
            "🌐 Сайт проекта: <a href=\"https://gde.wtf/\">gde.wtf</a>.\n\n"
            "Открой кнопки под этим сообщением, чтобы пользоваться инструментами бота."
        )

    text = format_panel("ДОБРО ПОЖАЛОВАТЬ", text, "GDE.WTF · управление сообществом")
    # Send exactly one visible message, with the inline keyboard attached.
    # Do not send a temporary ReplyKeyboardRemove message: Telegram displays
    # it briefly even if we delete it immediately.
    await message.answer(text, reply_markup=welcome_inline_keyboard(user_id, message.chat.type))

@router.message(F.chat.type == ChatType.PRIVATE, F.text == "🛠 Админ-панель")
async def admin_panel_button(message: Message) -> None:
    if not message.from_user or message.from_user.id != OWNER_ID:
        await message.answer("⛔ Админ-панель доступна только владельцу бота в личных сообщениях.")
        return
    await owner_panel(message)

@router.message(Command("help", "commands"))
@router.message(F.text.regexp(r"(?i)^/(?:help|commands)(?:@\w+)?(?:\s|$)"))
@router.message(F.text.regexp(r"(?i)^\s*(?:помощь|команды|все команды)\s*[.!]?\s*$"))
@router.message(F.text.in_({"🔗 Команды", "❓ Помощь"}))
async def help_command(message: Message) -> None:
    """Compact help; the complete command catalogue is maintained on the rules page."""
    user_id = message.from_user.id if message.from_user else None
    is_private = message.chat.type == ChatType.PRIVATE
    is_privileged = bool(
        is_private and user_id and (
            user_id == OWNER_ID or await asyncio.to_thread(_operator_active, user_id)
        )
    )
    help_text = (
        "🛡 <b>Модерация:</b> мут, бан, кик, варн, -смс, +чат / -чат. "
        "Для действия над участником можно ответить на его сообщение.\n"
        "📊 <b>Статистика:</b> топ, топ дня, топ недели, топ вся.\n"
        "👤 <b>Участники:</b> профиль, активность, администраторы, предупреждения.\n"
        "🧰 Остальные полезные функции и подробные инструкции — в полном справочнике.\n\n"
        "🌐 <a href=\"https://gde.wtf/\">Открыть сайт проекта GDE.WTF</a>"
    )
    await message.answer(
        format_panel("КОМАНДЫ И ВОЗМОЖНОСТИ", help_text, "GDE.WTF · справочник"),
        reply_markup=main_keyboard(user_id, message.chat.type, is_privileged),
        disable_web_page_preview=True,
    )

@router.message(F.text.in_({"📋 Меню", "Меню"}))
async def menu_button(message: Message) -> None:
    await message.answer(
        format_panel(
            "ГЛАВНОЕ МЕНЮ",
            "👋 Управление сообществом GDE.WTF.\n\n"
            "➕ Добавить в чат — подключить бота к группе.\n"
            "💠 Профиль — статистика и предупреждения.\n"
            "🔗 Команды — список возможностей.\n"
            "🛠 Установка — инструкция по подключению.",
            "GDE.WTF · навигация",
        ),
        reply_markup=main_keyboard(
            message.from_user.id if message.from_user else None,
            message.chat.type,
            bool(
                message.chat.type == ChatType.PRIVATE and message.from_user and (
                    message.from_user.id == OWNER_ID
                    or await asyncio.to_thread(_operator_active, message.from_user.id)
                )
            ),
        ),
    )

@router.message(F.text == "➕ Добавить в чат")
async def add_to_chat(message: Message) -> None:
    if message.chat.type != ChatType.PRIVATE:
        await message.answer("Откройте бота в личных сообщениях и нажмите «➕ Добавить в чат». ⚠️ Чтобы команды модерации работали в этой группе, выдайте GDE.WTF права администратора с необходимыми разрешениями.")
        return
    try:
        me = await get_bot_me_cached()
        add_url = f"https://t.me/{me.username}?startgroup=true"
        keyboard = InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text="➕ Выбрать группу и добавить бота", url=add_url)
        ]])
        await message.answer(
            "➕ <b>Добавление GDE.WTF в группу</b>\n\n"
            "1. Нажмите кнопку ниже и выберите группу.\n"
            "2. Подтвердите добавление бота.\n"
            "3. Для удаления сообщений, мутов и банов выдайте права администратора: «Удаление сообщений», «Блокировка пользователей» и «Ограничение участников».\n"
            "4. Чтобы закрывать и открывать чат, боту также нужны права управления чатом.\n\n"
            "Выдавайте только те права, которые действительно нужны.",
            reply_markup=keyboard,
        )
    except Exception as exc:
        await safe_error(message, exc)

@router.message(F.text == "🛠 Установка")
async def installation_help(message: Message) -> None:
    await message.answer(
        format_panel(
            "ПОДКЛЮЧЕНИЕ БОТА",
            "<b>1.</b> Нажмите «➕ Добавить в чат» в главном меню.\n"
            "<b>2.</b> Выберите группу в Telegram и подтвердите добавление.\n"
            "<b>3.</b> Откройте настройки группы → Администраторы → GDE.WTF.\n"
            "<b>4.</b> Выдайте только необходимые права: удаление сообщений, блокировка и ограничение участников. Для «-чат» и «+чат» потребуется управление чатом.\n"
            "<b>5.</b> Проверьте команды: <code>/admins</code>, <code>-смс 10</code>, <code>-чат</code>, <code>+чат</code>.\n\n"
            "Для статистики права модерации не требуются.",
            "GDE.WTF · настройка",
        ),
        reply_markup=main_keyboard(
            message.from_user.id if message.from_user else None,
            message.chat.type,
            bool(
                message.chat.type == ChatType.PRIVATE and message.from_user and (
                    message.from_user.id == OWNER_ID
                    or await asyncio.to_thread(_operator_active, message.from_user.id)
                )
            ),
        ),
    )

@router.callback_query(F.data.startswith("group:"))
async def group_menu_callback(callback: CallbackQuery) -> None:
    if not callback.message:
        await callback.answer()
        return
    action = (callback.data or "").split(":", 1)[-1]
    if action == "profile" and callback.from_user:
        user = await asyncio.to_thread(
            ensure_user, callback.from_user.id, callback.message.chat.id,
            callback.from_user.username, callback.from_user.full_name
        )
        body = (
            f"👤 <b>Профиль</b>\n{mention(callback.from_user.id, callback.from_user.full_name)}\n\n"
            f"💬 Сообщений: <b>{int(user.get('messages', 0))}</b>\n"
            f"🏅 Ранг: <b>{int(user.get('rank', 0))}</b>\n"
            f"⚠️ Предупреждений: <b>{int(user.get('warns', 0))}</b>\n\n"
            + await await_bot_rights_hint(callback.message.chat.id)
        )
    else:
        body = (
            "📚 <b>Основные команды GDE.WTF</b>\n"
            "• /profile — профиль и статистика\n• /top — топ участников\n"
            "• /admins — список администраторов\n• /warns — предупреждения\n"
            "• /help — все команды\n\n"
            + await await_bot_rights_hint(callback.message.chat.id)
        )
    keyboard = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="↩️ Выход в главное меню", callback_data="home:start")]
    ])
    try:
        page_title = {"start": "ГЛАВНОЕ МЕНЮ", "home": "ГЛАВНОЕ МЕНЮ", "help": "КОМАНДЫ И ВОЗМОЖНОСТИ", "profile": "ПРОФИЛЬ УЧАСТНИКА"}.get(action, "GDE.WTF")
        await callback.message.edit_text(
            format_panel(page_title, body, "GDE.WTF · навигация"),
            reply_markup=keyboard,
        )
    except Exception as exc:
        if "message is not modified" not in str(exc).lower():
            log.debug("Could not edit group menu message: %s", exc)
    await callback.answer()

@router.message(F.text.in_({"🏅 Чаты: топ дня", "🏆 Супер топ чатов", "Топ чат", "Чаты топ дня"}))
async def removed_chat_top_button(message: Message) -> None:
    await message.answer("Эти рейтинги чатов убраны из меню. Используйте /top, чтобы посмотреть активных участников текущей группы.")

@router.message(F.chat.type != ChatType.PRIVATE, F.text == "🌐 Открыть приложение")
async def group_menu_text_fallback(message: Message) -> None:
    await message.answer("🌐 Открой Mini App через кнопку приложения в личке с GDE.WTF. В группе используй /help для команд.")

@router.message(F.text == "💠 Профиль")
@router.message(Command("profile"))
@router.message(F.text.regexp(r"(?i)^[./]?профиль(?:\s|$)"))
async def profile(message: Message) -> None:
    """Local chat profile: one read from this chat's bot_users row, no GDE API."""
    if not message.from_user:
        return
    try:
        user = await asyncio.to_thread(
            _chat_profile_stats, message.chat.id, message.from_user.id
        )
        messages = max(0, int(user.get("messages") or 0))
        rank = max(0, min(5, int(user.get("rank") or 0)))
        warns = max(0, int(user.get("warns") or 0))
    except (TypeError, ValueError):
        messages, rank, warns = 0, 0, 0
    level_name = "Новичок" if messages < 25 else "Участник" if messages < 100 else "Активный" if messages < 500 else "Легенда чата"
    next_goal = next((goal for goal in (25, 100, 500, 1000) if messages < goal), None)
    progress = f"📈 До следующего рубежа: <b>{next_goal - messages}</b> сообщ." if next_goal else "✨ Достигнут высокий рубеж активности!"
    text = format_panel(
        "МОЙ ПРОФИЛЬ · ЭТОТ ЧАТ",
        f"🪪 {profile_link(message.from_user.id, message.from_user.full_name, message.from_user.username)}\n"
        f"💬 Сообщений в этом чате: <b>{messages:,}</b>\n"
        f"🏅 Ранг чата: <b>{role_name(rank)}</b> · <code>{rank}/5</code>\n"
        f"✨ Уровень: <b>{level_name}</b>\n"
        f"⚠️ Предупреждений в этом чате: <b>{warns}</b>\n"
        f"{progress}\n\n"
        "Это локальная статистика текущего Telegram-чата. Для профиля GDE.WTF используй <code>!профиль</code>.",
        "Статистика участника · только текущий чат",
    )
    try:
        await message.answer(text)
    except (TelegramNetworkError, TelegramServerError, TelegramRetryAfter) as exc:
        # Telegram may time out after accepting a send; never retry and risk duplicates.
        log.warning(
            "Local profile reply delivery uncertain (chat=%s user=%s error=%s); not retrying",
            message.chat.id, message.from_user.id, type(exc).__name__,
        )

@router.message(Command("time"))
@router.message(F.text.regexp(r"(?i)^[.!/]?(?:время|дата)(?:\s|$)"))
async def moscow_time_cmd(message: Message) -> None:
    now = moscow_now()
    await message.answer(format_panel(
        "МОСКОВСКОЕ ВРЕМЯ",
        f"📅 {now.strftime('%d.%m.%Y')}\n"
        f"🕒 <b>{now.strftime('%H:%M:%S')} МСК</b>\n"
        "Часовой пояс: <code>Europe/Moscow</code> · UTC+3",
        "Время обновляется при каждом запросе",
    ))


@router.message(F.text.in_({"⚠️ Мои варны"}))
@router.message(Command("warns"))
@router.message(F.text.regexp(r"(?i)^[.!/]?мои варны(?:\s|$)"))
async def my_warns(message: Message) -> None:
    if not message.from_user:
        return
    await asyncio.to_thread(ensure_user, message.from_user.id, message.chat.id, message.from_user.username, message.from_user.full_name)
    if message.from_user.username:
        username = escape(message.from_user.username)
        display = f'<a href="https://t.me/{username}">@{username}</a>'
    else:
        display = mention(message.from_user.id, message.from_user.full_name)
    entries = await asyncio.to_thread(active_warn_entries, message.chat.id, message.from_user.id)
    if not entries:
        body = f"👤 {display}\n\n<blockquote>Активных предупреждений нет.</blockquote>"
    else:
        cards = []
        for index, entry in enumerate(entries, 1):
            actor = mention(entry["actor_id"], f"ID {entry['actor_id']}") if entry["actor_id"] else "система"
            created = format_moscow_time(entry["created_at"])
            expires = format_moscow_time(entry["expires_at"])
            cards.append(
                f"<b>{index}. Предупреждение</b> · <i>до {expires}</i>\n"
                f"Причина: {escape(entry['reason'][:220])}\n"
                f"Выдал: {actor}\n"
                f"<i>{created}</i>"
            )
        body = f"👤 {display}\n\n" + "\n\n".join(cards)
    await message.answer(format_panel(
        "МОИ ПРЕДУПРЕЖДЕНИЯ",
        f"{body}\n\n<i>Активно: {len(entries)} · новые варны — 14 дней, прежние — 7 дней</i>",
        "Модерация · личная сводка",
    ))


@router.message(F.text.regexp(r"(?i)^[.!/]?варны(?:\s|$)"))
async def chat_warns(message: Message) -> None:
    if not message.from_user or not is_group(message):
        await message.answer("ℹ️ Команда «варны» показывает действующие предупреждения в группе.")
        return
    entries = await asyncio.to_thread(active_warn_entries, message.chat.id)
    current_ids = await filter_current_chat_members(
        message.chat.id, [{"user_id": uid} for uid in {int(e.get("user_id") or 0) for e in entries}]
    )
    current_user_ids = {int(row["user_id"]) for row in current_ids}
    entries = [entry for entry in entries if int(entry.get("user_id") or 0) in current_user_ids]
    if not entries:
        await message.answer(format_panel(
            "ДЕЙСТВУЮЩИЕ ВАРНЫ ЧАТА",
            "<blockquote>Сейчас в этом чате нет действующих предупреждений.</blockquote>",
            "Модерация · только текущие предупреждения",
        ))
        return
    users = await asyncio.to_thread(db_rows, "bot_users", 1000, None, chat_id=message.chat.id)
    names = {int(row.get("user_id") or 0): str(row.get("first_name") or row.get("username") or "Участник") for row in users}
    usernames = {int(row.get("user_id") or 0): str(row.get("username") or "").strip().lstrip("@") for row in users}
    try:
        profile_rows = await asyncio.to_thread(
            lambda: db.table("bot_member_profiles").select("user_id,display_name")
            .eq("chat_id", message.chat.id).range(0, 999).execute().data or []
        ) if db is not None else []
        custom_names = {
            int(row.get("user_id") or 0): str(row.get("display_name") or "").strip()
            for row in profile_rows if str(row.get("display_name") or "").strip()
        }
    except Exception:
        log.exception("Could not load custom nicknames for warning list chat=%s", message.chat.id)
        custom_names = {}
    lines = []
    for index, entry in enumerate(entries[:50], 1):
        uid = entry["user_id"]
        display_name = custom_names.get(uid) or names.get(uid, f"ID {uid}")
        target = profile_link(uid, display_name, usernames.get(uid))
        actor_id = entry["actor_id"]
        actor_name = custom_names.get(actor_id) or names.get(actor_id) or f"ID {actor_id}"
        actor = profile_link(actor_id, actor_name, usernames.get(actor_id)) if actor_id else "система"
        lines.append(
            f"<b>{index:02d}.</b> {target}\n"
            f"   Причина: {escape(entry['reason'][:160])}\n"
            f"   Выдал: {actor} · до {format_moscow_time(entry['expires_at'])}"
        )
    tail = f"\n\n<i>Показаны первые 50 из {len(entries)}.</i>" if len(entries) > 50 else ""
    await message.answer(format_panel(
        "ДЕЙСТВУЮЩИЕ ВАРНЫ ЧАТА",
        "\n\n".join(lines) + tail + f"\n\n<i>Сейчас активно: {len(entries)} · новые варны — 14 дней, прежние — 7 дней</i>",
        "Модерация · данные этого чата",
    ))

@router.message(F.text == "🛡 Кто админ")
@router.message(Command("admins"))
@router.message(F.text.regexp(r"(?i)^[.!/]?(?:админы|кто админ)(?:\s|$)"))
async def admins(message: Message) -> None:
    try:
        # Show GDE.WTF roles plus the real Telegram chat creator.
        ranked_users_result, telegram_admins_result = await asyncio.gather(
            asyncio.to_thread(db_rows, "bot_users", limit=1000, chat_id=message.chat.id),
            bot.get_chat_administrators(message.chat.id),
            return_exceptions=True,
        )
        ranked_users = ranked_users_result if isinstance(ranked_users_result, list) else []
        chat_creators: dict[int, str] = {}
        if isinstance(telegram_admins_result, BaseException):
            log.info("Could not fetch Telegram chat creator for chat %s: %s", message.chat.id, telegram_admins_result)
        else:
            for member in telegram_admins_result:
                if member.status == ChatMemberStatus.CREATOR:
                    chat_creators[member.user.id] = member.user.full_name or f"ID {member.user.id}"
        ranks: dict[int, tuple[int, str, str | None]] = {}
        for row in ranked_users:
            try:
                uid = int(row.get("user_id", 0))
                rank = max(0, min(5, int(row.get("rank", 0) or 0)))
            except (TypeError, ValueError):
                continue
            if uid > 0 and rank > 0:
                username = str(row.get("username") or "").lstrip("@") or None
                name = str(row.get("first_name") or (f"@{username}" if username else f"ID {uid}"))
                ranks[uid] = (rank, name, username)

        owner_row = next((r for r in ranked_users if int(r.get("user_id", 0) or 0) == OWNER_ID), {})
        owner_username = str(owner_row.get("username") or "").lstrip("@") or None
        if message.from_user and message.from_user.id == OWNER_ID:
            owner_username = owner_username or message.from_user.username
        owner_name = str(owner_row.get("first_name") or (f"@{owner_username}" if owner_username else ranks.get(OWNER_ID, (4, "Владелец GDE.WTF", None))[1]))
        ranks[OWNER_ID] = (4, owner_name, owner_username or ranks.get(OWNER_ID, (5, "", None))[2])

        # Clear five-step GDE.WTF hierarchy: rank 1 is the entry moderator, rank 5 is creator.
        rank_titles = {
            5: "👑 Создатель · полный контроль проекта и чата",
            4: "⭐⭐⭐⭐ Старший администратор · управление администрацией и ключевыми настройками",
            3: "⭐⭐⭐ Младший администратор · расширенная модерация и управление участниками",
            2: "⭐⭐ Старший модератор · контроль порядка и основные меры модерации",
            1: "⭐ Младший модератор · базовая модерация и помощь участникам",
        }
        grouped: dict[int, list[tuple[int, str, str | None]]] = defaultdict(list)
        creator_ids = set(chat_creators)
        # The chat creator is listed separately and never duplicated in GDE.WTF ranks.
        for uid, entry in ranks.items():
            if uid not in creator_ids:
                grouped[entry[0]].append((uid, entry[1], entry[2]))
        lines = ["🛡 <b>Администраторы и модераторы GDE.WTF</b>", ""]
        if chat_creators:
            lines.append("<b>👑 Создатели чата</b>")
            for uid, name in sorted(chat_creators.items(), key=lambda item: item[1].casefold()):
                creator_display = profile_link(uid, str(name))
                lines.append(f"👑 {creator_display} · создатель чата")
            lines.append("")
        for rank in (5, 4, 3, 2, 1):
            members = sorted(grouped.get(rank, []), key=lambda item: item[1].casefold())
            if not members:
                continue
            lines.append(f"<b>{rank_titles[rank]} · GDE.WTF</b>")
            icon = {5: "👑", 4: "🛡", 3: "🔰", 2: "🔹", 1: "🔸"}[rank]
            for uid, name, username in members:
                display_name = str(name or (f"@{username}" if username else f"ID {uid}"))
                # Clickable profile link, but never a raw @username mention.
                safe_display_name = profile_link(uid, display_name, username)
                lines.append(f"{icon} {safe_display_name}")
            lines.append("")
        if len(lines) <= 2:
            lines = ["🛡 <b>Администраторы и модераторы GDE.WTF</b>", "Пока не найдены создатели чата или назначенные роли GDE.WTF."]
        await message.answer("\n".join(lines).strip())
    except Exception:
        log.exception("Could not build GDE.WTF internal admin list")
        await message.answer("Не удалось получить список администраторов GDE.WTF. Попробуйте ещё раз.")

# ── Activity tracking and welcome ────────────────────────────────────────────
@router.message(F.new_chat_members)
async def welcome_members(message: Message) -> None:
    settings = await asyncio.to_thread(get_chat_settings, message.chat.id) if "get_chat_settings" in globals() else dict(FILTER_DEFAULTS)
    for user in message.new_chat_members:
        if user.is_bot:
            if settings.get("antibot"):
                audit(message.chat.id, 0, "antibot_detected", user.id,
                      "monitor_only; bot joined; no automatic ban or deletion")
                log.info("Bot joined chat=%s user=%s; antibot is monitor-only", message.chat.id, user.id)
            continue
        await asyncio.to_thread(ensure_user, user.id, message.chat.id, user.username, user.full_name)
        if settings.get("welcome_enabled", True):
            template = str(settings.get("welcome_message") or "👋 Добро пожаловать, {name}!")[:1500]
            safe_template = escape(template)
            safe_template = safe_template.replace("{name}", escape(user.full_name or "участник"))
            safe_template = safe_template.replace("{username}", escape("@" + user.username if user.username else user.full_name or "участник"))
            safe_template = safe_template.replace("{id}", str(user.id))
            try:
                await message.answer(safe_template)
            except Exception:
                await message.answer(f"👋 Добро пожаловать, {mention(user.id, user.full_name)}!")
    # Process anti-raid after welcoming; this is called directly because aiogram stops at the first matching service-message handler.
    await apply_raid_protection(message)

# Activity events are batched by the background writer below so ordinary messages
# never wait for PostgreSQL writes.

def _persist_activity_batch_sync(items: list[tuple[int, int, str | None, str, str, int]]) -> None:
    """Atomically persist events and counters; the RPC is idempotent by chat/message ID."""
    if not items:
        return
    if db is None:
        raise RuntimeError("PostgreSQL is not configured; activity batch remains queued")
    events = [{
        "chat_id": int(chat_id), "user_id": int(user_id), "username": username,
        "first_name": first_name or "Пользователь", "created_at": created_at,
        "message_id": int(message_id),
    } for chat_id, user_id, username, first_name, created_at, message_id in items]
    # A single Postgres transaction inserts unseen messages and updates daily/user counters.
    # If the network times out after commit, retrying the RPC won't count the messages twice.
    db.rpc("record_bot_activity_batch", {"p_items": events}).execute()

_ACTIVITY_QUEUE: asyncio.Queue[tuple[int, int, str | None, str, str, int]] = asyncio.Queue(maxsize=5000)
# Temporary bounded overflow absorbs bursts while the database writer catches up.
_ACTIVITY_OVERFLOW_MAX = 20000
_ACTIVITY_OVERFLOW: deque[tuple[int, int, str | None, str, str, int]] = deque()
_ACTIVITY_WRITE_SEMAPHORE = asyncio.Semaphore(4)
_ACTIVITY_WRITER_BUSY = False

async def _drain_activity_queue(timeout: float = 15.0) -> bool:
    """Give queued and overflow activity events a chance to persist before shutdown."""
    deadline = time.monotonic() + max(0.1, timeout)
    while time.monotonic() < deadline:
        if _ACTIVITY_QUEUE.empty() and not _ACTIVITY_OVERFLOW and not _ACTIVITY_WRITER_BUSY:
            try:
                await asyncio.wait_for(_ACTIVITY_QUEUE.join(), timeout=max(0.1, deadline - time.monotonic()))
                return True
            except asyncio.TimeoutError:
                return False
        await asyncio.sleep(0.05)
    log.warning("Activity queue did not fully drain before shutdown: queue=%s overflow=%s",
                _ACTIVITY_QUEUE.qsize(), len(_ACTIVITY_OVERFLOW))
    return False

async def _activity_writer_loop() -> None:
    global _ACTIVITY_WRITER_BUSY
    while True:
        if _ACTIVITY_OVERFLOW:
            first = _ACTIVITY_OVERFLOW.popleft()
            queued_count = 0
        else:
            # Replay durable SQLite-spooled events after restarts and DB outages.
            if _ACTIVITY_QUEUE.empty():
                for pending_item in await asyncio.to_thread(pending_activity, 100):
                    try:
                        _ACTIVITY_QUEUE.put_nowait(pending_item)
                    except asyncio.QueueFull:
                        break
            first = await _ACTIVITY_QUEUE.get()
            queued_count = 1
        _ACTIVITY_WRITER_BUSY = True
        batch = [first]
        deadline = time.monotonic() + 0.75
        while len(batch) < 100:
            while _ACTIVITY_OVERFLOW and len(batch) < 100:
                batch.append(_ACTIVITY_OVERFLOW.popleft())
            if len(batch) >= 100:
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            try:
                batch.append(await asyncio.wait_for(_ACTIVITY_QUEUE.get(), timeout=min(remaining, 0.15)))
                queued_count += 1
            except asyncio.TimeoutError:
                if not _ACTIVITY_OVERFLOW:
                    break
        persisted = False
        try:
            # One SQLite transaction per batch protects events across process restarts
            # without forcing every incoming message to synchronously fsync the disk.
            if not await asyncio.to_thread(spool_activity_batch, batch):
                log.error("Could not durably spool activity batch (size=%s); continuing with PostgreSQL", len(batch))
            async with _ACTIVITY_WRITE_SEMAPHORE:
                for attempt in range(2):
                    try:
                        await asyncio.to_thread(_persist_activity_batch_sync, batch)
                        persisted = True
                        await asyncio.to_thread(acknowledge_activity, batch)
                        break
                    except Exception:
                        log.exception("Activity batch persistence failed (attempt %s/2; size=%s)", attempt + 1, len(batch))
                        if attempt < 1:
                            await asyncio.sleep(0.25)
        finally:
            if not persisted:
                room = max(0, _ACTIVITY_OVERFLOW_MAX - len(_ACTIVITY_OVERFLOW))
                if room:
                    _ACTIVITY_OVERFLOW.extend(batch[:room])
                if room < len(batch):
                    log.critical("Activity overflow buffer full; %s events could not be retained", len(batch) - room)
            for _ in range(queued_count):
                _ACTIVITY_QUEUE.task_done()
            _ACTIVITY_WRITER_BUSY = False

async def track_activity(message: Message) -> None:
    if not message.from_user or message.from_user.is_bot or not is_group(message):
        return
    stamp = time.monotonic()
    _RECENT_CHAT_USERS[(message.chat.id, message.from_user.id)] = (
        message.from_user.username, message.from_user.full_name, stamp,
    )
    if len(_RECENT_CHAT_USERS) > 10000:
        cutoff = stamp - _RECENT_CHAT_USERS_TTL
        for old_key, (_, _, old_stamp) in list(_RECENT_CHAT_USERS.items()):
            if old_stamp < cutoff:
                _RECENT_CHAT_USERS.pop(old_key, None)
    item = (
        message.chat.id, message.from_user.id, message.from_user.username,
        message.from_user.full_name, datetime.now(timezone.utc).isoformat(),
        message.message_id,
    )
    # Keep the hot message path in memory. Durable SQLite writes are batched by
    # the background writer, rather than opening/fsyncing SQLite for every message.
    try:
        _ACTIVITY_QUEUE.put_nowait(item)
    except asyncio.QueueFull:
        # Rare overflow path: persist this event off the event loop before buffering it.
        if not await asyncio.to_thread(spool_activity, item):
            log.critical("Could not spool overflow activity event chat=%s user=%s message=%s",
                         message.chat.id, message.from_user.id, message.message_id)
        if len(_ACTIVITY_OVERFLOW) < _ACTIVITY_OVERFLOW_MAX:
            _ACTIVITY_OVERFLOW.append(item)
            log.warning("Activity queue is full; buffered event chat=%s user=%s overflow=%s",
                        message.chat.id, message.from_user.id, len(_ACTIVITY_OVERFLOW))
        else:
            log.critical("Activity queue and overflow buffer are full; event lost chat=%s user=%s",
                         message.chat.id, message.from_user.id)



# ── Moderation: shared command implementation ─────────────────────────────────
async def moderation_target(message: Message, command: str) -> tuple[int, str] | None:
    args = args_after_command(message)
    # A reply is the target by default. Only an explicit @username or long Telegram
    # ID overrides it; reason text such as "111" must not break reply moderation.
    explicit = next((x for x in args if is_target_token(x)), None)
    target = await resolve_target(message, [explicit] if explicit else ([] if message.reply_to_message else args))
    if not target:
        await message.answer(f"Ответьте на сообщение участника командой <code>/{command}</code>.")
        return None
    if message.from_user and target[0] == message.from_user.id:
        await message.answer("Нельзя применить это действие к самому себе.")
        return None
    if target[0] == OWNER_ID and message.from_user and message.from_user.id != OWNER_ID:
        await message.answer("⛔ Нельзя применять это действие к владельцу бота.")
        return None
    if message.from_user and target[0] != message.from_user.id:
        # Internal Pear ranks apply even when the actor is a Telegram administrator.
        # Only the real chat creator and configured bot owner are hierarchy overrides.
        if message.from_user.id == OWNER_ID:
            # The configured owner is an explicit hierarchy override; avoid an
            # unnecessary Telegram membership lookup and actor-rank SQL query.
            actor_is_creator = True
            target_rank = await asyncio.to_thread(user_rank, message.chat.id, target[0])
        else:
            actor_member, actor_rank, target_rank = await asyncio.gather(
                get_chat_member_cached(bot, message.chat.id, message.from_user.id),
                asyncio.to_thread(user_rank, message.chat.id, message.from_user.id),
                asyncio.to_thread(user_rank, message.chat.id, target[0]),
            )
            actor_is_creator = bool(actor_member and actor_member.status == ChatMemberStatus.CREATOR)
        if not actor_is_creator and target_rank > 0 and target_rank >= actor_rank:
            await message.answer("⛔ Нельзя модерировать участника с равным или более высоким внутренним рангом.")
            return None
    return target

async def ensure_moderation_target_safe(
    message: Message, target: tuple[int, str], action: str, *, protect_admins: bool = True
) -> bool:
    """Fail closed for the chat creator, protected bot owner, self-actions and Telegram admins."""
    target_id, _target_name = target
    actor_id = message.from_user.id if message.from_user else 0
    if target_id == actor_id:
        await message.answer("Нельзя применить это действие к самому себе.")
        return False
    if target_id == OWNER_ID and actor_id != OWNER_ID:
        await message.answer("⛔ Нельзя применять это действие к владельцу бота.")
        return False
    # Telegram membership and PostgreSQL rank are independent checks. Run them
    # concurrently instead of adding their network/database latencies together.
    try:
        member, target_rank = await asyncio.gather(
            get_chat_member_cached(bot, message.chat.id, target_id),
            asyncio.to_thread(user_rank, message.chat.id, target_id),
        )
    except Exception:
        log.exception("Could not verify moderation target status chat=%s target=%s action=%s",
                      message.chat.id, target_id, action)
        await message.answer("⚠️ Не удалось проверить статус или ранг участника. Ничего не применено; попробуй ещё раз.")
        return False
    if member is None:
        await message.answer("⚠️ Не удалось подтвердить, что участник состоит в чате. Ничего не применено; проверь ID и попробуй ещё раз.")
        return False
    if member.status in {ChatMemberStatus.LEFT, ChatMemberStatus.KICKED}:
        await message.answer("⛔ Такого участника сейчас нет в этом чате.")
        return False
    if member.status == ChatMemberStatus.CREATOR:
        await message.answer("⛔ Нельзя применять это действие к создателю чата.")
        return False
    if target_rank >= 5:
        await message.answer("⛔ Участники с рангом 5 защищены от модерации.")
        return False
    if protect_admins and member.status == ChatMemberStatus.ADMINISTRATOR:
        await message.answer("⛔ Telegram не позволяет боту применять это действие к администратору чата.")
        return False
    return True

async def check_mod(message: Message, min_rank: int = 2, require_restrict: bool = True) -> bool:
    if not await require_admin(message, min_rank=min_rank):
        return False
    if not require_restrict:
        return True
    # Reuse the bot permission cache instead of forcing a live Telegram request
    # for every moderation command. The forced request caused 5-15s delays on loss.
    member = await get_chat_member_cached(bot, message.chat.id, bot.id)
    if member is None:
        await message.answer(
            "⚠️ <b>Telegram сейчас не подтвердил права бота.</b> "
            "Команда не выполнена; повтори попытку через пару секунд."
        )
        return False
    if member.status not in (ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.CREATOR):
        await message.answer(
            "⛔ <b>Боту нужны права администратора</b>\n"
            "Включи администраторский статус GDE.WTF в настройках группы."
        )
        return False
    if member.status == ChatMemberStatus.ADMINISTRATOR and not getattr(member, "can_restrict_members", False):
        await message.answer(
            "⛔ <b>Не хватает права на муты и блокировки</b>\n"
            "Включи право ограничения участников для GDE.WTF."
        )
        return False
    return True

_SHORT_MUTE_TASKS: dict[tuple[int, int], asyncio.Task] = {}

def _cancel_short_mute_expiry(chat_id: int, user_id: int) -> None:
    task = _SHORT_MUTE_TASKS.pop((chat_id, user_id), None)
    if task and not task.done():
        task.cancel()

async def _expire_short_mute(chat_id: int, user_id: int, seconds: float) -> None:
    key = (chat_id, user_id)
    current_task = asyncio.current_task()
    try:
        await asyncio.sleep(max(0.0, seconds))
        chat_info = await bot.get_chat(chat_id)
        default_permissions = getattr(chat_info, "permissions", None)
        if default_permissions is not None:
            permissions = ChatPermissions(**default_permissions.model_dump(exclude_none=True))
        else:
            permissions = ChatPermissions(
                can_send_messages=True, can_send_audios=True, can_send_documents=True,
                can_send_photos=True, can_send_videos=True, can_send_video_notes=True,
                can_send_voice_notes=True, can_send_polls=True, can_send_other_messages=True,
                can_add_web_page_previews=True,
            )
        await bot.restrict_chat_member(chat_id, user_id, permissions=permissions)
        log.info("Short mute expired automatically chat=%s user=%s after %.3fs", chat_id, user_id, seconds)
    except asyncio.CancelledError:
        raise
    except Exception:
        # Telegram's own 35-second expiry is a fallback if this process stops.
        log.exception("Automatic short-mute expiry failed chat=%s user=%s", chat_id, user_id)
    finally:
        if _SHORT_MUTE_TASKS.get(key) is current_task:
            _SHORT_MUTE_TASKS.pop(key, None)

def _schedule_short_mute_expiry(chat_id: int, user_id: int, seconds: float) -> None:
    _cancel_short_mute_expiry(chat_id, user_id)
    _SHORT_MUTE_TASKS[(chat_id, user_id)] = asyncio.create_task(
        _expire_short_mute(chat_id, user_id, seconds),
        name=f"pear-short-mute-expiry-{chat_id}-{user_id}",
    )

@router.message(Command("mute"))
@router.message(F.text.regexp(r"(?i)^[.!/]?(?:(?:дать|дай|дайте|выдать|выдай|выдайте)\s+)?(?:мут(?:ить|а|у|ом|е|ы|ов|ами|ах)?|замут(?:ить|и|ь|ьте|ите|а|у|ом|е)?|замуч(?:ить|и|ь|ьте|ите)?|заглуш(?:ить|и|ь|ьте|ите)?)(?:\s|$)"))
@router.message(F.text.regexp(r"(?i)^@\w+\s+(?:мут(?:ить|а|у|ом|е|ы|ов|ами|ах)?|замут(?:ить|и|ь|ьте|ите|а|у|ом|е)?|замуч(?:ить|и|ь|ьте|ите)?|заглуш(?:ить|и|ь|ьте|ите)?)(?:\s|$)"))
async def mute_cmd(message: Message) -> None:
    # Reject an obviously incomplete command before any Telegram/PostgreSQL permission
    # checks. This keeps bare «мут» instant instead of making several network calls.
    original_text = (message.text or "").strip()
    if not message.reply_to_message and not re.search(r"@\w+|(?<!\d)\d{7,}(?!\d)", original_text):
        await message.answer("⛔ Не вижу цель. Ответьте на сообщение участника или укажите известный чату @username/ID.")
        return
    if not await check_mod(message):
        return
    raw_args = re.split(r"(?i)^\s*[.!/]?(?:(?:дать|дай|дайте|выдать|выдай|выдайте)\s+)?(?:мут|замут(?:ить|и|ь|ьте|ите|а|у|ом|е)?|замуч(?:ить|и|ь|ьте|ите)?|заглуш(?:ить|и|ь|ьте|ите)?)\s*", original_text, maxsplit=1)[-1].split()
    if original_text.startswith("@"):
        raw_args = re.sub(r"(?i)^@\w+\s+(?:мут|замут(?:ить|и|ь|ьте|ите|а|у|ом|е)?|замуч(?:ить|и|ь|ьте|ите)?|заглуш(?:ить|и|ь|ьте|ите)?)\s*", "", original_text).split()
    target = None
    explicit_target = next((x for x in raw_args if is_target_token(x)), None)
    if explicit_target:
        target = await resolve_target(message, [explicit_target])
    elif message.reply_to_message and message.reply_to_message.from_user and not message.reply_to_message.from_user.is_bot:
        u = message.reply_to_message.from_user
        target = (u.id, u.full_name)
    else:
        target = None
    if not target:
        await message.answer("⛔ Не вижу цель. Ответьте на сообщение участника или укажите известный чату @username/ID.")
        return
    if message.reply_to_message and message.reply_to_message.from_user and message.reply_to_message.from_user.is_bot:
        await message.answer("Ответьте именно на сообщение участника, а не на сообщение бота.")
        return
    if message.from_user and target[0] == message.from_user.id:
        await message.answer("Нельзя замутить самого себя.")
        return
    if not await ensure_moderation_target_safe(message, target, "mute"):
        return

    duration_tokens, _removed_target = remove_explicit_target(raw_args)
    if not explicit_target and not message.reply_to_message:
        duration_tokens = raw_args[1:]
    duration, duration_label, reason = split_duration_reason(duration_tokens)
    permanent_words = {"навсегда", "бессрочно", "навечно", "перманентно", "постоянно"}
    issued_at = moscow_now()
    if duration is None:
        if not duration_tokens or duration_tokens[0].lower().strip(",.;") in permanent_words:
            duration_label = "бессрочно"
            reason = (" ".join(duration_tokens[1:]).strip() or None) if duration_tokens else None
            until = None
        elif not any(re.match(r"^\d", token) or _unit_seconds(token) is not None for token in duration_tokens):
            duration_label = "бессрочно"
            reason = " ".join(duration_tokens).strip() or None
            until = None
        else:
            await message.answer("Не удалось распознать срок. Если срок не указан, мут бессрочный. Примеры: <code>мут час</code>, <code>мут 2 часа спам</code>, <code>мут 67 часов флуд</code>.")
            return
    else:
        until = issued_at + duration

    reason = escape(await _reason_from_preset(message.chat.id, "mute", reason or "не указана"))
    actor = mention(message.from_user.id, message.from_user.full_name) if message.from_user else "модератор"
    try:
        # Telegram cannot restrict a chat creator or administrator.
        try:
            target_member = await bot.get_chat_member(message.chat.id, target[0])
            if target_member.status == ChatMemberStatus.CREATOR:
                await message.answer("⛔ Создателя чата нельзя замутить через Telegram Bot API.")
                return
            if target_member.status == ChatMemberStatus.ADMINISTRATOR:
                await message.answer("⛔ Нельзя замутить администратора чата. Сначала снимите с него права администратора.")
                return
        except TelegramBadRequest:
            # Let restrict_chat_member return the precise error for an unknown/non-member target.
            pass

        # Telegram treats until_date values less than 30 seconds in the future as
        # indefinite. Use a 35-second API fallback for sub-30-second mutes, then
        # restore the chat's default permissions locally at the requested exact time.
        requested_seconds = duration.total_seconds() if duration is not None else None
        telegram_until = (
            issued_at + timedelta(seconds=35)
            if requested_seconds is not None and requested_seconds < 30
            else until
        )
        await bot.restrict_chat_member(
            chat_id=message.chat.id,
            user_id=target[0],
            permissions=ChatPermissions(
                can_send_messages=False,
                can_send_audios=False,
                can_send_documents=False,
                can_send_photos=False,
                can_send_videos=False,
                can_send_video_notes=False,
                can_send_voice_notes=False,
                can_send_polls=False,
                can_send_other_messages=False,
                can_add_web_page_previews=False,
            ),
            until_date=telegram_until,
        )
        if requested_seconds is not None and requested_seconds < 30:
            _schedule_short_mute_expiry(message.chat.id, target[0], requested_seconds)
        else:
            _cancel_short_mute_expiry(message.chat.id, target[0])
        audit(message.chat.id, message.from_user.id if message.from_user else 0, "mute", target[0],
              f"duration={duration_label}; reason={reason}; moderator={message.from_user.id if message.from_user else 0}")
        if until:
            when = format_moscow_time(until)
            await message.answer(format_panel(
                "ОГРАНИЧЕНИЕ ВЫДАНО",
                f"🔇 Участник: {mention(target[0], target[1])}\n"
                f"⏱ Срок: <b>{escape(duration_label or 'указанный срок')}</b>\n"
                f"📝 Причина: {reason}\n"
                f"👮 Модератор: {actor}\n"
                f"🕒 Выдан: {format_moscow_time(issued_at)}\n"
                f"⌛ Истекает: {when}",
                "Модерация · действие выполнено",
            ))
        else:
            await message.answer(format_panel(
                "ОГРАНИЧЕНИЕ ВЫДАНО",
                f"🔇 <b>{mention(target[0], target[1])}</b> ограничен в отправке сообщений <b>без срока окончания</b>. "
                f"Причина: <b>{reason}</b>.\n👮 Выдал: {actor}.",
                "Модерация · действие выполнено",
            ))
    except Exception as exc:
        await safe_error(message, exc)

@router.message(Command("unmute"))
@router.message(F.text.regexp(r"(?i)^(?:[.!/]?(?:снять|сними|снимите|снимайте|убрать|убери|уберите)\s+(?:мут|мута|муту|мутом|муте|муты|мутов|мутами|мутами)|[.!/]?(?:размут(?:ить|и|ь|ьте|ите|а|у)?|анмут(?:ить|и|ь|ьте|ите)?|унмут|снятьмут|снятьмуту|убратьмут|анмутить))(?:\s|$)"))
async def unmute_cmd(message: Message) -> None:
    if not await check_mod(message):
        return
    target = await moderation_target(message, "unmute")
    if not target:
        return
    try:
        chat_info = await bot.get_chat(message.chat.id)
        default_permissions = getattr(chat_info, "permissions", None)
        if default_permissions is not None:
            permissions = ChatPermissions(**default_permissions.model_dump(exclude_none=True))
        else:
            # Telegram omits defaults only on some chat types; use the standard
            # permissive set only when no default-permissions object is available.
            permissions = ChatPermissions(
                can_send_messages=True, can_send_audios=True, can_send_documents=True,
                can_send_photos=True, can_send_videos=True, can_send_video_notes=True,
                can_send_voice_notes=True, can_send_polls=True, can_send_other_messages=True,
                can_add_web_page_previews=True,
            )
        await bot.restrict_chat_member(message.chat.id, target[0], permissions=permissions)
        _cancel_short_mute_expiry(message.chat.id, target[0])
        audit(message.chat.id, message.from_user.id, "unmute", target[0])
        await message.answer(format_panel(
        "ОГРАНИЧЕНИЕ СНЯТО",
        f"🔊 Ограничения сняты с {mention(target[0], target[1])}.",
        "Модерация · действие выполнено",
    ))
    except Exception as exc:
        await safe_error(message, exc)

async def check_ban_operator_access(message: Message) -> bool:
    """Allow the configured owner/operators or normal chat moderators to ban/unban."""
    if not message.from_user or not is_group(message):
        await message.answer("Эта команда работает только в группе.")
        return False
    actor_id = message.from_user.id
    operator = actor_id == OWNER_ID
    if not operator:
        try:
            operator = bool(await asyncio.to_thread(_operator_active, actor_id))
        except Exception:
            operator = False
    if not operator and not await require_admin(message, min_rank=3):
        return False
    try:
        me = await get_bot_me_cached()
        bot_member = await get_chat_member_cached(bot, message.chat.id, me.id)
    except Exception:
        await message.answer("⛔ Не удалось проверить права GDE.WTF в этой группе.")
        return False
    if not bot_member or bot_member.status not in (ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.CREATOR):
        await message.answer("⛔ Назначь GDE.WTF администратором группы.")
        return False
    if bot_member.status == ChatMemberStatus.ADMINISTRATOR and not getattr(bot_member, "can_restrict_members", False):
        await message.answer("⛔ У GDE.WTF нет права «Блокировка пользователей / Ограничение участников».")
        return False
    return True


@router.message(Command("ban"))
@router.message(F.text.regexp(r"(?i)^[.!/]?(?:(?:дать|дай|дайте|выдать|выдай|выдайте)\s+)?(?:бан(?:ить|а|у|ом|е|ы|ов|ами|ах)?|забан(?:ить|ь|ьте)?|блок(?:ировать|ируй|ируйте|ни|нуть)?|заблок(?:ировать|ируй|ируйте)?)(?:\s|$)"))
async def ban_cmd(message: Message) -> None:
    if not await check_ban_operator_access(message):
        return

    raw_args = args_after_command(message)
    if message.reply_to_message:
        explicit_target = next((x for x in raw_args if is_target_token(x)), None)
        target = await resolve_target(message, [explicit_target] if explicit_target else [])
        remainder, _removed_target = remove_explicit_target(raw_args)
    else:
        if not raw_args:
            await message.answer(
                "Формат: <code>/ban @username нарушение правил</code> — навсегда; "
                "<code>/ban 123456789 1 день нарушение правил</code> — временно. "
                "Можно также ответить на сообщение."
            )
            return
        target = await resolve_target(message, raw_args[:1])
        remainder = raw_args[1:]

    if not target:
        await message.answer(
            "⛔ Не удалось определить пользователя. Ответь на его сообщение, укажи Telegram ID "
            "или @username, который бот уже видел в этом чате."
        )
        return
    if not await ensure_moderation_target_safe(message, target, "ban"):
        return

    permanent_words = {
        "навсегда", "навечно", "бессрочно", "перманентно", "постоянно",
        "пожизненно", "вечный", "вечная", "вечное", "вечного", "перманентный",
    }
    duration = None
    duration_label = "навсегда"
    reason = None
    if remainder and remainder[0].lower().strip(",.;:") in permanent_words:
        reason = " ".join(remainder[1:]).strip() or None
    else:
        parsed = parse_duration_prefix(remainder)
        if parsed:
            duration, consumed, duration_label = parsed
            reason = " ".join(remainder[consumed:]).strip() or None
        else:
            looks_like_duration = any(
                re.fullmatch(r"\d+", token.strip(",.;:")) or
                _unit_seconds(token.strip(",.;:").lower()) is not None
                for token in remainder
            )
            if looks_like_duration:
                await message.answer(
                    "⛔ Не удалось распознать срок бана. Примеры: <code>/ban @user 1 день спам</code>, "
                    "<code>/ban 123456789 2 недели флуд</code>, <code>/ban @user навсегда нарушение правил</code>. "
                    "Поддерживаются секунды, минуты, часы, дни, недели, месяцы и годы."
                )
                return
            reason = " ".join(remainder).strip() or None

    reason = escape((await _reason_from_preset(message.chat.id, "ban", reason or "нарушение правил"))[:300])
    issued_at = moscow_now()
    until = issued_at + duration if duration else None
    actor = mention(message.from_user.id, message.from_user.full_name) if message.from_user else "модератор"
    try:
        await bot.ban_chat_member(message.chat.id, target[0], until_date=until)
        audit(
            message.chat.id, message.from_user.id if message.from_user else 0,
            "ban", target[0],
            f"duration={duration_label}; reason={reason}; moderator={message.from_user.id if message.from_user else 0}",
        )
        if until:
            await message.answer(format_panel(
                "БЛОКИРОВКА ВЫДАНА",
                f"⛔ {mention(target[0], target[1])} заблокирован на <b>{escape(duration_label)}</b>. "
                f"Причина: <b>{reason}</b>.\n"
                f"🕒 Выдан: {format_moscow_time(issued_at)}\n"
                f"⏳ Истекает: {format_moscow_time(until)}\n👮 Модератор: {actor}.",
                "Модерация · действие выполнено",
            ))
        else:
            await message.answer(format_panel(
                "БЛОКИРОВКА ВЫДАНА",
                f"⛔ {mention(target[0], target[1])} заблокирован <b>навсегда</b>. "
                f"Причина: <b>{reason}</b>.\n👮 Модератор: {actor}.",
                "Модерация · действие выполнено",
            ))
    except Exception as exc:
        await safe_error(message, exc)

@router.message(Command("unban"))
@router.message(F.text.regexp(r"(?i)^(?:[.!/]?разбан(?:ить|а|у|ь|ьте|ься)?|[.!/]?(?:снять|сними|снимите|снимать|убрать|убери|уберите)\s+бан(?:а|у|ом|е|ы|ов|ами|ах)?|[.!/]?анбан)(?:\s|$)"))
async def unban_cmd(message: Message) -> None:
    if not await check_ban_operator_access(message):
        return
    args = args_after_command(message)
    target = await resolve_target(message, args)
    if not target:
        await message.answer(
            "Формат: <code>/unban 123456789</code> или <code>/unban @username</code>, "
            "либо ответь на сообщение командой <code>/unban</code>. "
            "Username должен быть известен боту из этого чата."
        )
        return
    if target[0] == OWNER_ID and message.from_user and message.from_user.id != OWNER_ID:
        await message.answer("⛔ Нельзя снимать ограничения владельца бота.")
        return
    try:
        await bot.unban_chat_member(message.chat.id, target[0], only_if_banned=True)
        audit(message.chat.id, message.from_user.id if message.from_user else 0, "unban", target[0], "manual unban")
        await message.answer(format_panel(
            "БЛОКИРОВКА СНЯТА",
            f"✅ {mention(target[0], target[1])} разблокирован в этом чате.",
            "Модерация · действие выполнено",
        ))
    except Exception as exc:
        await safe_error(message, exc)

@router.message(Command("kick"))
@router.message(F.text.regexp(r"(?i)^[.!/]?(?:(?:дать|дай|дайте|выдать|выдай|выдайте)\s+)?(?:кик(?:нуть|ни|нись|а|у|ом|е|и|ов|ами)?|исключ(?:ить|и|ите)|выгнать|выгони|выгоните|выдвор(?:ить|и|ите)|изгнать|изгони)(?:\s|$)"))
async def kick_cmd(message: Message) -> None:
    if not await check_mod(message, min_rank=3):
        return
    target = await moderation_target(message, "kick")
    if not target:
        return
    if not await ensure_moderation_target_safe(message, target, "kick"):
        return
    raw_args = args_after_command(message)
    reason_tokens, explicit_target = remove_explicit_target(raw_args)
    if not explicit_target and not message.reply_to_message:
        reason_tokens = raw_args[1:]
    reason = await _reason_from_preset(message.chat.id, "kick", " ".join(reason_tokens).strip() or "не указана")
    try:
        await bot.ban_chat_member(message.chat.id, target[0])
        await bot.unban_chat_member(message.chat.id, target[0], only_if_banned=True)
        audit(message.chat.id, message.from_user.id, "kick", target[0], f"reason={reason}")
        await message.answer(format_panel(
            "УЧАСТНИК ИСКЛЮЧЁН",
            f"👢 {mention(target[0], target[1])} исключён из чата. Причина: <b>{escape(reason[:300])}</b>.",
            "Модерация · действие выполнено",
        ))
    except Exception as exc:
        await safe_error(message, exc)

@router.message(Command("warn"))
@router.message(F.text.regexp(r"(?i)^[.!/]?(?:(?:дать|дай|дайте|выдать|выдай|выдайте|поставить|поставь|поставьте)\s+)?(?:варн(?:ить|а|у|ом|е)?|предупред(?:ить|и|ите)|предупреждай|предупреждайте|предупреждени(?:е|я|ю|ем|и|й|ями|ях|ям))(?:\s|$)"))
async def warn_cmd(message: Message) -> None:
    # Parse the target explicitly from the original text. The shared argument
    # parser supports many aliases and must not accidentally pass the command word
    # ("варн") as the target; otherwise resolve_target can match the actor.
    original = (message.text or message.caption or "").strip()
    target_tokens = args_after_command(message)
    # For the plain Russian command, strip only the leading command token.
    if original:
        cleaned = re.sub(
            r"(?iu)^\s*[.!/]?(?:(?:дать|дай|дайте|выдать|выдай|выдайте|поставить|поставь|поставьте)\s+)?(?:варн(?:ить|а|у|ом|е)?|предупред(?:ить|и|ите)|предупреждай|предупреждайте|предупреждени(?:е|я|ю|ем|и|й|ями|ях|ям))\s*",
            "",
            original,
            count=1,
        ).strip()
        if cleaned:
            target_tokens = cleaned.split()
        else:
            target_tokens = []
    if not message.reply_to_message and not target_tokens:
        await message.answer("Ответьте на сообщение участника или укажите известному чату @username/ID.")
        return
    if not await check_mod(message, require_restrict=False):
        return
    # A username/ID explicitly written by the moderator takes priority; a reply
    # is used only when there is no explicit target.
    explicit_target = next((x for x in target_tokens if is_target_token(x)), None)
    target = await resolve_target(message, [explicit_target] if explicit_target else ([] if message.reply_to_message else target_tokens[:1]))
    if not target:
        await message.answer("Ответьте на сообщение участника или укажите известный чату @username/ID.")
        return
    if message.from_user and target[0] == message.from_user.id:
        await message.answer("Нельзя выдать варн самому себе.")
        return
    if target[0] == OWNER_ID and message.from_user and message.from_user.id != OWNER_ID:
        await message.answer("⛔ Нельзя выдать предупреждение владельцу бота.")
        return
    if not await ensure_moderation_target_safe(message, target, "warn", protect_admins=False):
        return
    if message.from_user and target[0] != message.from_user.id:
        actor_member = await get_chat_member_cached(bot, message.chat.id, message.from_user.id)
        actor_is_creator = bool(actor_member and actor_member.status == ChatMemberStatus.CREATOR) or message.from_user.id == OWNER_ID
        actor_rank, target_rank = await asyncio.gather(
            asyncio.to_thread(user_rank, message.chat.id, message.from_user.id),
            asyncio.to_thread(user_rank, message.chat.id, target[0]),
        )
        if not actor_is_creator and target_rank > 0 and target_rank >= actor_rank:
            await message.answer("⛔ Нельзя выдавать предупреждения участнику с равным или более высоким внутренним рангом.")
            return
    actor_id = message.from_user.id if message.from_user else 0
    warn_key = (message.chat.id, actor_id, target[0])
    now_mono = time.monotonic()
    previous_warn = _WARN_RECENT.get(warn_key, 0.0)
    if now_mono - previous_warn < 3.0:
        await message.answer("ℹ️ Похожая команда варна уже обработана. Подожди несколько секунд, чтобы не выдать предупреждение дважды.")
        return
    _WARN_RECENT[warn_key] = now_mono
    if len(_WARN_RECENT) > 5000:
        for key, stamp in list(_WARN_RECENT.items()):
            if now_mono - stamp > 60:
                _WARN_RECENT.pop(key, None)
    reason_tokens, _removed_target = remove_explicit_target(target_tokens)
    if not explicit_target and not message.reply_to_message:
        reason_tokens = target_tokens[1:]
    reason = await _reason_from_preset(message.chat.id, "warn", " ".join(reason_tokens).strip() or "не указана")
    # New warnings expire after fourteen days (legacy warnings keep seven).
    if not _WARN_DURATION_SCHEMA_READY:
        await message.answer("⚠️ Варн не выдан: PostgreSQL ещё не подтвердил обновление срока до 14 дней.")
        return
    # The RPC locks the target row and writes the audit event + profile counter
    # in one Postgres transaction, so concurrent moderators cannot lose a warning.
    try:
        if db is None:
            raise RuntimeError("PostgreSQL client is not configured")
        response = await asyncio.to_thread(
            lambda: db.rpc("pear_issue_warning", {
                "p_chat_id": message.chat.id,
                "p_actor_id": message.from_user.id if message.from_user else 0,
                "p_target_id": target[0],
                "p_reason": reason[:500],
            }).execute()
        )
        result = response.data
        if isinstance(result, list):
            result = result[0] if result else None
        if not isinstance(result, dict) or not result.get("ok") or result.get("duration_days") != _WARN_DURATION_DAYS:
            raise RuntimeError(f"warning RPC returned unexpected result: {result!r}")
        rpc_before = int(result.get("before_count") or 0)
        rpc_count = int(result.get("active_count") or (rpc_before + 1))
        # Recount from the same audit ledger used by «варны». Older PostgreSQL
        # deployments may still have a stale RPC body that returns inflated counts.
        ledger_entries = await asyncio.to_thread(active_warn_entries, message.chat.id, target[0])
        if ledger_entries:
            count = len(ledger_entries)
            before = max(0, count - 1)
            if count != rpc_count:
                log.warning(
                    "Warning count mismatch; using audit ledger chat=%s target=%s rpc=%s ledger=%s",
                    message.chat.id, target[0], rpc_count, count,
                )
            count_verified = True
        else:
            # Never display an unverified inflated number or trigger an automatic ban
            # when the audit ledger cannot confirm the post-write count.
            log.error(
                "Warning was recorded but active count could not be verified chat=%s target=%s rpc=%s",
                message.chat.id, target[0], rpc_count,
            )
            count = None
            before = None
            count_verified = False
    except Exception:
        log.exception("Atomic warning issuance failed chat=%s target=%s", message.chat.id, target[0])
        await message.answer("⚠️ Варн не выдан: база не подтвердила атомарную запись. Проверь schema.sql в PostgreSQL и попробуй позже.")
        return
    actor = mention(message.from_user.id, message.from_user.full_name) if message.from_user else "модератор"
    profile_note = ""
    if count_verified:
        result_text = (
            f"⚠️ {mention(target[0], target[1])} получил предупреждение <b>{count}/3</b>. "
            f"Причина: <b>{escape(reason[:300])}</b>.\n👮 Модератор: {actor}. Варн действует 14 дней."
        )
    else:
        result_text = (
            f"⚠️ Варн пользователю {mention(target[0], target[1])} записан. "
            f"Но база вернула противоречивые данные о предыдущих предупреждениях, поэтому точный счётчик "
            f"не показан и автоматический бан не выполняется. Проверь SQL-функцию pear_issue_warning в PostgreSQL. "
            f"Причина: <b>{escape(reason[:300])}</b>.\n👮 Модератор: {actor}."
        )
    await message.answer(format_panel(
        "ПРЕДУПРЕЖДЕНИЕ ВЫДАНО",
        result_text,
        "Модерация · действие выполнено",
    ))
    # Three active warnings trigger a ban only when the ledger count was verified.
    if count_verified and before is not None and count is not None and before < 3 <= count:
        try:
            target_member = await bot.get_chat_member(message.chat.id, target[0])
            if target_member.status in (ChatMemberStatus.CREATOR, ChatMemberStatus.ADMINISTRATOR):
                await message.answer("⚠️ Достигнут лимит варнов, но Telegram не позволяет банить администратора/создателя.")
                return
            await bot.ban_chat_member(message.chat.id, target[0])
            audit(message.chat.id, message.from_user.id if message.from_user else 0, "auto_ban", target[0],
                  f"3 active warnings in 14 days; reason={reason}")
            await message.answer(format_panel(
                "АВТОМАТИЧЕСКАЯ БЛОКИРОВКА",
                f"⛔ Участник: {mention(target[0], target[1])}\n"
                "Основание: <b>3 действующих предупреждения за 14 дней</b>.",
                "Автомодерация · порог предупреждений достигнут",
            ))
        except Exception as exc:
            await safe_error(message, exc)

@router.message(Command("unwarn"))
@router.message(F.text.regexp(r"(?i)^(?:[.!/]?(?:снять|сними|снимите|снимайте|убрать|убери|уберите|удалить|удали|удалите)\s+(?:варн|варна|варну|варном|предупреждени(?:е|я|ю|ем|и))|[.!/]?(?:анварн|снятьварн|убратьварн|разварн|аннулироватьварн|снятьпредупреждение|убратьпредупреждение|снятьварнами|убратьварнами|снятьварнах|убратьварнах))(?:\s|$)"))
async def unwarn_cmd(message: Message) -> None:
    if not await require_admin(message, min_rank=2):
        return
    target = await moderation_target(message, "unwarn")
    if not target:
        return
    if not await ensure_moderation_target_safe(message, target, "unwarn"):
        return
    count = await asyncio.to_thread(active_warn_count, message.chat.id, target[0])
    if count <= 0:
        await message.answer(f"ℹ️ У {mention(target[0], target[1])} нет действующих предупреждений за последние 14 дней.")
        return
    new_count = max(0, count - 1)
    ledger_saved = await audit_wait(message.chat.id, message.from_user.id if message.from_user else 0, "unwarn", target[0], f"warns={new_count}")
    if not ledger_saved:
        await message.answer("⚠️ Не удалось записать снятие предупреждения в журнал. Счётчик не меняю — попробуй позже.")
        return
    user = await asyncio.to_thread(db_one, "bot_users", user_id=target[0], chat_id=message.chat.id) or {}
    saved = await asyncio.to_thread(db_upsert, "bot_users", {
        **user, "user_id": target[0], "chat_id": message.chat.id,
        "warns": new_count, "rank": int(user.get("rank", 0) or 0), "messages": int(user.get("messages", 0) or 0),
    }, "user_id,chat_id")
    if not saved:
        await message.answer("⚠️ Снятие зарегистрировано в журнале, но счётчик профиля не обновился. Не повторяй команду; проверь базу.")
        return
    await message.answer(format_panel(
        "ПРЕДУПРЕЖДЕНИЕ СНЯТО",
        f"✅ Снято одно действующее предупреждение у {mention(target[0], target[1])}. Осталось: <b>{new_count}</b>.",
        "Модерация · действие выполнено",
    ))
    
@router.message(Command("clearwarns"))
@router.message(F.text.regexp(r"(?i)^[.!/]?(?:сбросварнов|обнулитьварны)(?:\s|$)"))
async def clearwarns_cmd(message: Message) -> None:
    if not await require_admin(message, min_rank=3):
        return
    target = await moderation_target(message, "clearwarns")
    if not target:
        return
    if not await ensure_moderation_target_safe(message, target, "clearwarns"):
        return
    ledger_saved = await audit_wait(message.chat.id, message.from_user.id if message.from_user else 0, "clearwarns", target[0])
    if not ledger_saved:
        await message.answer("⚠️ Не удалось записать сброс предупреждений в журнал. Данные не подтверждаю — попробуй позже.")
        return
    user = await asyncio.to_thread(db_one, "bot_users", user_id=target[0], chat_id=message.chat.id) or {}
    saved = await asyncio.to_thread(db_upsert, "bot_users", {
        **user, "user_id": target[0], "chat_id": message.chat.id,
        "warns": 0, "rank": int(user.get("rank", 0) or 0), "messages": int(user.get("messages", 0) or 0),
    }, "user_id,chat_id")
    if not saved:
        await message.answer("⚠️ Сброс записан в журнале, но счётчик профиля не обновился. Не повторяй команду; проверь базу.")
        return
    await message.answer(format_panel(
        "ПРЕДУПРЕЖДЕНИЯ СБРОШЕНЫ",
        f"🧹 Предупреждения сброшены для {mention(target[0], target[1])}.",
        "Модерация · действие выполнено",
    ))

# ── Message tools ─────────────────────────────────────────────────────────────
@router.message(Command("del"))
@router.message(F.text.regexp(r"(?i)^\s*-смс(?:\s+\d+)?\s*$"))
async def delete_message_cmd(message: Message) -> None:
    if not await require_admin(message):
        return
    raw = (message.text or "").strip()
    match = re.fullmatch(r"(?i)\s*-смс(?:\s+(\d+))?\s*", raw)
    if match:
        # Без числа команда работает только как удаление сообщения-ответа.
        # Массовое удаление запускается исключительно явно: «-смс 10», «-смс 100».
        if match.group(1) is None:
            if not message.reply_to_message:
                await message.answer(
                    "Ответь командой <code>-смс</code> на сообщение, которое нужно удалить. "
                    "Для массового удаления используй <code>-смс 100</code>."
                )
                return
            target_message = message.reply_to_message

            async def delete_one_message(item: Message) -> Exception | None:
                try:
                    await item.delete()
                    return None
                except Exception as exc:
                    return exc

            # These independent Telegram API calls run concurrently.
            target_error, command_error = await asyncio.gather(
                delete_one_message(target_message),
                delete_one_message(message),
            )
            if target_error is not None:
                log.warning(
                    "Could not delete replied-to message chat=%s message=%s: %s",
                    message.chat.id, target_message.message_id, target_error,
                )
            if command_error is not None:
                log.debug("Could not delete reply-delete command: %s", command_error)
            if isinstance(target_error, TelegramForbiddenError):
                await message.answer(
                    "⛔ Не удалось удалить сообщение: назначь GDE.WTF администратором "
                    "и включи отдельное право «Удаление сообщений» в этом чате."
                )
            elif target_error is not None:
                await safe_error(message, target_error)
            else:
                audit(message.chat.id, message.from_user.id if message.from_user else 0,
                      "delete_reply", target_message.from_user.id if target_message.from_user else None,
                      f"target_message_id={target_message.message_id}")
            return
        requested = int(match.group(1))
        if requested < 1:
            await message.answer("Укажи число от 1 до 100: <code>-смс 10</code>.")
            return
        if requested > 100:
            try:
                await message.delete()
            except Exception:
                pass
            await message.answer("⚠️ За один раз можно удалить максимум <b>100 сообщений</b>. Используй: <code>-смс 100</code>.")
            return

        count = requested
        first_id = max(1, message.message_id - count)
        # Only purge messages observed in THIS topic. Do not scan a numeric ID
        # range as a fallback: IDs are global across forum topics, and that would
        # delete messages from another topic by mistake. The bot cannot fetch chat
        # history through the Bot API, so only known messages can be safely selected.
        topic_key = _message_topic_key(message)
        observed = [
            mid for mid in _RECENT_TOPIC_MESSAGE_IDS.get(topic_key, ())
            if mid < message.message_id
        ]
        candidates = list(dict.fromkeys(reversed(observed)))[:count]

        forbidden = False
        semaphore = asyncio.Semaphore(5)

        async def delete_one(mid: int) -> bool:
            nonlocal forbidden
            async with semaphore:
                try:
                    await bot.delete_message(chat_id=message.chat.id, message_id=mid)
                    return True
                except TelegramRetryAfter as retry:
                    await asyncio.sleep(float(retry.retry_after) + 0.2)
                    try:
                        await bot.delete_message(chat_id=message.chat.id, message_id=mid)
                        return True
                    except TelegramForbiddenError:
                        forbidden = True
                        return False
                    except TelegramBadRequest as inner_exc:
                        log.debug("Skipped chat=%s message=%s: %s", message.chat.id, mid, inner_exc)
                        return False
                    except Exception as inner_exc:
                        log.debug("Could not delete chat=%s message=%s: %s", message.chat.id, mid, inner_exc)
                        return False
                except TelegramForbiddenError:
                    forbidden = True
                    return False
                except TelegramBadRequest as inner_exc:
                    # Missing/old/service messages are expected; continue with the rest.
                    log.debug("Skipped chat=%s message=%s: %s", message.chat.id, mid, inner_exc)
                    return False
                except Exception as inner_exc:
                    log.debug("Could not delete chat=%s message=%s: %s", message.chat.id, mid, inner_exc)
                    return False

        # Delete individually: Telegram Bot API has no bulk-delete endpoint; bound concurrency to stay within API limits.
        # Delete exactly the requested number of preceding message IDs where possible.
        # The command itself is deleted afterwards and is not included in this count.
        results = await asyncio.gather(*(delete_one(mid) for mid in candidates))
        deleted_messages = sum(1 for result in results if result)
        try:
            await message.delete()
        except Exception as exc:
            log.debug("Could not delete purge command chat=%s message=%s: %s", message.chat.id, message.message_id, exc)

        audit(
            message.chat.id, message.from_user.id, "purge_recent",
            details=f"requested={count};topic_id={topic_key[1]};first_id={first_id};last_id={message.message_id - 1};deleted={deleted_messages}",
        )
        if forbidden:
            await message.answer("⛔ У бота нет права «Удаление сообщений». Выдайте это право в настройках группы.")
        else:
            await message.answer(
                f"🧹 Удалено сообщений: <b>{deleted_messages}</b> из последних {count}."
                "\nКоманда <code>-смс</code> удаляется отдельно и в лимит не входит."
                "\nУже удалённые, старые и служебные сообщения могут не учитываться."
            )
        return

    target_message = message.reply_to_message
    if not target_message:
        await message.answer("Ответьте на сообщение командой <code>/del</code> или напишите <code>-смс 10</code>.")
        return
    try:
        await target_message.delete()
        await message.delete()
        audit(message.chat.id, message.from_user.id, "delete", target_message.from_user.id if target_message.from_user else None)
    except Exception as exc:
        await safe_error(message, exc)

@router.message(Command("purge"))
@router.message(F.text.regexp(r"(?i)^[.!/]?(?:очистить|чистка)(?:\s|$)"))
async def purge_cmd(message: Message) -> None:
    if not await check_mod(message):
        return
    if not message.reply_to_message:
        await message.answer("Ответьте на самое старое сообщение и напишите <code>/purge 10</code>.")
        return
    args = args_after_command(message)
    try:
        count = max(1, min(int(args[0]) if args else 10, 100))
    except ValueError:
        count = 10
    deleted = 0
    start_id = message.reply_to_message.message_id
    for mid in range(start_id, min(start_id + count, message.message_id + 1)):
        try:
            await bot.delete_message(message.chat.id, mid)
            deleted += 1
        except TelegramBadRequest:
            continue
        except TelegramForbiddenError:
            break
    try:
        await message.delete()
    except Exception:
        pass
    audit(message.chat.id, message.from_user.id, "purge", details=f"deleted={deleted}")
    await message.answer(format_panel(
        "ОЧИСТКА СООБЩЕНИЙ",
        f"🧹 Удалено: <b>{deleted}</b> сообщ.",
        "Модерация · очистка завершена",
    ))

@router.message(Command("pin"))
@router.message(F.text == ".пин")
async def pin_cmd(message: Message) -> None:
    if not await require_admin(message):
        return
    target_message = message.reply_to_message
    if not target_message:
        await message.answer("Ответьте на сообщение командой <code>/pin</code> или <code>.пин</code>.")
        return
    try:
        await target_message.pin()
        await message.answer(format_panel(
            "СООБЩЕНИЕ ЗАКРЕПЛЕНО",
            "📌 Выбранное сообщение закреплено в чате.",
            "Управление чатом · действие выполнено",
        ))
        audit(message.chat.id, message.from_user.id, "pin", target_message.from_user.id if target_message.from_user else None)
    except Exception as exc:
        await safe_error(message, exc)

@router.message(Command("unpin"))
@router.message(F.text == ".анпин")
async def unpin_cmd(message: Message) -> None:
    if not await require_admin(message):
        return
    try:
        if message.reply_to_message:
            await message.reply_to_message.unpin()
        else:
            await bot.unpin_chat_message(message.chat.id)
        await message.answer(format_panel(
            "ЗАКРЕПЛЕНИЕ СНЯТО",
            "📌 Закреплённое сообщение откреплено.",
            "Управление чатом · действие выполнено",
        ))
        audit(message.chat.id, message.from_user.id, "unpin")
    except Exception as exc:
        await safe_error(message, exc)

@router.message(Command("info"))
@router.message(F.text.regexp(r"(?i)^[.!/]?инфо(?:\s|$)"))
async def info_cmd(message: Message) -> None:
    target = await resolve_target(message, args_after_command(message))
    if not target and message.from_user:
        target = (message.from_user.id, message.from_user.full_name)
    if not target:
        await message.answer("Ответьте на сообщение или укажите ID.")
        return
    user = await asyncio.to_thread(db_one, "bot_users", user_id=target[0], chat_id=message.chat.id) or {}
    try:
        rank_value = max(0, min(5, int(user.get("rank", 0) or 0)))
    except (TypeError, ValueError):
        rank_value = 0
    try:
        member = await bot.get_chat_member(message.chat.id, target[0])
        status = str(member.status).replace("ChatMemberStatus.", "")
    except Exception:
        status = "не состоит / неизвестно"
    await message.answer(format_panel(
        "ИНФОРМАЦИЯ ОБ УЧАСТНИКЕ",
        f"👤 Имя: {mention(target[0], target[1])}\n"
        f"🆔 Telegram ID: <code>{target[0]}</code>\n"
        f"📍 Статус: <code>{escape(status)}</code>\n"
        f"⚠️ Предупреждения: <b>{int(user.get('warns', 0))}</b>\n"
        f"🏅 Ранг: <b>{rank_value} · {role_name(rank_value)}</b>\n"
        f"💬 Сообщений: <b>{int(user.get('messages', 0))}</b>",
        "Профиль участника · данные этого чата",
    ))

# Snapshot from the user's Iris leaderboard (14 Oct 2026, chat XVII).
# The observed GDE.WTF counters at that moment are subtracted, so only newer messages
# are added on top of Iris' historical totals.
_IRIS_BASELINE_TOTAL = 215531
_PEAR_TOTAL_AT_BASELINE = 2452
_IRIS_BASELINE_USERS = {
    "tgvkq": ("XVII хирейнз", 38412),
    "attakill": ("мади ювелир", 16443),
    "kobwq": ("кобяк патапим", 15557),
    "osadaq": ("алоени", 15280),
    "roseov": ("росеов расколов", 10571),
    "rypyi": ("awesome", 6562),
    "matteoxaxa": ("mattoslav", 6462),
    "opekcx": ("fyrtonovskyy", 5257),
    "proletarov": ("алеша", 4874),
    "ocvsq": ("Young", 3990),
    "bleeg": ("фифти сент", 3619),
    "oxcqw": ("сабвейка", 3579),
    "tgiwq": ("килька хирейнз", 3373),
    "moxvd": ("визи хирейнз  NomerokAppBot", 3201),
    "shqume": ("Shqume", 2878),
    "qxhza": ("Pepel//Archangelov", 2826),
    "qwzqi": ("Кузя", 2360),
    "heroxec": ("overlord", 2153),
    "unfargettable": ("What Crime", 2039),
    "smolderbody": ("spleen", 1947),
    "shefkb": ("шеф", 1893),
    "ispumpkin": ("Царек", 1843),
    "qvmmq": ("insomniac", 1823),
    "pidaxi": ("кирилл", 1364),
    "texwu": ("XVII малой", 1357),
    "alcapone_work": ("XVII ALCapone eskizz", 1321),
    "whyflipper": ("кирч", 1321),
    "skaming1337": ("God", 1281),
    "wolterenko": ("Егоркин-Ю", 1263),
    "oxuest": ("oxuest", 1233),
}
# GDE.WTF all-time counts visible in the same snapshot; used as a one-time offset.
_PEAR_USER_COUNTS_AT_BASELINE = {
    "tgvkq": 770, "rypyi": 518, "roseov": 308, "kobwq": 169, "oxcqw": 144,
    "bleeg": 120, "osadaq": 110, "attakill": 101, "qxhza": 66, "fxguf": 56,
    "vbnk": 25, "ispumpkin": 12, "qseeis": 9, "ocvsq": 7, "cerry1n": 7,
    "whnix": 6, "mercifley": 5, "wqsir": 4, "pidaxi": 4, "m1santhr0pic": 3,
    "tgiwq": 3, "qwzqi": 1, "oemqx": 1, "femxl": 1,
}

# Short leaderboard cache: the counters are durable in PostgreSQL, but rebuilding a
# full historical ranking on every repeat command wastes several network round-trips.
# Cache only the computed rows for a few seconds; moderation and writes stay uncached.
_TOP_RESULT_CACHE: dict[tuple[int, str, int, bool], tuple[float, list[dict], int]] = {}
_TOP_RESULT_CACHE_TTL = 8.0
_TOP_RESULT_CACHE_LOCK = threading.Lock()

@router.message(Command("top", "stats", "stat"))
@router.message(F.text.regexp(r"(?i)^[.!/]?(?:топ|стата|статистика)(?:\s|$)"))
async def top_cmd(message: Message) -> None:
    raw = (message.text or "").strip().lower()
    arg = re.sub(r"^(?:/(?:top|stats|stat)(?:@\w+)?|[.!/]?(?:топ|стата|статистика))\s*", "", raw, flags=re.I).strip().replace("ё", "е")
    category = re.sub(r"\s+", " ", arg).strip()
    category_aliases = {
        "деньги":"money", "баланс":"money", "валюта":"money", "по деньгам":"money", "по балансу":"money",
        "ранги":"rank", "по рангам":"rank",
        "кланы":"clans", "по кланам":"clans", "награды":"awards", "по наградам":"awards",
        "варны":"warns", "предупреждения":"warns", "по варнам":"warns",
        "сообщения":"messages", "сообщений":"messages", "по сообщениям":"messages", "активность":"messages",
        "участники":"members", "новички":"members", "по участникам":"members",
    }
    category_key = category_aliases.get(category)
    if category_key:
        table_map = {"money":("bot_economy","balance","🪙"), "rank":("bot_users","rank","⭐"),
                     "clans":("bot_clans","id","🏰"), "awards":("bot_awards","id","🏅"),
                     "warns":("bot_users","warns","⚠️")}
        if category_key == "clans":
            rows = await asyncio.to_thread(db_rows, "bot_clans", 1000, None, chat_id=message.chat.id)
            member_rows = await asyncio.to_thread(db_rows, "bot_clan_members", 5000, None, chat_id=message.chat.id)
            counts = {}
            for member in member_rows: counts[member.get("clan_name")] = counts.get(member.get("clan_name"), 0) + 1
            rows.sort(key=lambda r: counts.get(r.get("name"), 0), reverse=True)
            lines = [f"{i}. 🏰 {escape(str(r.get('name','Клан')))} — {counts.get(r.get('name'),0)} участн." for i,r in enumerate(rows[:10],1)]
            await message.answer("<b>🏆 Топ кланов</b>\n" + ("\n".join(lines) if lines else "Пока нет кланов."))
            return
        if category_key == "members":
            rows = await asyncio.to_thread(db_rows, "bot_users", 1000, "created_at", chat_id=message.chat.id)
            rows = await filter_current_chat_members(message.chat.id, rows)
            rows.sort(key=lambda r: str(r.get("created_at") or ""), reverse=True)
            lines = [f"{i}. {profile_link(int(r.get('user_id') or 0), '@'+str(r.get('username')).lstrip('@') if r.get('username') else str(r.get('first_name') or 'Участник'))}" for i,r in enumerate(rows[:10],1) if int(r.get('user_id') or 0) > 0]
            await message.answer("<b>🆕 Топ новичков</b>\n" + ("\n".join(lines) if lines else "Пока нет участников."))
            return
        if category_key == "messages":
            rows = await asyncio.to_thread(db_rows, "bot_users", 1000, "messages", chat_id=message.chat.id)
            rows = await filter_current_chat_members(message.chat.id, rows)
            lines = [f"{i}. {profile_link(int(r.get('user_id') or 0), '@'+str(r.get('username')).lstrip('@') if r.get('username') else str(r.get('first_name') or 'Участник'))} — <b>{int(r.get('messages') or 0)}</b> 💬" for i,r in enumerate(rows[:10],1) if int(r.get('user_id') or 0) > 0]
            await message.answer("<b>🏆 Топ сообщений</b>\n" + ("\n".join(lines) if lines else "Пока нет статистики."))
            return
        table, field, icon = table_map[category_key]
        rows = await asyncio.to_thread(db_rows, table, 1000, field, chat_id=message.chat.id)
        grouped = {}
        if category_key == "rep":
            for row in rows:
                score = int(row.get("points") or 0)
                for uid in (int(row.get("user1_id") or 0), int(row.get("user2_id") or 0)):
                    if uid <= 0: continue
                    current = grouped.setdefault(uid, {"user_id":uid,"username":None,"first_name":f"ID {uid}","score":0})
                    current["score"] += score
        elif category_key == "awards":
            for row in rows:
                uid = int(row.get("user_id") or 0)
                if uid <= 0: continue
                current = grouped.setdefault(uid, {"user_id":uid,"username":None,"first_name":f"ID {uid}","score":0})
                current["score"] += 1
        else:
            for row in rows:
                uid = int(row.get("user_id") or 0)
                if uid <= 0:
                    continue
                current = grouped.setdefault(uid, {"user_id":uid,"username":row.get("username"),"first_name":row.get("first_name") or f"ID {uid}","score":0})
                current["score"] += int(row.get(field) or 0)
                if row.get("username"): current["username"] = row["username"]
        user_rows = await asyncio.to_thread(db_rows, "bot_users", 1000, "last_seen", chat_id=message.chat.id)
        user_map = {int(u.get("user_id") or 0):u for u in user_rows}
        for uid, current in grouped.items():
            u = user_map.get(uid, {})
            if u.get("username"): current["username"] = u["username"]
            if u.get("first_name"): current["first_name"] = u["first_name"]
        candidates = sorted(grouped.values(), key=lambda x:x["score"], reverse=True)[:100]
        grouped_rows = await filter_current_chat_members(message.chat.id, candidates)
        ranked = sorted(grouped_rows, key=lambda x:x["score"], reverse=True)[:10]
        title = {"money":"баланса","rank":"рангов","awards":"наград","warns":"предупреждений"}.get(category_key,category_key)
        await message.answer("<b>🏆 Топ " + title + "</b>\n" + ("\n".join(f"{i}. {profile_link(int(r['user_id']), '@'+str(r['username']).lstrip('@') if r.get('username') else str(r['first_name']))} — <b>{r['score']}</b> {icon}" for i,r in enumerate(ranked,1) if int(r.get('user_id') or 0) > 0) if ranked else "Пока нет данных для рейтинга."))
        return
    # Iris-style statistics support both "топ" and "стата", with an optional count.
    count = 30
    count_match = re.match(r"^(\d+)\s+(.+)$", arg)
    if count_match:
        count = max(1, min(100, int(count_match.group(1))))
        arg = count_match.group(2).strip()
    else:
        trailing_count = re.match(r"^(.+?)\s+(\d+)$", arg)
        if trailing_count:
            arg = trailing_count.group(1).strip()
            count = max(1, min(100, int(trailing_count.group(2))))

    global_scope = arg.startswith(("все чаты", "всех чатов", "по всем чатам", "глобальный", "глобально"))
    chat_only = is_group(message) and not global_scope
    if global_scope:
        arg = re.sub(r"^(?:все чаты|всех чатов|по всем чатам|глобальный(?:\s+топ)?|глобально)\s*", "", arg).strip()
    elif arg.startswith(("чат ", "чата ", "в чате ", "по чату ")):
        chat_only = True
        arg = re.sub(r"^(?:чат|чата|в чате|по чату)\s*", "", arg).strip()
    aliases = {
        "день":"day", "дня":"day", "дню":"day", "дне":"day", "днем":"day", "днём":"day", "дневной":"day",
        "сегодня":"day", "сегодняшний":"day", "сегодняшняя":"day", "за сегодня":"day", "за день":"day",
        "топ дня":"day", "топ день":"day", "топ за день":"day", "топ сегодня":"day", "топ за сегодня":"day",
        "сутки":"day", "суток":"day", "сутками":"day", "суточный":"day", "за сутки":"day", "топ сутки":"day", "24 часа":"day",
        "неделя":"week", "неделю":"week", "недели":"week", "неделе":"week", "неделей":"week",
        "недельный":"week", "недельная":"week", "за неделю":"week", "нед":"week", "7 дней":"week",
        "топ недели":"week", "топ неделю":"week", "топ неделя":"week", "топ за неделю":"week", "топ недельный":"week",
        "месяц":"month", "месяца":"month", "месяцу":"month", "месяце":"month", "месяцем":"month",
        "месячный":"month", "месячная":"month", "за месяц":"month", "30 дней":"month",
        "топ месяца":"month", "топ месяц":"month", "топ за месяц":"month", "топ месячный":"month",
        "год":"year", "года":"year", "году":"year", "годом":"year", "годовой":"year",
        "за год":"year", "365 дней":"year", "топ года":"year", "топ год":"year", "топ за год":"year",
        "вся":"all", "все":"all", "все время":"all", "все времена":"all", "за все время":"all",
        "топ вся":"all", "топ все":"all", "топ все время":"all", "топ все времена":"all",
        "стата вся":"all", "стата все":"all", "стата все время":"all", "статистика":"all",
        "навсегда":"all", "общий":"all", "общий топ":"all", "в целом":"all",
        "все чаты":"all", "всех чатов":"all", "глобально":"all", "глобальный":"all",
        "all":"all", "alltime":"all", "day":"day", "week":"week", "month":"month", "year":"year",
    }
    compact = re.sub(r"\s+", " ", arg).strip(" .,!?:;").replace("ё", "е")
    normalized = re.sub(r"^(?:за|топ|стата|статистика|топ за|стата за)\s+", "", compact).strip()
    period = aliases.get(compact, aliases.get(normalized, "all"))
    labels = {
        "all":"за всё время", "day":"за сутки", "week":"за неделю",
        "month":"за месяц", "year":"за год",
    }

    def query_top() -> tuple[list[dict], int]:
        if period == "all":
            # All-time counters are maintained per chat as messages arrive.
            if db is None:
                return [], 0
            q = db.table("bot_users").select("user_id,username,first_name,messages,chat_id")
            if chat_only:
                q = q.eq("chat_id", message.chat.id)
            records: list[dict] = []
            offset = 0
            while True:
                page = q.order("messages", desc=True).range(offset, offset + 999).execute().data or []
                records.extend(page)
                if len(page) < 1000:
                    break
                offset += len(page)
                if offset >= 100000:
                    log.warning("All-time leaderboard capped at 100000 user-chat rows")
                    break
            grouped: dict[int, dict] = {}
            total_messages = 0
            for row in records:
                try:
                    uid, n = int(row.get("user_id") or 0), max(0, int(row.get("messages") or 0))
                except (TypeError, ValueError):
                    continue
                if uid <= 0:
                    continue
                total_messages += n
                item = grouped.setdefault(uid, {
                    "user_id": uid, "username": row.get("username"),
                    "first_name": row.get("first_name") or "Участник", "messages": 0,
                })
                item["messages"] += n
                if row.get("username"):
                    item["username"] = row["username"]
                if row.get("first_name"):
                    item["first_name"] = row["first_name"]

            # Activate the imported Iris baseline only in the intended chat, identified
            # by several known members. This avoids changing every other group.
            if chat_only:
                seen_base_users = {
                    str(item.get("username") or "").lstrip("@").casefold()
                    for item in grouped.values()
                    if str(item.get("username") or "").lstrip("@").casefold() in _IRIS_BASELINE_USERS
                }
                if len(seen_base_users) >= 5:
                    current_by_username = {
                        str(item.get("username") or "").lstrip("@").casefold(): item
                        for item in grouped.values() if item.get("username")
                    }
                    seeded: dict[str, dict] = {}
                    consumed_user_ids: set[int] = set()
                    for uname, (base_name, base_count) in _IRIS_BASELINE_USERS.items():
                        current = current_by_username.get(uname, {})
                        uid = int(current.get("user_id") or 0)
                        observed = int(current.get("messages") or 0)
                        offset = int(_PEAR_USER_COUNTS_AT_BASELINE.get(uname, 0))
                        delta = max(0, observed - offset)
                        seeded[uname] = {
                            "user_id": uid,
                            "username": uname,
                            "first_name": current.get("first_name") or base_name,
                            "baseline_name": base_name,
                            "messages": int(base_count) + delta,
                        }
                        if uid:
                            consumed_user_ids.add(uid)
                    for uid, current in grouped.items():
                        uname = str(current.get("username") or "").lstrip("@").casefold()
                        if uname in _IRIS_BASELINE_USERS:
                            continue
                        observed = int(current.get("messages") or 0)
                        offset = int(_PEAR_USER_COUNTS_AT_BASELINE.get(uname, 0))
                        delta = max(0, observed - offset)
                        if delta > 0:
                            seeded[uname or f"id:{uid}"] = {
                                **current, "messages": delta,
                            }
                    grouped_rows = list(seeded.values())
                    total_messages = _IRIS_BASELINE_TOTAL + max(0, total_messages - _PEAR_TOTAL_AT_BASELINE)
                    return sorted(grouped_rows, key=lambda r: int(r.get("messages") or 0), reverse=True)[:max(count * 5, 100) if chat_only else count], total_messages

            return sorted(grouped.values(), key=lambda r: int(r.get("messages") or 0), reverse=True)[:max(count * 5, 100) if chat_only else count], total_messages

        now_local = moscow_now()
        if period == "day":
            period_start = now_local.replace(hour=0, minute=0, second=0, microsecond=0)
        elif period == "week":
            period_start = (now_local - timedelta(days=now_local.weekday())).replace(hour=0, minute=0, second=0, microsecond=0)
        elif period == "month":
            period_start = now_local.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        else:
            period_start = now_local.replace(month=1, day=1, hour=0, minute=0, second=0, microsecond=0)
        start_day = period_start.date().isoformat()
        end_day = now_local.date().isoformat()
        grouped: dict[int, dict] = {}
        total_messages = 0

        if db is None:
            return [], 0

        # Fast path: compact daily aggregates, not a scan of every message.
        try:
            q = db.table("bot_activity_daily").select("user_id,username,first_name,chat_id,messages").gte("day", start_day).lte("day", end_day)
            if chat_only:
                q = q.eq("chat_id", message.chat.id)
            offset = 0
            while True:
                page = q.order("day").order("chat_id").order("user_id").range(offset, offset + 999).execute().data or []
                for row in page:
                    try:
                        uid, n = int(row.get("user_id") or 0), max(0, int(row.get("messages") or 0))
                    except (TypeError, ValueError):
                        continue
                    if uid <= 0:
                        continue
                    total_messages += n
                    item = grouped.setdefault(uid, {
                        "user_id": uid, "username": row.get("username"),
                        "first_name": row.get("first_name") or "Участник", "messages": 0,
                    })
                    item["messages"] += n
                    if row.get("username"):
                        item["username"] = row["username"]
                    if row.get("first_name"):
                        item["first_name"] = row["first_name"]
                if len(page) < 1000:
                    break
                offset += len(page)
                if offset >= 100000:
                    log.warning("Period leaderboard capped at 100000 daily rows")
                    break
        except Exception:
            # Backward-compatible fallback if the aggregate migration has not been applied.
            log.exception("Daily aggregate unavailable; falling back to raw activity events")
            grouped.clear()
            total_messages = 0
            q = db.table("bot_activity_events").select("user_id,username,first_name,chat_id,created_at").gte("created_at", period_start.astimezone(timezone.utc).isoformat())
            if chat_only:
                q = q.eq("chat_id", message.chat.id)
            offset = 0
            while True:
                page = q.order("created_at").range(offset, offset + 999).execute().data or []
                for event in page:
                    try:
                        uid = int(event.get("user_id") or 0)
                    except (TypeError, ValueError):
                        continue
                    if uid <= 0:
                        continue
                    total_messages += 1
                    item = grouped.setdefault(uid, {
                        "user_id": uid, "username": event.get("username"),
                        "first_name": event.get("first_name") or "Участник", "messages": 0,
                    })
                    item["messages"] += 1
                    if event.get("username"):
                        item["username"] = event["username"]
                    if event.get("first_name"):
                        item["first_name"] = event["first_name"]
                if len(page) < 1000:
                    break
                offset += len(page)
                if offset >= 100000:
                    log.warning("Raw activity fallback capped at 100000 events")
                    break
        return sorted(grouped.values(), key=lambda r: int(r.get("messages") or 0), reverse=True)[:max(count * 5, 100) if chat_only else count], total_messages

    cache_key = (int(message.chat.id) if chat_only else 0, period, count, bool(chat_only))
    now_mono = time.monotonic()
    with _TOP_RESULT_CACHE_LOCK:
        cached_top = _TOP_RESULT_CACHE.get(cache_key)
        if cached_top and now_mono - cached_top[0] < _TOP_RESULT_CACHE_TTL:
            rows, total_messages = [dict(row) for row in cached_top[1]], cached_top[2]
        else:
            cached_top = None
    if cached_top is None:
        try:
            rows, total_messages = await asyncio.to_thread(query_top)
            with _TOP_RESULT_CACHE_LOCK:
                _TOP_RESULT_CACHE[cache_key] = (time.monotonic(), [dict(row) for row in rows], int(total_messages))
                if len(_TOP_RESULT_CACHE) > 256:
                    cutoff = time.monotonic() - _TOP_RESULT_CACHE_TTL
                    for old_key, old_value in list(_TOP_RESULT_CACHE.items()):
                        if old_value[0] < cutoff:
                            _TOP_RESULT_CACHE.pop(old_key, None)
                    while len(_TOP_RESULT_CACHE) > 256:
                        _TOP_RESULT_CACHE.pop(next(iter(_TOP_RESULT_CACHE)))
        except Exception:
            log.exception("Leaderboard query failed")
            await message.answer("⚠️ Не удалось получить статистику. Проверь подключение PostgreSQL и таблицы активности.")
            return
    if chat_only:
        rows = await filter_current_chat_members(message.chat.id, rows)
        rows = rows[:count]
    if not rows:
        await message.answer(f"📊 Пока нет данных для статистики {labels[period]} среди текущих участников чата. Сообщения учитываются с момента, когда GDE.WTF начал наблюдать чат.")
        return

    # Display names (not usernames) are clickable profile links, like Iris.
    profile_names: dict[int, str] = {}
    if db is not None and chat_only:
        try:
            profiles = await asyncio.to_thread(
                lambda: db.table("bot_member_profiles").select("user_id,display_name")
                .eq("chat_id", message.chat.id).range(0, 999).execute().data or []
            )
            profile_names = {
                int(p.get("user_id") or 0): str(p.get("display_name") or "").strip()
                for p in profiles if str(p.get("display_name") or "").strip()
            }
        except Exception:
            # Existing stats remain available if the optional nickname/profile table is unavailable.
            profile_names = {}
    lines = [f"📊 <b>Статистика по общительным пользователям {labels[period]}</b>", ""]
    for index, row in enumerate(rows, 1):
        uid = int(row.get("user_id") or 0)
        username = str(row.get("username") or "").lstrip("@")
        # Preserve Iris' historical display names for imported baseline users unless
        # the member has explicitly set a custom +ник nickname in this chat.
        display_name = (
            profile_names.get(uid)
            or str(row.get("baseline_name") or "").strip()
            or str(row.get("first_name") or "Участник")
        )
        # A text link to tg://user?id opens the profile but does not create a
        # Telegram mention entity and therefore does not ping the user.
        display = profile_link(uid, display_name, username) if uid > 0 else escape(display_name)
        if period == "month":
            badge = "🔥🔥🔥 " if index <= 5 else ("💥💥 " if index <= 11 else ("⭐️ " if index <= 22 else "⚡️ "))
        elif period == "week":
            badge = "⚡️ " if index <= 2 else ("✨ " if index == 3 else "")
        else:
            badge = ""
        lines.append(f"{badge}{index}. {display} — {int(row.get('messages') or 0):,}".replace(",", " "))
    lines.extend(["", f"Всего сообщений: {total_messages:,}".replace(",", " ")])
    # Telegram message limit is 4096 chars; split defensively.
    chunks: list[str] = []
    current = ""
    for line in lines:
        candidate = (current + "\n" + line) if current else line
        if len(candidate) > 3900 and current:
            chunks.append(current)
            current = line
        else:
            current = candidate
    if current:
        chunks.append(current)
    for chunk in chunks:
        await message.answer(chunk)




# Short-lived nickname cache keeps repeated lookups off PostgreSQL during busy chat bursts.
_CHAT_NICKNAME_CACHE: dict[tuple[int, int], tuple[str, float]] = {}
_CHAT_NICKNAME_CACHE_TTL = 15.0

def _invalidate_chat_nickname_cache(chat_id: int, user_id: int) -> None:
    _CHAT_NICKNAME_CACHE.pop((int(chat_id), int(user_id)), None)

async def _resolve_nickname_lookup_target(message: Message, raw_target: str) -> tuple[int, str] | None:
    if message.reply_to_message and message.reply_to_message.from_user and not raw_target:
        user = message.reply_to_message.from_user
        if not user.is_bot:
            return user.id, (f"@{user.username}" if user.username else user.full_name)
        return None
    if not raw_target:
        user = message.from_user
        return (user.id, f"@{user.username}" if user.username else user.full_name) if user else None

    token = raw_target.strip().split()[0].strip(",;:")
    numeric = re.fullmatch(r"(?i)(?:id\s*[:=]?\s*|tg://user\?id=)?(\d{5,})", token)
    if numeric:
        uid = int(numeric.group(1))
        row = await asyncio.to_thread(db_one, "bot_users", user_id=uid, chat_id=message.chat.id)
        if row:
            username = str(row.get("username") or "").lstrip("@")
            name = f"@{username}" if username else str(row.get("first_name") or f"ID {uid}")
            return uid, name
        # A numeric Telegram ID is still a valid lookup key even if the user
        # has not yet appeared in bot_users; the profile query decides if a nick exists.
        return uid, f"ID {uid}"

    username = token.lstrip("@")
    username = re.sub(r"(?i)^(?:https?://)?t\.me/", "", username).strip("/")
    if re.fullmatch(r"[A-Za-z0-9_]{5,32}", username):
        def find_username() -> dict | None:
            if db is None:
                return None
            # Usernames are chat-scoped: never resolve a nickname from another group.
            # Do not trust username_lower alone: stale/incorrect normalized values
            # can point at another member. Fetch candidates and verify the actual
            # username before accepting any target.
            rows = (db.table("bot_users").select("user_id,username,first_name,username_lower")
                    .eq("chat_id", message.chat.id)
                    .eq("username_lower", username.casefold()).limit(10).execute().data or [])
            for candidate in rows:
                actual = str(candidate.get("username") or "").lstrip("@").casefold()
                if actual == username.casefold():
                    return candidate
            # Compatibility with older rows where username_lower was not populated.
            rows = (db.table("bot_users").select("user_id,username,first_name")
                    .eq("chat_id", message.chat.id).limit(1000).execute().data or [])
            for candidate in rows:
                actual = str(candidate.get("username") or "").lstrip("@").casefold()
                if actual == username.casefold():
                    return candidate
            return None
        try:
            row = await asyncio.to_thread(find_username)
        except Exception:
            log.exception("Nickname target lookup failed chat=%s username=%s", message.chat.id, username)
            row = None
        if row:
            uid = int(row.get("user_id") or 0)
            if uid:
                return uid, f"@{str(row.get('username') or username).lstrip('@')}"
        # An explicit @username must never fall through to fuzzy/recent-name
        # matching: that can silently target a different person.
        if token.startswith("@") or re.match(r"(?i)^(?:https?://)?t\.me/", token):
            return None
    return await resolve_target(message, [token])

async def show_chat_nickname_cmd(message: Message) -> None:
    if not is_group(message):
        await message.answer("Ник участника можно посмотреть внутри группы.")
        return
    if db is None:
        await message.answer("⚠️ База данных сейчас недоступна, не могу проверить ник.")
        return
    raw = (message.text or "").strip()
    match = re.match(r"(?is)^\s*(?:\.дк\s+)?ник(?:\s+(.*))?$", raw)
    target_text = (match.group(1) or "").strip() if match else ""
    target = await _resolve_nickname_lookup_target(message, target_text)
    if not target:
        await message.answer("Укажи участника ответом на его сообщение, через @username или Telegram ID.")
        return
    target_id, target_label = int(target[0]), str(target[1])
    if not await is_current_chat_member(message.chat.id, target_id):
        await message.answer("⛔ Такого участника сейчас нет в этом чате или Telegram не смог подтвердить его участие. Проверь @username/ID.")
        return
    key = (int(message.chat.id), target_id)
    now = time.monotonic()
    cached = _CHAT_NICKNAME_CACHE.get(key)
    nickname = cached[0] if cached and now - cached[1] < _CHAT_NICKNAME_CACHE_TTL else None
    if nickname is None:
        row = await asyncio.to_thread(db_one, "bot_member_profiles", chat_id=message.chat.id, user_id=target_id)
        if row is None:
            await message.answer("⚠️ Не удалось прочитать ник из PostgreSQL. Проверь логи подключения и таблицу bot_member_profiles.")
            return
        nickname = str(row.get("display_name") or "").strip()
        _CHAT_NICKNAME_CACHE[key] = (nickname, time.monotonic())
        if len(_CHAT_NICKNAME_CACHE) > 10000:
            cutoff = time.monotonic() - _CHAT_NICKNAME_CACHE_TTL
            for old_key, (_, stamp) in list(_CHAT_NICKNAME_CACHE.items()):
                if stamp < cutoff:
                    _CHAT_NICKNAME_CACHE.pop(old_key, None)
    if nickname:
        await message.answer(f"🏷 Ник {mention(target_id, target_label)} в этом чате: <b>{escape(nickname)}</b>.")
    else:
        await message.answer(f"🏷 У {mention(target_id, target_label)} нет установленного ника в этом чате.")

@router.message(F.text.regexp(r"(?i)^\s*(?:\.дк\s+)?ник(?:\s|$)"))
async def show_chat_nickname_dispatch(message: Message) -> None:
    await show_chat_nickname_cmd(message)

@router.message(F.text.regexp(r"(?i)^\s*(?:\.дк\s+)?\+ник(?:\s|$)"))
@router.message(F.text.regexp(r"(?i)^\s*(?:\.дк\s+)?/nick(?:\s|$)"))
async def set_chat_nickname_cmd(message: Message) -> None:
    if not is_group(message):
        await message.answer("Никнеймы можно задавать внутри группы.")
        return
    if not message.from_user:
        return
    raw = (message.text or "").strip()
    match = re.match(r"(?is)^\s*(?:\.дк\s+)?(?:\+ник|/nick(?:@\w+)?)(?:\s+(.*))?$", raw)
    rest = (match.group(1) or "").strip() if match else ""
    if not await nickname_rank_allowed(message):
        return

    target: tuple[int, str]
    nickname = rest
    # An explicit target in the command must override a replied-to message.
    # Otherwise "+ник @someone NAME" silently renames the replied-to user.
    parts = rest.split(maxsplit=1)
    first = parts[0] if parts else ""
    # Accept numeric IDs as 123456789, (123456789), id:123456789,
    # or tg://user?id=123456789. Parentheses are just notation, not part of ID.
    normalized_first = first.strip().strip("()")
    explicit_username = (
        first.startswith("@")
        or bool(re.match(r"(?i)^(?:https?://)?t\.me/", first))
    )
    explicit_id = bool(
        re.fullmatch(r"\d{5,}", normalized_first)
        or re.fullmatch(r"(?i)(?:id\s*[:=]?\s*|tg://user\?id=)\d{5,}", normalized_first)
    )
    explicit_target_in_args = explicit_username or explicit_id
    if message.reply_to_message and message.reply_to_message.from_user and not explicit_target_in_args:
        reply_user = message.reply_to_message.from_user
        if reply_user.is_bot:
            await message.answer("Нельзя установить ник боту.")
            return
        target = (reply_user.id, f"@{reply_user.username}" if reply_user.username else reply_user.full_name)
    else:
        is_target_token = explicit_target_in_args
        if is_target_token:
            # Nickname assignment must resolve an explicit username exactly.
            # The generic moderation resolver can fall back to another cached/recent
            # user; that is unsafe here because it can rename the wrong participant.
            if explicit_username:
                resolved = await _resolve_nickname_lookup_target(message, first)
            else:
                # IDs are authoritative: never send them through fuzzy username/name
                # resolution, and accept the documented parenthesized form.
                resolved = await _resolve_nickname_lookup_target(message, normalized_first)
            if not resolved:
                await message.answer(
                    "⛔ Не удалось точно найти участника по этому @username/ID. "
                    "Ник не изменён. Укажи актуальный username или Telegram ID."
                )
                return

            # Safety invariant: an explicit @username must resolve to that exact
            # username, not merely to a cached/recent participant. Never write a
            # nickname if the lookup result cannot prove the requested identity.
            if explicit_username:
                requested_username = (
                    first[1:] if first.startswith("@")
                    else re.sub(r"(?i)^(?:https?://)?t\.me/", "", first).strip("/")
                ).casefold()
                resolved_username = str(resolved[1] or "").strip().lstrip("@").casefold()
                if (
                    not re.fullmatch(r"[a-z0-9_]{5,32}", requested_username)
                    or resolved_username != requested_username
                ):
                    log.error(
                        "Refusing nickname assignment after username mismatch chat=%s actor=%s requested=%s resolved_id=%s resolved_label=%s",
                        message.chat.id, message.from_user.id, first, resolved[0], resolved[1],
                    )
                    await message.answer(
                        "⛔ Не удалось точно найти этого участника по username. Ник не изменён. "
                        "Ответь на сообщение нужного человека или укажи его Telegram ID."
                    )
                    return
            target = resolved
            nickname = parts[1].strip() if len(parts) > 1 else ""
        else:
            target = (message.from_user.id, f"@{message.from_user.username}" if message.from_user.username else message.from_user.full_name)

    # Membership is checked once below, after the final target ID is known.
    # Avoid a duplicate Telegram round-trip, which adds latency and can time out.

    if not nickname:
        await message.answer("Укажи ник: <code>+ник АВЕСОМ</code> или <code>+ник @username АВЕСОМ</code>. Чтобы убрать — <code>-ник</code>.")
        return
    if len(nickname) > 64:
        await message.answer("Ник слишком длинный: максимум 64 символа.")
        return

    target_id = int(target[0])
    if not await is_current_chat_member(message.chat.id, target_id):
        await message.answer("⛔ Такого участника сейчас нет в этом чате или Telegram не смог подтвердить его участие.")
        return
    if explicit_username and explicit_target_in_args:
        # Re-check against Telegram's live member object. A stale/corrupt PostgreSQL
        # username row must never cause another person to receive this nickname.
        try:
            live_member = await bot.get_chat_member(message.chat.id, target_id)
            live_username = str(getattr(live_member.user, "username", "") or "").casefold()
        except Exception as exc:
            log.warning("Cannot verify nickname target against Telegram chat=%s id=%s: %s", message.chat.id, target_id, type(exc).__name__)
            await message.answer("⛔ Telegram не подтвердил username. Ник не изменён; попробуй ответом на сообщение или укажи Telegram ID.")
            return
        if live_username != requested_username:
            log.error("Refusing nickname assignment: Telegram username mismatch chat=%s requested=%s id=%s actual=%s", message.chat.id, requested_username, target_id, live_username)
            await message.answer("⛔ Этот username не принадлежит найденному участнику. Ник не изменён. Ответь на сообщение нужного человека или укажи его Telegram ID.")
            return
    current = await asyncio.to_thread(
        db_one, "bot_member_profiles", chat_id=message.chat.id, user_id=target_id
    ) or {}
    saved = await asyncio.to_thread(db_upsert, "bot_member_profiles", {
        **current, "chat_id": message.chat.id, "user_id": target_id,
        "display_name": nickname, "updated_at": datetime.now(timezone.utc).isoformat(),
    }, "chat_id,user_id")
    if not saved:
        await message.answer("Не удалось сохранить ник. Проверь PostgreSQL и выполни актуальный schema.sql.")
        return
    _invalidate_chat_nickname_cache(message.chat.id, target_id)
    await message.answer(
        f"✅ Ник участника {mention(target_id, target[1])} изменён на <b>{escape(nickname)}</b>. "
        "Он будет показываться в статистике и профиле чата."
    )

@router.message(F.text.regexp(r"(?i)^\s*(?:\.дк\s+)?(?:-ник|/unnick(?:@\w+)?)(?:\s|$)"))
async def clear_chat_nickname_cmd(message: Message) -> None:
    if not is_group(message):
        await message.answer("Никнеймы можно убирать внутри группы.")
        return
    if not message.from_user:
        return
    if not await nickname_rank_allowed(message):
        return

    raw = (message.text or "").strip()
    match = re.match(r"(?is)^\s*(?:\.дк\s+)?(?:-ник|/unnick(?:@\w+)?)(?:\s+(.*))?$", raw)
    rest = (match.group(1) or "").strip() if match else ""
    if message.reply_to_message and message.reply_to_message.from_user:
        reply_user = message.reply_to_message.from_user
        if reply_user.is_bot:
            await message.answer("Нельзя сбросить ник бота.")
            return
        target = (reply_user.id, f"@{reply_user.username}" if reply_user.username else reply_user.full_name)
    elif rest:
        target = await resolve_target(message, rest.split()[:1])
        if not target:
            await message.answer("Не удалось найти участника. Укажи Telegram ID или @username, который бот уже видел в этом чате.")
            return
    else:
        target = (message.from_user.id, f"@{message.from_user.username}" if message.from_user.username else message.from_user.full_name)

    target_id = int(target[0])
    current = await asyncio.to_thread(
        db_one, "bot_member_profiles", chat_id=message.chat.id, user_id=target_id
    ) or {}
    if not str(current.get("display_name") or "").strip():
        await message.answer("У участника нет установленного ника.")
        return
    saved = await asyncio.to_thread(db_upsert, "bot_member_profiles", {
        **current, "chat_id": message.chat.id, "user_id": target_id,
        "display_name": "", "updated_at": datetime.now(timezone.utc).isoformat(),
    }, "chat_id,user_id")
    if saved:
        _invalidate_chat_nickname_cache(message.chat.id, target_id)
    await message.answer(
        f"♻️ Ник сброшен у {mention(target_id, target[1])}. Теперь будет отображаться имя из Telegram."
        if saved else "Не удалось убрать ник. Проверь PostgreSQL."
    )

@router.message(Command("nicks"))
@router.message(F.text.regexp(r"(?i)^\s*(?:\.дк\s+)?[.!/]?(?:ники|никнеймы|все ники|список ников)(?:\s|$)"))
async def list_chat_nicknames_cmd(message: Message) -> None:
    """List custom nicknames only for this exact chat, never across all chats."""
    if not is_group(message):
        await message.answer("📒 Список ников доступен внутри группы.")
        return

    def load_nicknames() -> list[dict]:
        if db is None:
            return []
        profiles: list[dict] = []
        offset = 0
        page_size = 500
        while True:
            page = (
                db.table("bot_member_profiles")
                .select("user_id,display_name")
                .eq("chat_id", message.chat.id)
                .range(offset, offset + page_size - 1)
                .execute()
                .data or []
            )
            profiles.extend(
                row for row in page
                if str(row.get("display_name") or "").strip()
            )
            if len(page) < page_size:
                break
            offset += page_size

        if not profiles:
            return []
        users: dict[int, dict] = {}
        offset = 0
        while True:
            page = (
                db.table("bot_users")
                .select("user_id,first_name,username")
                .eq("chat_id", message.chat.id)
                .range(offset, offset + page_size - 1)
                .execute()
                .data or []
            )
            for row in page:
                try:
                    users[int(row.get("user_id") or 0)] = row
                except (TypeError, ValueError):
                    continue
            if len(page) < page_size:
                break
            offset += page_size
        for profile in profiles:
            try:
                uid = int(profile.get("user_id") or 0)
            except (TypeError, ValueError):
                uid = 0
            profile["_user"] = users.get(uid, {})
        profiles.sort(key=lambda row: str(row.get("display_name") or "").casefold())
        return profiles

    try:
        rows = await asyncio.to_thread(load_nicknames)
    except Exception:
        log.exception("Failed to load chat nicknames chat=%s", message.chat.id)
        await message.answer("⚠️ Не удалось загрузить ники этого чата. Проверь, что в PostgreSQL выполнен актуальный schema.sql.")
        return
    if db is None:
        await message.answer("⚠️ Список ников хранится в PostgreSQL, но база сейчас не настроена.")
        return
    rows = await filter_current_chat_members(message.chat.id, rows)
    if not rows:
        await message.answer("📒 У действующих участников этого чата пока нет установленных ников. Задать: <code>+ник ИМЯ</code>.")
        return

    # Use ordinary HTTPS t.me links for usernames. These are clickable profile
    # links, not Telegram text_mention entities, so they do not ping members.
    # Never use tg://user?id= links in this directory.
    lines = [f"📒 <b>Ники чата</b> · {len(rows)}", ""]
    for index, row in enumerate(rows, 1):
        raw_nick = str(row.get("display_name") or "").strip()
        raw_nick = re.sub(r"(?i)\\n", " ", raw_nick)
        raw_nick = re.sub(r"\s+", " ", raw_nick).strip()
        nick = escape(raw_nick or "Без имени")
        user = row.get("_user") or {}
        username = str(user.get("username") or "").strip().lstrip("@")
        if username and re.fullmatch(r"[A-Za-z0-9_]{5,32}", username):
            # HTTPS profile links are clickable and do not create mention entities.
            linked_nick = f'<a href="https://t.me/{escape(username, quote=True)}">{nick}</a>'
        else:
            # Without a username there is no reliable non-pinging public profile URL.
            linked_nick = nick
        lines.append(f"<b>{index:02}.</b>  {linked_nick}")
    chunks: list[str] = []
    current = ""
    for line in lines:
        candidate = current + "\n" + line if current else line
        if len(candidate) > 3900 and current:
            chunks.append(current)
            current = line
        else:
            current = candidate
    if current:
        chunks.append(current)
    for chunk in chunks:
        await message.answer(chunk)


@router.message(Command("logs"))
@router.message(F.text.regexp(r"(?i)^[.!/]?логи(?:\s|$)"))
async def logs_cmd(message: Message) -> None:
    # In private chat, allow the configured owner to inspect global audit logs.
    if message.chat.type == ChatType.PRIVATE and message.from_user and message.from_user.id == OWNER_ID:
        rows = await asyncio.to_thread(db_rows, "bot_audit", limit=15, order="created_at")
        if not rows:
            await message.answer("📒 Глобальные логи пусты или bot_audit недоступна.")
            return
        lines = ["📒 <b>Глобальные действия</b>"]
        for row in rows:
            created = str(row.get("created_at") or "")
            try:
                created = format_moscow_time(datetime.fromisoformat(created.replace("Z", "+00:00")))
            except Exception:
                pass
            details = (row.get("details") or "—").replace("<", "&lt;").replace(">", "&gt;")[:160]
            lines.append(f"• <code>{created}</code> · {row.get('action','?')} · actor <code>{row.get('actor_id','?')}</code> · target <code>{row.get('target_id') or '—'}</code>\n  {details}")
        await message.answer("\n".join(lines))
        return
    if not await require_admin(message):
        return
    rows = await asyncio.to_thread(db_rows, "bot_audit", limit=10, order="created_at", chat_id=message.chat.id)
    if not rows:
        await message.answer("📒 Логов пока нет.")
        return
    lines = ["📒 <b>Последние действия</b>"]
    for row in rows:
        stamp = (row.get("created_at") or "")[:16].replace("T", " ")
        lines.append(f"• <code>{stamp}</code> — {row.get('action', '?')} → <code>{row.get('target_id') or '—'}</code> {row.get('details') or ''}")
    await message.answer("\n".join(lines))

# ── Integrated moderation stages from moderation.py ──────────────────────────
# Stage A: durable per-chat filter settings and human-readable time/reason parsing.
# Per-chat background refreshes prevent a cache miss from performing a
# synchronous PostgreSQL request on aiogram's event-loop thread.
_CHAT_SETTINGS_REFRESH_TASKS: dict[int, asyncio.Task] = {}

async def _refresh_chat_settings_async(chat_id: int) -> None:
    try:
        row = await asyncio.to_thread(db_one, "bot_chat_settings", chat_id=chat_id)
        lock = _chat_settings_lock(chat_id)
        with lock:
            if row and isinstance(row.get("settings"), dict):
                settings = dict(FILTER_DEFAULTS)
                settings.update(row["settings"])
                _CHAT_SETTINGS_CACHE[chat_id] = settings
            elif chat_id not in _CHAT_SETTINGS_CACHE:
                _CHAT_SETTINGS_CACHE[chat_id] = dict(FILTER_DEFAULTS)
            # On transient DB errors preserve the last known-good settings.
            _CHAT_SETTINGS_CACHE_TIME[chat_id] = time.monotonic()
    except asyncio.CancelledError:
        raise
    except Exception:
        log.exception("Background chat-settings refresh failed for chat=%s", chat_id)
    finally:
        _CHAT_SETTINGS_REFRESH_TASKS.pop(chat_id, None)

def get_chat_settings(chat_id: int, force_refresh: bool = False) -> dict[str, Any]:
    # This function is called by synchronous permission/routing helpers. Never
    # perform network I/O here when running inside the asyncio event loop.
    lock = _chat_settings_lock(chat_id)
    with lock:
        now = time.monotonic()
        cached = _CHAT_SETTINGS_CACHE.get(chat_id)
        cached_at = _CHAT_SETTINGS_CACHE_TIME.get(chat_id, 0.0)
        if not force_refresh and cached is not None and now - cached_at < _CHAT_SETTINGS_CACHE_TTL:
            return dict(cached)

        try:
            loop = asyncio.get_running_loop()
            on_event_loop = loop.is_running()
        except RuntimeError:
            on_event_loop = False

        if on_event_loop:
            # Stale-but-known settings are safer than blocking every command for
            # 100–400ms (or several seconds during a PostgreSQL/network incident).
            if chat_id not in _CHAT_SETTINGS_REFRESH_TASKS:
                task = loop.create_task(_refresh_chat_settings_async(chat_id))
                _CHAT_SETTINGS_REFRESH_TASKS[chat_id] = task
            if cached is not None:
                return dict(cached)
            defaults = dict(FILTER_DEFAULTS)
            _CHAT_SETTINGS_CACHE[chat_id] = defaults
            _CHAT_SETTINGS_CACHE_TIME[chat_id] = now
            return dict(defaults)

        # Outside the event loop (e.g. tests or startup), a synchronous read is safe.
        row = db_one("bot_chat_settings", chat_id=chat_id)
        if row and isinstance(row.get("settings"), dict):
            settings = dict(FILTER_DEFAULTS)
            settings.update(row["settings"])
            _CHAT_SETTINGS_CACHE[chat_id] = dict(settings)
        elif cached is not None:
            settings = dict(cached)
        else:
            settings = dict(FILTER_DEFAULTS)
            _CHAT_SETTINGS_CACHE[chat_id] = dict(settings)
        _CHAT_SETTINGS_CACHE_TIME[chat_id] = time.monotonic()

        if len(_CHAT_SETTINGS_CACHE) > 2000:
            cutoff = time.monotonic() - _CHAT_SETTINGS_CACHE_TTL * 4
            for cached_chat, stamp in list(_CHAT_SETTINGS_CACHE_TIME.items()):
                if stamp < cutoff:
                    _CHAT_SETTINGS_CACHE.pop(cached_chat, None)
                    _CHAT_SETTINGS_CACHE_TIME.pop(cached_chat, None)
                    _CHAT_SETTINGS_LOCKS.pop(cached_chat, None)
        return dict(settings)

def save_chat_settings(chat_id: int, settings: dict[str, Any]) -> None:
    # Update the in-memory state immediately; persist in a worker thread so a
    # slow PostgreSQL response cannot stall commands or other chat updates.
    snapshot = dict(settings)
    _CHAT_SETTINGS_CACHE[chat_id] = snapshot
    _CHAT_SETTINGS_CACHE_TIME[chat_id] = time.monotonic()
    payload = {
        "chat_id": chat_id, "settings": snapshot,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    async def persist() -> None:
        try:
            saved = await asyncio.to_thread(db_upsert, "bot_chat_settings", payload, "chat_id")
            if not saved:
                log.error("Could not persist chat settings chat=%s keys=%s; invalidating cache", chat_id, sorted(snapshot.keys()))
                _CHAT_SETTINGS_CACHE.pop(chat_id, None)
                _CHAT_SETTINGS_CACHE_TIME.pop(chat_id, None)
        except Exception:
            log.exception("Could not persist chat settings chat=%s; invalidating cache", chat_id)
            _CHAT_SETTINGS_CACHE.pop(chat_id, None)
            _CHAT_SETTINGS_CACHE_TIME.pop(chat_id, None)
    try:
        asyncio.get_running_loop().create_task(persist())
    except RuntimeError:
        saved = db_upsert("bot_chat_settings", payload, "chat_id")
        if not saved:
            log.error("Could not persist chat settings outside event loop chat=%s", chat_id)

FILTER_ALIASES = {
    "антиссылка": "antilink", "антилинк": "antilink",
    "антиспам": "antispam", "антиинвайт": "antiinvite", "антивызов": "antiinvite",
    "антимат": "antimat", "антифлуд": "antiflood", "антикапс": "anticaps",
    "антиреклама": "antireklama", "антикрипта": "antikripta",
    "антифишинг": "antifishing", "антиолл": "antiall", "антиалл": "antiall",
    "антибот": "antibot", "антистикер": "antisticker", "антигиф": "antigif",
    "антифото": "antiphoto", "антивидео": "antivideo", "антиголос": "antivoice",
    "антидок": "antidocument", "антидокумент": "antidocument",
}

@router.message(F.text.regexp(r"(?i)^[+-](?:антиссылка|антилинк|антиспам|антиинвайт|антивызов|антимат|антифлуд|антикапс|антиреклама|антикрипта|антифишинг|антиолл|антиалл|антибот|антистикер|антигиф|антифото|антивидео|антиголос|антидок|антидокумент)(?:\s|$)"))
async def filter_toggle_cmd(message: Message) -> None:
    if not await require_real_admin(message):
        return
    parts = (message.text or "").split()
    sign_name = parts[0]
    enabled = sign_name.startswith("+")
    alias = sign_name[1:].lower()
    key = FILTER_ALIASES.get(alias)
    if not key:
        return
    settings = await asyncio.to_thread(get_chat_settings, message.chat.id)
    settings[key] = enabled
    save_chat_settings(message.chat.id, settings)
    await message.answer(f"{'✅ Включён' if enabled else '🛑 Выключен'} фильтр <b>{alias}</b>.")

@router.message(F.text.regexp(r"(?i)^[.!/]?(?:ранг|rank)(?:\s|$)"))
async def rank_cmd(message: Message) -> None:
    parts = (message.text or "").split()
    if len(parts) == 1:
        if not message.from_user:
            return
        current_rank = await asyncio.to_thread(user_rank, message.chat.id, message.from_user.id)
        await message.answer(format_panel(
            "ВАШ РАНГ",
            f"🏅 <b>{current_rank} · {role_name(current_rank)}</b>",
            "Профиль участника",
        ))
        return
    if not await require_real_admin(message):
        return
    target = await resolve_target(message, [] if message.reply_to_message else parts[1:2])
    rank_arg_index = 1 if message.reply_to_message else 2
    if not target or len(parts) <= rank_arg_index or not parts[rank_arg_index].isdigit():
        await message.answer("Формат: ответьте на участника и напишите <code>ранг 1</code> либо <code>ранг @username 1</code>.")
        return
    rank = int(parts[rank_arg_index])
    if rank < 0 or rank > 5:
        await message.answer("Ранг должен быть от 0 до 5.")
        return
    if message.from_user and target[0] == message.from_user.id:
        await message.answer("⛔ Нельзя менять собственный ранг.")
        return
    actor_member = await get_chat_member_cached(bot, message.chat.id, message.from_user.id)
    if actor_member is None and message.from_user.id != OWNER_ID:
        await message.answer("⛔ Не удалось проверить ваши права в Telegram.")
        return
    is_chat_creator = bool(actor_member and actor_member.status == ChatMemberStatus.CREATOR) or message.from_user.id == OWNER_ID
    target_existing, actor_existing = await asyncio.gather(
        asyncio.to_thread(db_one, "bot_users", user_id=target[0], chat_id=message.chat.id),
        asyncio.to_thread(db_one, "bot_users", user_id=message.from_user.id, chat_id=message.chat.id),
    )
    target_existing = target_existing or {}
    actor_existing = actor_existing or {}
    try:
        target_existing_rank = max(0, min(5, int(target_existing.get("rank", 0) or 0)))
    except (TypeError, ValueError):
        target_existing_rank = 0
    try:
        actor_existing_rank = max(0, min(5, int(actor_existing.get("rank", 0) or 0)))
    except (TypeError, ValueError):
        actor_existing_rank = 0
    effective_actor_rank = 5 if is_chat_creator else max(4 if message.from_user.id == OWNER_ID else 3, actor_existing_rank)
    if target[0] == OWNER_ID and message.from_user.id != OWNER_ID:
        await message.answer("⛔ Ранг владельца GDE.WTF защищён от изменений.")
        return
    if target_existing_rank >= 5:
        await message.answer("⛔ Ранг 5 защищён от изменения.")
        return
    if not is_chat_creator and rank >= effective_actor_rank:
        await message.answer("⛔ Вы можете назначать только ранг ниже своего. Ранг 5 может назначать только создатель чата или владелец GDE.WTF.")
        return
    if not is_chat_creator and target_existing_rank >= effective_actor_rank and target_existing_rank > 0:
        await message.answer("⛔ Нельзя менять ранг равного или старшего участника.")
        return
    user = target_existing
    saved = await asyncio.to_thread(db_upsert, "bot_users", {**user, "user_id": target[0], "chat_id": message.chat.id,
        "username": user.get("username"), "first_name": user.get("first_name") or target[1],
        "warns": int(user.get("warns", 0)), "messages": int(user.get("messages", 0)), "rank": rank}, "user_id,chat_id")
    if not saved:
        await message.answer("⚠️ Не удалось сохранить ранг. Проверь подключение PostgreSQL и таблицу bot_users.")
        return
    invalidate_user_rank(message.chat.id, target[0])
    audit(message.chat.id, message.from_user.id, "set_rank", target[0], f"rank={rank}")
    await message.answer(format_panel(
        "РАНГ ОБНОВЛЁН",
        f"👤 Участник: {mention(target[0], target[1])}\n"
        f"Новая роль: <b>{rank} · {role_name(rank)}</b>.",
        "Управление составом · изменение сохранено",
    ))


@router.message(F.text.regexp(r"(?i)^[.!/]?(?:повысить(?:\s*[- ]?\s*ранг)?|повышени(?:е|я|ю|ем|и)|повышай|повышайся|продвинуть|поднять(?:\s+ранг)?|назначить\s+(?:ранг|чин)|присвоить\s+ранг|promote)(?:\s|$)"))
async def promote_rank_cmd(message: Message) -> None:
    if not await require_real_admin(message):
        return
    remainder = re.sub(r"(?i)^[.!/]?(?:повысить(?:\s*[- ]?\s*ранг)?|повышени(?:е|я|ю|ем|и)|повышай|повышайся|продвинуть|поднять(?:\s+ранг)?|назначить\s+(?:ранг|чин)|присвоить\s+ранг|promote)\s*", "", (message.text or "").strip(), count=1).strip()
    tokens = remainder.split()
    explicit = None
    for token in tokens:
        if token.isdigit():
            if not 0 <= int(token) <= 5:
                await message.answer("⛔ Ранг должен быть числом от 0 до 5.")
                return
            explicit = int(token)
            break
    target_args = [token for token in tokens if not (token.isdigit() and explicit is not None and int(token) == explicit)]
    target = await resolve_target(message, target_args)
    if not target:
        await message.answer("Ответьте на сообщение участника: <code>повысить</code> — на один ранг; <code>повысить 4</code> — назначить 4-й ранг.")
        return
    if message.from_user and target[0] == message.from_user.id:
        await message.answer("⛔ Нельзя менять собственный ранг.")
        return
    user, actor_rank_loaded = await asyncio.gather(
        asyncio.to_thread(db_one, "bot_users", user_id=target[0], chat_id=message.chat.id),
        asyncio.to_thread(user_rank, message.chat.id, message.from_user.id if message.from_user else 0),
    )
    user = user or {}
    try:
        current = 5 if target[0] == OWNER_ID else max(0, min(5, int(user.get("rank", 0) or 0)))
    except (TypeError, ValueError):
        current = 0
    new_rank = explicit if explicit is not None else current + 1
    if new_rank <= current:
        await message.answer(f"ℹ️ У участника уже ранг {current} — {role_name(current)}. Для повышения выберите ранг выше.")
        return
    if new_rank > 5:
        await message.answer("ℹ️ Достигнут максимальный ранг: Создатель.")
        return
    actor_is_owner = bool(message.from_user and message.from_user.id == OWNER_ID)
    actor_member = await get_chat_member_cached(bot, message.chat.id, message.from_user.id) if message.from_user else None
    actor_is_creator = bool(actor_member and actor_member.status == ChatMemberStatus.CREATOR)
    target_member = await get_chat_member_cached(bot, message.chat.id, target[0])
    if target_member and target_member.status == ChatMemberStatus.CREATOR:
        await message.answer("⛔ Нельзя изменять ранг создателя Telegram-чата.")
        return
    if new_rank == 5 and not (actor_is_owner or actor_is_creator):
        await message.answer("⛔ Ранг 5 «Создатель» может назначить только создатель чата или владелец GDE.WTF.")
        return
    actor_is_telegram_admin = bool(actor_member and actor_member.status == ChatMemberStatus.ADMINISTRATOR)
    actor_rank = 5 if (actor_is_owner or actor_is_creator) else max(int(actor_rank_loaded or 0), 4 if actor_is_telegram_admin else 0)
    if not (actor_is_owner or actor_is_creator) and (current >= actor_rank or new_rank >= actor_rank):
        await message.answer("⛔ Можно менять только ранг участника ниже своего и назначать ранг строго ниже своего.")
        return
    recent = _RECENT_CHAT_USERS.get((message.chat.id, target[0]))
    recent_username = recent[0] if recent else None
    recent_first_name = recent[1] if recent else None
    fallback_username = target[1][1:] if target[1].startswith("@") else None
    fallback_first_name = target[1][1:] if target[1].startswith("@") else target[1]
    payload = {**user, "user_id": target[0], "chat_id": message.chat.id,
        "username": user.get("username") or recent_username or fallback_username,
        "first_name": user.get("first_name") or recent_first_name or fallback_first_name,
        "warns": int(user.get("warns", 0)), "messages": int(user.get("messages", 0)), "rank": new_rank}
    saved = await asyncio.to_thread(db_upsert, "bot_users", payload, "user_id,chat_id")
    if not saved:
        await message.answer("⚠️ Не удалось сохранить повышение ранга. Проверь подключение PostgreSQL и таблицу bot_users.")
        return
    invalidate_user_rank(message.chat.id, target[0])
    audit(message.chat.id, message.from_user.id if message.from_user else 0, "promote", target[0], f"rank={current}->{new_rank}")
    await message.answer(format_panel(
        "ПОВЫШЕНИЕ РАНГА",
        f"⬆️ Участник: {mention(target[0], target[1])}\n"
        f"Новая роль: <b>{role_name(new_rank)}</b>\n"
        f"Изменение: <code>{current} → {new_rank}</code>.",
        "Управление составом · изменение сохранено",
    ))


@router.message(F.text.regexp(r"(?i)^[.!/]?(?:понизить\s+в\s+должности|снять\s+(?:ранг|чин|админ(?:а|у|ом|е)?|администратор(?:а|у|ом|е)?|модератор(?:а|у|ом|е)?)|убрать\s+(?:ранг|чин)|лишить\s+ранга|понизить(?:\s*[- ]?\s*ранг)?|понижени(?:е|я|ю|ем|и)|понижай|понизь|разжаловать|demote)(?:\s|$)"))
async def demote_rank_cmd(message: Message) -> None:
    if not await require_real_admin(message):
        return
    remainder = re.sub(r"(?i)^[.!/]?(?:понизить\s+в\s+должности|снять\s+(?:ранг|чин|админ(?:а|у|ом|е)?|администратор(?:а|у|ом|е)?|модератор(?:а|у|ом|е)?)|убрать\s+(?:ранг|чин)|лишить\s+ранга|понизить(?:\s*[- ]?\s*ранг)?|понижени(?:е|я|ю|ем|и)|понижай|понизь|разжаловать|demote)\s*", "", (message.text or "").strip(), count=1).strip()
    tokens = remainder.split()
    explicit = None
    for token in tokens:
        if token.isdigit():
            if not 0 <= int(token) <= 5:
                await message.answer("⛔ Ранг должен быть числом от 0 до 5.")
                return
            explicit = int(token)
            break
    target_args = [token for token in tokens if not (token.isdigit() and explicit is not None and int(token) == explicit)]
    target = await resolve_target(message, target_args)
    if not target:
        await message.answer("Ответьте на сообщение участника: <code>понизить</code> — на один ранг; <code>понизить 3</code> — назначить 3-й ранг.")
        return
    if message.from_user and target[0] == message.from_user.id:
        await message.answer("⛔ Нельзя менять собственный ранг.")
        return
    user, actor_rank_loaded = await asyncio.gather(
        asyncio.to_thread(db_one, "bot_users", user_id=target[0], chat_id=message.chat.id),
        asyncio.to_thread(user_rank, message.chat.id, message.from_user.id if message.from_user else 0),
    )
    user = user or {}
    try:
        current = 5 if target[0] == OWNER_ID else max(0, min(5, int(user.get("rank", 0) or 0)))
    except (TypeError, ValueError):
        current = 0
    new_rank = explicit if explicit is not None else current - 1
    if new_rank >= current:
        await message.answer(f"ℹ️ У участника уже ранг {current} — {role_name(current)}. Для понижения выберите ранг ниже.")
        return
    if new_rank < 0:
        await message.answer("ℹ️ Уже минимальный ранг: Участник.")
        return
    actor_is_owner = bool(message.from_user and message.from_user.id == OWNER_ID)
    actor_member = await get_chat_member_cached(bot, message.chat.id, message.from_user.id) if message.from_user else None
    actor_is_creator = bool(actor_member and actor_member.status == ChatMemberStatus.CREATOR)
    target_member = await get_chat_member_cached(bot, message.chat.id, target[0])
    if target_member and target_member.status == ChatMemberStatus.CREATOR:
        await message.answer("⛔ Нельзя изменять ранг создателя Telegram-чата.")
        return
    if current == 5:
        await message.answer("⛔ Ранг 5 защищён от понижения.")
        return
    actor_is_telegram_admin = bool(actor_member and actor_member.status == ChatMemberStatus.ADMINISTRATOR)
    actor_rank = 5 if (actor_is_owner or actor_is_creator) else max(int(actor_rank_loaded or 0), 4 if actor_is_telegram_admin else 0)
    if not (actor_is_owner or actor_is_creator) and (current >= actor_rank or new_rank >= actor_rank):
        await message.answer("⛔ Можно менять только ранг участника ниже своего и назначать ранг строго ниже своего.")
        return
    recent = _RECENT_CHAT_USERS.get((message.chat.id, target[0]))
    recent_username = recent[0] if recent else None
    recent_first_name = recent[1] if recent else None
    fallback_username = target[1][1:] if target[1].startswith("@") else None
    fallback_first_name = target[1][1:] if target[1].startswith("@") else target[1]
    payload = {**user, "user_id": target[0], "chat_id": message.chat.id,
        "username": user.get("username") or recent_username or fallback_username,
        "first_name": user.get("first_name") or recent_first_name or fallback_first_name,
        "warns": int(user.get("warns", 0)), "messages": int(user.get("messages", 0)), "rank": new_rank}
    saved = await asyncio.to_thread(db_upsert, "bot_users", payload, "user_id,chat_id")
    if not saved:
        await message.answer("⚠️ Не удалось сохранить понижение ранга. Проверь подключение PostgreSQL и таблицу bot_users.")
        return
    invalidate_user_rank(message.chat.id, target[0])
    audit(message.chat.id, message.from_user.id if message.from_user else 0, "demote", target[0], f"rank={current}->{new_rank}")
    await message.answer(format_panel(
        "ПОНИЖЕНИЕ РАНГА",
        f"⬇️ Участник: {mention(target[0], target[1])}\n"
        f"Новая роль: <b>{role_name(new_rank)}</b>\n"
        f"Изменение: <code>{current} → {new_rank}</code>.",
        "Управление составом · изменение сохранено",
    ))


@router.message(F.text.regexp(r"(?i)^\.дк(?:\s|$)"))
async def command_rank_rule_cmd(message: Message) -> None:
    if not await require_real_admin(message):
        return
    raw = (message.text or "").strip()
    parts = raw.split()
    if len(parts) == 1:
        settings = await asyncio.to_thread(get_chat_settings, message.chat.id)
        default_rank = int(settings.get("modrank_default", 1) or 1)
        rules = []
        for key, label in (("mute","мут"),("unmute","размут"),("ban","бан"),("unban","разбан"),
                           ("kick","кик"),("warn","варн"),("unwarn","снять варн"),("promote","повысить"),
                           ("demote","понизить"),("purge","очистить"),("delete","удалить сообщения"),
                           ("pin","закрепить"),("unpin","открепить"),("call","калл / сбор")):
            rules.append(f"• {label}: ранг {settings.get('modrank_'+key, default_rank)}")
        await message.answer(
            "<b>🔐 Доступ к командам (.дк)</b>\n"
            f"Общий порог: <b>{default_rank}</b> — {role_name(default_rank)}\n" +
            "\n".join(rules) +
            "\n\nПримеры: <code>.дк мут 2</code>, <code>.дк мутами 3</code>, "
            "<code>.дк снять все варны 4</code>, <code>.дк общий 2</code>."
        )
        return
    if len(parts) == 2 and parts[1].isdigit():
        required = int(parts[1])
        if not 1 <= required <= 5:
            await message.answer("Ранг должен быть от 1 до 5.")
            return
        settings = await asyncio.to_thread(get_chat_settings, message.chat.id)
        settings["modrank_default"] = required
        save_chat_settings(message.chat.id, settings)
        await message.answer(
            f"🔐 Общий порог доступа установлен: <b>{required} — {role_name(required)}</b>. "
            "Индивидуальные правила команд имеют приоритет."
        )
        return
    if len(parts) < 3:
        await message.answer("Формат: <code>.дк 3</code> или <code>.дк мутами 2</code>. Ранг — от 1 до 5.")
        return
    try:
        required = int(parts[-1])
    except ValueError:
        required = 0
    if not 1 <= required <= 5:
        await message.answer("Последним аргументом укажи ранг от 1 до 5.")
        return
    command_phrase = " ".join(parts[1:-1]).lower().replace("ё", "е")
    command_phrase = re.sub(r"^[+\-]+", "", command_phrase).strip()
    command_phrase = re.sub(r"[\W_]+", " ", command_phrase, flags=re.UNICODE).strip()
    exact_aliases = {
        "мут":"mute", "замут":"mute", "замутить":"mute", "замуть":"mute", "дать мут":"mute", "выдать мут":"mute",
        "размут":"unmute", "анмут":"unmute", "унмут":"unmute", "снять мут":"unmute", "снять муту":"unmute",
        "убрать мут":"unmute", "убрать муту":"unmute", "снятьмут":"unmute",
        "бан":"ban", "бана":"ban", "бану":"ban", "баном":"ban", "бане":"ban", "баны":"ban", "банами":"ban", "банов":"ban", "банах":"ban",
        "забанить":"ban", "забань":"ban", "забаньте":"ban", "забанили":"ban", "дать бан":"ban", "выдать бан":"ban", "выдать баны":"ban", "за баны":"ban", "за бан":"ban",
        "разбан":"unban", "разбана":"unban", "разбану":"unban", "разбаном":"unban", "разбанить":"unban", "разбаньте":"unban", "снять бан":"unban", "снять баны":"unban", "убрать бан":"unban", "убрать баны":"unban",
        "кик":"kick", "кикнуть":"kick", "выгнать":"kick", "исключить":"kick",
        "варн":"warn", "варны":"warn", "варнами":"warn", "варнов":"warn", "предупреждение":"warn",
        "предупреждения":"warn", "предупредить":"warn", "дать варн":"warn", "выдать варн":"warn",
        "снять варн":"unwarn", "снять варны":"unwarn", "снять все варны":"unwarn", "убрать варн":"unwarn",
        "убрать варны":"unwarn", "удалить варн":"unwarn", "удалить варны":"unwarn",
        "снять предупреждение":"unwarn", "снять предупреждения":"unwarn", "убрать предупреждение":"unwarn",
        "анварн":"unwarn", "повысить":"promote", "повышать":"promote", "повышение":"promote",
        "повысить ранг":"promote", "повысить рангом":"promote", "повыситьранг":"promote",
        "повысить ранг участника":"promote", "повысить пользователя":"promote", "повышай":"promote",
        "продвинуть":"promote", "назначить ранг":"promote",
        "понизить":"demote", "понижать":"demote", "понижение":"demote", "понизить ранг":"demote",
        "понизитьранг":"demote", "понизить ранг участника":"demote", "понизить пользователя":"demote",
        "понижай":"demote", "понизь":"demote",
        "очистить":"purge", "очистка":"purge", "удалить последние сообщения":"purge",
        "смс":"delete", "сообщение":"delete", "сообщения":"delete", "удалить сообщения":"delete",
        "пин":"pin", "пинить":"pin", "пинь":"pin", "пиньте":"pin", "пином":"pin", "пина":"pin", "пину":"pin", "пины":"pin", "пинами":"pin", "закрепить":"pin", "закрепи":"pin", "закрепите":"pin", "закрепление":"pin", "закрепом":"pin", "закреп":"pin",
        "анпин":"unpin", "анпинить":"unpin", "открепить":"unpin", "открепи":"unpin", "открепите":"unpin", "снять закреп":"unpin", "снять закрепление":"unpin", "открепление":"unpin",
        "калл":"call", "каллить":"call", "каллом":"call", "каллу":"call", "калла":"call", "каллы":"call", "каллами":"call", "колл":"call", "коллом":"call", "коллы":"call", "коллами":"call", "call":"call", "calling":"call", "сбор":"call", "сбора":"call", "сбору":"call", "сбором":"call", "сборе":"call", "сборы":"call", "сборами":"call", "созыв":"call", "созыва":"call", "созвать":"call", "вызов":"call", "вызова":"call", "вызовом":"call", "вызовы":"call", "общий сбор":"call", "вызов участников":"call",
        "ник":"nick", "ники":"nick", "никнейм":"nick", "никнеймы":"nick", "установка ника":"nick", "поставить ник":"nick", "смена ника":"nick",
        "общий":"__default__", "общий доступ":"__default__", "все команды":"__default__",
    }
    key = exact_aliases.get(command_phrase)
    if key is None:
        tokens = command_phrase.split()
        # Resolve grammatical forms by stable stems, while preferring the longest intent.
        if any(t.startswith(("размут", "анмут", "унмут", "снят", "снять", "убрат", "убрать", "отключ")) for t in tokens) and any(t.startswith("мут") for t in tokens):
            key = "unmute"
        elif any(t.startswith(("мут", "замут")) for t in tokens):
            key = "mute"
        elif any(t.startswith(("разбан", "снят", "снять", "убрат", "убрать", "отмен")) for t in tokens) and any(t.startswith("бан") for t in tokens):
            key = "unban"
        elif any(t.startswith(("бан", "забан", "выдан")) for t in tokens):
            key = "ban"
        elif any(t.startswith(("кик", "выгна", "исключ")) for t in tokens):
            key = "kick"
        elif any(t.startswith(("снят", "убрат", "удал", "анварн")) for t in tokens) and any(t.startswith(("варн", "предупрежд")) for t in tokens):
            key = "unwarn"
        elif any(t.startswith(("варн", "предупрежд")) for t in tokens):
            key = "warn"
        elif any(t.startswith(("повыс", "повыш", "продвин", "назнач")) for t in tokens):
            key = "promote"
        elif any(t.startswith(("пониз", "пониж")) for t in tokens):
            key = "demote"
        elif any(t.startswith(("очист", "удален")) for t in tokens):
            key = "purge"
        elif any(t.startswith(("смс", "сообщен", "удал")) for t in tokens):
            key = "delete"
        elif any(t.startswith(("анпин", "откреп", "снят")) for t in tokens) and any(t.startswith(("пин", "закреп")) for t in tokens):
            key = "unpin"
        elif any(t.startswith(("калл", "колл", "call", "сбор", "созыв", "вызов")) for t in tokens):
            key = "call"
        elif any(t.startswith(("пин", "закреп")) for t in tokens):
            key = "pin"
    if key == "__default__":
        settings = await asyncio.to_thread(get_chat_settings, message.chat.id)
        settings["modrank_default"] = required
        save_chat_settings(message.chat.id, settings)
        await message.answer(f"🔐 Общий порог доступа установлен: <b>{required} — {role_name(required)}</b>.")
        return
    if key is None:
        first_token = command_phrase.split()[0] if command_phrase.split() else "unknown"
        key = "cmd_" + re.sub(r"[^a-zа-яё0-9]+", "_", first_token).strip("_")
    if key not in {"mute","unmute","ban","unban","kick","warn","unwarn","promote","demote","purge","delete","pin","unpin","call","nick"} and not key.startswith("cmd_"):
        await message.answer(
            "Не удалось распознать команду. Склонения поддерживаются.\n"
            "Примеры: <code>.дк мутами 2</code>, <code>.дк за баны 4</code>, "
            "<code>.дк снять все предупреждения 3</code>, <code>.дк повысить рангом 2</code>, <code>.дк калл 4</code>."
        )
        return
    settings = await asyncio.to_thread(get_chat_settings, message.chat.id)
    settings[f"modrank_{key}"] = required
    save_chat_settings(message.chat.id, settings)
    await message.answer(
        f"🔐 Для команды <b>{escape(command_phrase)}</b> теперь нужен ранг "
        f"<b>{required} — {role_name(required)}</b>."
    )

@router.message(F.text.regexp(r"(?i)^[.!/]?(?:настройки фильтров|фильтры|filters)(?:\s|$)"))
async def filters_status_cmd(message: Message) -> None:
    settings = await asyncio.to_thread(get_chat_settings, message.chat.id)
    enabled = [name for name, key in FILTER_ALIASES.items() if settings.get(key)]
    await message.answer("🛡 <b>Фильтры чата</b>\n" + ("\n".join(f"• {name}: включён" for name in sorted(set(enabled))) if enabled else "Нет включённых фильтров.") + "\n\nВкл: <code>+антиссылка</code>; выкл: <code>-антиссылка</code>.")

@router.message(Command("settrigger"))
async def set_trigger_cmd(message: Message) -> None:
    if not await require_real_admin(message):
        return
    parts = args_after_command(message)
    if len(parts) < 2 or parts[0] not in {"3", "5", "7", "10"} or parts[1] not in {"mute", "ban", "off"}:
        await message.answer("Формат: <code>/settrigger 3 mute 1ч</code>, <code>/settrigger 7 ban</code> или <code>/settrigger 5 off</code>.")
        return
    threshold, action = parts[0], parts[1]
    if action == "mute" and len(parts) < 3:
        await message.answer("Для триггера mute укажи срок, например <code>/settrigger 3 mute 1ч</code>.")
        return
    settings = await asyncio.to_thread(get_chat_settings, message.chat.id)
    settings[f"warn_{threshold}_action"] = "off" if action == "off" else action
    if action != "off" and len(parts) >= 3:
        settings[f"warn_{threshold}_time"] = " ".join(parts[2:])
    save_chat_settings(message.chat.id, settings)
    await message.answer(f"✅ Триггер {threshold} варнов обновлён: {action}.")

@router.message(Command("filteraction"))
@router.message(F.text.regexp(r"(?i)^\s*(?:фильтрдействие|антиспам действие)(?:\s|$)"))
async def filter_action_cmd(message: Message) -> None:
    if not await require_real_admin(message):
        return
    raw = (message.text or "").strip()
    value = re.sub(
        r"(?i)^\s*(?:/filteraction(?:@\\w+)?|[.!/]?(?:фильтрдействие|антиспам действие))\s*",
        "", raw,
    ).strip().casefold()
    aliases = {
        "monitor": "monitor", "наблюдение": "monitor", "только лог": "monitor",
        "delete": "delete", "удалять": "delete", "удаление": "delete",
        "mute": "mute", "мут": "mute", "мутить": "mute",
    }
    action = aliases.get(value)
    if action is None:
        await message.answer(
            "Формат: <code>фильтрдействие monitor</code>, <code>фильтрдействие delete</code> "
            "или <code>фильтрдействие mute</code>. По умолчанию стоит monitor."
        )
        return
    settings = await asyncio.to_thread(get_chat_settings, message.chat.id, True)
    settings["filter_action"] = action
    saved = await asyncio.to_thread(db_upsert, "bot_chat_settings", {
        "chat_id": message.chat.id, "settings": dict(settings),
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }, "chat_id")
    if not saved:
        await message.answer("⚠️ Не удалось сохранить настройку в PostgreSQL; действие фильтра не изменено.")
        return
    _CHAT_SETTINGS_CACHE[message.chat.id] = dict(settings)
    _CHAT_SETTINGS_CACHE_TIME[message.chat.id] = time.monotonic()
    audit(message.chat.id, message.from_user.id if message.from_user else 0,
          "filter_action_changed", details=f"action={action}")
    labels = {"monitor": "только журналировать", "delete": "удалять обнаруженные сообщения", "mute": "выдавать временный мут"}
    await message.answer(f"✅ Действие антиспама: <b>{labels[action]}</b>.")


async def apply_configured_filter_action(message: Message, settings: dict[str, Any], reason: str) -> None:
    action = str(settings.get("filter_action") or "monitor").casefold()
    if action not in {"delete", "mute"} or not message.from_user:
        return
    try:
        member = await get_chat_member_cached(bot, message.chat.id, message.from_user.id)
        if member is None:
            log.warning("Skipped configured filter action because Telegram member status could not be verified chat=%s user=%s",
                        message.chat.id, message.from_user.id)
            return
        if member.status in (ChatMemberStatus.CREATOR, ChatMemberStatus.ADMINISTRATOR):
            log.info("Skipped configured filter action for Telegram admin chat=%s user=%s action=%s",
                     message.chat.id, message.from_user.id, action)
            return
        if action == "delete":
            await message.delete()
            audit(message.chat.id, 0, "spam_deleted", message.from_user.id,
                  f"reason={reason}; message_id={message.message_id}")
            return
        minutes = max(1, min(60, int(settings.get("filter_mute_minutes", 10) or 10)))
        await bot.restrict_chat_member(
            message.chat.id, message.from_user.id,
            permissions=ChatPermissions(
                can_send_messages=False, can_send_audios=False, can_send_documents=False,
                can_send_photos=False, can_send_videos=False, can_send_video_notes=False,
                can_send_voice_notes=False, can_send_polls=False, can_send_other_messages=False,
                can_add_web_page_previews=False,
            ),
            until_date=datetime.now(timezone.utc) + timedelta(minutes=minutes),
        )
        audit(message.chat.id, 0, "spam_muted", message.from_user.id,
              f"reason={reason}; minutes={minutes}; message_id={message.message_id}")
    except Exception:
        log.exception("Configured anti-spam action failed chat=%s user=%s action=%s reason=%s",
                      message.chat.id, message.from_user.id, action, reason)


@router.message(Command("premium", "pear_premium"))
@router.message(F.text.regexp(r"(?i)^\s*(?:премиум|pear premium)(?:\s|$)"))
async def premium_cmd(message: Message) -> None:
    """Chat-level GDE.WTF Premium switch managed by the bot owner/operators."""
    raw = (message.text or "").strip()
    parts = raw.split()
    action = parts[1].lower() if len(parts) > 1 else "info"
    settings = await asyncio.to_thread(get_chat_settings, message.chat.id)
    enabled = bool(settings.get("pear_premium", False))

    if action in {"on", "вкл", "включить", "активировать", "enable"}:
        if not await _owner_or_operator(message):
            return
        settings["pear_premium"] = True
        save_chat_settings(message.chat.id, settings)
        audit(message.chat.id, message.from_user.id if message.from_user else 0,
              "premium_enable", None, "GDE.WTF Premium enabled")
        await message.answer(
            "💎 <b>GDE.WTF Premium активирован для этого чата!</b>\n\n"
            "Сохранена премиум-отметка чата и включён расширенный статус модерации.\n"
            "Настройки сохраняются в PostgreSQL, если таблица bot_chat_settings настроена."
        )
        return
    if action in {"off", "выкл", "выключить", "отключить", "disable"}:
        if not await _owner_or_operator(message):
            return
        settings["pear_premium"] = False
        save_chat_settings(message.chat.id, settings)
        audit(message.chat.id, message.from_user.id if message.from_user else 0,
              "premium_disable", None, "GDE.WTF Premium disabled")
        await message.answer("💠 GDE.WTF Premium отключён для этого чата.")
        return
    if action != "info":
        await message.answer("Формат: <code>/premium</code>, <code>/premium on</code> или <code>/premium off</code>.")
        return
    status = "🟢 активен" if enabled else "⚪ не активирован"
    await message.answer(
        "💎 <b>GDE.WTF Premium</b>\n"
        f"Статус этого чата: <b>{status}</b>.\n\n"
        "Это служебная функция GDE.WTF для управления возможностями чата, а не платная подписка.\n"
        "Овнер/оператор: <code>/premium on</code> — включить; <code>/premium off</code> — отключить."
    )


async def auto_moderation_filters(message: Message) -> None:
    """Detect configured spam rules; penalties stay off unless a real admin opts in."""
    if not message.from_user or message.from_user.is_bot or not is_group(message):
        return
    await track_activity(message)
    text_value = message.text or message.caption or ""
    if not text_value or re.match(r"^\s*(?:[/!.+-])", text_value):
        return
    if message.from_user.id == OWNER_ID:
        return

    # Hot path: read settings from memory first. Most chats have every automatic
    # filter disabled, so ordinary messages should not create worker-thread jobs
    # or query the trusted-user table at all.
    now = time.monotonic()
    cached_settings = _CHAT_SETTINGS_CACHE.get(message.chat.id)
    cached_at = _CHAT_SETTINGS_CACHE_TIME.get(message.chat.id, 0.0)
    if cached_settings is not None and now - cached_at < _CHAT_SETTINGS_CACHE_TTL:
        settings = dict(cached_settings)
    else:
        try:
            settings = await asyncio.to_thread(get_chat_settings, message.chat.id)
        except Exception:
            log.exception("Could not load monitor-only filter settings chat=%s", message.chat.id)
            return

    active_filter_keys = (
        "antispam", "antiflood", "antiinvite", "antilink", "antifishing",
        "antimat", "antireklama", "antikripta", "antiall", "anticaps",
    )
    if not any(settings.get(flag) for flag in active_filter_keys):
        return

    # Trusted-user lookup is needed only when at least one automatic filter is enabled.
    if await asyncio.to_thread(_is_trusted_user, message.chat.id, message.from_user.id):
        return

    key = (message.chat.id, message.from_user.id)
    normalized = re.sub(r"[^\w\s]", " ", text_value.lower(), flags=re.UNICODE)
    normalized = re.sub(r"\s+", " ", normalized).strip()
    reason = None

    if settings.get("antispam") and len(normalized) >= 12:
        history = _SPAM_HISTORY[key]
        while history and now - history[0][0] > 25:
            history.popleft()
        similar_count = 1
        for _stamp, old_text, _old_id in history:
            if old_text == normalized:
                similar_count += 1
            elif len(normalized) >= 24 and len(old_text) >= 24:
                try:
                    if difflib.SequenceMatcher(None, normalized, old_text).ratio() >= 0.94:
                        similar_count += 1
                except Exception:
                    pass
        history.append((now, normalized[:1000], message.message_id))
        if similar_count >= 3:
            reason = f"повторяющиеся/похожие сообщения: {similar_count} за 25 секунд"

    if settings.get("antiflood") and not reason:
        times = _FLOOD_TIMES[key]
        times.append(now)
        window = max(3, min(60, int(settings.get("flood_window", 10))))
        while times and now - times[0] > window:
            times.popleft()
        limit = max(8, min(30, int(settings.get("flood_limit", 8))))
        if len(times) >= limit:
            reason = f"возможный флуд: {len(times)} сообщений за {window} секунд"
            times.clear()

    if not reason and text_value:
        if settings.get("antiinvite") and INVITE_RE.search(text_value):
            reason = "пригласительная ссылка"
        elif settings.get("antilink") and URL_RE.search(text_value):
            reason = "ссылка"
        elif settings.get("antifishing") and FISHING_RE.search(text_value):
            reason = "подозрительная ссылка"
        elif settings.get("antimat") and any(word in text_value.lower() for word in BAD_WORDS):
            reason = "слова из фильтра антимата"
        elif settings.get("antireklama") and any(word in text_value.lower() for word in AD_WORDS):
            reason = "совпадение с фильтром рекламы"
        elif settings.get("antikripta") and any(word in text_value.lower() for word in ("bitcoin", "btc", "ethereum", "usdt", "крипта", "binance", "bybit", "кошелёк", "wallet")):
            reason = "совпадение с фильтром крипторекламы"
        elif settings.get("antiall") and re.search(r"@(all|everyone|here)\b", text_value, re.I):
            reason = "массовое упоминание"
        elif settings.get("anticaps"):
            letters = [c for c in text_value if c.isalpha()]
            if len(letters) >= 20 and sum(c.isupper() for c in letters) / len(letters) * 100 >= int(settings.get("caps_percent", 70)):
                reason = "чрезмерный капс"

    if not reason:
        return
    notice_key = (message.chat.id, message.from_user.id)
    last_notice = _SPAM_LAST.get(notice_key)
    if last_notice and now - last_notice[1] < 30:
        return
    _SPAM_LAST[notice_key] = (reason, now)
    audit(message.chat.id, 0, "spam_detected", message.from_user.id,
          f"monitor_only; reason={reason}; message_id={message.message_id}")
    log.info("Spam signal chat=%s user=%s reason=%s message=%s action=%s",
             message.chat.id, message.from_user.id, reason, message.message_id,
             settings.get("filter_action", "monitor"))
    # Penalties are disabled by default and run only after a real-admin explicitly configures them.
    await apply_configured_filter_action(message, settings, reason)

# Important: the old track_activity catch-all handler was registered before
# moderation and consumed ordinary group updates. Register it last so command
# handlers and automatic filters can actually run first.
# ── GDE.WTF moderation stage: history, reports, appeals, settings, rights, raid ──
# State is per chat; durable settings and case records are stored in PostgreSQL.
@router.message(Command("history"))
@router.message(F.text.regexp(r"(?i)^\s*(?:история наказаний|нарушения)(?:\s|$)"))
async def moderation_history_cmd(message: Message) -> None:
    if not await require_admin(message):
        return
    args = args_after_command(message)
    target_id = None
    if message.reply_to_message and message.reply_to_message.from_user:
        target_id = message.reply_to_message.from_user.id
    else:
        target_match = re.search(r"(?i)(?:история\s+наказаний|нарушения|/history)\s+(\d{4,})", message.text or "")
        if target_match:
            target_id = int(target_match.group(1))
        elif args and args[0].isdigit():
            target_id = int(args[0])
    rows = await asyncio.to_thread(db_rows, "bot_audit", limit=200, order="created_at", chat_id=message.chat.id)
    if target_id is not None:
        rows = [r for r in rows if int(r.get("target_id") or 0) == target_id]
    action_set = {"mute", "unmute", "ban", "unban", "kick", "warn", "clearwarns", "purge", "purge_recent", "delete"}
    rows = [r for r in rows if str(r.get("action", "")).lower() in action_set]
    if not rows:
        await message.answer("📜 История наказаний не найдена (или таблица bot_audit ещё не создана).")
        return
    lines = []
    for row in rows[:15]:
        stamp = str(row.get("created_at") or "время неизвестно")
        try:
            dt = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            stamp = format_moscow_time(dt)
        except Exception:
            pass
        details = str(row.get("details") or "—").replace("<", "&lt;").replace(">", "&gt;")[:100]
        lines.append(f"• <code>{stamp}</code> · <b>{row.get('action','?')}</b> · модератор <code>{row.get('actor_id','?')}</code> · цель <code>{row.get('target_id') or '—'}</code>\n  {details}")
    await message.answer("<b>📜 История наказаний</b>\n" + "\n".join(lines))

@router.message(Command("auditlog"))
@router.message(F.text.regexp(r"(?i)^\s*аудит(?:\s|$)"))
async def audit_search_cmd(message: Message) -> None:
    if not await require_admin(message):
        return
    args = args_after_command(message)
    moderator_id = int(args[0]) if args and args[0].isdigit() else None
    hours = int(args[1]) if len(args) > 1 and args[1].isdigit() else 24
    hours = max(1, min(hours, 720))
    cutoff = datetime.now(timezone.utc) - timedelta(hours=hours)
    rows = await asyncio.to_thread(db_rows, "bot_audit", limit=200, order="created_at", chat_id=message.chat.id)
    result = []
    for row in rows:
        if moderator_id is not None and int(row.get("actor_id") or 0) != moderator_id:
            continue
        try:
            stamp = datetime.fromisoformat(str(row.get("created_at", "")).replace("Z", "+00:00"))
            if stamp.tzinfo is None:
                stamp = stamp.replace(tzinfo=timezone.utc)
            if stamp < cutoff:
                continue
        except Exception:
            continue
        result.append(row)
    if not result:
        await message.answer(f"🔎 За последние {hours} ч записей не найдено.")
        return
    lines = []
    for row in result[:15]:
        stamp = str(row.get("created_at") or "—")
        try:
            stamp = format_moscow_time(datetime.fromisoformat(stamp.replace("Z", "+00:00")))
        except Exception:
            pass
        detail = str(row.get("details") or "—").replace("<", "&lt;").replace(">", "&gt;")[:90]
        lines.append(f"• <code>{stamp}</code> · {row.get('action','?')} · модератор <code>{row.get('actor_id','?')}</code> · цель <code>{row.get('target_id') or '—'}</code> · {detail}")
    await message.answer("<b>🔎 Аудит действий</b>\n" + "\n".join(lines))

@router.message(Command("report", "жалоба", "репорт"))
@router.message(F.text.regexp(r"(?i)^\s*(?:жалоба|репорт)\s+\S"))
async def submit_report_cmd(message: Message) -> None:
    if not message.from_user:
        return
    body = " ".join(args_after_command(message)).strip()
    target_id = message.reply_to_message.from_user.id if message.reply_to_message and message.reply_to_message.from_user else None
    if not body and target_id is None:
        await message.answer("Использование: <code>репорт описание</code> или ответьте на сообщение командой <code>репорт причина</code>.")
        return
    payload = {
        "chat_id": message.chat.id, "user_id": message.from_user.id,
        "target_id": target_id, "body": (body or "Жалоба на сообщение в ответе")[:2000],
        "status": "open", "created_at": datetime.now(timezone.utc).isoformat(),
    }
    row = await asyncio.to_thread(db_insert, "bot_reports", payload)
    if row:
        audit(message.chat.id, message.from_user.id, "report_created", target_id, f"report_id={row.get('id')}")
        await message.answer(f"📨 Жалоба принята. Номер: <code>{row.get('id','создан')}</code>.")
    else:
        await message.answer("Не удалось сохранить жалобу. Проверьте таблицу bot_reports из schema.sql.")

@router.message(Command("appeal", "апелляция"))
@router.message(F.text.regexp(r"(?i)^\s*апелляция\s+\S"))
async def submit_appeal_cmd(message: Message) -> None:
    if not message.from_user:
        return
    body = " ".join(args_after_command(message)).strip()
    if not body:
        await message.answer("Использование: <code>апелляция Прошу пересмотреть наказание</code>.")
        return
    row = await asyncio.to_thread(db_insert, "bot_appeals", {
        "chat_id": message.chat.id, "user_id": message.from_user.id,
        "body": body[:2000], "status": "open",
        "created_at": datetime.now(timezone.utc).isoformat(),
    })
    if row:
        audit(message.chat.id, message.from_user.id, "appeal_created", message.from_user.id, f"appeal_id={row.get('id')}")
        await message.answer(f"📨 Апелляция отправлена администрации. Номер: <code>{row.get('id','создан')}</code>.")
    else:
        await message.answer("Не удалось сохранить апелляцию. Проверьте таблицу bot_appeals из schema.sql.")

@router.message(Command("reports", "жалобы"))
@router.message(F.text.regexp(r"(?i)^\s*жалобы\s*$"))
async def list_reports_cmd(message: Message) -> None:
    if not await require_admin(message):
        return
    rows = await asyncio.to_thread(db_rows, "bot_reports", limit=20, order="created_at", chat_id=message.chat.id, status="open")
    if not rows:
        await message.answer("📭 Открытых жалоб нет или таблица bot_reports не настроена.")
        return
    lines = [f"• #{r.get('id')} · от <code>{r.get('user_id')}</code> · цель <code>{r.get('target_id') or '—'}</code>\n  {str(r.get('body',''))[:180]}" for r in rows]
    await message.answer("<b>📨 Открытые жалобы</b>\n" + "\n".join(lines) + "\n\nЗакрыть: <code>/closereport ID причина</code>")

@router.message(Command("appeals", "апелляции"))
@router.message(F.text.regexp(r"(?i)^\s*апелляции\s*$"))
async def list_appeals_cmd(message: Message) -> None:
    if not await require_admin(message):
        return
    rows = await asyncio.to_thread(db_rows, "bot_appeals", limit=20, order="created_at", chat_id=message.chat.id, status="open")
    if not rows:
        await message.answer("📭 Открытых апелляций нет или таблица bot_appeals не настроена.")
        return
    lines = [f"• #{r.get('id')} · пользователь <code>{r.get('user_id')}</code>\n  {str(r.get('body',''))[:180]}" for r in rows]
    await message.answer("<b>📨 Открытые апелляции</b>\n" + "\n".join(lines) + "\n\nЗакрыть: <code>/closeappeal ID причина</code>")

async def close_case(message: Message, table: str, action: str) -> None:
    if not await require_admin(message):
        return
    text_value = (message.text or "").strip()
    phrase = r"(?:/close(?:report|appeal)|закрыть\s+(?:жалобу|апелляцию)|закрыть(?:жалобу|апелляцию))"
    match = re.match(rf"(?is)^\s*{phrase}\s+(\d+)\s+(.+)$", text_value)
    if not match:
        args = args_after_command(message)
        if len(args) < 2 or not args[0].isdigit():
            await message.answer("Формат: <code>/closereport ID причина</code> или <code>закрыть жалобу ID причина</code>.")
            return
        case_id, reason = int(args[0]), " ".join(args[1:])[:500]
    else:
        case_id, reason = int(match.group(1)), match.group(2).strip()[:500]
    # PostgreSQL helper intentionally limits updates to a single matching row.
    if db is None:
        await message.answer("База данных недоступна.")
        return
    def _close_case_sync() -> bool:
        # PostgreSQL Python client is synchronous. Keep the HTTP request off the
        # event loop so a slow DB response cannot freeze all chat updates.
        result = db.table(table).update({
            "status": "closed", "closed_by": message.from_user.id,
            "closed_reason": reason, "closed_at": datetime.now(timezone.utc).isoformat(),
        }).eq("id", case_id).eq("chat_id", message.chat.id).eq("status", "open").execute()
        return bool(result.data)

    try:
        closed = await asyncio.to_thread(_close_case_sync)
        if not closed:
            await message.answer("Открытая запись с таким ID в этом чате не найдена.")
            return
        audit(message.chat.id, message.from_user.id, action, None, f"id={case_id}; reason={reason}")
        await message.answer(f"✅ Обращение #{case_id} закрыто. Причина: {reason}")
    except Exception as exc:
        await safe_error(message, exc)

@router.message(Command("closereport", "закрытьжалобу"))
@router.message(F.text.regexp(r"(?i)^\s*закрыть жалобу(?:\s|$)"))
async def close_report_cmd(message: Message) -> None:
    await close_case(message, "bot_reports", "report_closed")

@router.message(Command("closeappeal", "закрытьапелляцию"))
@router.message(F.text.regexp(r"(?i)^\s*закрыть апелляцию(?:\s|$)"))
async def close_appeal_cmd(message: Message) -> None:
    await close_case(message, "bot_appeals", "appeal_closed")

@router.message(Command("antiflood"))
@router.message(F.text.regexp(r"(?i)^\s*антифлуд(?:\s|$)"))
async def configure_antiflood_cmd(message: Message) -> None:
    if not await require_real_admin(message):
        return
    args = args_after_command(message)
    settings = await asyncio.to_thread(get_chat_settings, message.chat.id)
    if args and args[0].lower() in ("вкл", "on", "включить"):
        settings["antiflood"] = True
    elif args and args[0].lower() in ("выкл", "off", "выключить"):
        settings["antiflood"] = False
    elif len(args) >= 2 and args[0].isdigit() and args[1].isdigit():
        settings["flood_limit"] = max(3, min(20, int(args[0])))
        settings["flood_window"] = max(2, min(60, int(args[1])))
        settings["antiflood"] = True
    elif not args:
        await message.answer(f"Антифлуд: {'вкл' if settings.get('antiflood') else 'выкл'}; лимит {settings.get('flood_limit',5)} сообщений за {settings.get('flood_window',10)} сек.\nПример: <code>антифлуд 5 10</code>, <code>антифлуд вкл</code>, <code>антифлуд выкл</code>.")
        return
    else:
        await message.answer("Формат: <code>антифлуд 5 10</code> или <code>антифлуд вкл/выкл</code>.")
        return
    save_chat_settings(message.chat.id, settings)
    audit(message.chat.id, message.from_user.id, "antiflood_settings", details=f"enabled={settings['antiflood']}; limit={settings.get('flood_limit')}; window={settings.get('flood_window')}")
    await message.answer(f"✅ Антифлуд {'включён' if settings['antiflood'] else 'выключен'}. Лимит: {settings.get('flood_limit',5)} за {settings.get('flood_window',10)} сек.")

@router.message(Command("antispam"))
@router.message(F.text.regexp(r"(?i)^\s*антиспам(?:\s|$)"))
async def configure_antispam_cmd(message: Message) -> None:
    if not await require_real_admin(message):
        return
    args = args_after_command(message)
    settings = await asyncio.to_thread(get_chat_settings, message.chat.id)
    if args and args[0].lower() in ("вкл", "on", "включить"):
        settings["antispam"] = True
    elif args and args[0].lower() in ("выкл", "off", "выключить"):
        settings["antispam"] = False
    elif not args:
        await message.answer(f"Антиспам: {'вкл' if settings.get('antispam') else 'выкл'}.\nПример: <code>антиспам вкл</code> или <code>антиспам выкл</code>.")
        return
    else:
        await message.answer("Формат: <code>антиспам вкл/выкл</code>.")
        return
    save_chat_settings(message.chat.id, settings)
    audit(message.chat.id, message.from_user.id, "antispam_settings", details=f"enabled={settings['antispam']}")
    await message.answer(f"✅ Антиспам {'включён' if settings['antispam'] else 'выключен'}.")

@router.message(Command("antiraid"))
@router.message(F.text.regexp(r"(?i)^\s*антирейд(?:\s|$)"))
async def configure_antiraid_cmd(message: Message) -> None:
    if not await require_real_admin(message):
        return
    args = args_after_command(message)
    settings = await asyncio.to_thread(get_chat_settings, message.chat.id)
    if args and args[0].lower() in ("вкл", "on", "включить"):
        settings["antiraid"] = True
    elif args and args[0].lower() in ("выкл", "off", "выключить"):
        settings["antiraid"] = False
    elif len(args) >= 2 and args[0].isdigit() and args[1].isdigit():
        settings["raid_threshold"] = max(3, min(50, int(args[0])))
        settings["raid_window"] = max(10, min(300, int(args[1])))
        if len(args) >= 3 and args[2].isdigit():
            settings["raid_restrict_minutes"] = max(1, min(30, int(args[2])))
        settings["antiraid"] = True
    elif not args:
        await message.answer(f"Антирейд: {'вкл' if settings.get('antiraid') else 'выкл'}; порог {settings.get('raid_threshold',8)} вступлений за {settings.get('raid_window',30)} сек.; ограничение {settings.get('raid_restrict_minutes',2)} мин.\nПример: <code>антирейд 8 30 2</code> или <code>антирейд выкл</code>.")
        return
    else:
        await message.answer("Формат: <code>антирейд 8 30 2</code> или <code>антирейд вкл/выкл</code>.")
        return
    save_chat_settings(message.chat.id, settings)
    audit(message.chat.id, message.from_user.id, "antiraid_settings", details=f"enabled={settings['antiraid']}; threshold={settings.get('raid_threshold')}; window={settings.get('raid_window')}")
    await message.answer(f"✅ Антирейд {'включён' if settings['antiraid'] else 'выключен'}.")

@router.message(Command("checkrights", "проверкаправа"))
@router.message(F.text.regexp(r"(?i)^\s*проверка прав\s*$"))
async def check_rights_cmd(message: Message) -> None:
    if not is_group(message):
        await message.answer("Команда работает в группе.")
        return
    lines = ["<b>🔐 Проверка прав</b>"]
    try:
        me = await get_bot_me_cached()
        member = await bot.get_chat_member(message.chat.id, me.id)
        status = getattr(member, "status", "unknown")
        lines.append(f"Бот: <b>{status}</b>")
        if status not in (ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.CREATOR):
            lines.append("❌ Бот не администратор.")
        else:
            for field, label in [
                ("can_delete_messages", "удалять сообщения"),
                ("can_restrict_members", "муты и баны"),
                ("can_pin_messages", "закреплять сообщения"),
                ("can_invite_users", "приглашать пользователей"),
            ]:
                value = getattr(member, field, None)
                lines.append(f"{'✅' if value else '❌'} {label}")
    except Exception as exc:
        lines.append(f"Не удалось получить права бота: {type(exc).__name__}")
    if message.from_user:
        try:
            actor = await bot.get_chat_member(message.chat.id, message.from_user.id)
            lines.append(f"Вы: <b>{getattr(actor, 'status', 'unknown')}</b>")
        except Exception:
            lines.append("Права вызывающего пользователя определить не удалось.")
    await message.answer("\n".join(lines))

async def apply_raid_protection(message: Message) -> None:
    """Detect a possible raid, but never automatically restrict or delete anyone."""
    settings = await asyncio.to_thread(get_chat_settings, message.chat.id)
    if not settings.get("antiraid") or not message.new_chat_members:
        return
    now = time.monotonic()
    joins = _RAID_JOINS[message.chat.id]
    joins.extend([now] * len(message.new_chat_members))
    window = max(10, min(300, int(settings.get("raid_window", 30))))
    while joins and now - joins[0] > window:
        joins.popleft()
    threshold = max(3, min(50, int(settings.get("raid_threshold", 8))))
    if len(joins) < threshold:
        return
    audit(message.chat.id, 0, "possible_raid_detected", None,
          f"monitor_only; joins={len(joins)}; threshold={threshold}; window={window}s")
    log.warning("Possible raid detected chat=%s joins=%s window=%s; no automatic restrictions applied",
                message.chat.id, len(joins), window)
    joins.clear()
    try:
        await message.answer(
            f"🛡 Обнаружена возможная волна вступлений ({threshold}+ за {window} сек.). "
            "Автоматические ограничения не применялись; проверьте участников вручную."
        )
    except Exception:
        pass




# ── Chat open/close commands (Russian Iris-style aliases) ────────────────────
_CHAT_ACTION_LOCKS: dict[int, asyncio.Lock] = defaultdict(asyncio.Lock)

@router.message(Command("openchat", "unlockchat"))
@router.message(F.text.regexp(r"(?i)^\s*\+\s*чат\s*$"))
async def open_chat_cmd(message: Message) -> None:
    if not is_group(message):
        await message.answer("Команда работает только в группе.")
        return
    if not await require_real_admin(message):
        return
    async with _CHAT_ACTION_LOCKS[message.chat.id]:
        settings = await asyncio.to_thread(get_chat_settings, message.chat.id, True)
        if not settings.get("chat_locked_by_bot"):
            await message.answer("ℹ️ Чат уже открыт.")
            return
        saved = settings.get("chat_permissions_before_lock")
        try:
            if isinstance(saved, dict):
                permissions = ChatPermissions(**saved)
            else:
                permissions = ChatPermissions(
                    can_send_messages=True, can_send_audios=True,
                    can_send_documents=True, can_send_photos=True,
                    can_send_videos=True, can_send_video_notes=True,
                    can_send_voice_notes=True, can_send_polls=True,
                    can_send_other_messages=True, can_add_web_page_previews=True,
                )
            await bot.set_chat_permissions(message.chat.id, permissions=permissions)
            settings.pop("chat_permissions_before_lock", None)
            settings["chat_locked_by_bot"] = False
            save_chat_settings(message.chat.id, settings)
            persisted = False
            if db is not None:
                persisted = bool(await asyncio.to_thread(db_upsert, "bot_chat_settings", {
                    "chat_id": message.chat.id, "settings": dict(settings),
                    "updated_at": datetime.now(timezone.utc).isoformat(),
                }, "chat_id"))
            audit(message.chat.id, message.from_user.id, "chat_open")
            if persisted:
                await message.answer("🔓 Чат открыт.")
            else:
                await message.answer("🔓 Чат открыт в Telegram, но состояние не удалось надёжно сохранить в базе. После восстановления базы повтори <code>+чат</code>.")
        except Exception as exc:
            await safe_error(message, exc)

@router.message(Command("closechat", "lockchat"))
@router.message(F.text.regexp(r"(?i)^\s*-\s*чат\s*$"))
async def close_chat_cmd(message: Message) -> None:
    if not is_group(message):
        await message.answer("Команда работает только в группе.")
        return
    if not await require_real_admin(message):
        return
    async with _CHAT_ACTION_LOCKS[message.chat.id]:
        settings = await asyncio.to_thread(get_chat_settings, message.chat.id, True)
        if settings.get("chat_locked_by_bot"):
            await message.answer("ℹ️ Чат уже закрыт. Открыть: <code>+чат</code>.")
            return
        try:
            if not settings.get("chat_permissions_before_lock"):
                # Save Telegram's actual default group permissions before locking.
                # Restoring a hard-coded "all True" set could accidentally enable media
                # types that the group owner had intentionally disabled.
                try:
                    chat_info = await bot.get_chat(message.chat.id)
                    current_permissions = getattr(chat_info, "permissions", None)
                    if current_permissions is not None:
                        settings["chat_permissions_before_lock"] = current_permissions.model_dump(exclude_none=True)
                except Exception:
                    log.exception("Could not read existing chat permissions before lock chat=%s", message.chat.id)
                if not settings.get("chat_permissions_before_lock"):
                    settings["chat_permissions_before_lock"] = {
                        "can_send_messages": True, "can_send_audios": True,
                        "can_send_documents": True, "can_send_photos": True,
                        "can_send_videos": True, "can_send_video_notes": True,
                        "can_send_voice_notes": True, "can_send_polls": True,
                        "can_send_other_messages": True, "can_add_web_page_previews": True,
                    }
            if db is None:
                await message.answer("⛔ Не закрываю чат: база данных не настроена, и после перезапуска бот может потерять сохранённые разрешения. Сначала подключи PostgreSQL.")
                return
            settings["chat_locked_by_bot"] = True
            # Persist the restore permissions and lock marker BEFORE changing Telegram.
            # If the process exits between these steps, +чат safely restores the old permissions.
            pre_saved = await asyncio.to_thread(db_upsert, "bot_chat_settings", {
                "chat_id": message.chat.id, "settings": dict(settings),
                "updated_at": datetime.now(timezone.utc).isoformat(),
            }, "chat_id")
            if not pre_saved:
                await message.answer("⛔ Не закрываю чат: не удалось сохранить исходные разрешения в базе.")
                return
            await bot.set_chat_permissions(
                message.chat.id,
                permissions=ChatPermissions(
                    can_send_messages=False, can_send_audios=False,
                    can_send_documents=False, can_send_photos=False,
                    can_send_videos=False, can_send_video_notes=False,
                    can_send_voice_notes=False, can_send_polls=False,
                    can_send_other_messages=False, can_add_web_page_previews=False,
                ),
            )
            save_chat_settings(message.chat.id, settings)
            audit(message.chat.id, message.from_user.id, "chat_close")
            await message.answer("🔒 Чат закрыт. Открыть: <code>+чат</code>.")
        except Exception as exc:
            await safe_error(message, exc)



# ── Advanced chat administration: temporary bans, notes, trusted users, settings ──
_TRUSTED_CACHE: dict[tuple[int, int], tuple[bool, float]] = {}
_TRUSTED_CACHE_TTL = 300.0
_TRUSTED_LOCKS: dict[tuple[int, int], threading.Lock] = {}
_TRUSTED_LOCKS_GUARD = threading.Lock()

def _trusted_lock(key: tuple[int, int]) -> threading.Lock:
    # Avoid duplicate PostgreSQL lookups on concurrent cache misses for one user.
    with _TRUSTED_LOCKS_GUARD:
        lock = _TRUSTED_LOCKS.get(key)
        if lock is None:
            lock = threading.Lock()
            _TRUSTED_LOCKS[key] = lock
        return lock

def _is_trusted_user(chat_id: int, user_id: int) -> bool:
    key = (chat_id, user_id)
    with _trusted_lock(key):
        now = time.monotonic()
        cached = _TRUSTED_CACHE.get(key)
        if cached and cached[1] > now:
            return cached[0]
        row = db_one("bot_trusted_users", chat_id=chat_id, user_id=user_id, active=True)
        value = bool(row and row.get("active"))
        _TRUSTED_CACHE[key] = (value, now + _TRUSTED_CACHE_TTL)
        if len(_TRUSTED_CACHE) > 10000:
            for old_key, (_, expiry) in list(_TRUSTED_CACHE.items()):
                if expiry < now:
                    _TRUSTED_CACHE.pop(old_key, None)
                    _TRUSTED_LOCKS.pop(old_key, None)
        return value

def _invalidate_trusted(chat_id: int, user_id: int) -> None:
    _TRUSTED_CACHE.pop((chat_id, user_id), None)

async def _reason_from_preset(chat_id: int, action: str, raw_reason: str | None) -> str:
    """Resolve a moderation reason without blocking the asyncio event loop on PostgreSQL."""
    reason = (raw_reason or "").strip()
    if not reason or reason.lower() in {"не указана", "не указано", "нет"}:
        return reason or "не указана"
    # get_chat_settings performs synchronous PostgreSQL I/O on a cache miss, so it
    # must always run in a worker thread when called from a Telegram handler.
    settings = await asyncio.to_thread(get_chat_settings, chat_id)
    presets = settings.get("punishment_reasons", {})
    if not isinstance(presets, dict):
        return reason
    action_presets = presets.get(action, {})
    if not isinstance(action_presets, dict):
        return reason
    key = reason.removeprefix("причина:").removeprefix("причина=").strip().casefold()
    return str(action_presets.get(key, reason))[:500]

def _settings_exportable(settings: dict[str, Any]) -> dict[str, Any]:
    safe: dict[str, Any] = {}
    for key, value in settings.items():
        if key in FILTER_DEFAULTS or key.startswith(("modrank_", "warn_")) or key in {
            "welcome_message", "welcome_enabled", "schedule_enabled", "pear_premium", "schedule_open",
            "schedule_close", "schedule_timezone", "punishment_reasons", "command_cooldown",
            "flood_limit", "flood_window", "caps_percent", "filter_mute_minutes",
            "raid_threshold", "raid_window", "raid_restrict_minutes", "warn_3_action",
            "warn_3_time", "warn_5_action", "warn_5_time", "warn_7_action", "warn_7_time",
            "warn_10_action", "warn_10_time",
        }:
            safe[key] = value
    # Runtime lock snapshots are intentionally excluded from portable settings.
    safe.pop("chat_locked_by_bot", None)
    safe.pop("chat_permissions_before_lock", None)
    return safe

def _validate_imported_settings(raw: Any) -> dict[str, Any] | None:
    if not isinstance(raw, dict) or len(raw) > 200:
        return None
    result: dict[str, Any] = {}
    for key, value in raw.items():
        if not isinstance(key, str) or len(key) > 80:
            return None
        allowed = key in FILTER_DEFAULTS or key.startswith(("modrank_", "warn_")) or key in {
            "welcome_message", "welcome_enabled", "schedule_enabled", "schedule_open",
            "schedule_close", "schedule_timezone", "punishment_reasons", "command_cooldown",
            "flood_limit", "flood_window", "caps_percent", "filter_mute_minutes",
            "raid_threshold", "raid_window", "raid_restrict_minutes",
        }
        if not allowed:
            continue
        if key.startswith("modrank_"):
            try:
                value = max(1, min(5, int(value)))
            except (TypeError, ValueError):
                return None
        elif key in {"welcome_enabled", "schedule_enabled"} or key in FILTER_DEFAULTS and isinstance(FILTER_DEFAULTS[key], bool):
            if not isinstance(value, bool):
                return None
        elif key == "punishment_reasons":
            if not isinstance(value, dict) or len(value) > 20:
                return None
            for action, items in value.items():
                if action not in {"mute", "ban", "kick", "warn", "unmute", "unban"} or not isinstance(items, dict) or len(items) > 50:
                    return None
                if any(not isinstance(k, str) or not isinstance(v, str) or len(k) > 40 or len(v) > 500 for k, v in items.items()):
                    return None
        elif key == "welcome_message":
            if not isinstance(value, str) or len(value) > 1500:
                return None
        elif key in {"schedule_open", "schedule_close"}:
            if not isinstance(value, str) or not re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d", value):
                return None
        elif key == "schedule_timezone":
            if not isinstance(value, str) or len(value) > 80:
                return None
            try:
                ZoneInfo(value)
            except Exception:
                return None
        elif key.startswith("warn_"):
            if not isinstance(value, (str, int, bool)) or len(str(value)) > 100:
                return None
        elif isinstance(value, (int, float)):
            if abs(value) > 100000:
                return None
        elif isinstance(value, str):
            if len(value) > 500:
                return None
        elif not isinstance(value, (bool, list, dict)):
            return None
        result[key] = value
    return result

@router.message(Command("tempban", "врембан", "времан"))
@router.message(F.text.regexp(r"(?i)^\s*(?:врембан|времан|временный бан|tempban)(?:\s|$)"))
async def temporary_ban_cmd(message: Message) -> None:
    if not await check_mod(message, min_rank=3):
        return
    raw = (message.text or "").strip()
    rest = re.sub(r"(?i)^\s*(?:/tempban(?:@\w+)?|/врембан(?:@\w+)?|/времан(?:@\w+)?|врембан|времан|временный бан(?:\s+на)?|tempban)\s*", "", raw).strip()
    tokens = rest.split()
    if message.reply_to_message and message.reply_to_message.from_user:
        target_user = message.reply_to_message.from_user
        if target_user.is_bot:
            await message.answer("Ответьте на сообщение обычного участника.")
            return
        target = (target_user.id, f"@{target_user.username}" if target_user.username else target_user.full_name)
        duration_tokens = tokens
    else:
        if not tokens:
            await message.answer("Формат: ответьте на участника <code>врембан 1 день причина</code> или укажите <code>врембан @username 1 день причина</code>.")
            return
        if parse_duration_prefix(tokens) is not None:
            await message.answer("Сначала ответьте на сообщение участника или укажите цель: <code>врембан @username 1 день причина</code>.")
            return
        target = await resolve_target(message, tokens[:1])
        if not target:
            await message.answer("Не удалось найти пользователя. Ответьте на его сообщение или укажите известный чату @username/ID.")
            return
        duration_tokens = tokens[1:]
    parsed = parse_duration_prefix(duration_tokens)
    if not parsed:
        await message.answer("Укажите срок: <code>врембан 1 день</code>, <code>врембан день</code>, <code>врембан 1 месяц</code>, <code>врембан год</code> или <code>врембан 2ч причина</code>. Срок временного бана — не больше 365 дней. Ответьте на сообщение цели или укажите @username/ID.")
        return
    duration, consumed, duration_label = parsed
    reason = await _reason_from_preset(message.chat.id, "ban", " ".join(duration_tokens[consumed:]).strip() or "не указана")
    until = datetime.now(timezone.utc) + duration
    try:
        target_member = await bot.get_chat_member(message.chat.id, target[0])
        if target_member.status in (ChatMemberStatus.CREATOR, ChatMemberStatus.ADMINISTRATOR):
            await message.answer("⛔ Нельзя временно забанить администратора или создателя Telegram-чата.")
            return
        await bot.ban_chat_member(message.chat.id, target[0], until_date=until)
        audit(message.chat.id, message.from_user.id if message.from_user else 0, "tempban", target[0],
              f"duration={duration_label}; reason={reason}; until={until.isoformat()}")
        actor = mention(message.from_user.id, message.from_user.full_name) if message.from_user else "модератор"
        await message.answer(format_panel(
            "ВРЕМЕННАЯ БЛОКИРОВКА",
            f"⛔ Участник: {mention(target[0], target[1])}\n"
            f"⏱ Срок: <b>{escape(duration_label)}</b>\n"
            f"📝 Причина: <b>{escape(reason[:300])}</b>\n"
            f"⏳ До: <code>{format_moscow_time(until)}</code>\n"
            f"👮 Модератор: {actor}.",
            "Модерация · действие выполнено",
        ))
    except Exception as exc:
        await safe_error(message, exc)

@router.message(Command("note", "заметка"))
@router.message(F.text.regexp(r"(?i)^\s*(?:заметка|заметки|/note)(?:\s|$)"))
async def admin_notes_cmd(message: Message) -> None:
    if not await require_admin(message, min_rank=2):
        return
    raw = (message.text or "").strip()
    match = re.match(r"(?i)^\s*(?:/note(?:@\w+)?|заметка|заметки)\s*(.*)$", raw)
    rest = (match.group(1) if match else "").strip()
    if not rest:
        if not message.reply_to_message or not message.reply_to_message.from_user:
            await message.answer("Форматы: ответьте на участника <code>заметка текст</code>; <code>заметки @username</code> — посмотреть заметки.")
            return
        target = message.reply_to_message.from_user
        rest = ""
    else:
        parts = rest.split()
        target = None
        if message.reply_to_message and message.reply_to_message.from_user:
            target = message.reply_to_message.from_user
        else:
            target = await resolve_target(message, parts[:1])
            if target:
                rest = rest[len(parts[0]):].strip()
        if not target:
            await message.answer("Укажите участника ответом на сообщение или через @username/ID.")
            return
    target_id = target.id if hasattr(target, "id") else target[0]
    target_name = (f"@{target.username}" if getattr(target, "username", None) else getattr(target, "full_name", None)) if hasattr(target, "id") else target[1]
    if rest:
        payload = {
            "user_id": int(target_id), "chat_id": int(message.chat.id),
            "actor_id": int(message.from_user.id if message.from_user else 0),
            "content": rest[:1500], "created_at": datetime.now(timezone.utc).isoformat(),
        }
        saved = await asyncio.to_thread(db_insert, "bot_notes", payload)
        if not saved:
            await message.answer("⚠️ Не удалось сохранить заметку. Проверь таблицу bot_notes и подключение базы.")
            return
        audit(message.chat.id, message.from_user.id if message.from_user else 0, "note_add", target_id, rest[:300])
        await message.answer(f"📝 Заметка для {mention(target_id, target_name)} сохранена.")
        return
    rows = await asyncio.to_thread(db_rows, "bot_notes", 100, "created_at", user_id=target_id, chat_id=message.chat.id)
    rows = [row for row in rows if row.get("chat_id") in (None, message.chat.id)]
    if not rows:
        await message.answer(f"📝 У {mention(target_id, target_name)} пока нет заметок в этом чате.")
        return
    lines = []
    for row in rows[:15]:
        content = escape(str(row.get("content") or "")[:300])
        stamp = escape(str(row.get("created_at") or ""))
        lines.append(f"• <code>#{row.get('id','?')}</code> · <code>{stamp}</code>\n  {content}")
    await message.answer(f"<b>📝 Заметки: {mention(target_id, target_name)}</b>\n" + "\n".join(lines))


@router.message(F.text.regexp(r"(?i)^\s*(?:удалить заметку|удалитьзаметку)\s+\d+\s*$"))
async def delete_admin_note_cmd(message: Message) -> None:
    if not await require_admin(message, min_rank=2):
        return
    match = re.search(r"(\d+)\s*$", message.text or "")
    if not match or db is None:
        await message.answer("Формат: <code>удалить заметку ID</code>.")
        return
    note_id = int(match.group(1))
    def delete_note_sync() -> bool:
        try:
            result = db.table("bot_notes").delete().eq("id", note_id).eq("chat_id", message.chat.id).execute()
            return bool(result.data)
        except Exception:
            log.exception("Could not delete admin note id=%s", note_id)
            return False
    deleted = await asyncio.to_thread(delete_note_sync)
    if deleted:
        audit(message.chat.id, message.from_user.id if message.from_user else 0, "note_delete", None, f"note_id={note_id}")
        await message.answer(f"🗑 Заметка <code>#{note_id}</code> удалена.")
    else:
        await message.answer("Заметка не найдена в этом чате или не удалось её удалить.")


@router.message(Command("trusted", "доверенные"))
@router.message(F.text.regexp(r"(?i)^\s*(?:доверенный|доверенные|недоверенный)(?:\s|$)"))
async def trusted_users_cmd(message: Message) -> None:
    if not await require_real_admin(message):
        return
    raw = (message.text or "").strip()
    match = re.match(r"(?i)^\s*(?:/trusted(?:@\w+)?|доверенный|доверенные|недоверенный)\s*(.*)$", raw)
    rest = (match.group(1) if match else "").strip()
    command = re.sub(r"(?i)^\s*(?:/trusted(?:@\w+)?|доверенный|доверенные|недоверенный)", "", raw).strip().lower()
    if not rest and not message.reply_to_message:
        rows = await asyncio.to_thread(db_rows, "bot_trusted_users", 100, "created_at", chat_id=message.chat.id, active=True)
        if not rows:
            await message.answer("🛡 Список доверенных участников пуст.")
            return
        lines = []
        for row in rows[:30]:
            uid = int(row.get("user_id") or 0)
            urow = await asyncio.to_thread(db_one, "bot_users", user_id=uid, chat_id=message.chat.id) or {}
            uname = ("@" + str(urow.get("username")).lstrip("@")) if urow.get("username") else str(urow.get("first_name") or f"ID {uid}")
            lines.append(f"• {escape(uname)} · <code>{uid}</code>")
        await message.answer("<b>🛡 Доверенные участники</b>\n" + "\n".join(lines))
        return
    target = None
    if message.reply_to_message and message.reply_to_message.from_user:
        u = message.reply_to_message.from_user
        target = (u.id, f"@{u.username}" if u.username else u.full_name)
    else:
        target = await resolve_target(message, rest.split()[:1])
    if not target:
        await message.answer("Ответьте на сообщение или укажите известный чату @username/ID.")
        return
    remove = raw.lower().lstrip().startswith("недоверенный")
    payload = {"chat_id": message.chat.id, "user_id": target[0], "active": not remove,
               "actor_id": message.from_user.id if message.from_user else 0,
               "created_at": datetime.now(timezone.utc).isoformat()}
    saved = await asyncio.to_thread(db_upsert, "bot_trusted_users", payload, "chat_id,user_id")
    if not saved:
        await message.answer("⚠️ Не удалось сохранить доверенный список. Проверь новую таблицу bot_trusted_users.")
        return
    _invalidate_trusted(message.chat.id, target[0])
    audit(message.chat.id, message.from_user.id if message.from_user else 0,
          "untrust" if remove else "trust", target[0])
    await message.answer(f"{'➖ Убран из доверенных' if remove else '🛡 Добавлен в доверенные'}: {mention(target[0], target[1])}.")

@router.message(Command("reasons", "причины"))
@router.message(F.text.regexp(r"(?i)^\s*(?:причины|причина)(?:\s|$)"))
async def punishment_reasons_cmd(message: Message) -> None:
    if not await require_admin(message, min_rank=2):
        return
    raw = (message.text or "").strip()
    match = re.match(r"(?i)^\s*(?:/reasons(?:@\w+)?|причины|причина)\s*(.*)$", raw)
    rest = (match.group(1) if match else "").strip()
    settings = await asyncio.to_thread(get_chat_settings, message.chat.id)
    presets = settings.get("punishment_reasons", {})
    if rest.lower().startswith("добавить "):
        parts = rest.split(maxsplit=3)
        if len(parts) < 4:
            await message.answer("Формат: <code>причина добавить мут спам Спам и ссылки запрещены</code>")
            return
        action_alias = parts[1].lower()
        action = {"мут":"mute", "бан":"ban", "кик":"kick", "варн":"warn", "предупреждение":"warn"}.get(action_alias, action_alias)
        key = parts[2].casefold()
        if action not in {"mute", "ban", "kick", "warn"} or not re.fullmatch(r"[\w-]{1,40}", key):
            await message.answer("Действие: мут, бан, кик или варн; ключ — одно короткое слово.")
            return
        if not isinstance(presets, dict):
            presets = {}
        action_presets = presets.setdefault(action, {})
        if not isinstance(action_presets, dict):
            action_presets = {}; presets[action] = action_presets
        action_presets[key] = parts[3][:500]
        settings["punishment_reasons"] = presets
        save_chat_settings(message.chat.id, settings)
        await message.answer(f"✅ Причина <code>{escape(key)}</code> для действия <b>{escape(action_alias)}</b> сохранена.")
        return
    if rest.lower().startswith("удалить "):
        parts = rest.split()
        if len(parts) != 3:
            await message.answer("Формат: <code>причина удалить мут спам</code>")
            return
        action = {"мут":"mute", "бан":"ban", "кик":"kick", "варн":"warn"}.get(parts[1].lower(), parts[1].lower())
        key = parts[2].casefold()
        if isinstance(presets, dict) and isinstance(presets.get(action), dict):
            presets[action].pop(key, None)
            settings["punishment_reasons"] = presets
            save_chat_settings(message.chat.id, settings)
        await message.answer(f"🗑 Шаблон причины <code>{escape(key)}</code> удалён, если существовал.")
        return
    lines = []
    if isinstance(presets, dict):
        for action, items in presets.items():
            if isinstance(items, dict):
                for key, value in items.items():
                    lines.append(f"• <b>{escape(action)}</b> · <code>{escape(str(key))}</code> — {escape(str(value)[:160])}")
    await message.answer(
        "<b>📚 Шаблоны причин наказаний</b>\n" +
        ("\n".join(lines[:40]) if lines else "Пока нет шаблонов.") +
        "\n\nДобавить: <code>причина добавить мут спам Текст причины</code>\nУдалить: <code>причина удалить мут спам</code>"
    )

@router.message(Command("modrights", "права"))
@router.message(F.text.regexp(r"(?i)^\s*права(?:\s|$)"))
async def granular_permissions_cmd(message: Message) -> None:
    if not await require_real_admin(message):
        return
    aliases = {
        "мут":"mute", "бан":"ban", "врембан":"ban", "кик":"kick", "варн":"warn",
        "анварн":"unwarn", "размут":"unmute", "разбан":"unban", "повысить":"promote",
        "понизить":"demote", "очистить":"purge", "-смс":"delete", "пин":"pin", "анпин":"unpin",
    }
    raw = (message.text or "").strip()
    rest = re.sub(r"(?i)^\s*(?:/modrights(?:@\w+)?|/права|права)\s*", "", raw).strip()
    if not rest:
        settings = await asyncio.to_thread(get_chat_settings, message.chat.id)
        lines = [f"• <b>{escape(key[7:])}</b>: ранг <b>{value}</b>" for key, value in settings.items()
                 if key.startswith("modrank_") and str(value).isdigit()]
        await message.answer("<b>🔐 Права команд</b>\n" + ("\n".join(lines) if lines else "Для всех команд действуют стандартные пороги.") +
                             "\n\nНастроить: <code>права мут 3</code> (ранг 1–5).")
        return
    parts = rest.split()
    if len(parts) != 2 or parts[0].lower() not in aliases or not parts[1].isdigit() or not 1 <= int(parts[1]) <= 5:
        await message.answer("Формат: <code>права мут 3</code>. Доступные действия: мут, бан, кик, варн, анварн, размут, разбан, повысить, понизить, очистить, пин.")
        return
    key, rank = aliases[parts[0].lower()], int(parts[1])
    settings = await asyncio.to_thread(get_chat_settings, message.chat.id)
    settings[f"modrank_{key}"] = rank
    save_chat_settings(message.chat.id, settings)
    audit(message.chat.id, message.from_user.id if message.from_user else 0, "permission_change", None, f"{key}={rank}")
    await message.answer(f"✅ Для команды <b>{escape(parts[0])}</b> установлен минимальный ранг <b>{rank} — {role_name(rank)}</b>.")

@router.message(Command("exportsettings", "экспортнастроек"))
@router.message(F.text.regexp(r"(?i)^\s*(?:экспорт настроек|экспорт настроек чата)\s*$"))
async def export_chat_settings_cmd(message: Message) -> None:
    if not await require_real_admin(message):
        return
    settings = await asyncio.to_thread(get_chat_settings, message.chat.id, True)
    data = {"format": "pear-cm-chat-settings", "version": 1, "settings": _settings_exportable(settings)}
    raw = json.dumps(data, ensure_ascii=False, indent=2).encode("utf-8")
    await message.answer_document(BufferedInputFile(raw, filename=f"pear_cm_settings_{message.chat.id}.json"),
                                 caption="Экспорт настроек GDE.WTF. Секреты и текущая блокировка чата не включены.")

@router.message(Command("importsettings", "импортнастроек"))
@router.message(F.text.regexp(r"(?i)^\s*(?:импорт настроек|импорт настроек чата)\s*$"))
async def import_chat_settings_cmd(message: Message) -> None:
    if not await require_real_admin(message):
        return
    doc = message.reply_to_message.document if message.reply_to_message else None
    if not doc:
        await message.answer("Сначала отправьте JSON-файл экспорта, затем ответьте на него командой <code>импорт настроек</code>.")
        return
    if doc.file_size and doc.file_size > 128 * 1024:
        await message.answer("Файл слишком большой. Максимальный размер — 128 КБ.")
        return
    try:
        buffer = BytesIO()
        await bot.download(doc.file_id, destination=buffer)
        parsed = json.loads(buffer.getvalue().decode("utf-8"))
        if not isinstance(parsed, dict) or parsed.get("format") != "pear-cm-chat-settings" or parsed.get("version") != 1:
            raise ValueError("неподдерживаемый формат")
        imported = _validate_imported_settings(parsed.get("settings"))
        if imported is None:
            raise ValueError("проверка значений не пройдена")
        current = await asyncio.to_thread(get_chat_settings, message.chat.id, True)
        current.update(imported)
        save_chat_settings(message.chat.id, current)
        audit(message.chat.id, message.from_user.id if message.from_user else 0, "settings_import", None, f"keys={len(imported)}")
        await message.answer(f"✅ Импортировано настроек: <b>{len(imported)}</b>. Права чата и секреты не импортировались.")
    except Exception as exc:
        log.warning("Settings import failed: %s", type(exc).__name__)
        await message.answer("⚠️ Не удалось импортировать JSON. Проверьте файл экспорта GDE.WTF и его целостность.")

@router.message(Command("welcome", "приветствие"))
@router.message(F.text.regexp(r"(?i)^\s*приветствие(?:\s|$)"))
async def configure_welcome_cmd(message: Message) -> None:
    if not await require_real_admin(message):
        return
    raw = (message.text or "").strip()
    rest = re.sub(r"(?i)^\s*(?:/welcome(?:@\w+)?|приветствие)\s*", "", raw).strip()
    settings = await asyncio.to_thread(get_chat_settings, message.chat.id)
    if not rest:
        enabled = settings.get("welcome_enabled", True)
        template = settings.get("welcome_message", "👋 Добро пожаловать, {name}!")
        await message.answer(f"<b>👋 Приветствие</b>: {'включено' if enabled else 'выключено'}\nШаблон: <code>{escape(str(template))}</code>\n\nУстановить: <code>приветствие Добро пожаловать, {{name}}!</code>\nВыключить: <code>приветствие выкл</code>\nВключить: <code>приветствие вкл</code>")
        return
    if rest.lower() in {"выкл", "выключить", "off", "disable"}:
        settings["welcome_enabled"] = False
    elif rest.lower() in {"вкл", "включить", "on", "enable"}:
        settings["welcome_enabled"] = True
    else:
        settings["welcome_enabled"] = True
        settings["welcome_message"] = rest[:1500]
    save_chat_settings(message.chat.id, settings)
    audit(message.chat.id, message.from_user.id if message.from_user else 0, "welcome_settings", None, rest[:200])
    await message.answer("✅ Настройки приветствия обновлены.")

@router.message(Command("modstats", "статистикамодераторов"))
@router.message(F.text.regexp(r"(?i)^\s*(?:статистика модераторов|статистика модераторов)(?:\s|$)"))
async def moderator_stats_cmd(message: Message) -> None:
    if not await require_admin(message, min_rank=2):
        return
    raw = (message.text or "").strip().lower()
    match = re.search(r"(день|сегодня|неделя|месяц|24ч|7д|30д)", raw)
    days = 1 if match and match.group(1) in {"день", "сегодня", "24ч"} else 7 if match and match.group(1) in {"неделя", "7д"} else 30
    cutoff = datetime.now(timezone.utc) - timedelta(days=days)
    rows = await asyncio.to_thread(db_rows, "bot_audit", 1000, "created_at", chat_id=message.chat.id)
    counts: dict[int, int] = defaultdict(int)
    for row in rows:
        try:
            stamp = datetime.fromisoformat(str(row.get("created_at") or "").replace("Z", "+00:00"))
            if stamp.tzinfo is None:
                stamp = stamp.replace(tzinfo=timezone.utc)
            actor_id = int(row.get("actor_id") or 0)
        except Exception:
            continue
        if stamp >= cutoff and actor_id > 0:
            counts[actor_id] += 1
    if not counts:
        await message.answer(f"📊 За последние {days} дн. действий модераторов не найдено.")
        return
    lines = []
    for actor_id, count in sorted(counts.items(), key=lambda item: item[1], reverse=True)[:15]:
        user = await asyncio.to_thread(db_one, "bot_users", user_id=actor_id, chat_id=message.chat.id) or {}
        label = ("@" + str(user.get("username")).lstrip("@")) if user.get("username") else str(user.get("first_name") or f"ID {actor_id}")
        lines.append(f"• {escape(label)} — <b>{count}</b> действий")
    await message.answer(f"<b>📊 Статистика модераторов за {days} дн.</b>\n" + "\n".join(lines))

async def _apply_scheduled_chat_lock(chat_id: int, settings: dict[str, Any], should_lock: bool) -> bool:
    currently_locked = bool(settings.get("chat_locked_by_bot"))
    if currently_locked == should_lock:
        return False
    try:
        if should_lock:
            settings.setdefault("chat_permissions_before_lock", {
                "can_send_messages": True, "can_send_audios": True, "can_send_documents": True,
                "can_send_photos": True, "can_send_videos": True, "can_send_video_notes": True,
                "can_send_voice_notes": True, "can_send_polls": True, "can_send_other_messages": True,
                "can_add_web_page_previews": True,
            })
            await bot.set_chat_permissions(chat_id, permissions=ChatPermissions(
                can_send_messages=False, can_send_audios=False, can_send_documents=False,
                can_send_photos=False, can_send_videos=False, can_send_video_notes=False,
                can_send_voice_notes=False, can_send_polls=False, can_send_other_messages=False,
                can_add_web_page_previews=False,
            ))
            settings["chat_locked_by_bot"] = True
        else:
            saved = settings.get("chat_permissions_before_lock")
            permissions = ChatPermissions(**saved) if isinstance(saved, dict) else ChatPermissions(
                can_send_messages=True, can_send_audios=True, can_send_documents=True,
                can_send_photos=True, can_send_videos=True, can_send_video_notes=True,
                can_send_voice_notes=True, can_send_polls=True, can_send_other_messages=True,
                can_add_web_page_previews=True,
            )
            await bot.set_chat_permissions(chat_id, permissions=permissions)
            settings.pop("chat_permissions_before_lock", None)
            settings["chat_locked_by_bot"] = False
        audit(chat_id, 0, "scheduled_chat_close" if should_lock else "scheduled_chat_open")
        return True
    except Exception:
        log.exception("Scheduled chat lock change failed chat=%s lock=%s", chat_id, should_lock)
        return False

def _load_scheduled_chat_settings() -> list[dict]:
    """Fetch only chat settings with scheduling enabled; keep the recurring poll lightweight."""
    if db is None:
        return []
    try:
        result = (
            db.table("bot_chat_settings")
            .select("chat_id,settings")
            .filter("settings->>schedule_enabled", "eq", "true")
            .limit(1000)
            .execute()
        )
        return result.data or []
    except Exception:
        # Do not silently run a broad full-row query on every scheduler tick.
        log.exception("Could not load scheduled chat settings")
        return []


async def _schedule_worker() -> None:
    """Apply configured daily chat open/close times. A per-day marker prevents duplicate actions."""
    while True:
        try:
            rows = await asyncio.to_thread(_load_scheduled_chat_settings)
            for row in rows:
                try:
                    chat_id = int(row.get("chat_id"))
                    settings = row.get("settings") if isinstance(row.get("settings"), dict) else {}
                    if not settings.get("schedule_enabled"):
                        continue
                    tz = ZoneInfo(str(settings.get("schedule_timezone") or "Europe/Moscow"))
                    now_local = datetime.now(tz)
                    hhmm = now_local.strftime("%H:%M")
                    date_key = now_local.strftime("%Y-%m-%d")
                    for mode, key, lock in (("close", "schedule_close", True), ("open", "schedule_open", False)):
                        if str(settings.get(key) or "") != hhmm or settings.get(f"_schedule_{mode}_date") == date_key:
                            continue
                        changed = await _apply_scheduled_chat_lock(chat_id, settings, lock)
                        settings[f"_schedule_{mode}_date"] = date_key
                        if changed:
                            try:
                                await bot.send_message(chat_id, "🔒 Чат автоматически закрыт по расписанию." if lock else "🔓 Чат автоматически открыт по расписанию.")
                            except Exception:
                                pass
                        save_chat_settings(chat_id, settings)
                except Exception:
                    log.exception("Invalid chat schedule record")
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("Schedule worker failed")
        await asyncio.sleep(30)

@router.message(Command("schedule", "расписание"))
@router.message(F.text.regexp(r"(?i)^\s*расписание(?:\s|$)"))
async def chat_schedule_cmd(message: Message) -> None:
    if not await require_real_admin(message):
        return
    raw = (message.text or "").strip()
    rest = re.sub(r"(?i)^\s*(?:/schedule(?:@\w+)?|расписание)\s*", "", raw).strip()
    settings = await asyncio.to_thread(get_chat_settings, message.chat.id)
    if not rest:
        enabled = bool(settings.get("schedule_enabled"))
        await message.answer(
            f"<b>🕒 Расписание чата</b>: {'включено' if enabled else 'выключено'}\n"
            f"Закрытие: <code>{escape(str(settings.get('schedule_close') or 'не задано'))}</code>\n"
            f"Открытие: <code>{escape(str(settings.get('schedule_open') or 'не задано'))}</code>\n"
            f"Часовой пояс: <code>{escape(str(settings.get('schedule_timezone') or 'Europe/Moscow'))}</code>\n\n"
            "Настроить: <code>расписание 23:00 08:00</code>\nОтключить: <code>расписание выкл</code>"
        )
        return
    if rest.lower() in {"выкл", "выключить", "off"}:
        settings["schedule_enabled"] = False
        save_chat_settings(message.chat.id, settings)
        await message.answer("🛑 Автоматическое расписание выключено.")
        return
    parts = rest.split()
    if len(parts) not in (2, 3) or not re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d", parts[0]) or not re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d", parts[1]):
        await message.answer("Формат: <code>расписание 23:00 08:00</code> или <code>расписание 23:00 08:00 Europe/Moscow</code>.")
        return
    tz_name = parts[2] if len(parts) == 3 else "Europe/Moscow"
    try:
        ZoneInfo(tz_name)
    except Exception:
        await message.answer("Неизвестный часовой пояс. Пример: <code>Europe/Moscow</code>.")
        return
    settings.update({"schedule_enabled": True, "schedule_close": parts[0], "schedule_open": parts[1], "schedule_timezone": tz_name})
    settings.pop("_schedule_close_date", None)
    settings.pop("_schedule_open_date", None)
    save_chat_settings(message.chat.id, settings)
    audit(message.chat.id, message.from_user.id if message.from_user else 0, "schedule_settings", None, f"close={parts[0]};open={parts[1]};tz={tz_name}")
    await message.answer(f"✅ Расписание включено: закрытие <b>{parts[0]}</b>, открытие <b>{parts[1]}</b> ({escape(tz_name)}).")


router.message(F.chat.type.in_({ChatType.GROUP, ChatType.SUPERGROUP}), F.from_user)(auto_moderation_filters)


# ── Owner console + community utilities (increment 2) ────────────────────────
_PROCESS_STARTED = time.monotonic()
_RUNTIME_FLAGS: dict[str, Any] = {"maintenance": False}
_GLOBAL_SETTINGS_CACHE: dict[str, tuple[Any, float]] = {}
_GLOBAL_BAN_CACHE: dict[int, tuple[bool, float]] = {}
_GLOBAL_BAN_NOTICE_LAST: dict[int, float] = {}
_GLOBAL_SETTING_TTL = 30.0
_GLOBAL_BAN_TTL = 30.0

OWNER_HELP = (
    "<b>🛠 Панель овнера GDE.WTF</b>\n\n"
    "<b>Диагностика</b>\n"
    "/status — статус и время работы\n/ping — проверка Telegram/PostgreSQL\n"
    "/diag — конфигурация без вывода секретов\n/logs [число] — последние записи аудита\n"
    "/globalstats — статистика базы\n/exportstats — выгрузка статистики JSON\n"
    "/modules — состояние основных модулей\n/version — версия сборки\n"
    "/load — доступная нагрузочная информация\n/permissions — проверка прав бота в группе\n\n"
    "<b>Управление</b>\n/maintenance on|off|status — режим обслуживания\n"
    "/operator ID — выдать операторский доступ\n/revokeoperator ID — отозвать доступ\n"
    "/operators — список операторов\n/globalban ID|@username [срок] причина — глобальный запрет\n"
    "/globalunban ID|@username — снять глобальный запрет\n"
    "/ban ID|@username [срок] причина — бан оператора/овнера в личке\n"
    "/unban ID|@username — разбан оператора/овнера в личке\n/audit ID — аудит действий по ID\n\n"
    "<i>Панель овнера доступна только BOT_OWNER_ID; операторы могут модерировать, но не управлять овнерами.</i>"
)

def _global_setting(key: str, default: Any = None) -> Any:
    now = time.monotonic()
    cached = _GLOBAL_SETTINGS_CACHE.get(key)
    if cached and cached[1] > now:
        return cached[0]
    row = db_one("bot_global_settings", key=key)
    value = row.get("value", default) if row is not None else _RUNTIME_FLAGS.get(key, default)
    _GLOBAL_SETTINGS_CACHE[key] = (value, now + _GLOBAL_SETTING_TTL)
    return value

def _set_global_setting(key: str, value: Any) -> bool:
    _RUNTIME_FLAGS[key] = value
    _GLOBAL_SETTINGS_CACHE[key] = (value, time.monotonic() + _GLOBAL_SETTING_TTL)
    row = db_upsert("bot_global_settings", {
        "key": key, "value": str(value),
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }, "key")
    return row is not None

def _is_globally_banned(user_id: int) -> bool:
    now = time.monotonic()
    cached = _GLOBAL_BAN_CACHE.get(user_id)
    if cached and cached[1] > now:
        return cached[0]
    row = db_one("bot_global_bans", user_id=user_id, active=True)
    value = bool(row and row.get("active"))
    # Timed global bans expire persistently, even after the bot restarts.
    if value and row:
        raw_expiry = row.get("expires_at")
        if raw_expiry:
            try:
                expiry = datetime.fromisoformat(str(raw_expiry).replace("Z", "+00:00"))
                if expiry.tzinfo is None:
                    expiry = expiry.replace(tzinfo=timezone.utc)
                if expiry <= datetime.now(timezone.utc):
                    db_upsert("bot_global_bans", {
                        "user_id": user_id, "active": False,
                        "reason": row.get("reason") or "", "actor_id": row.get("actor_id"),
                        "created_at": row.get("created_at") or datetime.now(timezone.utc).isoformat(),
                        "expires_at": raw_expiry,
                    }, "user_id")
                    value = False
            except (TypeError, ValueError):
                log.warning("Invalid global-ban expiry for user_id=%s", user_id)
    _GLOBAL_BAN_CACHE[user_id] = (value, now + _GLOBAL_BAN_TTL)
    if len(_GLOBAL_BAN_CACHE) > 20000:
        for cached_id, (_, expires_at) in list(_GLOBAL_BAN_CACHE.items()):
            if expires_at <= now:
                _GLOBAL_BAN_CACHE.pop(cached_id, None)
        if len(_GLOBAL_BAN_CACHE) > 20000:
            for cached_id in list(_GLOBAL_BAN_CACHE)[:5000]:
                _GLOBAL_BAN_CACHE.pop(cached_id, None)
    return value

def _operator_active(user_id: int) -> bool:
    row = db_one("bot_operators", user_id=user_id, active=True)
    return bool(row and row.get("active"))

async def _owner_only(message: Message) -> bool:
    if message.from_user and message.from_user.id == OWNER_ID:
        return True
    await message.answer("⛔ Эта команда доступна только овнеру бота.")
    return False

async def _owner_or_operator(message: Message) -> bool:
    if not message.from_user:
        await message.answer("⛔ Нужен доступ овнера или активного оператора.")
        return False
    if message.from_user.id == OWNER_ID:
        return True
    # PostgreSQL lookup must not stall the asyncio update loop.
    if await asyncio.to_thread(_operator_active, message.from_user.id):
        return True
    await message.answer("⛔ Нужен доступ овнера или активного оператора.")
    return False

@router.message(Command("owner", "ownerpanel"))
@router.message(F.text.regexp(r"(?i)^\s*(?:овнер панель|панель овнера|админка овнера|админ-панель)\s*$"))
async def owner_panel(message: Message) -> None:
    # Never open or mention the owner panel from a group or supergroup.
    if message.chat.type != ChatType.PRIVATE:
        return
    if not await _owner_or_operator(message):
        return
    await message.answer(
        format_panel(
            "ПАНЕЛЬ УПРАВЛЕНИЯ",
            "Выберите действие кнопкой ниже. Для блокировки бот запросит ID или @username, срок и причину.",
            "GDE.WTF · владелец и активные операторы",
        ),
        reply_markup=admin_inline_keyboard(),
    )

_ADMIN_INPUT_STATE: dict[int, str] = {}

@router.callback_query(F.data.startswith("home:"))
async def home_inline_callback(callback: CallbackQuery) -> None:
    if not callback.message or not callback.from_user:
        await callback.answer()
        return
    action = (callback.data or "").split(":", 1)[1]
    user_id = callback.from_user.id
    chat_type = callback.message.chat.type
    privileged = chat_type == ChatType.PRIVATE and (
        user_id == OWNER_ID or await asyncio.to_thread(_operator_active, user_id)
    )
    if action in {"start", "home"}:
        body = (
            "Выберите нужный раздел. Все разделы открываются в этом сообщении — чат не засоряется."
        )
        keyboard = welcome_inline_keyboard(user_id, chat_type, privileged)
    elif action == "help":
        body = (
            "<b>Профиль и статистика</b>\n"
            "• /profile — профиль и статистика\n• /top — топ участников\n"
            "• /admins — список администраторов\n• /warns — мои предупреждения\n\n"
            "<b>Модерация</b>\n"
            "• Ответьте на сообщение: мут 30 минут / бан / кик / варн\n"
            "• -смс N — удалить последние N сообщений (до 100)\n"
            "• -смс ответом — удалить сообщение, на которое ответили\n"
            "• -чат / +чат — закрыть / открыть чат\n\n"
            "Для модерации боту нужны соответствующие права администратора."
        )
        keyboard = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="👤 Профиль", callback_data="home:profile")],
            [InlineKeyboardButton(text="↩️ Выход в главное меню", callback_data="home:start")],
        ])
    elif action == "profile":
        try:
            user = await asyncio.to_thread(
                ensure_user, user_id, callback.message.chat.id,
                callback.from_user.username, callback.from_user.full_name
            )
            body = (
                f"👤 {mention(user_id, callback.from_user.full_name)}\n"
                f"💬 Сообщений: <b>{int(user.get('messages', 0))}</b>\n"
                f"🏅 Ранг: <b>{int(user.get('rank', 0))}</b>\n"
                f"⚠️ Предупреждений: <b>{int(user.get('warns', 0))}</b>"
            )
        except Exception:
            body = "💠 <b>Профиль</b>\nНе удалось загрузить статистику. Попробуйте ещё раз."
        keyboard = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="⚠️ Мои варны", callback_data="menu:warns")],
            [InlineKeyboardButton(text="↩️ Выход в главное меню", callback_data="home:start")],
        ])
    else:
        await callback.answer("Неизвестный раздел.")
        return
    try:
        await callback.message.edit_text(body, reply_markup=keyboard)
    except Exception as exc:
        if "message is not modified" not in str(exc).lower():
            log.debug("Could not edit menu message: %s", exc)
    await callback.answer()


@router.callback_query(F.data.startswith("menu:"))
async def inline_menu_callback(callback: CallbackQuery) -> None:
    if not callback.message or not callback.from_user:
        await callback.answer()
        return
    action = (callback.data or "").split(":", 1)[1]
    user_id = callback.from_user.id
    chat_id = callback.message.chat.id
    chat_type = callback.message.chat.type
    if action == "installation":
        body = (
            "🛠 <b>Установка GDE.WTF</b>\n\n"
            "1. Нажмите «➕ Добавить в чат» в главном меню.\n"
            "2. Выберите группу и подтвердите добавление.\n"
            "3. В настройках группы назначьте GDE.WTF администратором.\n"
            "4. Включите нужные права: удаление сообщений, блокировка и ограничение участников. "
            "Для «-чат» и «+чат» нужны права управления чатом.\n\n"
            "Если нужна только статистика, не выдавайте права модерации."
        )
        keyboard = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="➕ Добавить в чат", url="https://t.me/pear_cm_bot?startgroup=true")],
            [InlineKeyboardButton(text="↩️ Выход в главное меню", callback_data="home:start")],
        ])
    elif action == "admins":
        try:
            admins = await bot.get_chat_administrators(chat_id)
            rows = ["🛡 <b>Администраторы чата</b>\n"]
            for admin in admins[:40]:
                member = admin.user
                label = escape(member.full_name or str(member.id))
                if member.username and re.fullmatch(r"[A-Za-z0-9_]{5,32}", member.username):
                    rows.append(f'• <a href="https://t.me/{escape(member.username, quote=True)}">{label}</a>')
                else:
                    rows.append(f"• {label}")
            body = "\n".join(rows) if len(rows) > 1 else "🛡 Список администраторов пуст."
        except Exception:
            body = "🛡 Не удалось получить список администраторов. Проверьте доступ бота к чату."
        keyboard = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="↩️ Выход в главное меню", callback_data="home:start")]
        ])
    elif action == "warns":
        try:
            records = await asyncio.to_thread(active_warn_entries, chat_id, user_id)
            if not records:
                body = "⚠️ <b>Мои предупреждения</b>\n\nУ тебя нет активных предупреждений."
            else:
                rows = ["⚠️ <b>Мои предупреждения</b>\n"]
                for item in records[:15]:
                    reason = escape(str(item.get("reason") or "Без причины"))
                    rows.append(f"• {reason}")
                body = "\n".join(rows)
        except Exception:
            body = "⚠️ <b>Мои предупреждения</b>\nНе удалось загрузить предупреждения. Попробуйте команду /warns."
        keyboard = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="↩️ Выход в главное меню", callback_data="home:start")]
        ])
    else:
        await callback.answer("Неизвестный раздел.")
        return
    try:
        await callback.message.edit_text(body, reply_markup=keyboard)
    except Exception as exc:
        if "message is not modified" not in str(exc).lower():
            log.debug("Could not edit section message: %s", exc)
    await callback.answer()


@router.callback_query(F.data.startswith("admin:"))
async def admin_inline_callback(callback: CallbackQuery) -> None:
    if not callback.from_user or not callback.message:
        await callback.answer("Не удалось определить пользователя.", show_alert=True)
        return
    if callback.message.chat.type != ChatType.PRIVATE:
        await callback.answer("Админ-панель доступна только в личных сообщениях с ботом.", show_alert=True)
        return
    if callback.from_user.id != OWNER_ID and not await asyncio.to_thread(_operator_active, callback.from_user.id):
        await callback.answer("Нет доступа к админ-панели.", show_alert=True)
        return

    action = (callback.data or "").split(":", 1)[1]
    uid = callback.from_user.id
    back_admin = InlineKeyboardButton(text="↩️ Назад в админ-панель", callback_data="admin:open")
    back_home = InlineKeyboardButton(text="🏠 Выход в главное меню", callback_data="admin:home")

    if action in {"open", "cancel"}:
        _ADMIN_INPUT_STATE.pop(uid, None)
        body = "🛠 <b>Админ-панель GDE.WTF</b>\n\nВыберите действие:"
        keyboard = admin_inline_keyboard()
    elif action in {"ban", "unban"}:
        _ADMIN_INPUT_STATE[uid] = action
        verb = "бан" if action == "ban" else "разбан"
        body = (
            f"Введите одним сообщением: <code>@username или Telegram_ID [срок] причина</code> для действия «{verb}».\n"
            "Примеры: <code>@username 1 день спам</code>, <code>123456789 навсегда мошенничество</code>.\n"
            "Username должен быть уже известен боту."
        )
        keyboard = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="❌ Отмена", callback_data="admin:cancel")],
            [back_admin], [back_home],
        ])
    elif action == "operators":
        body = "👮 <b>Управление операторами</b>\n\nКоманды: <code>/operators</code>, <code>/operator ID</code>, <code>/revokeoperator ID</code>.\nНазначайте операторов только тем, кому доверяете."
        keyboard = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="📋 Показать операторов", callback_data="admin:operators_list")],
            [back_admin], [back_home],
        ])
    elif action in {"maintenance", "filters"}:
        if action == "maintenance":
            body = "🛠 <b>Обслуживание</b>\n\nДля изменения режима используйте <code>/maintenance on</code> или <code>/maintenance off</code>. Это глобально ограничивает функции бота."
        else:
            body = "🧰 <b>Фильтры</b>\n\nКоманды: <code>фильтры</code>, <code>+антиссылка</code>, <code>-антиссылка</code>, <code>+антифлуд</code>, <code>-антифлуд</code>. Настройки применяются к группе, где вы их вводите."
        keyboard = InlineKeyboardMarkup(inline_keyboard=[[back_admin], [back_home]])
    elif action == "stats":
        rows = await asyncio.to_thread(db_rows, "bot_users", limit=1000)
        body = f"📊 <b>Статистика GDE.WTF</b>\n\nЗаписей пользователей в выборке: <b>{len(rows)}</b>."
        keyboard = InlineKeyboardMarkup(inline_keyboard=[[back_admin], [back_home]])
    elif action in {"operators_list", "globalstats", "logs", "modules", "status", "diag"}:
        commands = {
            "operators_list": "/operators",
            "globalstats": "/globalstats",
            "logs": "/logs",
            "modules": "/modules",
            "status": "/status",
            "diag": "/diag",
        }
        synthetic = callback.message.model_copy(update={"from_user": callback.from_user, "text": commands[action]})
        handler = {
            "operators_list": owner_list_operators,
            "globalstats": owner_global_stats,
            "logs": owner_logs,
            "modules": owner_modules,
            "status": owner_status,
            "diag": owner_diagnostics,
        }[action]
        # Existing owner commands may emit a report; keep navigation available in the same panel.
        await handler(synthetic)
        await callback.answer()
        return
    elif action == "home":
        body = "👋 <b>Главное меню GDE.WTF</b>\n\nВыберите нужный раздел."
        keyboard = welcome_inline_keyboard(uid, ChatType.PRIVATE, True)
    else:
        await callback.answer("Неизвестное действие.")
        return

    try:
        await callback.message.edit_text(body, reply_markup=keyboard)
    except Exception as exc:
        if "message is not modified" not in str(exc).lower():
            log.debug("Could not edit admin menu message: %s", exc)
    await callback.answer()

@router.message(F.chat.type == ChatType.PRIVATE, F.text, lambda message: bool(message.from_user and message.from_user.id in _ADMIN_INPUT_STATE))
async def admin_inline_input_handler(message: Message) -> None:
    if not message.from_user:
        return
    action = _ADMIN_INPUT_STATE.get(message.from_user.id)
    if not action:
        return
    if message.from_user.id != OWNER_ID and not await asyncio.to_thread(_operator_active, message.from_user.id):
        _ADMIN_INPUT_STATE.pop(message.from_user.id, None)
        return
    prefix = "/ban" if action == "ban" else "/unban"
    synthetic = message.model_copy(update={"text": f"{prefix} {message.text.strip()}"})
    _ADMIN_INPUT_STATE.pop(message.from_user.id, None)
    await _global_moderation_command(synthetic, remove=(action == "unban"))
    await message.answer("🛠 Панель управления:", reply_markup=admin_inline_keyboard())

@router.message(Command("status", "статусбота"))
@router.message(F.text.regexp(r"(?i)^\s*статус бота\s*$"))
async def owner_status(message: Message) -> None:
    if not await _owner_or_operator(message):
        return
    try:
        me = await get_bot_me_cached()
        telegram_state = f"OK (@{me.username or 'unknown'})"
    except Exception as exc:
        telegram_state = f"ошибка: {type(exc).__name__}"
    uptime = max(0, int(time.monotonic() - _PROCESS_STARTED))
    h, r = divmod(uptime, 3600); m, s = divmod(r, 60)
    users, maintenance = await asyncio.gather(
        asyncio.to_thread(db_rows, "bot_users", limit=1000),
        asyncio.to_thread(_global_setting, "maintenance", "off"),
    )
    await message.answer(
        "<b>📡 Статус GDE.WTF</b>\n"
        f"Telegram API: <code>{telegram_state}</code>\n"
        f"Процесс: <b>работает</b> · uptime <code>{h}ч {m}м {s}с</code>\n"
        f"База: <b>{'настроена' if db is not None else 'не настроена'}</b>\n"
        f"Записей пользователей в выборке: <b>{len(users)}</b>\n"
        f"Техобслуживание: <b>{'включено' if str(maintenance).lower() == 'on' else 'выключено'}</b>\n"
        f"Московское время: <code>{format_moscow_time(moscow_now())}</code>"
    )

# Cache diagnostics briefly so repeated owner checks do not add remote
# Telegram/PostgreSQL round-trips to command handling. Cached values retain their
# measured latency; they are never replaced with a fabricated low number.
_PING_CACHE: tuple[float, str, str] | None = None
_PING_CACHE_LOCK = asyncio.Lock()
_PING_CACHE_TTL = 15.0

@router.message(Command("ping", "пинг"))
async def owner_ping(message: Message) -> None:
    global _PING_CACHE
    if not await _owner_or_operator(message):
        return

    now = time.monotonic()
    cached = _PING_CACHE
    if cached is not None and now - cached[0] < _PING_CACHE_TTL:
        telegram, db_result = cached[1], cached[2]
    else:
        async with _PING_CACHE_LOCK:
            now = time.monotonic()
            cached = _PING_CACHE
            if cached is not None and now - cached[0] < _PING_CACHE_TTL:
                telegram, db_result = cached[1], cached[2]
            else:
                async def _telegram_probe() -> str:
                    # One bounded request is enough to measure a live Telegram
                    # round-trip. Four sequential probes made a cold /ping take
                    # 2-3 seconds and amplified transient network stalls.
                    started = time.perf_counter()
                    try:
                        await bot.get_me(request_timeout=0.8)
                        elapsed_ms = (time.perf_counter() - started) * 1000
                        return f"{elapsed_ms:.0f} мс · один замер"
                    except asyncio.TimeoutError:
                        return "тайм-аут (>800 мс)"
                    except Exception as exc:
                        return f"ошибка ({type(exc).__name__})"

                async def _PostgreSQL_probe() -> str:
                    if db is None:
                        return "не настроена"
                    def probe() -> str:
                        started = time.perf_counter()
                        try:
                            db.table("bot_users").select("user_id").limit(1).execute()
                            return f"OK · {(time.perf_counter()-started)*1000:.0f} мс"
                        except Exception as exc:
                            return f"ошибка ({type(exc).__name__})"
                    try:
                        return await asyncio.wait_for(asyncio.to_thread(probe), timeout=0.75)
                    except asyncio.TimeoutError:
                        return "тайм-аут (>750 мс)"

                # Parallel probes avoid summing Telegram and database round-trips.
                # Keep healthy measurements for 15s, but don't pin a transient
                # network/DB error in the cache for the full healthy-cache TTL.
                telegram, db_result = await asyncio.gather(_telegram_probe(), _PostgreSQL_probe())
                _PING_CACHE = (time.monotonic(), telegram, db_result)
                if "ошибка" in telegram or "тайм-аут" in telegram or "ошибка" in db_result or "тайм-аут" in db_result:
                    # Failed probes are refreshed quickly on the next request.
                    _PING_CACHE = (time.monotonic() - (_PING_CACHE_TTL - 3.0), telegram, db_result)

    await message.answer(format_panel(
        "ПРОВЕРКА СОЕДИНЕНИЯ",
        f"Telegram API: <b>{telegram}</b>\nPostgreSQL: <b>{db_result}</b>\n<i>Показания обновляются раз в 15 секунд.</i>",
        "GDE.WTF · технический статус",
    ))

@router.message(Command("diag", "diagnostics"))
@router.message(F.text.regexp(r"(?i)^\s*диагностика\s*$"))
async def owner_diagnostics(message: Message) -> None:
    if not await _owner_or_operator(message):
        return
    checks = [
        ("Python", sys.version.split()[0]),
        ("Платформа", platform.platform()),
        ("Часовой пояс", "Europe/Moscow (UTC+3)"),
        ("TELEGRAM_BOT_TOKEN задан", "да" if BOT_TOKEN else "нет"),
        ("DATABASE_URL задан", "да" if DATABASE_URL else "нет"),
        ("BOT_OWNER_ID", str(OWNER_ID)),
    ]
    lines = [f"• {name}: <code>{val}</code>" for name, val in checks]
    if db is not None:
        # These probes are independent. Run them concurrently in worker threads:
        # the previous synchronous loop blocked the event loop and added each
        # PostgreSQL round-trip to /diag latency, delaying other incoming updates.
        tables = (
            "bot_users", "bot_audit", "bot_chat_settings",
            "bot_global_settings", "bot_operators",
            "bot_global_bans", "bot_trusted_users",
        )

        def _probe_table(table: str) -> tuple[str, bool]:
            try:
                db.table(table).select("*").limit(1).execute()
                return table, True
            except Exception as exc:
                log.warning("Diagnostic table probe failed: table=%s error=%s", table, type(exc).__name__)
                return table, False

        probe_results = await asyncio.gather(
            *(asyncio.to_thread(_probe_table, table) for table in tables),
            return_exceptions=True,
        )
        for result in probe_results:
            if isinstance(result, Exception):
                lines.append("• Проверка таблиц: <b>ошибка проверки</b>")
                continue
            table, ok = result
            status = "OK" if ok else "нет доступа/таблица не создана"
            lines.append(f"• {table}: <b>{status}</b>")
    recent_latencies = [elapsed for elapsed, _kind in list(_COMMAND_LATENCIES)[-100:]]
    if recent_latencies:
        ordered = sorted(recent_latencies)
        p95 = ordered[min(len(ordered) - 1, int(len(ordered) * 0.95))]
        lines.append(f"• Обработчики: p50={ordered[len(ordered)//2]*1000:.0f} мс; p95={p95*1000:.0f} мс (последние {len(ordered)} обновлений)")
    lines.append(f"• Очередь статистики: {_ACTIVITY_QUEUE.qsize()} в памяти")
    lines.append(f"• Локальный журнал статистики: {activity_spool_size()} событий")
    # Use the last startup schema check instead of firing another 20 sequential
    # PostgREST/RPC requests every time /diag is called.
    schema_problems = list(_SCHEMA_PROBLEMS) if _SCHEMA_PROBLEMS is not None else (
        [] if db is not None else ["PostgreSQL не настроен"]
    )
    schema_label = (
        "OK" if not schema_problems else "есть проблемы (" + str(len(schema_problems)) + ")"
    )
    if _SCHEMA_PROBLEMS is None and db is not None:
        schema_label = "проверка при запуске ещё не завершена"
    lines.append(f"• Схема PostgreSQL: {schema_label}")
    details = "\n".join(lines)
    if schema_problems:
        details += "\n\n<b>Проблемы схемы:</b>\n" + "\n".join(escape(x) for x in schema_problems)
    await message.answer(format_panel(
        "ТЕХНИЧЕСКАЯ ДИАГНОСТИКА",
        details,
        "GDE.WTF · секретные значения не выводятся",
    ))

@router.message(Command("globalstats", "глобальнаястатистика"))
@router.message(F.text.regexp(r"(?i)^\s*глобальная статистика\s*$"))
async def owner_global_stats(message: Message) -> None:
    if not await _owner_or_operator(message):
        return
    rows = await asyncio.to_thread(db_rows, "bot_users", limit=1000)
    audits = await asyncio.to_thread(db_rows, "bot_audit", limit=1000)
    chats = {r.get("chat_id") for r in rows if r.get("chat_id") is not None}
    messages = sum(int(r.get("messages") or 0) for r in rows)
    warns = sum(int(r.get("warns") or 0) for r in rows)
    await message.answer(
        "<b>🌐 Глобальная статистика</b>\n"
        f"Пользовательских записей (выборка до 1000): <b>{len(rows)}</b>\n"
        f"Чатов в выборке: <b>{len(chats)}</b>\n"
        f"Сообщений по счётчикам: <b>{messages}</b>\nПредупреждений по счётчикам: <b>{warns}</b>\n"
        f"Записей аудита в выборке: <b>{len(audits)}</b>\nВремя: <code>{format_moscow_time(moscow_now())}</code>"
    )

@router.message(Command("logs"))
@router.message(F.text.regexp(r"(?i)^\s*логи(?:\s+\d+)?\s*$"))
async def owner_logs(message: Message) -> None:
    if not await _owner_or_operator(message):
        return
    count = 10
    args = args_after_command(message)
    # Russian phrase has no slash command token; parse trailing integer directly.
    match = re.search(r"(?:логи|/logs)\s+(\d+)", message.text or "", re.I)
    if match:
        count = max(1, min(20, int(match.group(1))))
    rows = await asyncio.to_thread(db_rows, "bot_audit", limit=count, order="created_at")
    if not rows:
        await message.answer("Логи пока пусты или таблица bot_audit недоступна.")
        return
    entries=[]
    for row in rows:
        created = row.get("created_at")
        stamp = str(created or "время неизвестно")
        try:
            stamp = format_moscow_time(datetime.fromisoformat(stamp.replace("Z", "+00:00")))
        except Exception:
            pass
        # Escape the complete value before inserting it into Telegram HTML.
        detail = escape(str(row.get("details") or "—")[:150])
        action = escape(str(row.get("action") or "?"))
        actor_id = escape(str(row.get("actor_id") or "?"))
        target_id = escape(str(row.get("target_id") or "—"))
        entries.append(
            f"• <code>{escape(stamp)}</code> · <b>{action}</b> · "
            f"actor <code>{actor_id}</code> · target <code>{target_id}</code>\n  {detail}"
        )

    # Telegram limits a message to 4096 characters. Keep each chunk well below
    # that limit and never split an individual audit event across messages.
    chunks: list[list[str]] = []
    current: list[str] = []
    for entry in entries:
        candidate = "\n\n".join((*current, entry))
        if current and len(candidate) > 3400:
            chunks.append(current)
            current = [entry]
        else:
            current.append(entry)
    if current:
        chunks.append(current)

    total = len(chunks)
    for index, chunk in enumerate(chunks, start=1):
        heading = (
            "<b>📜 Последние события</b>"
            if total == 1
            else f"<b>📜 Последние события · часть {index}/{total}</b>"
        )
        await message.answer(
            heading + "\n\n" + "\n\n".join(chunk),
            disable_web_page_preview=True,
        )

@router.message(Command("audit"))
@router.message(F.text.regexp(r"(?i)^\s*аудит\s+\d+\s*$"))
async def owner_audit_user(message: Message) -> None:
    if not await _owner_or_operator(message):
        return
    match = re.search(r"(?:/audit|аудит)\s+(\d+)", message.text or "", re.I)
    if not match:
        await message.answer("Формат: <code>/audit USER_ID</code> или <code>аудит USER_ID</code>")
        return
    uid=int(match.group(1))
    rows=await asyncio.to_thread(db_rows, "bot_audit", limit=20, order="created_at", target_id=uid)
    if not rows:
        await message.answer("По этому ID записей аудита не найдено.")
        return
    await message.answer("<b>Аудит ID " + str(uid) + "</b>\n" + "\n".join(
        f"• {r.get('action','?')} · {r.get('created_at','?')} · {(r.get('details') or '—')[:180]}" for r in rows
    ))

@router.message(Command("version", "версия"))
async def owner_version(message: Message) -> None:
    if not await _owner_or_operator(message): return
    await message.answer(f"GDE.WTF · сборка <code>2026.10-owner-console</code>\nPython <code>{sys.version.split()[0]}</code>\nМСК <code>{format_moscow_time(moscow_now())}</code>")

@router.message(Command("modules", "модули"))
async def owner_modules(message: Message) -> None:
    if not await _owner_or_operator(message): return
    modules = ["профили/активность", "модерация: mute/ban/unban/kick/warn", "аудит действий", "фильтры антиспам", "московское время", "панель овнера", "диагностика", "статистика"]
    await message.answer("<b>🧩 Модули основного iris.py</b>\n" + "\n".join("• " + m + " — загружен" for m in modules) + "\n\nОтдельный moderation_full.py не импортируется автоматически: у него legacy-зависимости.")

@router.message(Command("load", "нагрузка"))
async def owner_load(message: Message) -> None:
    if not await _owner_or_operator(message): return
    tasks = len(asyncio.all_tasks()) if hasattr(asyncio, "all_tasks") else -1
    uptime = int(time.monotonic() - _PROCESS_STARTED)
    await message.answer(f"<b>⚙️ Нагрузка процесса</b>\nТекущих asyncio-задач: <code>{tasks}</code>\nUptime: <code>{uptime} сек.</code>\nPID: <code>{os.getpid()}</code>\nCPU/RAM точные метрики недоступны без psutil.")

@router.message(Command("maintenance", "техобслуживание"))
@router.message(F.text.regexp(r"(?i)^\s*техобслуживание(?:\s+(?:on|off|статус|вкл|выкл))?\s*$"))
async def owner_maintenance(message: Message) -> None:
    if not await _owner_only(message): return
    raw=(message.text or "").lower().strip()
    if raw.startswith("/maintenance"):
        args=args_after_command(message); action=args[0].lower() if args else "status"
    else:
        parts=raw.split(); action=parts[1] if len(parts)>1 else "status"
    if action in {"on", "вкл", "включить"}:
        value="on"
    elif action in {"off", "выкл", "выключить"}:
        value="off"
    elif action in {"status", "статус"}:
        value=str(await asyncio.to_thread(_global_setting, "maintenance", "off")).lower()
    else:
        await message.answer("Формат: <code>/maintenance on</code> или <code>/maintenance off</code>.")
        return
    if action not in {"status", "статус"}:
        persisted = await asyncio.to_thread(_set_global_setting, "maintenance", value)
        if not persisted:
            await message.answer("⚠️ Флаг техобслуживания изменён в памяти, но не подтверждён базой. Проверь таблицу bot_global_settings.")
            return
        await audit_wait(message.chat.id, message.from_user.id, "maintenance", None, value)
    await message.answer(f"🛠 Техобслуживание: <b>{'включено' if value == 'on' else 'выключено'}</b>.")

@router.message(Command("operator"))
@router.message(F.text.regexp(r"(?i)^\s*выдать доступ\s+\d+\s*$"))
async def owner_add_operator(message: Message) -> None:
    if not await _owner_only(message): return
    match=re.search(r"(?:/operator|выдать доступ)\s+(\d+)", message.text or "", re.I)
    if not match:
        await message.answer("Формат: <code>/operator USER_ID</code> или <code>выдать доступ USER_ID</code>")
        return
    uid=int(match.group(1))
    if uid == OWNER_ID:
        await message.answer("Этот ID уже является овнером."); return
    row=await asyncio.to_thread(db_upsert, "bot_operators", {"user_id":uid,"active":True,"created_by":OWNER_ID,"created_at":datetime.now(timezone.utc).isoformat()}, "user_id")
    if row:
        audit(message.chat.id, OWNER_ID, "operator_add", uid, "operator granted")
        await message.answer(f"✅ Доступ оператора выдан ID <code>{uid}</code>.")
    else:
        await message.answer("Не удалось сохранить доступ. Создай таблицу bot_operators из schema.sql и проверь PostgreSQL.")

@router.message(Command("revokeoperator"))
@router.message(F.text.regexp(r"(?i)^\s*отозвать доступ\s+\d+\s*$"))
async def owner_revoke_operator(message: Message) -> None:
    if not await _owner_only(message): return
    match=re.search(r"(?:/revokeoperator|отозвать доступ)\s+(\d+)", message.text or "", re.I)
    if not match:
        await message.answer("Формат: <code>/revokeoperator USER_ID</code> или <code>отозвать доступ USER_ID</code>"); return
    uid=int(match.group(1))
    row=await asyncio.to_thread(db_upsert, "bot_operators", {"user_id":uid,"active":False,"created_by":OWNER_ID,"created_at":datetime.now(timezone.utc).isoformat()}, "user_id")
    if row:
        audit(message.chat.id, OWNER_ID, "operator_revoke", uid, "operator revoked")
        await message.answer(f"🔒 Доступ ID <code>{uid}</code> отозван.")
    else: await message.answer("Не удалось обновить доступ. Проверь таблицу bot_operators в PostgreSQL.")

@router.message(Command("operators", "операторы"))
async def owner_list_operators(message: Message) -> None:
    if not await _owner_only(message): return
    rows=await asyncio.to_thread(db_rows, "bot_operators", limit=100, order="created_at")
    if not rows:
        await message.answer("Список пуст или таблица bot_operators не создана."); return
    await message.answer("<b>Операторы</b>\n" + "\n".join(f"• <code>{r.get('user_id')}</code> — {'активен' if r.get('active') else 'отозван'}" for r in rows))

def _find_known_user_by_username(username: str) -> dict | None:
    """Resolve only usernames the bot has observed; Telegram cannot enumerate arbitrary users by username."""
    if db is None:
        return None
    try:
        result = db.table("bot_users").select("user_id,username,first_name").ilike(
            "username", username.lstrip("@")
        ).limit(1).execute()
        rows = result.data or []
        return rows[0] if rows else None
    except Exception:
        log.exception("Could not resolve known username for global moderation")
        return None

async def _resolve_global_target(token: str) -> tuple[int, str] | None:
    token = (token or "").strip().rstrip(",")
    if re.fullmatch(r"\d{1,20}", token):
        uid = int(token)
        row = await asyncio.to_thread(db_one, "bot_users", user_id=uid)
        username = (row or {}).get("username")
        name = f"@{username}" if username else f"ID {uid}"
        return uid, name
    username = token.lstrip("@")
    if not re.fullmatch(r"[A-Za-z0-9_]{5,32}", username):
        return None
    row = await asyncio.to_thread(_find_known_user_by_username, username)
    if not row or not row.get("user_id"):
        return None
    return int(row["user_id"]), f"@{row.get('username') or username}"

async def _notify_global_action(message: Message, uid: int, target_label: str,
                                action: str, reason: str = "", duration_label: str | None = None,
                                expires_at: str | None = None) -> tuple[bool, bool]:
    """Notify target and owner; Telegram may reject DMs if the target never started the bot."""
    if action == "ban":
        duration_text = f" на <b>{escape(duration_label)}</b>" if duration_label else " <b>навсегда</b>"
        user_text = (
            f"⛔ <b>Доступ к GDE.WTF ограничен{duration_text}.</b>\n"
            f"Причина: {escape(reason or 'причина не указана')}\n"
            "Если считаете это ошибкой, свяжитесь с владельцем бота."
        )
        owner_text = (
            f"🚫 <b>Глобальный бан выдан</b>\nПользователь: {escape(target_label)} "
            f"(<code>{uid}</code>)\nСрок:{duration_text}\nПричина: {escape(reason or 'причина не указана')}\n"
            f"Кто выдал: <code>{message.from_user.id if message.from_user else 0}</code>"
        )
    else:
        user_text = "✅ <b>Глобальный запрет GDE.WTF снят.</b> Вы снова можете пользоваться ботом."
        owner_text = (
            f"✅ <b>Глобальный бан снят</b>\nПользователь: {escape(target_label)} "
            f"(<code>{uid}</code>)\nКто снял: <code>{message.from_user.id if message.from_user else 0}</code>"
        )
    user_notified = False
    owner_notified = False
    try:
        await bot.send_message(uid, user_text)
        user_notified = True
    except Exception as exc:
        log.info("Could not DM global moderation notice to user %s: %s", uid, type(exc).__name__)
    actor_id = message.from_user.id if message.from_user else 0
    # The command response itself informs the owner if they issued it in their private chat.
    if not (actor_id == OWNER_ID and message.chat.type == ChatType.PRIVATE and message.chat.id == OWNER_ID):
        try:
            await bot.send_message(OWNER_ID, owner_text)
            owner_notified = True
        except Exception as exc:
            log.warning("Could not DM owner global moderation notice: %s", type(exc).__name__)
    return user_notified, owner_notified

async def _global_moderation_command(message: Message, remove: bool = False) -> None:
    raw = (message.text or "").strip()
    match = re.match(
        r"(?is)^/(?:globalban|globanban|globalunban|globanunban|ban|unban)(?:@\w+)?\s*(.*)$",
        raw,
    )
    if match:
        rest = match.group(1).strip()
    else:
        natural = re.match(r"(?is)^\s*глобальный\s+(?:бан|разбан)\s+(.*)$", raw)
        rest = natural.group(1).strip() if natural else ""
    parts = rest.split()
    if not parts:
        verb = "/unban" if remove else "/ban"
        await message.answer(f"Формат: <code>{verb} ID|@username [срок] причина</code>")
        return
    resolved = await _resolve_global_target(parts[0])
    if not resolved:
        await message.answer(
            "❌ Не удалось найти пользователя. Укажи числовой Telegram ID или @username, "
            "который бот уже встречал в чате/базе. Telegram не позволяет боту искать любого человека по username."
        )
        return
    uid, target_label = resolved
    if uid == OWNER_ID:
        await message.answer("⛔ Нельзя заблокировать или разбанить овнера через модерацию.")
        return
    actor_id = message.from_user.id if message.from_user else 0
    tail = parts[1:]
    now_iso = datetime.now(timezone.utc).isoformat()
    if remove:
        row = await asyncio.to_thread(db_upsert, "bot_global_bans", {
            "user_id": uid, "active": False, "reason": "", "actor_id": actor_id,
            "created_at": now_iso, "expires_at": None,
        }, "user_id")
        if not row:
            await message.answer("❌ Не удалось снять бан. Проверь PostgreSQL и выполни миграцию из schema.sql.")
            return
        _GLOBAL_BAN_CACHE[uid] = (False, time.monotonic() + _GLOBAL_BAN_TTL)
        await asyncio.to_thread(audit, message.chat.id, actor_id, "globalunban", uid, "global ban removed")
        user_notified, owner_notified = await _notify_global_action(message, uid, target_label, "unban")
        notice = "Уведомление пользователю отправлено." if user_notified else "Пользователь не получил личное уведомление (возможно, не запускал бота)."
        await message.answer(f"✅ Глобальный бан снят: {escape(target_label)} (<code>{uid}</code>).\n{notice}")
        return

    forever_words = {"навсегда", "бессрочно", "перманентно", "постоянно", "вечный", "вечная", "вечное"}
    duration: timedelta | None = None
    duration_label: str | None = None
    if tail and tail[0].lower().strip(",.;:") in forever_words:
        reason = " ".join(tail[1:]).strip(" ,.;:-") or "причина не указана"
    else:
        parsed = parse_duration_prefix(tail) if tail else None
        if parsed:
            duration, consumed, duration_label = parsed
            reason = " ".join(tail[consumed:]).strip(" ,.;:-") or "причина не указана"
        else:
            reason = " ".join(tail).strip(" ,.;:-") or "причина не указана"
    expires_at = (datetime.now(timezone.utc) + duration).isoformat() if duration else None
    row = await asyncio.to_thread(db_upsert, "bot_global_bans", {
        "user_id": uid, "active": True, "reason": reason, "actor_id": actor_id,
        "created_at": now_iso, "expires_at": expires_at,
    }, "user_id")
    if not row:
        await message.answer("❌ Не удалось сохранить глобальный бан. Проверь PostgreSQL и выполни миграцию из schema.sql.")
        return
    _GLOBAL_BAN_CACHE[uid] = (True, time.monotonic() + _GLOBAL_BAN_TTL)
    await asyncio.to_thread(audit, message.chat.id, actor_id, "globalban", uid, reason)
    user_notified, owner_notified = await _notify_global_action(
        message, uid, target_label, "ban", reason, duration_label, expires_at
    )
    term = f"на <b>{escape(duration_label)}</b>" if duration_label else "<b>навсегда</b>"
    user_notice = "Личное уведомление пользователю отправлено." if user_notified else "Пользователь не получил личное уведомление (возможно, не запускал бота)."
    await message.answer(
        f"🚫 Глобальный запрет включён: {escape(target_label)} (<code>{uid}</code>) {term}.\n"
        f"Причина: {escape(reason)}\n{user_notice}\n"
        "<i>Это блокировка функций GDE.WTF, не бан во всех Telegram-группах.</i>"
    )

@router.message(Command("globalban", "globanban"))
@router.message(F.text.regexp(r"(?i)^\s*глобальный\s+бан(?:\s+|$)"))
async def owner_global_ban(message: Message) -> None:
    if not await _owner_or_operator(message):
        return
    await _global_moderation_command(message, remove=False)

@router.message(Command("globalunban", "globanunban"))
@router.message(F.text.regexp(r"(?i)^\s*глобальный\s+разбан(?:\s+|$)"))
async def owner_global_unban(message: Message) -> None:
    if not await _owner_or_operator(message):
        return
    await _global_moderation_command(message, remove=True)

@router.message(Command("exportstats", "экспортстатистики"))
@router.message(F.text.regexp(r"(?i)^\s*экспорт статистики\s*$"))
async def owner_export_stats(message: Message) -> None:
    if not await _owner_only(message): return
    rows=await asyncio.to_thread(db_rows, "bot_users", limit=1000)
    data={"generated_at_moscow":format_moscow_time(moscow_now()),"sample_limit":1000,"rows":rows}
    raw=json.dumps(data, ensure_ascii=False, indent=2, default=str).encode("utf-8")
    await message.answer_document(BufferedInputFile(raw, filename="pear_cm_stats.json"), caption="Экспорт статистики (до 1000 записей; секреты не включены).")

@router.message(Command("permissions", "проверкаправ"))
@router.message(F.text.regexp(r"(?i)^\s*проверка прав\s*$"))
async def owner_permissions(message: Message) -> None:
    if not is_group(message):
        await message.answer("Запусти команду в группе, чтобы проверить права бота."); return
    try:
        me=await get_bot_me_cached(); member=await bot.get_chat_member(message.chat.id, me.id)
        if member.status not in (ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.CREATOR):
            await message.answer("⚠️ Бот не администратор группы. Мут/бан/удаление/закрепление могут не работать."); return
        flags=[]
        for attr,label in (("can_restrict_members","бан/мут"),("can_delete_messages","удаление"),("can_pin_messages","закрепление"),("can_invite_users","приглашения"),("can_manage_chat","управление чатом")):
            flags.append(f"• {label}: {'✅' if getattr(member,attr,False) else '❌'}")
        await message.answer("<b>Права бота</b>\n"+"\n".join(flags))
    except Exception as exc: await message.answer(f"Не удалось проверить права: <code>{type(exc).__name__}</code>")

@router.message(Command("calc", "калькулятор"))
@router.message(F.text.regexp(r"(?i)^\s*калькулятор\s+.+$"))
async def calculator_cmd(message: Message) -> None:
    raw=(message.text or "").strip()
    expr=re.sub(r"^(?:/calc(?:@\w+)?|/калькулятор|калькулятор)\s*", "", raw, flags=re.I).strip()
    if not expr:
        await message.answer("Формат: <code>/calc (12+8)*3</code>"); return
    try:
        tree=ast.parse(expr, mode="eval")
        allowed=(ast.Expression,ast.BinOp,ast.UnaryOp,ast.Constant,ast.Add,ast.Sub,ast.Mult,ast.Div,ast.FloorDiv,ast.Mod,ast.Pow,ast.USub,ast.UAdd,ast.Load)
        if any(not isinstance(n,allowed) for n in ast.walk(tree)): raise ValueError
        for n in ast.walk(tree):
            if isinstance(n,ast.Constant) and (not isinstance(n.value,(int,float)) or abs(n.value)>10**12): raise ValueError
            if isinstance(n,ast.Pow) and isinstance(n,ast.Constant) and abs(n.value)>10: raise ValueError
        result=eval(compile(tree,"<calc>","eval"),{"__builtins__":{}},{})
        if isinstance(result,float) and (result != result or abs(result)==float("inf")): raise ValueError
        await message.answer(f"🧮 <code>{expr}</code> = <b>{result}</b>")
    except Exception: await message.answer("Не получилось вычислить. Разрешены числа и операции + - * / // % **, без переменных и функций.")

@router.message(Command("random", "рандом"))
@router.message(F.text.regexp(r"(?i)^\s*рандом(?:\s+\d+\s+\d+)?\s*$"))
async def random_number_cmd(message: Message) -> None:
    raw=(message.text or "").strip()
    match=re.search(r"(?:/random|/рандом|рандом)\s+(\d+)\s+(\d+)",raw,re.I)
    lo,hi=(int(match.group(1)),int(match.group(2))) if match else (1,100)
    if lo>hi or hi-lo>10**9:
        await message.answer("Укажи корректный диапазон, например <code>/random 1 100</code>."); return
    await message.answer(f"🎲 Случайное число: <b>{random.randint(lo,hi)}</b>")

@router.message(Command("dice", "кубик"))
@router.message(F.text.regexp(r"(?i)^\s*кубик\s*$"))
async def dice_cmd(message: Message) -> None:
    await message.answer_dice(emoji="🎲")

@router.message(Command("date", "дата"))
@router.message(F.text.regexp(r"(?i)^\s*дата\s*$"))
async def date_cmd(message: Message) -> None:
    now=moscow_now()
    await message.answer(f"🕒 <b>{format_moscow_time(now)}</b>\nЧасовой пояс: <code>Europe/Moscow (UTC+3)</code>")

@router.message(Command("activity", "актив"))
@router.message(F.text.regexp(r"(?i)^\s*актив\s*$"))
async def activity_cmd(message: Message) -> None:
    rows=await asyncio.to_thread(db_rows,"bot_users",limit=10,order="messages",chat_id=message.chat.id)
    if not rows:
        await message.answer("Пока нет статистики активности в этой группе."); return
    lines=[]
    for idx,row in enumerate(rows,1):
        name=(row.get("first_name") or row.get("username") or str(row.get("user_id"))).replace("<","&lt;").replace(">","&gt;")
        lines.append(f"{idx}. {name} — <b>{int(row.get('messages') or 0)}</b> сообщений")
    await message.answer("<b>📈 Активные участники (сохранённые счётчики)</b>\n"+"\n".join(lines))

@router.message(Command("suggest", "предложение"))
@router.message(F.text.regexp(r"(?i)^\s*предложение\s+.+$"))
async def suggestion_cmd(message: Message) -> None:
    if not message.from_user:
        return
    raw=(message.text or "")
    text_value=re.sub(r"^(?:/suggest(?:@\w+)?|/предложение|предложение)\s*", "", raw, flags=re.I).strip()
    if not text_value:
        await message.answer("Формат: <code>/suggest идея</code>"); return
    row=await asyncio.to_thread(db_insert, "bot_reports", {"chat_id":message.chat.id,"reporter_id":message.from_user.id,"message_id":None,"details":"ПРЕДЛОЖЕНИЕ: "+text_value[:1400],"status":"suggestion","created_at":datetime.now(timezone.utc).isoformat()})
    await message.answer("💡 Предложение сохранено." if row else "Таблица bot_reports недоступна. Примените schema.sql.")

@router.message(Command("quote", "цитата"))
@router.message(F.text.regexp(r"(?i)^\s*цитата\s*$"))
async def quote_cmd(message: Message) -> None:
    if not message.reply_to_message:
        await message.answer("Ответь на сообщение командой <code>/quote</code> или <code>цитата</code>."); return
    src=message.reply_to_message
    text_value=(src.text or src.caption or "[сообщение без текста]")[:2500]
    author=src.from_user.full_name if src.from_user else "неизвестный автор"
    await message.answer(f"<blockquote>{text_value.replace('&','&amp;').replace('<','&lt;').replace('>','&gt;')}</blockquote>\n— {author}\n<code>{format_moscow_time(moscow_now())}</code>")

@router.message(Command("favorites", "избранное"))
@router.message(F.text.regexp(r"(?i)^\s*избранное\s*$"))
async def favorites_cmd(message: Message) -> None:
    if not message.from_user:
        return
    if not message.reply_to_message:
        await message.answer("Ответь на сообщение командой <code>/favorites</code>, чтобы сохранить его в избранное."); return
    src=message.reply_to_message
    text_value=(src.text or src.caption or f"message_id={src.message_id}")[:2500]
    row=await asyncio.to_thread(db_insert, "bot_notes", {"user_id":message.from_user.id,"content":f"ИЗБРАННОЕ · chat={src.chat.id} · message={src.message_id}\n{text_value}","created_at":datetime.now(timezone.utc).isoformat()})
    await message.answer("⭐ Сообщение сохранено в личные заметки." if row else "Не удалось сохранить: проверь таблицу bot_notes из schema.sql.")

@router.message(Command("achievements", "достижения"))
@router.message(F.text.regexp(r"(?i)^\s*достижения\s*$"))
async def achievements_cmd(message: Message) -> None:
    if not message.from_user:
        return
    row=await asyncio.to_thread(db_one,"bot_users",user_id=message.from_user.id,chat_id=message.chat.id) or {}
    msgs=int(row.get("messages") or 0); warns=int(row.get("warns") or 0)
    badges=[]
    if msgs>=1: badges.append("🌱 Первое сообщение")
    if msgs>=100: badges.append("💬 100 сообщений")
    if msgs>=1000: badges.append("🔥 1000 сообщений")
    if warns==0 and msgs>=50: badges.append("🛡 Аккуратный участник")
    await message.answer("<b>🏅 Достижения</b>\n"+("\n".join(badges) if badges else "Пока нет достижений — участвуй в общении!"))

@router.message(Command("language", "язык"))
@router.message(F.text.regexp(r"(?i)^\s*язык\s*$"))
async def language_cmd(message: Message) -> None:
    await message.answer("🌐 Сейчас интерфейс GDE.WTF работает на русском. Переключение языка будет доступно после добавления сохранения пользовательских предпочтений.")

@router.message(Command("notifications", "уведомления"))
@router.message(F.text.regexp(r"(?i)^\s*уведомления\s*$"))
async def notifications_cmd(message: Message) -> None:
    await message.answer("🔔 Личные уведомления пока не настраиваются отдельно. Команда зарезервирована, настройки можно добавить в следующем этапе.")

@router.message(Command("online", "ктоонлайн"))
@router.message(F.text.regexp(r"(?i)^\s*кто онлайн\s*$"))
async def online_cmd(message: Message) -> None:
    rows=await asyncio.to_thread(db_rows,"bot_users",limit=20,order="last_seen",chat_id=message.chat.id)
    if not rows:
        await message.answer("Нет сохранённой активности."); return
    lines=[]
    for row in rows:
        name=(row.get("first_name") or row.get("username") or str(row.get("user_id"))).replace("<","&lt;").replace(">","&gt;")
        stamp=row.get("last_seen") or "неизвестно"
        lines.append(f"• {name} — последнее сообщение: <code>{stamp}</code>")
    await message.answer("<b>🟢 Недавно активные (это не список онлайн-статуса Telegram)</b>\n"+"\n".join(lines))



# ── Global error handling / startup ──────────────────────────────────────────
# Prevent an exception affecting multiple incoming updates from spamming the chat.
_ERROR_NOTICE_LAST_SENT: dict[int, float] = {}
_ERROR_NOTICE_COOLDOWN_SECONDS = 60.0

@dp.errors()
async def global_error_handler(event) -> bool:
    exc = getattr(event, "exception", event)
    log.error("Unhandled update error: %r", exc, exc_info=(type(exc), exc, exc.__traceback__))
    # Do not attempt a second Telegram request when the first one failed at the
    # transport/rate-limit layer; it only creates another unhandled exception.
    if isinstance(exc, (TelegramNetworkError, TelegramServerError, TelegramRetryAfter)):
        return True
    update = getattr(event, "update", None)
    message = (
        getattr(update, "message", None)
        or getattr(update, "edited_message", None)
        or getattr(getattr(update, "callback_query", None), "message", None)
    )
    if message is not None:
        chat_id = getattr(getattr(message, "chat", None), "id", None)
        now = time.monotonic()
        # Log every failure, but send at most one user-facing notice per chat/minute.
        if chat_id is not None and now - _ERROR_NOTICE_LAST_SENT.get(chat_id, 0.0) >= _ERROR_NOTICE_COOLDOWN_SECONDS:
            _ERROR_NOTICE_LAST_SENT[chat_id] = now
            try:
                await message.answer(
                    "⚠️ Внутренняя ошибка бота. Подробности записаны в журнал."
                )
            except TelegramRetryAfter as send_exc:
                log.warning("Error notice rate-limited by Telegram; retry after %s seconds", send_exc.retry_after)
            except Exception:
                log.exception("Could not send the user-facing internal-error notice")
    return True

# Extra Russian moderation aliases. Normalize synonyms before invoking the existing
# permission-checked handlers so reply-to-message targeting and protections remain.
_MODERATION_ALIAS_GROUPS = [
    (re.compile(r"(?i)^\s*[.!/]?(?:выкинуть|выкинь|выкиньте|вышвырнуть|вышвырни|вышвырните|выдворить|выдворите|удалить\s+из\s+чата|убрать\s+из\s+чата)\b\s*(.*)$"), "кик"),
    (re.compile(r"(?i)^\s*[.!/]?(?:заблокировать|заблокируй|заблокируйте|забанить|забань|забаньте|вбанить|вбань|бань|баньте|отправить\s+в\s+бан|дать\s+бан|выдать\s+бан)\b\s*(.*)$"), "бан"),
    (re.compile(r"(?i)^\s*[.!/]?(?:отбанить|разбанить|разбань|разбаньте|разблокировать|разблокируй|разблокируйте|снять\s+блокировку|отменить\s+бан|отмени\s+бан|отмените\s+бан)\b\s*(.*)$"), "разбан"),
    (re.compile(r"(?i)^\s*[.!/]?(?:замутить|замуть|замутьте|заглушить|заглуши|заглушите|приглушить|приглуши|приглушите|заткнуть|заткни|заткните|выдать\s+мут|дать\s+мут|включить\s+мут)\b\s*(.*)$"), "мут"),
    (re.compile(r"(?i)^\s*[.!/]?(?:разглушить|разглуши|разглушите|анмутить|анмуть|анмутьте|снять\s+ограничение|вернуть\s+голос|убрать\s+мут|сними\s+мут|снимите\s+мут)\b\s*(.*)$"), "размут"),
    (re.compile(r"(?i)^\s*[.!/]?(?:выдать\s+предупреждение|дать\s+предупреждение|объявить\s+предупреждение|предупреди|предупредите|выписать\s+варн|выпиши\s+варн|выпишите\s+варн|замечание)\b\s*(.*)$"), "варн"),
    (re.compile(r"(?i)^\s*[.!/]?(?:убрать\s+предупреждение|снять\s+предупреждение|сними\s+предупреждение|снимите\s+предупреждение|удалить\s+варн|удали\s+варн|удалите\s+варн|аннулировать\s+варн)\b\s*(.*)$"), "снять варн"),
]
@router.message(F.text.regexp(r"(?i)^\s*[.!/]?(?:выкинуть|выкинь|выкиньте|вышвырнуть|вышвырни|вышвырните|удалить\s+из\s+чата|убрать\s+из\s+чата|заблокировать|заблокируй|заблокируйте|забанить|забань|забаньте|вбанить|вбань|бань|баньте|отбанить|разбанить|разбань|разбаньте|разблокировать|разблокируй|разблокируйте|снять\s+блокировку|отменить\s+бан|отмени\s+бан|отмените\s+бан|замутить|замуть|замутьте|заглушить|заглуши|заглушите|приглушить|приглуши|приглушите|заткнуть|заткни|заткните|выдать\s+мут|дать\s+мут|включить\s+мут|разглушить|разглуши|разглушите|анмутить|анмуть|анмутьте|снять\s+ограничение|вернуть\s+голос|убрать\s+мут|сними\s+мут|снимите\s+мут|выдать\s+предупреждение|дать\s+предупреждение|объявить\s+предупреждение|предупреди|предупредите|выписать\s+варн|выпиши\s+варн|выпишите\s+варн|замечание|убрать\s+предупреждение|снять\s+предупреждение|сними\s+предупреждение|снимите\s+предупреждение|удалить\s+варн|удали\s+варн|удалите\s+варн|аннулировать\s+варн)(?:\s|$)"))
async def extra_moderation_aliases(message: Message) -> None:
    raw = (message.text or "").strip()
    for pattern, canonical in _MODERATION_ALIAS_GROUPS:
        match = pattern.match(raw)
        if not match:
            continue
        remainder = match.group(1).strip()
        synthetic = message.model_copy(update={"text": f"{canonical} {remainder}".strip()})
        if canonical == "кик":
            await kick_cmd(synthetic)
        elif canonical == "бан":
            await ban_cmd(synthetic)
        elif canonical == "разбан":
            await unban_cmd(synthetic)
        elif canonical == "мут":
            await mute_cmd(synthetic)
        elif canonical == "размут":
            await unmute_cmd(synthetic)
        elif canonical == "варн":
            await warn_cmd(synthetic)
        elif canonical == "снять варн":
            await unwarn_cmd(synthetic)
        return


async def _worker_watchdog(
    tasks: dict[str, asyncio.Task],
    factories: dict[str, Any],
) -> None:
    """Restart crashed background workers and report event-loop stalls."""
    previous = time.monotonic()
    while True:
        await asyncio.sleep(5)
        now = time.monotonic()
        lag = now - previous - 5
        previous = now
        if lag > 2:
            log.error("Event loop lag detected: %.2fs; a synchronous/blocking handler may be stalling updates", lag)
        for name, task in list(tasks.items()):
            if task.done():
                try:
                    error = task.exception()
                except asyncio.CancelledError:
                    error = None
                if error:
                    log.error("Background worker %s crashed: %r; restarting", name, error)
                else:
                    log.error("Background worker %s stopped unexpectedly; restarting", name)
                tasks[name] = asyncio.create_task(factories[name](), name=name)


async def _configure_telegram_menu(
    *,
    group_commands: list[BotCommand],
    private_commands: list[BotCommand],
    owner_commands: list[BotCommand],
) -> None:
    """Apply cosmetic Telegram settings without blocking bot startup."""
    actions = [
        (
            "Mini App menu button",
            lambda: bot.set_chat_menu_button(
                menu_button=MenuButtonWebApp(
                    text="Открыть GDE.WTF",
                    web_app=WebAppInfo(url=MINI_APP_URL),
                ),
                request_timeout=8,
            ),
        ),
        *[
            (
                label,
                lambda commands=commands, scope=scope: bot.set_my_commands(
                    commands, scope=scope, request_timeout=8
                ),
            )
            for label, commands, scope in (
                ("group commands", group_commands, BotCommandScopeAllGroupChats()),
                ("private commands", private_commands, BotCommandScopeAllPrivateChats()),
                ("owner commands", private_commands + owner_commands, BotCommandScopeChat(chat_id=OWNER_ID)),
            )
        ],
    ]
    for label, action in actions:
        for attempt in range(1, 4):
            try:
                await action()
                if attempt == 1:
                    log.info("Telegram setting configured: %s", label)
                else:
                    log.info("Telegram setting configured after retry %s/3: %s", attempt, label)
                break
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if attempt == 3:
                    log.warning(
                        "Telegram setting unavailable after 3 attempts; polling remains active (%s): %s",
                        label, str(exc)[:180],
                    )
                else:
                    await asyncio.sleep(0.5 * attempt)


async def main() -> None:
    global _SCHEMA_PROBLEMS, _GDEWTF_CITY_DIRECTORY_TASK, _WARN_DURATION_SCHEMA_READY
    log.info("GDE.WTF build tag: gdewtf-city-swr-20261204-r1")
    # Do not change Telegram bot profile fields on every process start. Telegram
    # rate-limits setMyName/setMyDescription; branding should be configured once
    # manually, not repeated during host restarts/deployments.
    if db is None:
        raise RuntimeError("PostgreSQL is required for persistent update deduplication and operation journaling.")
    # Do not start polling until the durable idempotency tables exist. Continuing
    # without them would silently disable duplicate protection and block every
    # GDE.WTF mutation journal write. run_forever applies bounded restart backoff.
    await asyncio.to_thread(ensure_reliability_schema, db)
    log.info("Persistent Telegram update and GDE.WTF operation journals are ready")
    try:
        await asyncio.to_thread(_ensure_warn_duration_schema, db)
        _WARN_DURATION_SCHEMA_READY = True
        log.info("Chat warnings now expire after 14 days; legacy warnings retain 7 days")
    except Exception:
        _WARN_DURATION_SCHEMA_READY = False
        log.exception("Warning duration schema migration failed; local warning issuance disabled")
    try:
        schema_problems = await asyncio.to_thread(check_schema, db)
        _SCHEMA_PROBLEMS = list(schema_problems)
        if schema_problems:
            log.error("PostgreSQL schema compatibility check found %s issue(s): %s",
                      len(schema_problems), " | ".join(schema_problems))
        else:
            log.info("PostgreSQL schema compatibility check passed")
    except Exception:
        # The required idempotency migrations have already succeeded. Broader
        # compatibility diagnostics must not hold polling hostage during a transient read failure.
        log.exception("PostgreSQL compatibility diagnostics unavailable; required reliability schema is ready")
    # The durable spool survives process restarts when the host keeps its working directory.
    pending_count = activity_spool_size()
    if pending_count:
        log.warning("Replaying %s persisted activity events from the local spool", pending_count)
    # Меню команд разделено по контекстам: в группах — только управление чатом,
    # обычным пользователям в личке — пользовательские функции, овнерские команды —
    # только в личном чате владельца бота.
    group_commands = [
        BotCommand(command="start", description="Запустить бота"),
        BotCommand(command="help", description="Справка по командам чата"),
        BotCommand(command="commands", description="Все команды GDE.WTF"),
        BotCommand(command="admins", description="Администраторы чата"),
        BotCommand(command="warns", description="Мои предупреждения"),
        BotCommand(command="top", description="Топ за период"),
        BotCommand(command="mute", description="Мут (ответом)"),
        BotCommand(command="unmute", description="Снять мут (ответом)"),
        BotCommand(command="ban", description="Бан (ID/@username/ответом)"),
        BotCommand(command="unban", description="Разбанить по ID/@username"),
        BotCommand(command="premium", description="Статус GDE.WTF Premium"),
        BotCommand(command="kick", description="Исключить (ответом)"),
        BotCommand(command="warn", description="Предупреждение (ответом)"),
        BotCommand(command="del", description="Удалить сообщения"),
        BotCommand(command="openchat", description="Открыть чат"),
        BotCommand(command="closechat", description="Закрыть чат"),
        BotCommand(command="tempban", description="Временный бан"),
        BotCommand(command="history", description="История наказаний"),
        BotCommand(command="note", description="Заметка о пользователе"),
        BotCommand(command="trusted", description="Доверенные участники"),
        BotCommand(command="reasons", description="Шаблоны причин"),
        BotCommand(command="modrights", description="Пороги рангов команд"),
        BotCommand(command="filteraction", description="Действие антиспама"),
        BotCommand(command="schedule", description="Расписание чата"),
        BotCommand(command="modstats", description="Статистика модераторов"),
        BotCommand(command="whois", description="Карточка участника"),
        BotCommand(command="economy", description="Виртуальная экономика"),
        BotCommand(command="clan", description="Кланы чата"),
        BotCommand(command="profileform", description="Анкета участника"),
        BotCommand(command="awards", description="Мои награды"),
        BotCommand(command="sbor", description="Отметить участников чата"),
        BotCommand(command="exportsettings", description="Экспорт настроек"),
        BotCommand(command="importsettings", description="Импорт настроек"),
    ]
    private_commands = [
        BotCommand(command="start", description="Открыть меню бота"),
        BotCommand(command="help", description="Справка"),
        BotCommand(command="commands", description="Все команды GDE.WTF"),
        BotCommand(command="profile", description="Мой профиль"),
        BotCommand(command="warns", description="Мои предупреждения"),
        BotCommand(command="top", description="Топ участников"),
        BotCommand(command="calc", description="Калькулятор"),
        BotCommand(command="random", description="Случайное число"),
        BotCommand(command="dice", description="Бросить кубик"),
        BotCommand(command="date", description="Дата и московское время"),
        BotCommand(command="activity", description="Активность"),
        BotCommand(command="suggest", description="Предложить идею"),
        BotCommand(command="quote", description="Цитата из ответа"),
        BotCommand(command="favorites", description="Сохранить в избранное"),
        BotCommand(command="achievements", description="Достижения"),
        BotCommand(command="language", description="Язык интерфейса"),
        BotCommand(command="notifications", description="Уведомления"),
        BotCommand(command="online", description="Недавно активные"),
        BotCommand(command="report", description="Отправить жалобу"),
        BotCommand(command="appeal", description="Апелляция"),
    ]
    owner_commands = [
        BotCommand(command="owner", description="Панель овнера"),
        BotCommand(command="status", description="Статус процесса"),
        BotCommand(command="ping", description="Проверка Telegram и БД"),
        BotCommand(command="diag", description="Диагностика конфигурации"),
        BotCommand(command="globalstats", description="Глобальная статистика"),
        BotCommand(command="modules", description="Состояние модулей"),
        BotCommand(command="version", description="Версия бота"),
        BotCommand(command="logs", description="Последние записи аудита"),
        BotCommand(command="maintenance", description="Режим техобслуживания"),
        BotCommand(command="operator", description="Выдать доступ оператору"),
        BotCommand(command="revokeoperator", description="Отозвать доступ оператора"),
        BotCommand(command="operators", description="Список операторов"),
        BotCommand(command="globalban", description="Глобальный запрет в боте"),
        BotCommand(command="globalunban", description="Снять глобальный запрет"),
        BotCommand(command="exportstats", description="Экспорт статистики JSON"),
        BotCommand(command="permissions", description="Проверить права бота"),
        BotCommand(command="auditlog", description="Аудит действий"),
        BotCommand(command="reports", description="Очередь жалоб"),
        BotCommand(command="appeals", description="Очередь апелляций"),
        BotCommand(command="closereport", description="Закрыть жалобу"),
        BotCommand(command="closeappeal", description="Закрыть апелляцию"),
    ]
    # Cosmetic Telegram settings must never delay long polling. Configure them
    # in the background with bounded requests/retries; the bot starts receiving
    # updates immediately even when Telegram's control-plane endpoints are slow.
    asyncio.create_task(
        _configure_telegram_menu(
            group_commands=group_commands,
            private_commands=private_commands,
            owner_commands=owner_commands,
        ),
        name="telegram-menu-config",
    )

    # Long polling requires the webhook to be removed. Retry temporary API/network
    # failures instead of exiting immediately and leaving the service down.
    webhook_removed = False
    for attempt in range(1, 6):
        try:
            await bot.delete_webhook(drop_pending_updates=False)
            webhook_removed = True
            break
        except Exception:
            log.exception("deleteWebhook failed (attempt %s/5)", attempt)
            if attempt < 5:
                await asyncio.sleep(min(2 ** attempt, 15))
    if not webhook_removed:
        raise RuntimeError("Could not remove Telegram webhook after 5 attempts; polling cannot start")
    log.info("Bot started")
    worker_factories = {
        "pear-activity-writer": _activity_writer_loop,
        "pear-chat-scheduler": _schedule_worker,
    }
    worker_tasks = {
        name: asyncio.create_task(factory(), name=name)
        for name, factory in worker_factories.items()
    }
    watchdog = asyncio.create_task(
        _worker_watchdog(worker_tasks, worker_factories),
        name="pear-worker-watchdog",
    )
    try:
        # Re-check immediately before polling. A stale deployment can leave a webhook
        # registered after the earlier startup cleanup, and Telegram refuses getUpdates
        # while any webhook is active. Do not discard pending updates while switching.
        poll_attempt = 0
        startup_network_failures = 0
        while True:
            if _SHUTDOWN_EVENT is not None and _SHUTDOWN_EVENT.is_set():
                return
            poll_attempt += 1
            try:
                webhook_info = await bot.get_webhook_info()
                if webhook_info.url:
                    log.warning(
                        "Telegram webhook is still configured (attempt %s/3); "
                        "removing it before long polling",
                        poll_attempt,
                    )
                    await bot.delete_webhook(drop_pending_updates=False)
                    webhook_info = await bot.get_webhook_info()
                    if webhook_info.url:
                        raise RuntimeError(
                            "Telegram webhook remains active after deleteWebhook"
                        )
                # Bound concurrent update handlers. An unlimited backlog can fan out
                # hundreds of handlers at once, burst Telegram replies, exhaust DB
                # connections and make the bot appear frozen.
                if _SHUTDOWN_EVENT is not None and _SHUTDOWN_EVENT.is_set():
                    log.info("Shutdown requested before polling; skipping startup of long polling")
                    return
                # Warm the complete city/region directory before the first
                # moderator command. This is deliberately detached from polling.
                if _GDEWTF_CITY_DIRECTORY_TASK is None:
                    _GDEWTF_CITY_DIRECTORY_TASK = asyncio.create_task(
                        _gdewtf_city_directory_refresh_task(),
                        name="gdewtf-city-directory-startup-refresh",
                    )
                    log.info("Started background GDE.WTF city directory warm-up")
                await dp.start_polling(
                    bot,
                    allowed_updates=dp.resolve_used_update_types(),
                    tasks_concurrency_limit=24,
                    polling_timeout=25,
                    handle_signals=False,
                )
                break
            except (TelegramNetworkError, TelegramServerError, asyncio.TimeoutError) as exc:
                startup_network_failures += 1
                poll_attempt -= 1
                delay = min(30.0, 2.0 ** min(startup_network_failures - 1, 5))
                log.warning("Telegram startup/polling transport failure (%s); retrying in %.1fs", type(exc).__name__, delay)
                await asyncio.sleep(delay)
                continue
            except TelegramConflictError as exc:
                error_text = str(exc).casefold()
                if "webhook is active" in error_text or "deletewebhook" in error_text:
                    if poll_attempt < 3:
                        log.warning(
                            "Telegram still reports an active webhook; removing it and "
                            "retrying polling (%s/3)", poll_attempt
                        )
                        await bot.delete_webhook(drop_pending_updates=False)
                        await asyncio.sleep(1)
                        continue
                    log.critical(
                        "Could not start polling: webhook remains active after 3 attempts. "
                        "Check whether another deployment repeatedly calls setWebhook."
                    )
                    raise SystemExit(24)
                log.critical(
                    "TelegramConflictError: another process is polling getUpdates for "
                    "this token. Stop every other bot instance using this token."
                )
                raise SystemExit(23)
    finally:
        # Do not discard queued counters immediately during normal restarts.
        try:
            await _drain_activity_queue(timeout=15.0)
        except Exception:
            log.exception("Could not drain activity queue during shutdown")
        watchdog.cancel()
        for task in worker_tasks.values():
            task.cancel()
        for task in [watchdog, *worker_tasks.values()]:
            try:
                await task
            except asyncio.CancelledError:
                pass
            except Exception:
                log.exception("Background worker failed during shutdown")
        await bot.session.close()
        global _API_SESSION
        if _API_SESSION is not None and not _API_SESSION.closed:
            await _API_SESSION.close()



# ── Iris-style expanded community features ────────────────────────────────────
def _feature_normalize(value: str) -> str:
    value = (value or "").casefold().replace("ё", "е")
    value = re.sub(r"[\u200b-\u200f\uFEFF]", "", value)
    return re.sub(r"\s+", " ", value).strip()

async def _feature_target(message: Message, explicit: str | None = None):
    if message.reply_to_message and message.reply_to_message.from_user:
        u = message.reply_to_message.from_user
        return {"user_id":u.id,"username":u.username,"first_name":u.full_name}
    token = (explicit or "").strip()
    if token.startswith("@"):
        token = token[1:]
        rows = await asyncio.to_thread(db_rows, "bot_users", 1000, "last_seen", chat_id=message.chat.id)
        for row in rows:
            if str(row.get("username") or "").casefold() == token.casefold():
                return row
        for (cid, uid), info in list(_RECENT_CHAT_USERS.items()):
            if cid == message.chat.id and str(info[0] or "").casefold() == token.casefold():
                return {"user_id":uid,"username":info[0],"first_name":info[1]}
        return None
    if token.isdigit():
        uid = int(token)
        row = await asyncio.to_thread(db_one, "bot_users", user_id=uid, chat_id=message.chat.id)
        if row:
            return row
        recent = _RECENT_CHAT_USERS.get((message.chat.id, uid))
        return {"user_id":uid,"username":recent[0] if recent else None,"first_name":recent[1] if recent else f"ID {uid}"}
    return None

def _feature_safe_name(row: dict) -> str:
    name = str(row.get("first_name") or row.get("user1_name") or "Участник")
    return escape(name[:80])

@router.message(Command("whois"))
@router.message(F.text.regexp(r"(?i)^\s*[.!/]?(?:кто\s+я(?:\s+(?:такой|такая|тут|здесь))?|кто\s+ты(?:\s+(?:такой|такая))?|кто\s+он|кто\s+она|кто\s+это|мой\s+статус|инфо(?:рмация)?)(?:\s|$)"))
async def who_is_cmd(message: Message) -> None:
    if not message.from_user:
        return
    raw = (message.text or "").strip()
    text_value = re.sub(r"(?i)^[.!/]?(?:whois|кто\s+я(?:\s+(?:такой|такая|тут|здесь))?|кто\s+ты(?:\s+(?:такой|такая))?|кто\s+он|кто\s+она|кто\s+это|мой\s+статус|инфо(?:рмация)?)(?:@\w+)?\s*", "", raw).strip()
    normalized = _feature_normalize(raw)
    self_query = bool(re.match(r"(?i)^[.!/]?(?:кто\s+я(?:\s+(?:такой|такая|тут|здесь))?|мой\s+статус)(?:\s|$)", raw))
    # Iris-like behavior: when the command is a reply, inspect the replied-to
    # user even if the phrase is "кто я"; otherwise "кто я" means the sender.
    if message.reply_to_message and message.reply_to_message.from_user:
        target = await _feature_target(message, text_value or None)
    elif self_query or normalized in {"кто я", "кто я такой", "кто я такая", "кто я тут", "кто я здесь", "мой статус"}:
        target = await asyncio.to_thread(db_one, "bot_users", user_id=message.from_user.id, chat_id=message.chat.id)
        target = target or {"user_id":message.from_user.id,"username":message.from_user.username,"first_name":message.from_user.full_name,"rank":0,"messages":0,"warns":0}
    else:
        target = await _feature_target(message, text_value or None)
    if not target:
        await message.answer("🔎 <b>Участник не найден</b>\nОтветь на сообщение командой <code>кто я</code> / <code>кто ты</code> или укажи @username/ID участника, которого бот уже видел в этом чате.")
        return
    uid = int(target.get("user_id") or 0)
    user = await asyncio.to_thread(db_one, "bot_users", user_id=uid, chat_id=message.chat.id) or target
    try:
        rank = max(0, min(5, int(user.get("rank") or 0)))
    except (TypeError, ValueError):
        rank = 0
    try:
        warns = int(user.get("warns") or 0)
    except (TypeError, ValueError):
        warns = 0
    try:
        msgs = int(user.get("messages") or 0)
    except (TypeError, ValueError):
        msgs = 0
    name = str(user.get("first_name") or target.get("first_name") or "Участник")
    username = str(user.get("username") or target.get("username") or "").strip().lstrip("@")
    display = profile_link(uid, name, username) if uid > 0 else escape(name)
    uname = f"<code>@{escape(username)}</code>" if username else "не указан"
    # Consistent compact visual hierarchy; profile_link is clickable but does not notify.
    await message.answer(
        "🪪 <b>ПРОФИЛЬ УЧАСТНИКА</b>\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"👤 <b>Имя:</b> {display}\n"
        f"🔗 <b>Username:</b> <code>{uname}</code>\n"
        f"🆔 <b>ID:</b> <code>{uid}</code>\n"
        "━━━━━━━━━━━━━━━━━━\n"
        f"🏅 <b>Ранг:</b> {role_name(rank)} · <code>{rank}/5</code>\n"
        f"💬 <b>Сообщений:</b> {msgs:,}\n"
        f"⚠️ <b>Предупреждений:</b> {warns}".replace(",", " ")
    )

@router.message(F.text.regexp(r"(?i)^\s*лдк(?:\s|$)"))
async def personal_command_access_cmd(message: Message) -> None:
    if not await require_real_admin(message):
        return
    parts = (message.text or "").strip().split()
    settings = await asyncio.to_thread(get_chat_settings, message.chat.id)
    rules = settings.setdefault("personal_command_access", {})
    if len(parts) == 1 or (len(parts) == 2 and parts[1].lower() in {"список","помощь","help"}):
        lines = ["<b>🔐 Личный доступ к командам</b>",
                 "Формат: <code>лдк мут запрет</code> ответом на сообщение участника",
                 "<code>лдк мут разрешить</code> ответом на сообщение",
                 "<code>лдк мут сброс</code> ответом на сообщение",
                 "Доступные команды: мут, размут, бан, разбан, кик, варн, снять варн, повысить, понизить, очистить."]
        await message.answer("\n".join(lines))
        return
    if len(parts) < 3:
        await message.answer("Формат: <code>лдк команда запрет|разрешить|сброс</code> ответом на сообщение.")
        return
    action = _feature_normalize(parts[-1])
    command_phrase = _feature_normalize(" ".join(parts[1:-1]))
    aliases = {
        "мут":"mute","мутами":"mute","замут":"mute","размут":"unmute","бан":"ban","баны":"ban",
        "разбан":"unban","кик":"kick","варн":"warn","варны":"warn","снять варн":"unwarn",
        "снять варны":"unwarn","повысить":"promote","повышение":"promote","понизить":"demote",
        "понижение":"demote","очистить":"purge","удалить сообщения":"delete","пин":"pin","анпин":"unpin"
    }
    key = aliases.get(command_phrase)
    if not key:
        tokens = command_phrase.split()
        if any(t.startswith(("размут","анмут","унмут","снят","снять","убрат","убрать","отключ")) for t in tokens) and any(t.startswith("мут") for t in tokens):
            key = "unmute"
        elif any(t.startswith(("мут","замут")) for t in tokens):
            key = "mute"
        elif any(t.startswith(("разбан","снят","снять","убрат","убрать","отмен")) for t in tokens) and any(t.startswith("бан") for t in tokens):
            key = "unban"
        elif any(t.startswith(("бан","забан")) for t in tokens):
            key = "ban"
        elif any(t.startswith(("снят","снять","убрат","убрать","удал","анварн")) for t in tokens) and any(t.startswith(("варн","предупрежд")) for t in tokens):
            key = "unwarn"
        elif any(t.startswith(("варн","предупрежд")) for t in tokens):
            key = "warn"
        elif any(t.startswith(("повыс","повыш")) for t in tokens):
            key = "promote"
        elif any(t.startswith(("пониз","пониж")) for t in tokens):
            key = "demote"
    if not key:
        await message.answer("Неизвестная команда. Пример: <code>лдк мут запрет</code> ответом на сообщение.")
        return
    target = await _feature_target(message)
    if not target:
        await message.answer("Для личного доступа обязательно ответь на сообщение участника.")
        return
    uid = str(int(target.get("user_id") or 0))
    if uid == "0" or int(uid) == (message.from_user.id if message.from_user else 0):
        await message.answer("Нельзя назначить правило самому себе или неизвестному участнику.")
        return
    per_command = rules.setdefault(key, {})
    if action in {"сброс","сбросить","reset","удалить"}:
        per_command.pop(uid, None)
        if not per_command:
            rules.pop(key, None)
        result = "Индивидуальное правило удалено."
    elif action in {"запрет","запретить","запрещен","запрещена","deny","off"}:
        per_command[uid] = "deny"
        result = "Команда запрещена этому участнику."
    elif action in {"разрешить","разрешен","разрешена","allow","on"}:
        per_command[uid] = "allow"
        result = "Команда разрешена этому участнику."
    else:
        await message.answer("Последний аргумент: запрет, разрешить или сброс.")
        return
    settings["personal_command_access"] = rules
    save_chat_settings(message.chat.id, settings)
    audit(message.chat.id, message.from_user.id, "personal_command_access", int(uid), f"{key}={per_command.get(uid, 'reset')}")
    await message.answer(f"🔐 {result}\nУчастник: {mention(int(uid), str(target.get('first_name') or 'Участник'))}\nКоманда: <b>{escape(command_phrase)}</b>.")

@router.message(Command("awards"))
@router.message(F.text.regexp(r"(?i)^\s*(?:награда|выдать награду|награды)(?:\s|$)"))
async def award_cmd(message: Message) -> None:
    raw = (message.text or "").strip()
    lowered = _feature_normalize(raw)
    if lowered == "/awards" or (lowered.startswith("награды") and len(raw.split()) == 1):
        if not message.from_user:
            return
        rows = await asyncio.to_thread(db_rows, "bot_awards", 100, "created_at", chat_id=message.chat.id, user_id=message.from_user.id)
        await message.answer("<b>🏅 Твои награды</b>\n" + ("\n".join(f"• {escape(str(r.get('award') or 'Награда'))}" for r in rows) if rows else "Пока наград нет."))
        return
    if not await require_real_admin(message):
        return
    target = await _feature_target(message)
    parts = raw.split(maxsplit=1)
    award_text = parts[1] if len(parts) > 1 else ""
    if message.reply_to_message:
        # A reply makes the whole remaining text after the command the award title.
        award_text = re.sub(r"(?i)^\s*(?:выдать\s+)?награду\s*", "", raw).strip()
    if not target or not award_text or _feature_normalize(award_text) in {"@"+str(target.get("username") or "").lower(), str(target.get("user_id") or "")}:
        await message.answer("Ответь на сообщение участника: <code>награда Помощник чата</code>.")
        return
    row = await asyncio.to_thread(db_insert, "bot_awards", {
        "chat_id":message.chat.id,"user_id":int(target["user_id"]),"award":award_text[:120],
        "actor_id":message.from_user.id,"created_at":datetime.now(timezone.utc).isoformat()
    })
    await message.answer("🏅 Награда вручена!" if row else "Не удалось сохранить награду. Проверь таблицу bot_awards в schema.sql.")

@router.message(Command("profileform"))
@router.message(F.text.regexp(r"(?i)^\s*анкета(?:\s|$)"))
async def member_questionnaire_cmd(message: Message) -> None:
    if not message.from_user:
        return
    raw = (message.text or "").strip()
    rest = re.sub(r"(?i)^\s*(?:анкета|/profileform(?:@\w+)?)\s*", "", raw).strip()
    target = await _feature_target(message) if message.reply_to_message else {"user_id":message.from_user.id,"first_name":message.from_user.full_name,"username":message.from_user.username}
    uid = int(target.get("user_id") or 0) if target else 0
    if not uid:
        await message.answer("Не удалось определить участника.")
        return
    if rest and uid != message.from_user.id:
        await message.answer("Редактировать можно только собственную анкету.")
        return
    row = await asyncio.to_thread(db_one, "bot_member_profiles", user_id=uid, chat_id=message.chat.id) or {}
    if not rest:
        name = row.get("display_name") or target.get("first_name") or "Участник"
        await message.answer(
            f"🪪 <b>Анкета участника</b>\nИмя: {escape(str(name))}\n"
            f"Интересы: {escape(str(row.get('interests') or 'не указаны'))}\n"
            f"О себе: {escape(str(row.get('about') or 'пока пусто'))}\n\n"
            "Заполнить: <code>анкета интересы музыка, игры</code>\n"
            "О себе: <code>анкета о себе люблю общаться</code>\n"
            "Очистить: <code>анкета очистить</code>"
        )
        return
    patch = {"chat_id":message.chat.id,"user_id":uid,"display_name":message.from_user.full_name,
             "updated_at":datetime.now(timezone.utc).isoformat()}
    if rest.lower() in {"очистить","сброс","удалить"}:
        patch.update({"interests":"","about":""})
    elif _feature_normalize(rest).startswith("интересы "):
        patch["interests"] = rest.split(maxsplit=1)[1][:300]
        if row.get("about") is not None: patch["about"] = row.get("about")
    elif _feature_normalize(rest).startswith(("о себе ","обо мне ")):
        patch["about"] = rest.split(maxsplit=2)[-1][:500]
        if row.get("interests") is not None: patch["interests"] = row.get("interests")
    else:
        await message.answer("Формат: <code>анкета интересы ...</code>, <code>анкета о себе ...</code> или <code>анкета очистить</code>.")
        return
    saved = await asyncio.to_thread(db_upsert, "bot_member_profiles", patch, "chat_id,user_id")
    await message.answer("✅ Анкета обновлена." if saved else "Не удалось сохранить анкету. Проверь таблицу bot_member_profiles в schema.sql.")

# Virtual economy
async def _economy_rpc(chat_id: int, user_id: int, action: str,
                       target_id: int | None = None, amount: int = 0, title: str = "") -> dict[str, Any] | None:
    """Apply economy mutations in one PostgreSQL transaction to prevent race conditions."""
    if db is None:
        return None
    try:
        result = await asyncio.to_thread(
            lambda: db.rpc("pear_economy_action", {
                "p_chat_id": int(chat_id), "p_user_id": int(user_id),
                "p_action": str(action), "p_target_id": target_id,
                "p_amount": int(amount), "p_title": str(title)[:80],
            }).execute()
        )
        data = result.data
        if isinstance(data, list) and data:
            data = data[0]
        return data if isinstance(data, dict) else None
    except Exception:
        log.exception("Atomic economy RPC failed: action=%s chat=%s user=%s", action, chat_id, user_id)
        return None


@router.message(Command("economy"))
@router.message(F.text.regexp(r"(?i)^\s*(?:баланс|кошелек|кошелёк|ежедневный бонус|бонус|передать|перевести|магазин|купить)(?:\s|$)"))
async def economy_cmd(message: Message) -> None:
    if not message.from_user:
        return
    raw = (message.text or "").strip()
    norm = _feature_normalize(raw)
    if norm == "/economy":
        norm = "баланс"
    uid, chat_id = message.from_user.id, message.chat.id

    # All economy mutations run atomically in PostgreSQL; this prevents double bonuses,
    # overspending, and partially completed transfers during concurrent commands.
    if norm in {"бонус", "ежедневный бонус"}:
        result = await _economy_rpc(chat_id, uid, "bonus")
        if not result:
            await message.answer("⚠️ Не удалось обработать бонус. Проверь подключение PostgreSQL.")
        elif result.get("ok"):
            await message.answer(f"🎁 Ежедневный бонус: +100 GDE.WTF Coins!\n🪙 Баланс: <b>{int(result.get('balance') or 0)}</b>")
        else:
            await message.answer("⏳ Бонус уже получен. Попробуй позже.")
        return

    if norm == "магазин":
        await message.answer("<b>🛍 Магазин GDE.WTF Coins</b>\n• Титул «Активный» — 250 монет\n• Титул «Легенда» — 1000 монет\nПокупка: <code>купить активный</code> или <code>купить легенда</code>.")
        return

    if norm.startswith("купить "):
        item = norm.split(maxsplit=1)[1]
        prices = {"активный": 250, "титул активный": 250, "легенда": 1000, "титул легенда": 1000}
        price = prices.get(item)
        if price is None:
            await message.answer("В магазине доступны: активный (250) и легенда (1000).")
            return
        result = await _economy_rpc(chat_id, uid, "purchase", amount=price, title=item)
        if not result:
            await message.answer("⚠️ Не удалось оформить покупку. Проверь подключение PostgreSQL.")
        elif result.get("ok"):
            await message.answer("🛍 Покупка оформлена!")
        else:
            await message.answer(f"Не хватает монет: нужно {price}, у тебя {int(result.get('balance') or 0)}.")
        return

    if norm.startswith(("передать ", "перевести ")):
        m = re.search(r"(?i)^(?:передать|перевести)\s+(?:(.+?)\s+)?(\d+)\s*$", raw)
        target = await _feature_target(message, (m.group(1) or "").strip() or None) if m else None
        amount = int(m.group(2)) if m else 0
        if not target:
            await message.answer("Ответь на сообщение получателя: <code>передать 50</code> или укажи username.")
            return
        to_uid = int(target.get("user_id") or 0)
        if to_uid == uid or amount <= 0 or amount > 1000000:
            await message.answer("Укажи другого участника и сумму от 1 до 1 000 000.")
            return
        result = await _economy_rpc(chat_id, uid, "transfer", target_id=to_uid, amount=amount)
        if not result:
            await message.answer("⚠️ Не удалось выполнить перевод. Проверь подключение PostgreSQL.")
        elif result.get("ok"):
            await message.answer(f"🪙 Переведено <b>{amount}</b> монет участнику {mention(to_uid, str(target.get('first_name') or 'Участник'))}.")
        else:
            await message.answer(f"Недостаточно монет. Текущий баланс: {int(result.get('balance') or 0)}.")
        return

    current = await asyncio.to_thread(db_one, "bot_economy", chat_id=chat_id, user_id=uid) or {
        "chat_id": chat_id, "user_id": uid, "balance": 0
    }
    if norm in {"баланс", "кошелек", "кошелёк"}:
        await message.answer(f"🪙 Баланс: <b>{int(current.get('balance') or 0)}</b> GDE.WTF Coins.")
        return
    await message.answer("Команды экономики: баланс, ежедневный бонус, передать, магазин, купить.")

# Clans
@router.message(Command("clan"))
@router.message(F.text.regexp(r"(?i)^\s*клан(?:\s|$)"))
async def clan_cmd(message: Message) -> None:
    if not message.from_user:
        return
    raw = (message.text or "").strip()
    parts = raw.split(maxsplit=2)
    action = _feature_normalize(parts[1]) if len(parts)>1 else "инфо"
    name = parts[2].strip()[:40] if len(parts)>2 else ""
    uid, chat_id = message.from_user.id, message.chat.id
    if action in {"создать","создай"}:
        if not name or len(name)<2:
            await message.answer("Название клана: <code>клан создать Стражи</code>.")
            return
        current = await asyncio.to_thread(db_one, "bot_clan_members", chat_id=chat_id, user_id=uid)
        if current:
            await message.answer("Ты уже состоишь в клане. Сначала выйди: <code>клан выйти</code>.")
            return
        try:
            response = await asyncio.to_thread(
                lambda: db.rpc("pear_clan_action", {
                    "p_action": "create", "p_chat_id": chat_id, "p_user_id": uid,
                    "p_target_id": None, "p_name": name,
                }).execute()
            )
            result = response.data
            if isinstance(result, list):
                result = result[0] if result else None
            ok = isinstance(result, dict) and bool(result.get("ok"))
            reason = result.get("reason", "") if isinstance(result, dict) else "invalid_result"
        except Exception:
            log.exception("Atomic clan creation failed chat=%s user=%s", chat_id, uid)
            ok, reason = False, "database_error"
        if ok:
            await message.answer(f"🏰 Клан <b>{escape(name)}</b> создан! Ты его лидер.")
        else:
            await message.answer("Не удалось создать клан атомарно. Проверь schema.sql в PostgreSQL; причина: <code>" + escape(str(reason)[:100]) + "</code>.")
        return
    if action in {"вступить","вступитьв","join"}:
        if not name:
            await message.answer("Формат: <code>клан вступить Название</code>.")
            return
        try:
            response = await asyncio.to_thread(
                lambda: db.rpc("pear_clan_action", {
                    "p_action": "join", "p_chat_id": chat_id, "p_user_id": uid,
                    "p_target_id": None, "p_name": name,
                }).execute()
            )
            result = response.data
            if isinstance(result, list):
                result = result[0] if result else None
            ok = isinstance(result, dict) and bool(result.get("ok"))
            reason = result.get("reason", "") if isinstance(result, dict) else "invalid_result"
        except Exception:
            log.exception("Atomic clan join failed chat=%s user=%s", chat_id, uid)
            ok, reason = False, "database_error"
        await message.answer(
            f"🏰 Ты вступил в клан <b>{escape(name)}</b>." if ok
            else "Не удалось вступить в клан: <code>" + escape(str(reason)[:100]) + "</code>."
        )
        return
    if action in {"распустить","удалить"}:
        member = await asyncio.to_thread(db_one, "bot_clan_members", chat_id=chat_id, user_id=uid)
        if not member or member.get("role") != "leader":
            await message.answer("Распустить клан может только его лидер.")
            return
        clan_name = str(member.get("clan_name") or "")
        try:
            await asyncio.to_thread(lambda: db.table("bot_clan_members").delete().eq("chat_id",chat_id).eq("clan_name",clan_name).execute())
            await asyncio.to_thread(lambda: db.table("bot_clans").delete().eq("chat_id",chat_id).eq("name",clan_name).execute())
            await message.answer(f"🏚 Клан <b>{escape(clan_name)}</b> распущен.")
        except Exception:
            log.exception("Could not dissolve clan")
            await message.answer("Не удалось распустить клан.")
        return
    if action in {"передать","передать лидерство","лидер"}:
        member = await asyncio.to_thread(db_one, "bot_clan_members", chat_id=chat_id, user_id=uid)
        target = await _feature_target(message)
        if not member or member.get("role") != "leader":
            await message.answer("Передать лидерство может только лидер клана.")
            return
        if not target:
            await message.answer("Ответь на сообщение нового лидера командой <code>клан передать</code>.")
            return
        new_uid = int(target.get("user_id") or 0)
        if new_uid == uid:
            await message.answer("Ты уже лидер этого клана.")
            return
        new_member = await asyncio.to_thread(db_one, "bot_clan_members", chat_id=chat_id, user_id=new_uid)
        if not new_member or new_member.get("clan_name") != member.get("clan_name"):
            await message.answer("Новый лидер должен состоять в твоём клане.")
            return
        clan_name = str(member.get("clan_name") or "")
        try:
            response = await asyncio.to_thread(
                lambda: db.rpc("pear_clan_action", {
                    "p_action": "transfer", "p_chat_id": chat_id, "p_user_id": uid,
                    "p_target_id": new_uid, "p_name": clan_name,
                }).execute()
            )
            result = response.data
            if isinstance(result, list):
                result = result[0] if result else None
            ok = isinstance(result, dict) and bool(result.get("ok"))
        except Exception:
            log.exception("Atomic clan leadership transfer failed chat=%s clan=%s", chat_id, clan_name)
            ok = False
        await message.answer("👑 Лидерство передано." if ok else "Не удалось передать лидерство атомарно. Проверь schema.sql в PostgreSQL.")
        return
    if action in {"выйти","покинуть","leave"}:
        member = await asyncio.to_thread(db_one, "bot_clan_members", chat_id=chat_id, user_id=uid)
        if not member:
            await message.answer("Ты не состоишь в клане.")
            return
        if member.get("role") == "leader":
            await message.answer("Лидер не может выйти, пока не передаст лидерство или не распустит клан.")
            return
        deleted = await asyncio.to_thread(lambda: db.table("bot_clan_members").delete().eq("chat_id",chat_id).eq("user_id",uid).execute() if db is not None else None)
        await message.answer("Ты вышел из клана." if deleted else "Не удалось выйти из клана.")
        return
    if action in {"участники","состав","инфо","информация"}:
        member = await asyncio.to_thread(db_one, "bot_clan_members", chat_id=chat_id, user_id=uid)
        clan_name = name or (member.get("clan_name") if member else None)
        if not clan_name:
            await message.answer("Ты пока не в клане. Создай его командой <code>клан создать Название</code>.")
            return
        clan = await asyncio.to_thread(db_one, "bot_clans", chat_id=chat_id, name=clan_name)
        if not clan:
            await message.answer("Клан не найден.")
            return
        members = await asyncio.to_thread(db_rows, "bot_clan_members", 100, "joined_at", chat_id=chat_id, clan_name=clan_name)
        lines = [f"🏰 <b>Клан {escape(clan_name)}</b>",f"Участников: <b>{len(members)}</b>"]
        for m in members[:30]:
            u = await asyncio.to_thread(db_one, "bot_users", user_id=int(m.get("user_id") or 0), chat_id=chat_id) or {}
            nm = u.get("first_name") or f"ID {m.get('user_id')}"
            lines.append(f"• {escape(str(nm))}" + (" 👑" if m.get("role")=="leader" else ""))
        await message.answer("\n".join(lines))
        return
    if action in {"помощь","help"}:
        await message.answer("<b>🏰 Команды кланов</b>\n<code>клан создать Название</code>\n<code>клан вступить Название</code>\n<code>клан выйти</code>\n<code>клан распустить</code> (лидер)\n<code>клан передать</code> ответом на участника\n<code>клан инфо</code>\n<code>клан участники Название</code>")
        return
    await message.answer("Команды: <code>клан создать Название</code>, <code>клан вступить Название</code>, <code>клан выйти</code>, <code>клан распустить</code>, <code>клан передать</code>, <code>клан инфо</code>, <code>клан участники</code>, <code>клан помощь</code>.")


@router.message(Command("choose"))
@router.message(F.text.regexp(r"(?i)^\s*(?:выбери участника|случайный участник|рандом участника|рандом участник|жребий|да или нет|шипперинг|шиперинг|шипперим|шиперим|шипперимся|шиперимся|шипперить|шиперить|шиппер|шипер|зашипперить|зашиперить|зашиппери|зашипери|кого шипперим|кого шиперим|рандом шиппер|рандом шипер|рандомная пара|случайная пара|шипперни|шиперни|шипперь|шиперь|сошиппери|сошипери)(?:\s|$)"))
async def random_community_cmd(message: Message) -> None:
    raw = _feature_normalize(message.text or "")
    if raw.startswith("/choose"):
        raw = raw[len("/choose"):].strip() or "выбери участника"
    if raw == "да или нет":
        await message.answer("🎲 " + random.choice(["Да! ✅","Нет! ❌","Возможно 🤔","Спроси позже 🔮"]))
        return
    rows = await asyncio.to_thread(db_rows, "bot_users", 1000, "last_seen", chat_id=message.chat.id)
    unique = {}
    for row in rows:
        try:
            uid = int(row.get("user_id") or 0)
        except (TypeError, ValueError):
            continue
        if uid > 0 and uid != (message.from_user.id if message.from_user else 0):
            unique[uid] = row
    members = list(unique.values())
    shipper_aliases = {
        "шипперинг", "шипперим", "шиперим", "шиперинг", "шипперимся", "шиперимся", "шипперить", "шиперить", "шиппер", "шипер",
        "зашипперить", "зашиперить", "зашиппери", "зашипери", "кого шипперим", "кого шиперим",
        "рандом шиппер", "рандом шипер", "рандомная пара", "случайная пара", "шипперни", "шиперни", "шипперь", "шиперь", "сошиппери", "сошипери",
    }
    if raw in shipper_aliases:
        if len(members) < 2:
            await message.answer("Для шипперинга пока недостаточно участников, которых бот знает.")
            return
        pair = random.sample(members, 2)
        names = [p.get("first_name") or p.get("username") or f"ID {p.get('user_id')}" for p in pair]
        await message.answer(f"💞 <b>РАНДОМ ШИППЕРИМ:</b> {mention(int(pair[0]['user_id']),str(names[0]))}⁬ + {mention(int(pair[1]['user_id']),str(names[1]))}⁬. Любите друг друга и берегите. Мур.")
        return
    if not members:
        await message.answer("Пока некого выбирать: бот ещё не видел участников в этом чате.")
        return
    picked = random.choice(members)
    name = picked.get("first_name") or picked.get("username") or f"ID {picked.get('user_id')}"
    await message.answer(f"🎲 Выбран участник: {mention(int(picked['user_id']),str(name))}")

# "анрег" исключает пользователя из общего сбора в текущем чате.
async def participant_call_unregister(message: Message) -> None:
    if not message.from_user or message.from_user.is_bot or not is_group(message):
        return
    chat_id, user_id = message.chat.id, message.from_user.id
    opted_out: set[tuple[int, int]] = getattr(gather_cmd, "_opted_out", set())
    opted_out.add((chat_id, user_id))
    setattr(gather_cmd, "_opted_out", opted_out)
    persisted = False
    if db is not None:
        try:
            await asyncio.to_thread(lambda: db.table("bot_call_optouts").upsert(
                {"chat_id": chat_id, "user_id": user_id},
                on_conflict="chat_id,user_id",
            ).execute())
            persisted = True
        except Exception:
            log.exception("Could not persist call opt-out chat=%s user=%s", chat_id, user_id)
    await audit_wait(chat_id, user_id, "participant_call_unregistered",
                     details=f"username={message.from_user.username or ''}; persistent={persisted}")
    display = escape(message.from_user.full_name or message.from_user.username or "Участник")
    await message.reply(f"<b>{display}</b>, на период неактивности Вы исключены из всеобщего призыва.")

# Telegram Bot API не предоставляет метод перечисления всех участников группы.
# Команда работает по сохранённым ID; «калл»/«call» — удобные текстовые алиасы.
@router.message(Command("sbor"))
@router.message(F.text.regexp(r"(?i)^\s*/sbor(?:@pear_cm_bot)?(?:\s|$)"))
@router.message(F.text.regexp(r"(?i)^\s*(?:калл|колл|call|сбор|общий сбор|вызов участников)(?:\s|$)"))
@router.message(F.caption.regexp(r"(?i)^\s*(?:калл|колл|call|сбор|общий сбор|вызов участников)(?:\s|$)"))
async def gather_cmd(message: Message) -> None:
    raw = (message.text or message.caption or "").strip()
    log.info("Received participant call in chat_id=%s from user_id=%s text=%r", message.chat.id, message.from_user.id if message.from_user else None, raw)
    if not await require_admin(message, min_rank=1):
        if message.from_user:
            await audit_wait(message.chat.id, message.from_user.id, "participant_call_denied",
                             details=f"text={raw[:300]!r}; reason=not_telegram_admin")
        return

    await audit_wait(message.chat.id, message.from_user.id if message.from_user else 0,
                     "participant_call_started", details=f"text={raw[:300]!r}; chat_title={message.chat.title or ''}")

    # Для «калл проверка», «call проверка» и «/sbor проверка» текст после команды — причина.
    parts = raw.split(maxsplit=1)
    notice = parts[1].strip() if len(parts) > 1 else "📢 Общий сбор!"
    if raw.lower().startswith(("/sbor", "/sbor@")) is False and parts:
        first = parts[0].casefold()
        if first in {"калл", "колл", "call", "сбор"}:
            notice = parts[1].strip() if len(parts) > 1 else "📢 Общий сбор!"
    safe_notice = escape(notice[:600])
    photo_file_id = None
    if message.photo:
        photo_file_id = message.photo[-1].file_id
    elif message.reply_to_message and message.reply_to_message.photo:
        photo_file_id = message.reply_to_message.photo[-1].file_id
    opted_out: set[tuple[int, int]] = getattr(gather_cmd, "_opted_out", set())

    def load_chat_users() -> list[dict]:
        # Merge three sources: normal profiles, durable message history, and users
        # seen in this process. bot_activity_events keeps historical writers even
        # when a profile row was not created or its upsert failed.
        collected: list[dict] = []
        if db is None:
            collected.extend(db_rows("bot_users", 1000, "last_seen", chat_id=message.chat.id))
            try:
                collected.extend(db_rows("bot_activity_events", 1000, "created_at", chat_id=message.chat.id))
            except Exception:
                log.exception("Could not read activity history for participant call chat=%s", message.chat.id)
            return collected

        page_size = 1000
        # Primary profiles.
        offset = 0
        while True:
            page = (
                db.table("bot_users")
                .select("user_id,first_name,username,chat_id")
                .eq("chat_id", message.chat.id)
                .range(offset, offset + page_size - 1)
                .execute()
                .data or []
            )
            collected.extend(page)
            if len(page) < page_size:
                break
            offset += page_size

        # Historical writers. This intentionally scans every page so older users
        # are included even if their bot_users profile is missing.
        offset = 0
        try:
            while True:
                page = (
                    db.table("bot_activity_events")
                    .select("user_id,first_name,username,chat_id")
                    .eq("chat_id", message.chat.id)
                    .range(offset, offset + page_size - 1)
                    .execute()
                    .data or []
                )
                collected.extend(page)
                if len(page) < page_size:
                    break
                offset += page_size
        except Exception:
            # Keep the main command useful if the installation is missing the
            # activity table; the profiles and in-memory cache still work.
            log.exception("Could not read bot_activity_events for chat=%s", message.chat.id)

        # Include message authors seen since this bot process started, even if
        # persistence is currently delayed or temporarily unavailable.
        for (chat_id, user_id), (username, first_name, _stamp) in list(_RECENT_CHAT_USERS.items()):
            if chat_id == message.chat.id:
                collected.append({
                    "chat_id": chat_id, "user_id": user_id,
                    "username": username, "first_name": first_name,
                })
        return collected
    try:
        rows = await asyncio.to_thread(load_chat_users)
    except Exception as exc:
        log.exception("Failed to load users for participant call in chat %s", message.chat.id)
        await audit_wait(message.chat.id, message.from_user.id if message.from_user else 0,
                         "participant_call_error", details=f"stage=load_users; error={type(exc).__name__}: {str(exc)[:1500]}")
        await message.answer(
            "⚠️ Общий сбор не запущен: ошибка загрузки базы. "
            f"Причина: <code>{escape(type(exc).__name__ + ': ' + str(exc)[:350])}</code>. "
            "Подробности сохранены в логах владельца."
        )
        return

    excluded: set[int] = {uid for cid, uid in opted_out if cid == message.chat.id}
    if db is not None:
        try:
            opt_rows = await asyncio.to_thread(lambda: db.table("bot_call_optouts").select("user_id").eq("chat_id", message.chat.id).execute().data or [])
            excluded.update(int(row["user_id"]) for row in opt_rows if row.get("user_id"))
        except Exception:
            log.exception("Could not load persistent call opt-outs for chat=%s", message.chat.id)
    seen: set[int] = set()
    mentions: list[str] = []
    for row in rows:
        try:
            uid = int(row.get("user_id") or 0)
        except (TypeError, ValueError):
            continue
        if uid <= 0 or uid in seen or uid in excluded:
            continue
        seen.add(uid)
        # Some Telegram display names contain only invisible Unicode characters.
        # Clean them so the call list never shows huge blank-looking names.
        raw_name = str(row.get("first_name") or "").strip()
        # Remove invisible formatting characters and common blank Unicode fillers.
        name = re.sub(r"[\u200b-\u200f\u202a-\u202e\u2060\ufeff\u115f\u1160\u3164\u2800]", "", raw_name).strip()
        username = str(row.get("username") or "").strip().lstrip("@")
        if not name:
            name = username
        if not name:
            name = "Участник"
        # @username is an explicit Telegram mention and is more reliable for
        # notification delivery; users without a username get a text-mention link.
        # Notification delivery still depends on the recipient's Telegram settings.
        if username and re.fullmatch(r"[A-Za-z0-9_]{5,32}", username):
            mentions.append(f"@{escape(username)}")
        else:
            mentions.append(call_mention(uid, name[:64]))

    if not mentions:
        await audit_wait(message.chat.id, message.from_user.id if message.from_user else 0,
                         "participant_call_error", details="stage=resolve_users; reason=no_saved_ids; check bot_users, bot_activity_events, tracking and PostgreSQL schema")
        await message.answer(
            "⚠️ Общий сбор не запущен: не найдено ни одного сохранённого ID. "
            "Проверь в логах владельца причину и наличие таблиц bot_users / bot_activity_events."
        )
        return

    await audit_wait(message.chat.id, message.from_user.id if message.from_user else 0,
                     "participant_call_resolved", details=f"known_users={len(mentions)}; source_rows={len(rows)}; notice={notice[:300]!r}")
    try:
        # Compact Iris-inspired call card; keep it as one message when possible.
        # Iris-inspired compact card: strong title, neat separators and readable participant list.
        def build_heading(part: int = 1, total: int = 1) -> str:
            part_label = f" <i>· часть {part}/{total}</i>" if total > 1 else ""
            return (
                f"📣 <b>ОБЩИЙ СБОР</b>{part_label}\n"
                f"╭━━━━━━━━━━━━━━━━━━╮\n"
                f"│  🔔 <b>{safe_notice}</b>\n"
                f"╰━━━━━━━━━━━━━━━━━━╯\n"
                f"👥 <b>Кого зовём:</b> {len(mentions)}\n\n"
            )

        heading = build_heading()
        messages: list[str] = []
        body = ""
        for item in mentions:
            separator = " " if body else ""
            if len(heading) + len(body) + len(separator) + len(item) > 3800 and body:
                messages.append(heading + body)
                body = ""
                separator = ""
            body += separator + item
        if body:
            messages.append(heading + body)
        if len(messages) > 1:
            chunks: list[str] = []
            current = ""
            for item in mentions:
                separator = " " if current else ""
                if len(build_heading(99, 99)) + len(current) + len(separator) + len(item) > 3800 and current:
                    chunks.append(current)
                    current = ""
                    separator = ""
                current += separator + item
            if current:
                chunks.append(current)
            total = len(chunks)
            messages = [build_heading(i + 1, total) + chunk for i, chunk in enumerate(chunks)]
        if photo_file_id:
            # Telegram photo captions are limited to 1024 characters. Put every
            # participant mention into the same photo message using a compact caption.
            # The long announcement text cannot coexist with 68+ mentions in that limit.
            compact_caption = (
                f"📣 <b>ОБЩИЙ СБОР · {len(mentions)}</b>\n"
                + " ".join(mentions)
            )
            if len(compact_caption) <= 1024:
                await message.answer_photo(
                    photo=photo_file_id,
                    caption=compact_caption,
                    parse_mode=ParseMode.HTML,
                )
                messages = []
            else:
                # If Telegram's caption limit is exceeded, prioritize the user's
                # explicit requirement: one message containing all pings. Sending
                # a text message is preferable to splitting the call into several.
                single_call = (
                    f"📣 <b>ОБЩИЙ СБОР · {len(mentions)}</b>\n"
                    + " ".join(mentions)
                )
                if len(single_call) <= 4096:
                    await message.answer(single_call, parse_mode=ParseMode.HTML)
                    messages = []
                else:
                    raise ValueError(
                        f"All {len(mentions)} participant mentions exceed Telegram's one-message limit"
                    )
        for outgoing in messages:
            await message.answer(outgoing, parse_mode=ParseMode.HTML)
        await audit_wait(message.chat.id, message.from_user.id if message.from_user else 0,
                         "participant_call_success", details=f"mentioned={len(mentions)}; messages={len(messages)}; photo={bool(photo_file_id)}; excluded={len(excluded)}; reason={notice[:300]!r}")
    except Exception as exc:
        log.exception("Failed to send participant-call mentions chat=%s count=%s", message.chat.id, len(mentions))
        await audit_wait(message.chat.id, message.from_user.id if message.from_user else 0,
                         "participant_call_error", details=f"stage=send_mentions; sent_before_error; users={len(mentions)}; error={type(exc).__name__}: {str(exc)[:1500]}")
        try:
            await message.answer(f"⚠️ Сбор остановлен при отправке отметок. Причина: <code>{escape(type(exc).__name__ + ': ' + str(exc)[:350])}</code>. Подробности записаны в логи владельца.")
        except Exception:
            log.exception("Could not send participant-call failure notice")


async def run_forever() -> None:
    """Restart after transient failures, but exit cleanly on host SIGTERM/SIGINT."""
    global bot, _API_SESSION, _SHUTDOWN_EVENT, _GDEWTF_CITY_DIRECTORY_TASK
    # PostgreSQL's Python SDK is synchronous, so handlers use asyncio.to_thread().
    # On a 4-vCPU host Python's default executor may have only 8 workers; a burst
    # of DB-backed commands can queue behind slow network I/O and inflate latency.
    # Use a bounded, network-I/O-oriented pool; this preserves every feature while
    # allowing concurrent commands to wait on PostgreSQL independently.
    loop = asyncio.get_running_loop()
    loop.set_default_executor(
        ThreadPoolExecutor(max_workers=48, thread_name_prefix="pear-io")
    )
    log.info("Async I/O thread pool configured: max_workers=48")
    _SHUTDOWN_EVENT = asyncio.Event()

    async def _stop_polling_for_shutdown() -> None:
        # aiogram's built-in signal handler is disabled below so the process can
        # distinguish a host-requested shutdown from an unexpected polling exit.
        try:
            await dp.stop_polling()
        except RuntimeError:
            # A signal may arrive during startup, before polling begins. The event
            # is checked before start_polling, so no polling loop will be launched.
            pass

    def _request_shutdown() -> None:
        if _SHUTDOWN_EVENT is not None:
            _SHUTDOWN_EVENT.set()
        asyncio.create_task(_stop_polling_for_shutdown(), name="pear-signal-shutdown")

    for _sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(_sig, _request_shutdown)
        except (NotImplementedError, RuntimeError):
            log.warning("Could not register event-loop handler for %s", _sig.name)

    # Acquire once for the lifetime of this process; do not reacquire flock on restarts.
    acquire_single_instance_lock()
    failures = 0
    while True:
        delay = 5.0
        stop_for_polling_conflict = False
        try:
            await main()
            if _SHUTDOWN_EVENT.is_set():
                log.info("Shutdown signal received; bot stopped cleanly")
                try:
                    await asyncio.to_thread(db.close)
                    log.info("PostgreSQL connection pool closed cleanly")
                except Exception:
                    log.exception("Could not close PostgreSQL connection pool")
                return
            failures = 0
            log.error("Telegram polling stopped unexpectedly; restarting in %.0fs", delay)
        except asyncio.CancelledError:
            raise
        except SystemExit as exc:
            if exc.code == 23:
                # A 409 means another process already owns this token. Retrying
                # inside the same container creates an endless competing poller.
                stop_for_polling_conflict = True
                log.critical(
                    "Polling conflict (Telegram 409). Exiting with code 23; "
                    "ensure exactly one deployment is active."
                )
                raise
            failures += 1
            delay = min(60.0, 2.0 ** min(failures, 5))
            log.error("Bot exited with SystemExit=%r; restarting in %.0fs", exc.code, delay)
        except Exception:
            failures += 1
            delay = min(60.0, 2.0 ** min(failures, 5))
            log.exception("Bot main loop crashed; restarting in %.0fs", delay)
        finally:
            if _GDEWTF_CITY_DIRECTORY_TASK is not None and not _GDEWTF_CITY_DIRECTORY_TASK.done():
                _GDEWTF_CITY_DIRECTORY_TASK.cancel()
                await asyncio.gather(_GDEWTF_CITY_DIRECTORY_TASK, return_exceptions=True)
            _GDEWTF_CITY_DIRECTORY_TASK = None
            try:
                if _API_SESSION is not None and not _API_SESSION.closed:
                    await _API_SESSION.close()
            except Exception:
                log.exception("Could not close GDE.WTF API HTTP session")
            finally:
                _API_SESSION = None
            try:
                await bot.session.close()
            except Exception:
                log.exception("Could not close Telegram HTTP session")
            if not stop_for_polling_conflict and not (_SHUTDOWN_EVENT is not None and _SHUTDOWN_EVENT.is_set()):
                # Rebuild the HTTP session after transient failures. Keep the
                # same bounded timeout as initial startup so restarts do not
                # silently restore aiogram's 60-second default.
                bot = LowLatencyBot(
                    BOT_TOKEN,
                    session=AiohttpSession(timeout=30, limit=100),
                    default=DefaultBotProperties(
                        parse_mode=ParseMode.HTML, link_preview_is_disabled=True
                    ),
                )
        await asyncio.sleep(delay)


if __name__ == "__main__":
    try:
        asyncio.run(run_forever())
    except KeyboardInterrupt:
        log.info("GDE.WTF stopped by operator")
