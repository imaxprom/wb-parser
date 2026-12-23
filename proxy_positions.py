"""Organic + Promo position fetcher via curl_cffi + rotating proxies.

Drop-in replacement for chrome_positions.py.
Same interface: get_positions(article, keywords, dest) -> {kw: {promo_pos, organic_pos, is_advertised}}

Algorithm (same as evirma extension):
1. Fetch normal search (2 pages x 300) — find promo position + build organic map
2. Fetch no_promo search (2 pages x 300) — find organic position via orgMap
"""

import asyncio
from collections.abc import MutableMapping
from contextvars import ContextVar
from contextlib import contextmanager
import itertools
import json
import logging
import os
import time
import uuid
from typing import Optional

from curl_cffi import requests as curl_requests

import config
import wb_sessions
import wb_search_recovery
import wb_search_audit
import wb_search_pacing
from wb_health import (
    ANTIBOT_HTTP_STATUSES,
    AUTH_HTTP_STATUSES,
    RATE_LIMIT_HTTP_STATUSES,
    WB_BROWSER_USER_AGENT,
    WB_CURL_IMPERSONATE,
    parse_challenge_retry_seconds,
    retry_after_seconds,
)

logger = logging.getLogger(__name__)

# ── Proxy rotation ──

_proxy_cycle = None


def _init_proxy_cycle():
    global _proxy_cycle
    proxies = config.WB_PROXIES
    if not proxies:
        raise RuntimeError("No WB_PROXY_* configured in .env")
    _proxy_cycle = itertools.cycle(proxies)
    logger.info("Proxy rotation initialized: %d proxies", len(proxies))


def _next_proxy() -> str:
    """Get next proxy URL in round-robin."""
    global _proxy_cycle
    if _proxy_cycle is None:
        _init_proxy_cycle()
    raw = next(_proxy_cycle)  # user:pass@host:port
    return f"http://{raw}"


# ── wbaas token management (per-proxy) ──

_WBAAS_CACHE = os.path.join(config.DATA_DIR, "wbaas_proxy_tokens.json")

# {proxy_string: {"token": ..., "updated_at": ...}}
_token_cache: dict[str, dict] = {}


def _load_token_cache():
    global _token_cache
    try:
        with open(_WBAAS_CACHE) as f:
            _token_cache = json.load(f)
    except Exception:
        _token_cache = {}


def _get_wbaas_token(proxy_raw: str) -> str:
    """Get cached x_wbaas_token for a proxy."""
    entry = _token_cache.get(proxy_raw, {})
    token = entry.get("token", "")
    updated = entry.get("updated_at", 0)
    # Token lives ~14 days, refresh if older than 12 days
    if token and (time.time() - updated) < 12 * 86400:
        return token
    return ""


# ── Search API ──

_UA = WB_BROWSER_USER_AGENT

# Use the website route with the current buyer session. The standalone search
# host rejects production requests with HTTP 403 even after a fresh login.
SEARCH_URL = config.WB_SEARCH_URL

# Authenticated session data (from wb_session.json)
class SessionContext(MutableMapping):
    """Compatibility mapping for the website bridge, isolated per thread/task."""
    def __init__(self):
        self._value = ContextVar("wb_request_session", default=None)
    def set(self, value):
        self._value.set(value)
    def _data(self):
        return self._value.get() or {}
    def __getitem__(self, key): return self._data()[key]
    def __setitem__(self, key, value): self.set({**self._data(), key: value})
    def __delitem__(self, key):
        data = dict(self._data()); del data[key]; self.set(data)
    def __iter__(self): return iter(self._data())
    def __len__(self): return len(self._data())


_wb_session = SessionContext()
_session_override = ContextVar("wb_candidate_session", default=None)
_keyword_callback = ContextVar("wb_keyword_callback", default=None)


@contextmanager
def using_session(value):
    token = _session_override.set(value)
    try:
        yield
    finally:
        _session_override.reset(token)


class SessionHeaders(dict):
    def __init__(self, *args, generation=0, session_id=None, revision=None, **kwargs):
        super().__init__(*args, **kwargs)
        self.generation, self.session_id, self.revision = generation, session_id, revision
    def copy(self):
        return SessionHeaders(self, generation=self.generation, session_id=self.session_id, revision=self.revision)


_WB_SESSION_FILE = os.path.join(config.DATA_DIR, "wb_session.json")


def _load_wb_session():
    """Read one complete active version; website callers keep this interface."""
    global _wb_session
    if wb_sessions.enabled():
        data = wb_sessions.snapshot()["session"]
    else:
        data = wb_sessions.read_json(_WB_SESSION_FILE)
    if isinstance(_wb_session, SessionContext):
        _wb_session.set(data)
    else:  # compatibility for old callers and tests injecting a plain mapping
        _wb_session = data
    return data


def _build_headers(token_key: str, with_bearer: bool = True, *, session_data=None) -> dict:
    """Build request headers with full auth if available.

    with_bearer=False — для гео-сканера: Bearer привязывает результаты
    к домашнему региону покупателя и игнорирует параметр dest.
    """
    headers = {
        "User-Agent": _UA,
        "Accept": "*/*",
        "Accept-Language": "ru-RU,ru;q=0.9",
        "Referer": "https://www.wildberries.ru/",
        "x-requested-with": "XMLHttpRequest",
        "x-spa-version": "14.2.3",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-origin",
        "sec-fetch-dest": "empty",
    }

    source = session_data if session_data is not None else _session_override.get()
    if source is None:
        source = dict(_wb_session)
    ls = source.get("localStorage", {})
    cookies = source.get("cookies", {})
    if wb_sessions.enabled() and (not ls.get("wbx__tokenData") or not cookies.get("x_wbaas_token")):
        from wb_health import WbAuthExpiredError
        raise WbAuthExpiredError("Нет проверенной авторизации WB", status_code=401)

    device_id = ls.get("wbx__sessionID")
    if device_id:
        headers["deviceid"] = device_id

    # Bearer token (skip for geo scan — would lock results to home region)
    if with_bearer:
        td_raw = ls.get("wbx__tokenData", "")
        if td_raw:
            try:
                td = json.loads(td_raw)
                bearer = td.get("token", "")
                if bearer:
                    headers["Authorization"] = f"Bearer {bearer}"
                    # Extract userid from JWT
                    import base64
                    raw = bearer.split(".")[1]
                    raw += "=" * (4 - len(raw) % 4)
                    jwt_data = json.loads(base64.urlsafe_b64decode(raw))
                    headers["X-Userid"] = str(jwt_data.get("user", "0"))
            except Exception as e:
                logger.warning("Failed to parse Bearer: %s", e)

    # PoW token
    pow_raw = ls.get("session-pow-token", "")
    if pow_raw and token_key != "__direct__":
        try:
            pow_data = json.loads(pow_raw)
            pow_token = pow_data.get("token", "")
            if pow_token:
                headers["X-Pow"] = pow_token
        except Exception:
            pass

    # X-Queryid
    wbauid = cookies.get("_wbauid", "")
    if wbauid:
        import datetime
        ts = datetime.datetime.now().strftime("%Y%m%d%H%M%S")
        headers["X-Queryid"] = f"qid{wbauid}{ts}"

    # Cookies: x_wbaas_token + _wbauid
    cookie_parts = []
    wbaas = cookies.get("x_wbaas_token", "") if token_key == "__direct__" else _get_wbaas_token(token_key)
    if wbaas:
        cookie_parts.append(f"x_wbaas_token={wbaas}")
    elif cookies.get("x_wbaas_token"):
        cookie_parts.append(f"x_wbaas_token={cookies['x_wbaas_token']}")
    if wbauid:
        cookie_parts.append(f"_wbauid={wbauid}")
    if cookie_parts:
        headers["Cookie"] = "; ".join(cookie_parts)

    return SessionHeaders(headers, generation=source.get("saved_at", 0),
                          session_id=source.get("pool_id"), revision=source.get("pool_revision"))


def _search_sync(headers: dict, params: dict, proxy_url: str = None,
                 session: curl_requests.Session = None) -> tuple[dict, dict | None]:
    try:
        with wb_search_pacing.request_slot(session_id=getattr(headers, "session_id", None)) as pacing:
            data, error = _search_unpaced_sync(headers, params, proxy_url, session, pacing=pacing)
            # Publish a rate/server pause before releasing the shared request
            # slot, so a waiting process cannot send the next request first.
            if pacing and error and (error.get("error_state") == "rate_limited" or error.get("retry_after")):
                wb_search_recovery.recover(error, getattr(headers, "generation", _wb_session.get("saved_at", 0)), allow_refresh=False)
                error.update(wb_search_recovery.cooldown_error(wb_search_recovery.session_generation()) or {})
                error["pause_registered"] = True
            return data, error
    except wb_search_pacing.SearchPaused as exc:
        return {}, exc.error


def _log_search_498(response):
    """Log only fixed labels from the refusal, never response content or headers."""
    content = getattr(response, "content", b"")
    body = content[:65536].decode("utf-8", errors="ignore").lower() if isinstance(content, bytes) else ""
    # A regular storefront can mention "antibot" too. Check the challenge page separately.
    challenge = "/challenges/antibot/" in body
    signals = {
        "wb_challenge": challenge,
        "antibot_reference": not challenge and "antibot" in body,
        "challenge_reference": not challenge and "challenge" in body,
        "suspicious_activity": "подозрительн" in body and "активност" in body,
        "browser_check": "проверяем браузер" in body or "проверка браузера" in body or "проверяем ваш браузер" in body,
        "robot_check": "не робот" in body or "not a robot" in body,
        "generic_error": "что-то не так" in body,
        "captcha": "captcha" in body or "капч" in body,
        "request_limit": "слишком много запросов" in body or "too many requests" in body,
        "access_limited": "доступ ограничен" in body or "доступ заблокирован" in body,
        "session_expired": "сессия истекла" in body or "session expired" in body,
        "authenticate": bool(getattr(response, "headers", {}).get("WWW-Authenticate")),
    }
    labels = ",".join(name for name, found in signals.items() if found)
    kind = "html" if "<html" in body else "json" if body.lstrip().startswith("{") else "other"
    logger.warning("WB search 498 signals=%s page_wait=%s format=%s",
                   labels or ("unrecognized" if content else "empty"), parse_challenge_retry_seconds(body), kind)


def _search_unpaced_sync(headers: dict, params: dict, proxy_url: str = None,
                         session: curl_requests.Session = None, *, pacing=None) -> tuple[dict, dict | None]:
    """Single search request. Returns (data, classified_error)."""
    started = time.monotonic()
    started_at = time.time()
    response_recorded = False
    try:
        kwargs = {
            "params": params,
            "headers": headers,
            "impersonate": WB_CURL_IMPERSONATE,
            "timeout": 10,
        }
        if proxy_url:
            kwargs["proxies"] = {"https": proxy_url, "http": proxy_url}

        client = session if session else curl_requests
        resp = client.get(SEARCH_URL, **kwargs)
        response_id = uuid.uuid4().hex if resp.status_code != 200 else None
        retry_after = retry_after_seconds(getattr(resp, "headers", {}).get("Retry-After"))
        wb_search_audit.record(started_at=started_at, elapsed_ms=int((time.monotonic() - started) * 1000),
                               status=resp.status_code, generation=getattr(headers, "generation", _wb_session.get("saved_at", 0)),
                               response_id=response_id, retry_after=retry_after,
                               params=params, has_proxy=bool(proxy_url), pacing=pacing,
                               session_id=getattr(headers, "session_id", None))
        response_recorded = True
        logger.info(
            "WB search response: status=%s elapsed_ms=%d session_saved_at=%s response_id=%s retry_after=%s",
            resp.status_code, int((time.monotonic() - started) * 1000),
            getattr(headers, "generation", _wb_session.get("saved_at", 0)), response_id, retry_after,
        )
        if resp.status_code == 200:
            return resp.json(), None
        evidence = {"request_source": "search_http", "response_id": response_id,
                    "session_generation": getattr(headers, "generation", _wb_session.get("saved_at", 0))}
        if resp.status_code in RATE_LIMIT_HTTP_STATUSES:
            logger.warning("429 rate limit")
            return {}, {
                **evidence,
                "error_state": "rate_limited",
                "retry_after": retry_after,
                "status_code": resp.status_code,
                "error_message": f"WB rate limit: HTTP {resp.status_code}",
            }
        if resp.status_code in ANTIBOT_HTTP_STATUSES:
            if resp.status_code == 498:
                _log_search_498(resp)
            logger.warning("%d anti-bot block", resp.status_code)
            return {}, {
                **evidence,
                "error_state": "antibot",
                "retry_after": retry_after,
                "status_code": resp.status_code,
                "error_message": f"WB anti-bot protection: HTTP {resp.status_code}",
            }
        if resp.status_code in AUTH_HTTP_STATUSES:
            logger.warning("%d expired WB session", resp.status_code)
            return {}, {
                **evidence,
                "error_state": "auth_expired",
                "retry_after": retry_after,
                "status_code": resp.status_code,
                "error_message": f"WB session expired: HTTP {resp.status_code}",
            }
        logger.warning("HTTP %d from WB", resp.status_code)
        return {}, {
            **evidence,
            "error_state": "network_error",
            "retry_after": retry_after,
            "status_code": resp.status_code,
            "error_message": f"WB search returned HTTP {resp.status_code}",
        }
    except Exception as e:
        if not response_recorded:
            wb_search_audit.record(started_at=started_at, elapsed_ms=int((time.monotonic() - started) * 1000),
                                   status=None, generation=getattr(headers, "generation", _wb_session.get("saved_at", 0)),
                                   response_id=None, retry_after=0, params=params, has_proxy=bool(proxy_url), pacing=pacing,
                               session_id=getattr(headers, "session_id", None))
        logger.error("Request error: %s", e)
        return {}, {
            "error_state": "network_error",
            "status_code": None,
            "error_message": f"WB request error: {e}",
        }


def _fetch_keyword_sync(proxy_raw: str, query: str, sku: int, dest: int,
                        session: curl_requests.Session = None) -> dict:
    """Fetch promo + organic positions for one keyword.

    Direct mode (no proxy): 2 pairs with Session — normal p1+p2, then nopromo p1+p2.
    Proxy mode: 4 fetches SEQUENTIALLY (proxy can't handle parallel TCP).
    """
    proxy_url = f"http://{proxy_raw}" if proxy_raw else None
    token_key = proxy_raw or "__direct__"
    headers = _build_headers(token_key)

    base_params = {
        "ab_testing": "false",
        "appType": "1",
        "curr": "rub",
        "dest": str(dest),
        "hide_dflags": "131072",
        "hide_dtype": "10;14",
        "inheritFilters": "false",
        "lang": "ru",
        "query": query,
        "resultset": "catalog",
        "sort": "popular",
        "spp": "31",
        "suppressSpellcheck": "false",
        "limit": "300",
    }

    result = {
        "query": query,
        "promo_pos": None,
        "organic_pos": None,
        "is_advertised": False,
        "preset_id": None,
        "tokens": [],
        "error": False,
        "error_state": None,
        "status_code": None,
        "error_message": "",
    }

    def fail(error_info: dict | None = None):
        result["error"] = True
        if error_info:
            result.update(error_info)
        return result

    def do_fetch(page, ab_testid=None):
        p = {**base_params, "page": str(page)}
        request_headers = headers
        if ab_testid:
            p["ab_testid"] = ab_testid
            request_headers = headers.copy()
            request_headers.pop("X-Queryid", None)
        return _search_sync(request_headers, p, proxy_url, session)

    if proxy_url:
        # Proxy: sequential to avoid timeouts
        d_n1, e1 = do_fetch(1)
        if e1:
            return fail(e1)
        d_n2, e2 = do_fetch(2)
        if e2:
            return fail(e2)
        d_np1, e3 = do_fetch(1, "no_promo")
        if e3:
            return fail(e3)
        d_np2, e4 = do_fetch(2, "no_promo")
        if e4:
            return fail(e4)
    else:
        # Direct WB started returning 403 for the parallel 4-request burst.
        # Keep one curl session and fetch sequentially; this matches browser-like reuse.
        d_n1, e1 = do_fetch(1)
        if e1:
            return fail(e1)
        d_n2, e2 = do_fetch(2)
        if e2:
            return fail(e2)
        d_np1, e3 = do_fetch(1, "no_promo")
        if e3:
            return fail(e3)
        d_np2, e4 = do_fetch(2, "no_promo")
        if e4:
            return fail(e4)

    n1_products = d_n1.get("products", [])
    n2_products = d_n2.get("products", [])
    np1_products = d_np1.get("products", [])
    np2_products = d_np2.get("products", [])

    # Detect incomplete/empty response = WB glitch
    incomplete = False
    if len(n1_products) == 0:
        incomplete = True  # normal page 1 empty
    if len(np1_products) == 0:
        incomplete = True  # nopromo page 1 empty
    if len(n1_products) >= 300 and len(n2_products) == 0:
        incomplete = True  # normal page 2 empty when page 1 full
    if len(np1_products) >= 300 and len(np2_products) == 0:
        incomplete = True  # nopromo page 2 empty when page 1 full

    normal_products = n1_products + n2_products
    nopromo_products = np1_products + np2_products

    # Build organic map + find promo position
    org_map = {}
    org_counter = 0
    promo_pos = None
    is_ad = False

    for i, product in enumerate(normal_products):
        pid = product.get("id")
        logs = product.get("logs", "")
        if not logs:
            org_counter += 1
            org_map[org_counter] = i + 1
        if pid == sku:
            promo_pos = i + 1
            is_ad = bool(logs)
            meta = product.get("meta") or {}
            result["preset_id"] = meta.get("presetId")
            result["tokens"] = meta.get("tokens") or []

    # Find organic position via no_promo -> orgMap
    organic_pos = None
    for j, product in enumerate(nopromo_products):
        if product.get("id") == sku:
            nopromo_pos = j + 1
            organic_pos = org_map.get(nopromo_pos)
            if result.get("preset_id") is None:
                meta = product.get("meta") or {}
                result["preset_id"] = meta.get("presetId")
                result["tokens"] = meta.get("tokens") or []
            break

    result["promo_pos"] = promo_pos
    result["organic_pos"] = organic_pos
    result["is_advertised"] = is_ad

    # Meta-2 fallback: if nmId is not in top pages, use the canonical preset
    # from metadata.catalog_value. It is the search cluster id for the query.
    if result.get("preset_id") is None:
        for d in (d_n1, d_np1, d_n2, d_np2):
            cv = (d or {}).get("metadata", {}).get("catalog_value", "") if isinstance(d, dict) else ""
            if cv.startswith("preset="):
                try:
                    result["preset_id"] = int(cv.split("=", 1)[1].split("&", 1)[0])
                    break
                except (ValueError, IndexError):
                    pass

    # Mark as error — triggers retry
    if incomplete and promo_pos is None and organic_pos is None:
        result["error"] = True
    # A promoted product may legitimately be outside the organic top-600.
    # The promo position is still valid when both no-promo pages are complete.
    # Both None = either WB glitch or genuinely not found, check incomplete
    if promo_pos is None and organic_pos is None and incomplete:
        result["error"] = True

    return result


# ── Public API (same interface as chrome_positions) ──

DEST = int(config.WB_DEST)


async def get_positions(article: int, keywords: list[str],
                        dest: int = DEST) -> dict[str, dict]:
    """Get organic + promo positions for an article across multiple keywords.

    Keywords and their four page requests are processed sequentially. A classified
    access failure stops the batch so one anti-bot response cannot create a burst.

    Returns: {
        "keyword": {"promo_pos": 16, "organic_pos": 436, "is_advertised": True},
        ...
    }
    """
    # Another process can renew auth while the bot is running. Reload both
    # files at each batch boundary so old cached cookies cannot mask renewal.
    _load_token_cache()
    _load_wb_session()

    # Direct mode (no proxies) or proxy mode
    proxy_raw = config.WB_PROXIES[0] if config.WB_PROXIES else ""
    mode = "proxy" if proxy_raw else "direct"

    logger.info("Fetching positions for %d: %d keywords (%s)", article, len(keywords), mode)

    result = {}
    blocked_error = wb_search_recovery.cooldown_error(_wb_session.get("saved_at", 0))
    if wb_sessions.enabled() and not _wb_session.get("localStorage", {}).get("wbx__tokenData"):
        blocked_error = {"error_state": "parser_busy", "access_error_state": "auth_expired", "status_code": 401,
                         "retry_at": time.time() + 900, "retry_after": 900, "recovery_reason": "login_required",
                         "retry_session_saved_at": _wb_session.get("saved_at", 0),
                         "error_message": "Ожидается вход в WB через раздел WB-сессии."}
    recovery_used = False
    access_errors = {"antibot", "auth_expired", "rate_limited"}
    session = None
    try:
        if not blocked_error and not proxy_raw and keywords:
            session = curl_requests.Session(impersonate=WB_CURL_IMPERSONATE)
        for kw in keywords:
            if blocked_error:
                break
            previous_generation = _wb_session.get("saved_at", 0)
            _load_wb_session()
            generation = _wb_session.get("saved_at", 0)
            if generation != previous_generation and session:
                session.close()
                session = curl_requests.Session(impersonate=WB_CURL_IMPERSONATE)
            started_at = time.time()
            item = await asyncio.to_thread(_fetch_keyword_sync, proxy_raw, kw, article, dest, session)
            if item.get("error") and item.get("error_state") in (None, "network_error") and not item.get("retry_after"):
                await asyncio.sleep(0.5)
                item = await asyncio.to_thread(_fetch_keyword_sync, proxy_raw, kw, article, dest, session)
            if item.get("error") and (item.get("error_state") in access_errors or item.get("retry_after")):
                recovered = await asyncio.to_thread(
                    wb_search_recovery.recover, item, generation,
                    allow_refresh=not recovery_used and not proxy_raw,
                )
                if recovered:
                    recovery_used = True
                    _load_token_cache()
                    _load_wb_session()
                    generation = _wb_session.get("saved_at", 0)
                    started_at = time.time()
                    # Drop connection cookies associated with the old session.
                    if session:
                        session.close()
                    session = curl_requests.Session(impersonate=WB_CURL_IMPERSONATE)
                    item = await asyncio.to_thread(_fetch_keyword_sync, proxy_raw, kw, article, dest, session)
                    if item.get("error") and (item.get("error_state") in access_errors or item.get("retry_after")):
                        await asyncio.to_thread(wb_search_recovery.recover, item,
                                                _wb_session.get("saved_at", 0), allow_refresh=False)
                if item.get("error"):
                    item.update(wb_search_recovery.cooldown_error(wb_search_recovery.session_generation()) or {})

            if item.get("error"):
                blocked_error = item
            else:
                await asyncio.to_thread(wb_search_recovery.record_success, generation, started_at)
            result[kw] = {
                "promo_pos": item["promo_pos"], "organic_pos": item["organic_pos"],
                "is_advertised": item["is_advertised"], "preset_id": item.get("preset_id"),
                "tokens": item.get("tokens") or [], "error": item.get("error", False),
                "error_state": item.get("error_state"), "status_code": item.get("status_code"),
                "error_message": item.get("error_message") or "",
                "retry_after": item.get("retry_after", 0),
                "retry_at": item.get("retry_at"),
                "retry_session_saved_at": item.get("retry_session_saved_at"),
                "recovery_reason": item.get("recovery_reason"),
            }
            callback = _keyword_callback.get()
            if callback is not None:
                await callback(kw, result[kw])
            logger.info(
                "Positions for %d '%s': promo=%s organic=%s is_ad=%s%s",
                article, kw, item["promo_pos"], item["organic_pos"], item["is_advertised"],
                " ERROR" if item.get("error") else "",
            )
    finally:
        if session:
            session.close()

    # Fill missing keywords
    for kw in keywords:
        if kw not in result:
            result[kw] = {
                "promo_pos": None,
                "organic_pos": None,
                "is_advertised": False,
                "preset_id": None,
                "tokens": [],
                "error": True,
                "error_state": (blocked_error or {}).get("error_state"),
                "status_code": (blocked_error or {}).get("status_code"),
                "error_message": (blocked_error or {}).get("error_message") or "",
                "retry_after": (blocked_error or {}).get("retry_after", 0),
                "retry_at": (blocked_error or {}).get("retry_at"),
                "retry_session_saved_at": (blocked_error or {}).get("retry_session_saved_at"),
                "recovery_reason": (blocked_error or {}).get("recovery_reason"),
            }

    return result
