"""Isolated WB logins. SQLite publishes immutable credential bundles.

Only this module publishes credentials. A reader obtains a complete version in
one database read; probes never replace the process's working credentials.
Legacy files are maintained for rollback, not used by managed consumers.
"""

from contextlib import contextmanager
import fcntl
import json
import logging
import os
from pathlib import Path
import re
import sqlite3
import time
import uuid

import config

MAX_FAILOVER_PROBES = 2
CHECK_INTERVAL = 900
SCHEMA_VERSION = 2
logger = logging.getLogger(__name__)


def root():
    return Path(config.DATA_DIR) / "wb_sessions"


def enabled():
    return (root() / "ready.json").exists()


def read_json(path):
    try:
        return json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return {}


def normalize_phone(raw):
    value = str(raw or "").strip()
    if not re.fullmatch(r"[+\d\s()-]+", value):
        return None
    digits = re.sub(r"\D", "", value)
    if len(digits) == 10 and digits.startswith("9"):
        return "7" + digits
    if len(digits) == 11 and digits.startswith(("7", "8")):
        return "7" + digits[1:]
    return None


def phone_from_bundle(bundle):
    """Read only account fields, never delivery contacts or masked/encrypted values."""
    storage = bundle.get("session", {}).get("localStorage", {})
    phones = set()
    for key, raw in storage.items():
        if key != "wbx__tokenData" and not key.startswith("user-info-"):
            continue
        try:
            profile = json.loads(raw) if isinstance(raw, str) else raw
        except ValueError:
            continue
        if not isinstance(profile, dict):
            continue
        for field in ("phone", "formattedPhoneMobile"):
            phone = normalize_phone(profile.get(field))
            if phone:
                phones.add(phone)
    return next(iter(phones)) if len(phones) == 1 else None


def atomic_json(path, value):
    path = Path(path)
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp." + uuid.uuid4().hex)
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "w") as stream:
            json.dump(value, stream, ensure_ascii=False)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


@contextmanager
def connection():
    db = sqlite3.connect(root() / "registry.db", timeout=15)
    db.row_factory = sqlite3.Row
    try:
        with db:
            yield db
    finally:
        db.close()


@contextmanager
def lock(name, *, blocking=True):
    root().mkdir(mode=0o700, parents=True, exist_ok=True)
    if not all(c.isalnum() or c in "_-" for c in name):
        raise ValueError("Invalid lock name")
    fd = os.open(root() / (name + ".lock"), os.O_RDWR | os.O_CREAT, 0o600)
    with os.fdopen(fd, "a+") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB))
        yield


@contextmanager
def _legacy_refresh_lock():
    fd = os.open(Path(config.DATA_DIR) / "wb_session_refresh.lock", os.O_RDWR | os.O_CREAT, 0o600)
    with os.fdopen(fd, "a+") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        yield


def initialize():
    """Idempotent migration; the original files stay available for rollback."""
    if read_json(root() / "ready.json").get("version", 0) >= SCHEMA_VERSION:
        return
    with lock("migration"), _legacy_refresh_lock():
        if read_json(root() / "ready.json").get("version", 0) >= SCHEMA_VERSION:
            return
        path = root() / "registry.db"
        with connection() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript("""
                CREATE TABLE IF NOT EXISTS sessions (
                    id TEXT PRIMARY KEY, name TEXT NOT NULL, revision TEXT, phone TEXT,
                    created_at REAL NOT NULL, checked_at REAL NOT NULL DEFAULT 0,
                    success_at REAL NOT NULL DEFAULT 0, state TEXT NOT NULL DEFAULT 'empty',
                    status_code INTEGER, retry_at REAL NOT NULL DEFAULT 0,
                    failures INTEGER NOT NULL DEFAULT 0,
                    cart_state TEXT NOT NULL DEFAULT 'unknown', cart_checked_at REAL DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS settings (
                    key TEXT PRIMARY KEY, value TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT, at REAL NOT NULL,
                    session_id TEXT, kind TEXT NOT NULL, detail TEXT NOT NULL,
                    notified INTEGER NOT NULL DEFAULT 0
                );
            """)
            os.chmod(path, 0o600)
            if "phone" not in {row[1] for row in db.execute("PRAGMA table_info(sessions)")}:
                db.execute("ALTER TABLE sessions ADD COLUMN phone TEXT")
            if not db.execute("SELECT 1 FROM settings WHERE key='migrated'").fetchone():
                old = read_json(Path(config.DATA_DIR) / "wb_session.json")
                if old.get("localStorage") and old.get("cookies"):
                    sid = uuid.uuid4().hex[:12]
                    revision = uuid.uuid4().hex
                    bundle = {"session": old,
                              "browser": read_json(Path(config.DATA_DIR) / "wb_playwright_state.json"),
                              "login": read_json(Path(config.DATA_DIR) / "wb_login_working_state.json")}
                    atomic_json(root() / sid / (revision + ".json"), bundle)
                    db.execute("INSERT INTO sessions(id,name,revision,created_at,state) VALUES(?,?,?,?,?)",
                               (sid, "Сессия 1", revision, time.time(), "unknown"))
                    db.execute("INSERT INTO settings VALUES('active',?)", (sid,))
                    db.execute("INSERT INTO settings VALUES('generation',?)", (str(old.get("saved_at", 0)),))
                db.execute("INSERT INTO settings VALUES('migrated','1')")
            for row in db.execute("SELECT id,revision FROM sessions WHERE phone IS NULL AND revision IS NOT NULL").fetchall():
                bundle = read_json(root() / row["id"] / (row["revision"] + ".json"))
                phone = phone_from_bundle(bundle)
                if phone:
                    db.execute("UPDATE sessions SET phone=? WHERE id=?", (phone, row["id"]))
        atomic_json(root() / "ready.json", {"version": SCHEMA_VERSION})


def list_sessions():
    if not enabled():
        return []
    initialize()
    with connection() as db:
        return [dict(r) for r in db.execute("""SELECT s.*, s.id=COALESCE(
            (SELECT value FROM settings WHERE key='active'),'') AS active
            FROM sessions s ORDER BY created_at""")]


def create():
    initialize()
    with connection() as db:
        db.execute("BEGIN IMMEDIATE")
        rows = db.execute("SELECT name FROM sessions").fetchall()
        names = {r[0] for r in rows}
        number = 1
        while f"Сессия {number}" in names:
            number += 1
        name = f"Сессия {number}"
        sid = uuid.uuid4().hex[:12]
        db.execute("INSERT INTO sessions(id,name,created_at) VALUES(?,?,?)", (sid, name, time.time()))
        return sid


def snapshot(session_id=None):
    if not enabled():
        return {"session": read_json(Path(config.DATA_DIR) / "wb_session.json"),
                "browser": read_json(Path(config.DATA_DIR) / "wb_playwright_state.json"),
                "login": read_json(Path(config.DATA_DIR) / "wb_login_working_state.json"),
                "id": None, "revision": None}
    initialize()
    with connection() as db:
        row = db.execute("""SELECT s.*, (SELECT value FROM settings WHERE key='active') AS active_id,
            (SELECT value FROM settings WHERE key='generation') AS generation
            FROM sessions s WHERE s.id=COALESCE(?,(SELECT value FROM settings WHERE key='active'))""",
                         (session_id,)).fetchone()
    if not row:
        return {"session": {}, "browser": {}, "login": {}, "id": None, "revision": None}
    bundle = read_json(root() / row["id"] / (str(row["revision"]) + ".json"))
    data = dict(bundle.get("session", {}))
    if row["id"] == row["active_id"]:
        data["saved_at"] = float(row["generation"] or 0)
    data["pool_id"], data["pool_revision"] = row["id"], row["revision"]
    return {**bundle, "session": data, "id": row["id"], "revision": row["revision"],
            "name": row["name"], "phone": row["phone"]}


def bind_phone(sid, raw):
    """Bind once, including unfinished login attempts. Updating cannot change the account."""
    phone = normalize_phone(raw)
    if not phone:
        raise ValueError("Некорректный номер телефона.")
    initialize()
    with lock("slot_" + sid, blocking=False), connection() as db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT phone FROM sessions WHERE id=?", (sid,)).fetchone()
        if not row:
            raise ValueError("Сессия уже удалена. Откройте список заново.")
        if row["phone"] and row["phone"] != phone:
            raise ValueError("Сессия уже привязана к другому номеру. Для другого номера добавьте новую сессию.")
        db.execute("UPDATE sessions SET phone=? WHERE id=?", (phone, sid))
    return phone


def generation():
    return snapshot()["session"].get("saved_at", 0)


def _event(db, sid, kind, detail):
    db.execute("INSERT INTO events(at,session_id,kind,detail) VALUES(?,?,?,?)",
               (time.time(), sid, kind, detail))


def publish(sid, bundle, *, expected_revision=None, cancelled=None):
    """Publish only an already verified candidate. Never resurrect a deleted slot."""
    initialize()
    revision = uuid.uuid4().hex
    # The identity check prevents accidentally filling a reserve with a copy of
    # an existing login; the same WB account with independent tokens is allowed.
    session = bundle["session"]
    if not session.get("cookies") or not session.get("localStorage"):
        raise ValueError("Неполная авторизация WB.")
    atomic_json(root() / sid / (revision + ".json"), bundle)
    try:
        with connection() as db:
            db.execute("BEGIN IMMEDIATE")
            old = db.execute("SELECT * FROM sessions WHERE id=?", (sid,)).fetchone()
            if not old or (expected_revision is not None and old["revision"] != expected_revision):
                raise ValueError("Сессия уже изменена или удалена. Откройте список заново.")
            if cancelled and cancelled():
                raise ValueError("Вход отменён.")
            account_phone = phone_from_bundle(bundle)
            if old["phone"] and account_phone and old["phone"] != account_phone:
                raise ValueError("WB вернул другой аккаунт. Привязанный номер и прежняя сессия сохранены.")
            device = session.get("localStorage", {}).get("wbx__sessionID")
            for other in db.execute("SELECT id,revision FROM sessions WHERE id<>? AND revision IS NOT NULL", (sid,)):
                other_session = read_json(root() / other["id"] / (other["revision"] + ".json")).get("session", {})
                if (device and device == other_session.get("localStorage", {}).get("wbx__sessionID")) or (
                    session.get("localStorage", {}).get("wbx__tokenData") == other_session.get("localStorage", {}).get("wbx__tokenData")
                    and session.get("localStorage", {}).get("wbx__tokenData")):
                    raise ValueError("Этот вход уже сохранён в другой сессии. Выполните отдельный вход.")
            db.execute("UPDATE sessions SET revision=?,phone=COALESCE(phone,?),state='healthy',checked_at=?,success_at=?,failures=0,retry_at=0,status_code=200 WHERE id=?",
                       (revision, account_phone, time.time(), time.time(), sid))
            active = db.execute("SELECT value FROM settings WHERE key='active'").fetchone()
            active_row = db.execute("SELECT state FROM sessions WHERE id=?", (active[0],)).fetchone() if active else None
            replace_unavailable = active_row and active_row[0] in ("login_required", "auth_expired", "antibot")
            if not active or active[0] == sid or replace_unavailable:
                if active and active[0] != sid:
                    _event(db, sid, "switched", "Рабочая сессия: " + old["name"])
                db.execute("INSERT OR REPLACE INTO settings VALUES('active',?)", (sid,))
                db.execute("INSERT OR REPLACE INTO settings VALUES('generation',?)", (str(time.time_ns() / 1e9),))
            if old["state"] in ("login_required", "auth_expired", "antibot"):
                _event(db, sid, "restored", "Сессия восстановлена")
    except BaseException:
        (root() / sid / (revision + ".json")).unlink(missing_ok=True)
        raise
    try:
        export_legacy()
    except OSError:
        logger.warning("Could not update legacy session export; managed session remains committed")
    return snapshot(sid)


def activate(sid, *, expected_generation=None, expected_revision=None):
    with connection() as db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT * FROM sessions WHERE id=?", (sid,)).fetchone()
        current = db.execute("SELECT value FROM settings WHERE key='generation'").fetchone()
        if expected_generation is not None and float(current[0] if current else 0) != expected_generation:
            return False
        if not row or not row["revision"] or row["state"] != "healthy":
            raise ValueError("Сначала успешно проверьте сессию.")
        if expected_revision is not None and row["revision"] != expected_revision:
            return False
        db.execute("INSERT OR REPLACE INTO settings VALUES('active',?)", (sid,))
        db.execute("INSERT OR REPLACE INTO settings VALUES('generation',?)", (str(time.time_ns() / 1e9),))
        _event(db, sid, "switched", "Рабочая сессия: " + row["name"])
    try:
        export_legacy()
    except OSError:
        logger.warning("Could not update legacy session export; managed activation remains committed")
    return True


def export_legacy():
    # Serialize exports; a later publication is always re-read inside the lock.
    with lock("export"):
        value = snapshot()
        if not value.get("id"):
            return
        for name, key in (("wb_session.json", "session"), ("wb_playwright_state.json", "browser"),
                          ("wb_login_working_state.json", "login")):
            atomic_json(Path(config.DATA_DIR) / name, value.get(key, {}))


def remove(sid):
    with lock("slot_" + sid, blocking=False), connection() as db:
        db.execute("BEGIN IMMEDIATE")
        active = db.execute("SELECT value FROM settings WHERE key='active'").fetchone()
        if active and active[0] == sid:
            raise ValueError("Сначала сделайте рабочей другую проверенную сессию.")
        db.execute("DELETE FROM sessions WHERE id=?", (sid,))
        db.execute("DELETE FROM settings WHERE key=?", ("pool_resume:" + sid,))
    # No request uses a reserve's files without its snapshot/slot lock.
    import shutil
    shutil.rmtree(root() / sid, ignore_errors=True)


def record_health(value, result, *, scope="search"):
    if not enabled() or not value.get("id"):
        return
    state = result.get("state", "unknown")
    # A local/global pause says nothing about this credential's validity.
    if state in ("paused", "rate_limited", "busy"):
        return
    with connection() as db:
        row = db.execute("SELECT * FROM sessions WHERE id=? AND revision=?",
                         (value["id"], value["revision"])).fetchone()
        if not row:
            return
        observed = result.get("started_at")
        if observed is not None and row["checked_at"] > observed:
            return
        if scope == "cart":
            db.execute("UPDATE sessions SET cart_state=?,cart_checked_at=? WHERE id=? AND revision=?",
                       (state, time.time(), value["id"], value["revision"]))
            return
        failures = 0 if state == "healthy" else row["failures"] + 1
        delay = (config.WB_SEARCH_498_RETRY_SECONDS
                 if state == "antibot" and result.get("status") == 498
                 else min(900 * 2 ** min(failures - 1, 3), 7200))
        retry = 0 if state == "healthy" else time.time() + delay
        changed = db.execute("UPDATE sessions SET state=?,checked_at=?,success_at=?,status_code=?,failures=?,retry_at=? WHERE id=? AND revision=? AND (? IS NULL OR checked_at=?)",
                   (state, time.time(), time.time() if state == "healthy" else row["success_at"],
                    result.get("status"), failures, retry, value["id"], value["revision"], observed, row["checked_at"]))
        if not changed.rowcount:
            return
        if state != row["state"] and state != "healthy":
            _event(db, value["id"], "unavailable", row["name"] + ": " + state)


def pending_events():
    if not enabled():
        return []
    with connection() as db:
        return [dict(r) for r in db.execute("SELECT * FROM events WHERE notified=0 ORDER BY id LIMIT 30")]


def acknowledge_events(ids):
    with connection() as db:
        db.executemany("UPDATE events SET notified=1 WHERE id=?", [(i,) for i in ids])


def probe(value, *, emergency=False, priority=False):
    """Probe one snapshot. Priority only affects admission order, not cooldowns."""
    import proxy_positions as positions
    import wb_search_pacing as pacing
    import wb_search_recovery as recovery
    session = value.get("session", {})
    if not session.get("localStorage", {}).get("wbx__tokenData"):
        result = {"state": "login_required", "status": None}
        record_health(value, result)
        return result
    params = {"ab_testing": "false", "appType": "1", "curr": "rub", "dest": str(config.WB_DEST),
              "hide_dflags": "131072", "hide_dtype": "10;14", "inheritFilters": "false",
              "query": "трусы женские", "resultset": "catalog", "sort": "popular",
              "spp": "31", "suppressSpellcheck": "false", "limit": "100", "page": "1", "lang": "ru"}
    started_at = time.time()
    try:
        with pacing.client_scope("recovery" if emergency or priority else "maintenance"):
            with pacing.request_slot(recovery=emergency, session_id=value.get("id")) as policy:
                started_at = time.time()
                headers = positions._build_headers("__direct__", session_data=session)
                data, error = positions._search_unpaced_sync(headers, params, pacing=policy)
                if error and (error.get("error_state") == "rate_limited" or error.get("retry_after")):
                    recovery.recover(error, recovery.session_generation(), allow_refresh=False)
                    error["pause_registered"] = True
        if error:
            if error.get("error_state") == "rate_limited" or error.get("retry_after"):
                recovery.recover(error, recovery.session_generation(), allow_refresh=False)
            result = {"state": error.get("error_state", "network_error"),
                      "status": error.get("status_code"), "retry_after": error.get("retry_after", 0)}
        else:
            products = data.get("products", data.get("data", {}).get("products", [])) if isinstance(data, dict) else []
            valid = isinstance(products, list) and bool(products) and all(isinstance(p, dict) and "id" in p for p in products)
            result = {"state": "healthy" if valid else "invalid_response", "status": 200,
                      "products": len(products) if isinstance(products, list) else 0}
    except pacing.SearchPaused as exc:
        return {"state": "paused", "retry_after": exc.error.get("retry_after", 0)}
    except Exception:
        result = {"state": "network_error", "status": None}
    record_health(value, {**result, "started_at": started_at})
    return result


def failover(error, observed_generation, *, scope="search", validator=None):
    """Called under the search recovery-operation lock, never under its state lock."""
    if not enabled():
        return None
    current = snapshot()
    if current["session"].get("saved_at", 0) != observed_generation:
        return {"state": "switched"}
    record_health(current, {"state": error.get("error_state", "unknown"), "status": error.get("status_code")}, scope=scope)
    candidates = [s for s in list_sessions() if not s["active"] and s["revision"]
                  and s["state"] not in ("login_required", "auth_expired") and s["retry_at"] <= time.time()]
    if scope != "search":
        candidates = [s for s in candidates if s["state"] == "healthy"]
    candidates.sort(key=lambda s: s["success_at"], reverse=True)
    if scope == "search":
        from wb_search_pool import settings
        configured = settings()
        if configured:
            # The same explicit standby is preferred for the native bot path.
            candidates.sort(key=lambda s: s["id"] not in configured["reserve"])
    limit = 1 if error.get("error_state") == "antibot" else MAX_FAILOVER_PROBES
    for candidate in candidates[:limit]:
        try:
            with lock("slot_" + candidate["id"], blocking=False):
                value = snapshot(candidate["id"])
                checked = validator(value) if validator else probe(value, emergency=True)
                if validator:
                    record_health(value, checked, scope=scope)
                if checked["state"] == "healthy":
                    changed = activate(candidate["id"], expected_generation=observed_generation,
                                       expected_revision=value["revision"])
                    return {"state": "switched" if changed or generation() != observed_generation else "busy"}
                if checked["state"] in ("paused", "rate_limited") or checked.get("retry_after"):
                    return checked
        except BlockingIOError:
            continue
    return None


def check_and_activate(sid):
    import wb_search_recovery as recovery
    with lock("switch"), lock("slot_" + sid, blocking=False):
        before = generation()
        value = snapshot(sid)
        result = probe(value, emergency=True)
        if result["state"] != "healthy":
            return result
        if recovery.cooldown_error(generation()):
            pause = recovery._read(recovery._state_path())
            if pause.get("server_delay"):
                return {"state": "paused"}
        if not activate(sid, expected_generation=before, expected_revision=value["revision"]):
            return {"state": "busy"}
        return {"state": "switched"}


def search_ready(row, now):
    return (bool(row["revision"]) and row["state"] == "healthy" and row["retry_at"] <= now
            and row["checked_at"] > now - 2 * CHECK_INTERVAL)


def blocked_search_check(rows, pool):
    """Return the one session due for maintenance after a pool-wide 498."""
    if not pool:
        return None
    by_id = {row["id"]: row for row in rows}
    rejected = []
    for sid in pool["working"] + pool["reserve"]:
        row = by_id.get(sid)
        if not row or not row["revision"] or row["state"] == "login_required":
            continue
        if row["state"] != "antibot" or row["status_code"] != 498:
            return None
        rejected.append(row)
    if not rejected:
        return None

    def next_check(row):
        return max(row["checked_at"] + CHECK_INTERVAL, row["retry_at"])

    # Serve the oldest pending check, but keep the longest pause for the pool.
    return min(rejected, key=next_check), max(map(next_check, rejected))


def saved_login_due(row, now):
    """Only revisit WB.ID after a failed ordinary check and a full interval."""
    return (row["state"] == "antibot" and row["status_code"] == 498
            and row["failures"] >= 2 and row["retry_at"] <= now
            and row["checked_at"] + CHECK_INTERVAL <= now)


def _resume_markers(row):
    identity = [row["id"], row["revision"], row["success_at"]]
    return json.dumps(identity), json.dumps(identity + ["available"])


def _start_pool_outage(rows):
    # Keep prior attempts counted while search is down. Once another profile
    # succeeds, allow one saved login for this recovery, even on the same revision.
    markers = []
    for row in rows:
        if row["revision"] and row["state"] == "antibot" and row["status_code"] == 498:
            attempt, available = _resume_markers(row)
            markers.append((attempt, "pool_resume:" + row["id"], available))
    with connection() as db:
        db.executemany("UPDATE settings SET value=? WHERE key=? AND value=?", markers)


def _resume_blocked_login(row, *, shared=False, service_back=False):
    """Allow one saved login during an outage and one after search resumes."""
    from scripts.wb_session_monitor import refresh_subprocess

    # A verified login changes revision, a successful search changes success_at.
    # Track each session separately. Older releases stored only the last attempt.
    key = "pool_resume:" + row["id"]
    attempt, after_recovery = _resume_markers(row)
    if service_back:
        attempt = after_recovery
    with connection() as db:
        if db.execute("SELECT 1 FROM settings WHERE key IN (?, 'pool_resume') AND value IN (?, ?)",
                      (key, attempt, after_recovery)).fetchone():
            return False

    # The browser worker acquires the session lock and verifies the revision.
    outcome = refresh_subprocess(session_id=row["id"], pool_revision=row["revision"])
    state = outcome["state"]
    if shared:
        logger.info("WB saved login result=%s status=%s", state,
                    outcome.get("status") or outcome.get("verification", {}).get("status"))
        if state == "busy":
            return None
    if state in ("refreshed", "busy", "paused", "stale"):
        return True
    verification = outcome.get("verification", {})
    if verification.get("state") in ("paused", "rate_limited") or verification.get("retry_after"):
        return True
    if state == "login_required":
        # A phone prompt has no search response. Keep the last HTTP status
        # so the search lane can still use a verified reserve.
        record_health(row, {"state": "login_required", "status": row["status_code"],
                            "started_at": row["checked_at"]})
        if not shared:
            return True
    with connection() as db:
        db.execute("INSERT OR REPLACE INTO settings VALUES(?, ?)", (key, attempt))
        db.execute("""UPDATE sessions SET retry_at=MAX(retry_at, ?)
                      WHERE id=? AND revision=? AND checked_at=?""",
                   (time.time() + CHECK_INTERVAL, row["id"], row["revision"], row["checked_at"]))
    return True


def _recover_blocked_search_pool(rows, pool, pause):
    if not pool:
        return False
    now = time.time()
    shared = pool.get("all_sessions")
    blocked = blocked_search_check(rows, pool)
    if blocked:
        row, due_at = blocked
        if shared:
            _start_pool_outage(rows)
        # A first 498 alone does not establish that the saved login expired.
        if pause or now < due_at or (not shared and _resume_blocked_login(row)):
            return True
    else:
        if pause:
            return False
        members = set(pool["working"] + pool["reserve"])
        configured = [row for row in rows if row["id"] in members and row["revision"]]
        healthy = [r for r in configured if r["state"] == "healthy" and r["retry_at"] <= now]
        if healthy:
            row = min(healthy, key=lambda r: r["checked_at"])
            if not shared:
                return False
            if search_ready(row, now):
                row = None
            # Adding stale profiles must not shorten a running pool-wide pause.
            if not any(search_ready(r, now) for r in healthy) and any(
                r["state"] == "antibot" and r["status_code"] == 498
                and max(r["checked_at"] + CHECK_INTERVAL, r["retry_at"]) > now for r in configured
            ):
                return True
        else:
            due = [r for r in configured if r["state"] in ("network_error", "antibot")
                   and 0 < r["retry_at"] <= now]
            row = min(due, key=lambda r: r["retry_at"], default=None)
    if shared:
        # Older maintenance passes replaced the search response with a browser
        # phone prompt. A previously verified snapshot can still pass a normal
        # search check. A phone prompt alone never triggers an automatic login.
        overdue = [r for r in rows if r["revision"] and r["success_at"]
                   and 0 < r["retry_at"] <= now and r["checked_at"] + CHECK_INTERVAL <= now
                   and ((r["state"] == "login_required" and r["status_code"] in (None, 498))
                        or (r["state"] == "antibot" and r["status_code"] == 498))]
        if row and row not in overdue:
            overdue.append(row)
        if blocked:
            # Give each profile its first check in this outage. A session already
            # checked and already offered WB.ID must not consume a second turn
            # ahead of a pending renewal. Count browser attempts in the rotation.
            last_success = max(r["success_at"] for r in rows)
            with connection() as db:
                attempted = {v for (v,) in db.execute(
                    "SELECT value FROM settings WHERE key='pool_resume' OR key GLOB 'pool_resume:*'")}

            def order(r):
                last_action = max(r["checked_at"], r["retry_at"] - CHECK_INTERVAL)
                repeat = last_action >= last_success and not attempted.isdisjoint(_resume_markers(r))
                return repeat, last_action

            candidates = sorted(overdue, key=order)
        else:
            candidates = sorted(overdue, key=lambda r: r["checked_at"])
    else:
        candidates = [row] if row else []
    # The owner may be waiting for a code in the oldest slot. Skip locked
    # snapshots, but stop after one actual check regardless of the result.
    for row in candidates:
        if shared and saved_login_due(row, now):
            resumed = _resume_blocked_login(row, shared=True,
                                            service_back=any(search_ready(r, now) for r in rows))
            if resumed is None:
                continue
            if resumed:
                return True
        try:
            with lock("slot_" + row["id"], blocking=False):
                with connection() as db:
                    current = db.execute("SELECT state,retry_at,checked_at FROM sessions WHERE id=? AND revision=?",
                                         (row["id"], row["revision"])).fetchone()
                if (not current or current["state"] != row["state"] or current["checked_at"] != row["checked_at"]
                        or current["retry_at"] > time.time()):
                    return True
                value = snapshot(row["id"])
                if value.get("revision") == row["revision"]:
                    # One overdue health check can run even with waiting ADS requests.
                    probe(value, priority=True)
        except BlockingIOError:
            continue
        return True
    return bool(candidates)


def maintain():
    """One low-priority pass; auth-paused jobs may use recovery priority."""
    import wb_search_pacing as pacing
    import wb_search_recovery as recovery
    from wb_search_pool import settings
    if not enabled():
        return
    def allowed():
        pause = recovery.cooldown_error(generation())
        state = recovery._read(recovery._state_path())
        if pause and (state.get("server_delay") or state.get("last_result") == "recovering"):
            return False, False
        urgent = bool(pause)
        return not pacing.bot_priority_active() or urgent, urgent
    try:
        with lock("maintenance", blocking=False):
            rows = list_sessions()
            pool = settings(rows)
            if _recover_blocked_search_pool(rows, pool, recovery.cooldown_error(generation())):
                return
            if not allowed()[0]:
                return
            for row in rows:
                if row["active"] and not (pool and pool.get("all_sessions")):
                    continue
                if not row["revision"] or row["state"] == "login_required":
                    continue
                if (pool and pool.get("all_sessions") and row["state"] == "antibot"
                        and row["status_code"] == 498):
                    # Only the ordered pass above handles these. An earlier
                    # low-priority probe would restart the 15-minute wait.
                    continue
                due = (row["retry_at"] if row["state"] != "healthy" and row["retry_at"]
                       else row["checked_at"] + CHECK_INTERVAL)
                if due > time.time():
                    continue
                permitted, urgent = allowed()
                if not permitted:
                    break
                try:
                    with lock("slot_" + row["id"], blocking=False):
                        value = snapshot(row["id"])
                        result = probe(value, emergency=urgent)
                    if pool and pool.get("all_sessions") and result.get("status") == 498:
                        # Keep a temporary search refusal eligible for periodic checks.
                        return
                    if result["state"] == "healthy" and urgent:
                        check_and_activate(row["id"])
                    elif result["state"] in ("auth_expired", "antibot"):
                        from scripts.wb_session_monitor import refresh_subprocess
                        outcome = refresh_subprocess(session_id=row["id"])
                        if outcome.get("state") == "login_required":
                            record_health(value, {"state": "login_required", "status": result.get("status")})
                except BlockingIOError:
                    continue
    except BlockingIOError:
        pass
