#!/usr/bin/env python3
"""Shared dispatcher core for agent_bridge — the one place for the rules that
server.py, listener.py and on_message.py must agree on byte for byte.

What lives here:

* the dispatcher DDL (`dispatch_attempts`) and its additive migration;
* `connect()` / `ensure_wal()` — the connection recipe every process uses;
* `load_dispatch_config()` — the single reader of systemd/config.json;
* `find_candidates()` — the single definition of "which message may wake a
  worker". The listener picks the first one for its agent, `--recover` walks
  all of them, and on_message re-checks the same rules for one id, so the
  three can no longer drift apart;
* `private_file_handler()` — a logging handler whose file is 0600 from birth.

Why the WAL switch is retried by hand (P0-1): while a database is still in a
rollback journal mode, `PRAGMA journal_mode=WAL` fails *immediately* with
"database is locked" when another connection holds a RESERVED lock —
busy_timeout is not consulted for that request. Once the file is in WAL the
pragma is a cheap no-op, so the switch is skipped when the mode is already
WAL and otherwise retried with a growing sleep.

Deadlines vs. age (P1-8): `response_deadline` is pure metadata for the worker
and the human, exactly as send_message documents. It no longer decides
whether a never-attempted message is dispatched — a message that arrived
while the listener was stopped, restarting or busy is delivered when it comes
back. What does bound automatic dispatch is the message AGE
(`dispatch_max_age_seconds` in config.json, default 24 h): an old backlog
found after a long outage is never fired automatically, it waits for a human
(`listener.py pending` lists it, a manual `on_message.py <id>` runs it).

How to load this file: NOT `import schema`. listener.py is itself loaded by
server.py through importlib.util.spec_from_file_location, and under that
mechanism this directory is not on sys.path — a plain import would raise
ModuleNotFoundError inside the MCP process. Every user loads it by path.

Pure stdlib, no side effects at import.
"""

from __future__ import annotations

import json
import logging
import os
import sqlite3
import time
from pathlib import Path
from typing import Any, Iterable

# opencode is opt-in like kimi: it needs a model chosen for the worker
# (OPENCODE_WORKER_MODEL) and a reviewed permission set.
AGENTS = ("claude", "kimi", "local", "opencode")
DEFAULT_AUTO = {"claude": True, "kimi": False, "local": True, "opencode": False}
DEFAULT_MAX_AGE_SECONDS = 86400.0
BUSY_TIMEOUT_MS = 5000
# Worker wall-clock limit (supervisor) — the old fixed 55 min stays the
# default; config.json worker_timeout_seconds overrides it, globally or per
# agent. The claim lease a worker takes is its limit + LEASE_MARGIN, capped by
# MAX_LEASE_SECONDS (server.py claim_message), so the largest allowed limit is
# derived from that cap: the lease can never end before the worker may.
MAX_LEASE_SECONDS = 14400.0
LEASE_MARGIN_SECONDS = 600.0
DEFAULT_WORKER_TIMEOUT = 3300.0
MIN_WORKER_TIMEOUT = 60.0
MAX_WORKER_TIMEOUT = MAX_LEASE_SECONDS - LEASE_MARGIN_SECONDS
# A json-output client that printed its final result envelope but does not
# exit is stopped after this grace instead of hanging until the timeout.
DEFAULT_RESULT_EXIT_GRACE = 60.0

# Byte-for-byte the table on_message.py used to create inline; additive only.
DISPATCH_ATTEMPTS_DDL = """
CREATE TABLE IF NOT EXISTS dispatch_attempts (
    message_id INTEGER PRIMARY KEY,
    state TEXT NOT NULL,
    started_at REAL NOT NULL,
    finished_at REAL,
    pid INTEGER,
    exit_code INTEGER,
    error_kind TEXT
)
"""
# Added later, additively (ALTER TABLE ADD COLUMN when missing):
#   changed_files — JSON list of paths the attempt changed (write check);
#   note          — machine token from outside the supervisor: who stopped
#                   or re-attached the worker (killed:<by>, reattached).
DISPATCH_ATTEMPTS_EXTRA = (("changed_files", "TEXT"), ("note", "TEXT"))

# Worker heartbeat (report_progress MCP tool): one short stage line per
# message, overwritten. Read by listener progress; never task payload.
WORKER_PROGRESS_DDL = """
CREATE TABLE IF NOT EXISTS worker_progress (
    message_id INTEGER PRIMARY KEY,
    stage TEXT NOT NULL,
    at REAL NOT NULL
)
"""


def _is_locked(exc: BaseException) -> bool:
    return isinstance(exc, sqlite3.OperationalError) and \
        "locked" in str(exc).lower()


# ---------------------------------------------------------------- connection

def ensure_wal(con: sqlite3.Connection, retries: int = 100) -> None:
    """Put the database into WAL mode, tolerating a concurrent writer.

    Already-WAL files return at once (reading the mode takes no write lock).
    Otherwise the switch is retried while it reports "locked" — see the
    module docstring for why busy_timeout does not cover this case.
    """
    row = con.execute("PRAGMA journal_mode").fetchone()
    if row and str(row[0]).lower() == "wal":
        return
    for attempt in range(retries):
        try:
            con.execute("PRAGMA journal_mode=WAL")
            return
        except sqlite3.OperationalError as exc:
            if not _is_locked(exc):
                raise
            time.sleep(min(0.05 * (attempt + 1), 1.0))
    raise RuntimeError("bridge.db stayed locked while switching to WAL")


def connect(db: str | Path, *, wal: bool = True,
            retries: int = 100) -> sqlite3.Connection:
    """The connection recipe shared by every process: busy_timeout first
    (it must be in place before anything takes a lock), then WAL."""
    con = sqlite3.connect(str(db), timeout=BUSY_TIMEOUT_MS / 1000)
    try:
        con.execute(f"PRAGMA busy_timeout={BUSY_TIMEOUT_MS}")
        if wal:
            ensure_wal(con, retries)
    except BaseException:
        con.close()
        raise
    return con


def connect_readonly(db: str | Path,
                     timeout: float = 1.0) -> sqlite3.Connection | None:
    """Read-only connection, or None when the file does not exist (sqlite
    would otherwise create an empty stray database on connect)."""
    p = Path(db)
    if not p.exists():
        return None
    con = sqlite3.connect(p.absolute().as_uri() + "?mode=ro", uri=True,
                          timeout=timeout)
    con.execute(f"PRAGMA busy_timeout={int(timeout * 1000)}")
    return con


# ------------------------------------------------------------------- schema

def is_bridge_db(con: sqlite3.Connection) -> bool:
    """True when this connection points at a real bridge database."""
    return con.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='messages'"
    ).fetchone() is not None


def has_dispatch_table(con: sqlite3.Connection) -> bool:
    return con.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table'"
        " AND name='dispatch_attempts'"
    ).fetchone() is not None


def has_conversations(con: sqlite3.Connection) -> bool:
    """True when the additive conversations layer exists in this DB."""
    if con.execute("SELECT 1 FROM sqlite_master WHERE type='table'"
                   " AND name='conversations'").fetchone() is None:
        return False
    return any(r[1] == "kind" for r in
               con.execute("PRAGMA table_info(messages)"))


def ensure_dispatch_schema(con: sqlite3.Connection, retries: int = 100) -> bool:
    """Create dispatch_attempts if absent; return True when it exists after
    the call. Returns False (creating nothing) when the file is not a bridge
    database at all — sqlite3.connect() creates an empty file for a mistyped
    path, and "messages is missing" is the only reliable proof of that.

    The DDL is strictly additive and idempotent, which is what makes it safe
    against a live bridge.db. BUSY is retried with a growing sleep;
    RuntimeError once the budget is spent (a locked live database must not
    silently degrade into 'nothing to do').
    """
    if not is_bridge_db(con):
        return False
    for attempt in range(retries):
        try:
            con.execute(DISPATCH_ATTEMPTS_DDL)
            cols = {r[1] for r in con.execute(
                "PRAGMA table_info(dispatch_attempts)")}
            for name, decl in DISPATCH_ATTEMPTS_EXTRA:
                if name not in cols:
                    try:
                        con.execute(f"ALTER TABLE dispatch_attempts"
                                    f" ADD COLUMN {name} {decl}")
                    except sqlite3.OperationalError as exc:
                        if "duplicate column" not in str(exc).lower():
                            raise
            con.execute(WORKER_PROGRESS_DDL)
            con.commit()
            return True
        except sqlite3.OperationalError as exc:
            if not _is_locked(exc):
                raise
            time.sleep(min(0.05 * (attempt + 1), 1.0))
    raise RuntimeError("bridge.db stayed locked during dispatch schema init")


# ------------------------------------------------------------------- config

def clean_paths(raw: Any) -> list[str]:
    """Absolute, existing-or-not directory paths from a config list; '~' is
    expanded, anything else that is not an absolute path is dropped (a
    relative path would mean something different in every worker cwd)."""
    if not isinstance(raw, list):
        return []
    out: list[str] = []
    for item in raw:
        if not isinstance(item, str) or not item.strip():
            continue
        p = os.path.normpath(os.path.expanduser(item.strip()))
        if os.path.isabs(p) and p != "/" and p not in out:
            out.append(p)
    return out


def _seconds(raw: Any, default: float, lo: float, hi: float) -> float:
    if isinstance(raw, (int, float)) and not isinstance(raw, bool) and raw > 0:
        return max(lo, min(float(raw), hi))
    return default


def load_dispatch_config(path: str | Path) -> tuple[dict[str, Any], str | None]:
    """Read systemd/config.json. Returns (config, error_kind).

    config = {"auto": {agent: bool}, "max_age_seconds": float,
    "worker_timeout": {agent: float}, "result_exit_grace": float,
    "write_paths": [abs dir], "read_paths": [abs dir],
    "kill_on_cancel": bool, "write_check": bool}. A missing file means
    defaults (claude automated, kimi not). A malformed file automates nothing — fail closed —
    and error_kind names the exception type (never the content, which could
    be anything). Any other key that is missing or invalid falls back to its
    default on its own.

    worker_timeout_seconds is a number (every agent) or an object
    {agent: number, "default": number}.
    """
    cfg: dict[str, Any] = {
        "auto": dict(DEFAULT_AUTO),
        "max_age_seconds": DEFAULT_MAX_AGE_SECONDS,
        "worker_timeout": {a: DEFAULT_WORKER_TIMEOUT for a in AGENTS},
        "result_exit_grace": DEFAULT_RESULT_EXIT_GRACE,
        "write_paths": [], "read_paths": [], "kill_on_cancel": True,
        "write_check": True,
    }
    try:
        raw = json.loads(Path(path).read_text(encoding="utf-8"))
    except FileNotFoundError:
        return cfg, None
    except Exception as exc:  # noqa: BLE001 — any parse problem fails closed
        cfg["auto"] = {a: False for a in AGENTS}
        return cfg, type(exc).__name__
    if not isinstance(raw, dict):
        cfg["auto"] = {a: False for a in AGENTS}
        return cfg, "NotAnObject"
    auto = raw.get("auto", DEFAULT_AUTO)
    if not isinstance(auto, dict):
        cfg["auto"] = {a: False for a in AGENTS}
        return cfg, "BadAuto"
    cfg["auto"] = {a: bool(auto.get(a, False)) for a in AGENTS}
    age = raw.get("dispatch_max_age_seconds")
    if isinstance(age, (int, float)) and not isinstance(age, bool) and age > 0:
        cfg["max_age_seconds"] = float(age)
    wt = raw.get("worker_timeout_seconds")
    if isinstance(wt, dict):
        base = _seconds(wt.get("default"), DEFAULT_WORKER_TIMEOUT,
                        MIN_WORKER_TIMEOUT, MAX_WORKER_TIMEOUT)
        cfg["worker_timeout"] = {
            a: _seconds(wt.get(a), base, MIN_WORKER_TIMEOUT,
                        MAX_WORKER_TIMEOUT) for a in AGENTS}
    else:
        base = _seconds(wt, DEFAULT_WORKER_TIMEOUT, MIN_WORKER_TIMEOUT,
                        MAX_WORKER_TIMEOUT)
        cfg["worker_timeout"] = {a: base for a in AGENTS}
    cfg["result_exit_grace"] = _seconds(
        raw.get("result_exit_grace_seconds"), DEFAULT_RESULT_EXIT_GRACE,
        5.0, 3600.0)
    cfg["write_paths"] = clean_paths(raw.get("write_paths"))
    cfg["read_paths"] = clean_paths(raw.get("read_paths"))
    for key in ("kill_on_cancel", "write_check"):
        if isinstance(raw.get(key), bool):
            cfg[key] = raw[key]
    return cfg, None


def auto_enabled(path: str | Path, agent: str) -> bool:
    cfg, _err = load_dispatch_config(path)
    return bool(cfg["auto"].get(agent, False))


# -------------------------------------------------------------- dispatch set

_ROOT_ONLY = "m.reply_to IS NULL"
# (a) legacy root tasks — an autonomous conversation is never retroactive;
# (b) 'task'/'result' of a still-active, unexpired conversation. Notices never
# wake anything, and a malformed link (kind NULL with a conversation id, a
# foreign id) matches neither branch.
_ROOT_OR_LIVE_CONVERSATION = (
    "((m.conversation_id IS NULL AND m.kind IS NULL AND m.reply_to IS NULL)"
    " OR (m.conversation_id IS NOT NULL AND m.kind IN ('task','result')"
    "     AND c.state = 'active' AND c.expires_at > :now))"
)


# A message its recipient has already answered is not work any more, even
# without a dispatch_attempts row: an interactive bridge-agent shift (commands/
# *-bridge-agent.md) claims, replies ("blocked: ..." or a result) and releases
# without ever creating an attempt. Dispatching it again would re-run the task
# headless after the human-visible answer, and the second report would be
# swallowed by the '<prefix>:<id>:result' dedup key the first one already
# took. Notices are operational, never an answer.
_RECIPIENT_REPLIED = (
    "EXISTS (SELECT 1 FROM messages r"
    "        WHERE r.reply_to = m.id AND r.sender = m.recipient{notice})"
)


def _recipient_replied(conversations: bool) -> str:
    """SQL condition on alias m: its recipient has replied to it. On a DB
    without the conversations layer there is no kind column, and no notices
    to exclude either."""
    return _RECIPIENT_REPLIED.format(
        notice=" AND r.kind IS NOT 'notice'" if conversations else "")


def answered_by_recipient(con: sqlite3.Connection, message_id: int) -> bool:
    """True when the recipient of message_id has already replied to it (the
    same rule find_candidates applies), for callers that check one id."""
    sql = ("SELECT 1 FROM messages m WHERE m.id = :mid AND "
           + _recipient_replied(has_conversations(con)))
    return con.execute(sql, {"mid": message_id}).fetchone() is not None


def candidate_query(conversations: bool, n_agents: int,
                    with_age: bool = True) -> str:
    """SQL for never-attempted, not-yet-answered dispatchable messages.
    Named parameters: :now, :min_created (only when with_age) and :a0.. for
    the recipients."""
    agents = ", ".join(f":a{i}" for i in range(n_agents))
    return (
        "SELECT m.id, m.recipient, m.created_at FROM messages m"
        + (" LEFT JOIN conversations c ON c.id = m.conversation_id"
           if conversations else "")
        + f" WHERE m.recipient IN ({agents}) AND m.acknowledged = 0"
        + ("   AND m.created_at >= :min_created" if with_age else "")
        + "   AND (m.claim_expires_at IS NULL OR m.claim_expires_at <= :now)"
        + "   AND " + (_ROOT_OR_LIVE_CONVERSATION if conversations
                       else _ROOT_ONLY)
        + "   AND NOT EXISTS (SELECT 1 FROM dispatch_attempts a"
          "                   WHERE a.message_id = m.id)"
        + "   AND NOT " + _recipient_replied(conversations)
        + " ORDER BY m.id"
    )


def find_candidates(con: sqlite3.Connection, agents: Iterable[str],
                    now: float, max_age: float | None,
                    limit: int | None = None) -> list[tuple[int, str, float]]:
    """(id, recipient, created_at) of every never-attempted message that may
    wake a worker and that its recipient has not answered yet, oldest first.
    max_age=None ignores the age bound (used only by read-only reporting).
    The caller has checked that dispatch_attempts exists."""
    agents = list(agents)
    if not agents:
        return []
    params: dict[str, Any] = {"now": now}
    params.update({f"a{i}": a for i, a in enumerate(agents)})
    if max_age is not None:
        params["min_created"] = now - max_age
    sql = candidate_query(has_conversations(con), len(agents),
                          with_age=max_age is not None)
    if limit is not None:
        sql += f" LIMIT {int(limit)}"
    return [(int(r[0]), str(r[1]), float(r[2]))
            for r in con.execute(sql, params).fetchall()]


# ---------------------------------------------------------------- processes

def proc_info(pid: int) -> tuple[str, float] | None:
    """(state letter, age in seconds) of a process from /proc, or None when
    /proc cannot say (no procfs, process gone, unparsable). Shared by the
    listener ("is this listener still starting?") and the supervisor ("is
    this live pid really the worker of that attempt?").

    Field 22 of /proc/<pid>/stat is the start time in clock ticks since boot;
    comm may contain spaces and parentheses, so the line is cut at the LAST
    ')'. Age is measured against /proc/uptime, not the wall clock, so a clock
    jump cannot make a process look younger or older than it is."""
    try:
        raw = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
        fields = raw.rsplit(")", 1)[1].split()
        state, start_ticks = fields[0], float(fields[19])
        uptime = float(Path("/proc/uptime").read_text(encoding="utf-8")
                       .split()[0])
    except (OSError, ValueError, IndexError):
        return None
    return state, max(0.0, uptime - start_ticks / os.sysconf("SC_CLK_TCK"))


# ------------------------------------------------------------------ logging

class PrivateFileHandler(logging.FileHandler):
    """logging.FileHandler whose file is created 0600 instead of by umask; an
    existing file (e.g. a legacy 0644 one) is pressed down to 0600 on open."""

    def _open(self):  # type: ignore[override]
        fd = os.open(self.baseFilename,
                     os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        try:
            os.chmod(self.baseFilename, 0o600)
        except OSError:
            pass
        return os.fdopen(fd, "a", encoding=self.encoding,
                         errors=self.errors)


def private_file_handler(path: str | Path) -> logging.FileHandler:
    return PrivateFileHandler(str(path), encoding="utf-8")
