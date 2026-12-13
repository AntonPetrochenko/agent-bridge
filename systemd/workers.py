#!/usr/bin/env python3
"""Worker processes of agent_bridge: tagging, finding, stopping, and reading
what they left behind. Shared by on_message.py (the supervisor), listener.py
(status, orphans, kill, reattach) and server.py (kill on cancel).

Why a tag and not just a pid. The supervisor used to know exactly one pid —
the launcher's — and on timeout killed that process group. Real clients do
not stay in it: a node CLI, its MCP servers and its shell tools can start
their own sessions, and an intermediate process that exits re-parents its
children to init. What survived kept editing files while `listener status`
said `idle` (TODO-mcp-improvements §1, §5). So every worker is started with

    AGENT_BRIDGE_DISPATCH=<bridge id>:<agent>:<message id>

in its environment. Every process the worker starts inherits it — whatever
session, group or parent it ends up in — so "all processes of the worker for
message N" is a /proc scan, not a guess. The bridge id is a hash of the
database path, so two bridges (and the test suite) never see each other's
workers. The value holds ids only, never payload.

Pure stdlib, Linux /proc; elsewhere the scan finds nothing and callers fall
back to the recorded pid. No side effects at import. Loaded by path, like
schema.py (see its docstring for why not `import workers`).
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import signal
import subprocess
import time
from pathlib import Path
from typing import Any, Iterable

TAG_ENV = "AGENT_BRIDGE_DISPATCH"
KILL_GRACE_SECONDS = 10.0
_TAG_RE = re.compile(rb"(?:^|\x00)" + TAG_ENV.encode() +
                     rb"=([0-9a-f]{12}):([a-z]+):(\d+)(?:\x00|$)")


# ------------------------------------------------------------------- tagging

def bridge_id(db: str | Path) -> str:
    """Stable 12-hex id of one bridge database (its resolved path)."""
    real = os.path.realpath(os.path.expanduser(str(db)))
    return hashlib.sha256(real.encode("utf-8")).hexdigest()[:12]


def tag_value(db: str | Path, agent: str, message_id: int) -> str:
    return f"{bridge_id(db)}:{agent}:{int(message_id)}"


def untagged_env(env: dict[str, str] | None = None) -> dict[str, str]:
    """A copy of env without the worker tag. Long-lived processes that a
    worker may cause to start (the listener, auto-started by the bridge MCP
    server inside the worker) must not inherit it, or they would count as
    part of that worker and be stopped with it."""
    out = dict(os.environ if env is None else env)
    out.pop(TAG_ENV, None)
    return out


# ------------------------------------------------------------------- /proc

def _proc_pids() -> list[int]:
    try:
        return [int(n) for n in os.listdir("/proc") if n.isdigit()]
    except OSError:
        return []


def _stat(pid: int) -> tuple[str, int, float] | None:
    """(state, ppid, start ticks) from /proc/<pid>/stat."""
    try:
        raw = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
        f = raw.rsplit(")", 1)[1].split()
        return f[0], int(f[1]), float(f[19])
    except (OSError, ValueError, IndexError):
        return None


def _uptime() -> float | None:
    try:
        return float(Path("/proc/uptime").read_text().split()[0])
    except (OSError, ValueError, IndexError):
        return None


def proc_age(pid: int) -> float | None:
    st, up = _stat(pid), _uptime()
    if st is None or up is None:
        return None
    return max(0.0, up - st[2] / os.sysconf("SC_CLK_TCK"))


def _alive(pid: int) -> bool:
    st = _stat(pid)
    if st is None:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return False
        except PermissionError:
            return True
        return True
    return st[0] not in ("Z", "X")


def _own_lineage() -> set[int]:
    """This process and its ancestors: never a kill target, even when this
    code runs inside a worker (a worker's MCP server may be asked to stop
    its own message)."""
    out, pid = set(), os.getpid()
    while pid > 1 and pid not in out:
        out.add(pid)
        st = _stat(pid)
        if st is None:
            break
        pid = st[1]
    return out


def tagged(db: str | Path, agent: str | None = None,
           message_id: int | None = None) -> list[dict[str, Any]]:
    """Live processes carrying this bridge's worker tag, optionally narrowed
    to one agent and/or one message: [{pid, agent, message, age_s}], oldest
    first. Processes of other users are skipped (environ is unreadable)."""
    bid = bridge_id(db).encode()
    own = os.getpid()
    out: list[dict[str, Any]] = []
    for pid in _proc_pids():
        if pid == own:
            continue
        try:
            env = Path(f"/proc/{pid}/environ").read_bytes()
        except OSError:
            continue
        m = _TAG_RE.search(env)
        if m is None or m.group(1) != bid:
            continue
        a, mid = m.group(2).decode(), int(m.group(3))
        if agent is not None and a != agent:
            continue
        if message_id is not None and mid != int(message_id):
            continue
        if not _alive(pid):
            continue
        out.append({"pid": pid, "agent": a, "message": mid,
                    "age_s": proc_age(pid)})
    out.sort(key=lambda r: -(r["age_s"] or 0.0))
    return out


def descendants(roots: Iterable[int]) -> set[int]:
    """Every live process below the given pids (by ppid), roots excluded."""
    children: dict[int, list[int]] = {}
    for pid in _proc_pids():
        st = _stat(pid)
        if st is not None:
            children.setdefault(st[1], []).append(pid)
    out: set[int] = set()
    stack = [int(r) for r in roots if r]
    while stack:
        for c in children.get(stack.pop(), []):
            if c not in out:
                out.add(c)
                stack.append(c)
    return out


def group_by_message(procs: list[dict[str, Any]]) -> dict[int, list[int]]:
    out: dict[int, list[int]] = {}
    for p in procs:
        out.setdefault(p["message"], []).append(p["pid"])
    return out


# -------------------------------------------------------------------- stop

def _targets(db: str | Path, message_id: int,
             pids: Iterable[int]) -> set[int]:
    roots = {int(p) for p in pids if p}
    found = {p["pid"] for p in tagged(db, message_id=message_id)}
    found |= {r for r in roots if _alive(r)}
    found |= descendants(found)
    return found - _own_lineage()


def _signal(pids: Iterable[int], sig: int) -> None:
    for pid in pids:
        try:
            os.kill(pid, sig)
        except (ProcessLookupError, PermissionError):
            pass


def stop_worker(db: str | Path, message_id: int, pids: Iterable[int] = (),
                pgid: int | None = None,
                grace: float = KILL_GRACE_SECONDS) -> dict[str, Any]:
    """Stop every process of the worker for one message: the tagged ones, the
    given pids (the launcher's), all their descendants and the launcher's
    process group. SIGTERM first so a client can flush its output, SIGKILL
    after `grace` seconds for whatever is left — re-scanned at that moment,
    so children started during the grace period are caught too.

    Returns {"signalled": [...], "killed": [...], "survivors": [...]};
    survivors is non-empty only if something resisted SIGKILL (another
    user's process, a D-state hang) and the caller should report it."""
    pids = [int(p) for p in pids if p]
    first = _targets(db, message_id, pids)
    if pgid:
        try:
            os.killpg(pgid, signal.SIGTERM)
        except (ProcessLookupError, PermissionError):
            pass
    _signal(first, signal.SIGTERM)
    end = time.monotonic() + max(0.0, grace)
    while time.monotonic() < end:
        if not any(_alive(p) for p in first) and \
                not tagged(db, message_id=message_id):
            break
        time.sleep(0.2)
    rest = {p for p in _targets(db, message_id, pids) | first if _alive(p)}
    rest -= _own_lineage()
    if pgid:
        try:
            os.killpg(pgid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass
    _signal(rest, signal.SIGKILL)
    deadline = time.monotonic() + 3.0
    survivors = set(rest)
    while time.monotonic() < deadline:
        survivors = {p for p in survivors if _alive(p)}
        if not survivors:
            break
        time.sleep(0.1)
    return {"signalled": sorted(first), "killed": sorted(rest),
            "survivors": sorted(survivors)}


# ---------------------------------------------------------- worker output

def output_path(runtime_dir: str | Path, message_id: int) -> Path:
    return Path(runtime_dir) / f"worker_{int(message_id)}.out"


def output_stat(runtime_dir: str | Path,
                message_id: int) -> dict[str, Any] | None:
    """Freshness of worker_<id>.out: {"age_s", "size"} or None. The cheapest
    heartbeat there is — a worker that streams anything is alive."""
    try:
        st = output_path(runtime_dir, message_id).stat()
    except OSError:
        return None
    return {"age_s": round(max(0.0, time.time() - st.st_mtime), 1),
            "size": st.st_size}


TAIL_BYTES = 4 * 1024 * 1024


def result_envelope(path: str | Path) -> dict[str, Any] | None:
    """The final `{"type": "result", ...}` object a `--output-format json`
    client (claude, openclaude) prints when it is done, or None.

    Returns {"is_error": bool, "text": str, "num_turns": int|None,
    "subtype": str|None}. Only the tail of the file is read; lines that are
    not JSON (diagnostics, a crash trace) are skipped."""
    try:
        with open(path, "rb") as fh:
            fh.seek(0, os.SEEK_END)
            size = fh.tell()
            fh.seek(max(0, size - TAIL_BYTES))
            data = fh.read()
    except OSError:
        return None
    for line in reversed(data.splitlines()):
        line = line.strip()
        if not line.startswith(b"{") or b'"result"' not in line:
            continue
        try:
            obj = json.loads(line)
        except ValueError:
            continue
        if not isinstance(obj, dict) or obj.get("type") != "result":
            continue
        text = obj.get("result")
        return {"is_error": bool(obj.get("is_error")),
                "text": text if isinstance(text, str) else "",
                "num_turns": obj.get("num_turns")
                if isinstance(obj.get("num_turns"), int) else None,
                "subtype": obj.get("subtype")
                if isinstance(obj.get("subtype"), str) else None}
    return None


def has_result_envelope(path: str | Path) -> bool:
    return result_envelope(path) is not None


# ------------------------------------------------------------- write check

GIT_TIMEOUT = 20.0
MAX_TRACKED = 5000
HASH_LIMIT = 64 * 1024 * 1024


def _git(args: list[str], cwd: str) -> bytes | None:
    try:
        r = subprocess.run(["git", *args], cwd=cwd, capture_output=True,
                           timeout=GIT_TIMEOUT,
                           env={**untagged_env(), "GIT_OPTIONAL_LOCKS": "0"})
    except (OSError, subprocess.SubprocessError):
        return None
    return r.stdout if r.returncode == 0 else None


def _toplevel(path: str) -> str | None:
    out = _git(["rev-parse", "--show-toplevel"], path)
    return out.decode("utf-8", "replace").strip() if out else None


def _fingerprint(path: str) -> str:
    try:
        st = os.lstat(path)
    except FileNotFoundError:
        return "deleted"
    except OSError:
        return "unreadable"
    if not os.path.isfile(path) or st.st_size > HASH_LIMIT:
        return f"meta:{st.st_size}:{st.st_mtime_ns}"
    h = hashlib.sha256()
    try:
        with open(path, "rb") as fh:
            for chunk in iter(lambda: fh.read(1 << 20), b""):
                h.update(chunk)
    except OSError:
        return "unreadable"
    return h.hexdigest()


def snapshot(roots: Iterable[str]) -> dict[str, Any]:
    """What `git status` calls changed under each root, with a content hash
    per file, plus each repository's HEAD: {"files": {abs_path: fingerprint},
    "heads": {toplevel: sha}, "roots": [...], "skipped": [...]}.

    Two snapshots taken before and after a worker tell which files the
    attempt touched — a file that was already dirty and was edited again, one
    that went back to clean, and (through HEAD) files the worker committed.
    Roots outside a git work tree are listed under "skipped": there is no
    cheap honest way to diff them."""
    files: dict[str, str] = {}
    heads: dict[str, str] = {}
    used: list[str] = []
    skipped: list[str] = []
    for root in roots:
        root = os.path.realpath(os.path.expanduser(str(root)))
        if root in used or root in skipped:
            continue
        if not os.path.isdir(root):
            skipped.append(root)
            continue
        top = _toplevel(root)
        if top is None:
            skipped.append(root)
            continue
        out = _git(["status", "--porcelain=v1", "-z", "--untracked-files=all",
                    "--", root], top)
        if out is None:
            skipped.append(root)
            continue
        used.append(root)
        head = _git(["rev-parse", "-q", "--verify", "HEAD"], top)
        heads[top] = head.decode().strip() if head else ""
        entries = out.split(b"\x00")
        i = 0
        while i < len(entries):
            ent = entries[i]
            i += 1
            if len(ent) < 4:
                continue
            xy, rel = ent[:2], ent[3:].decode("utf-8", "surrogateescape")
            if xy[:1] in (b"R", b"C") and i < len(entries):
                i += 1  # the rename source follows; the target is what counts
            path = os.path.join(top, rel)
            if len(files) < MAX_TRACKED:
                files[path] = _fingerprint(path)
    return {"files": files, "heads": heads, "roots": used,
            "skipped": skipped}


def changed_files(before: dict[str, Any], after: dict[str, Any]) -> list[str]:
    """Files whose state differs between two snapshots: different content,
    newly dirty, dirty before and clean after (reverted or committed), and
    every file of commits made in between (HEAD moved)."""
    b, a = before.get("files", {}), after.get("files", {})
    out = {p for p in set(b) | set(a) if b.get(p) != a.get(p)}
    hb, ha = before.get("heads", {}), after.get("heads", {})
    for top, new in ha.items():
        old = hb.get(top)
        if old is None or old == new or not new:
            continue
        names = _git(["diff", "--name-only", "-z", f"{old}..{new}", "--"],
                     top) if old else _git(["show", "--name-only", "-z", "--format=",
                              new], top)
        for rel in (names or b"").split(b"\x00"):
            if rel:
                out.add(os.path.join(
                    top, rel.decode("utf-8", "surrogateescape")))
    return sorted(out)


_NONE_WORDS = {"", "none", "нет", "-", "—", "n/a", "ничего", "no"}


_PATHLIKE = re.compile(r"/|\.[A-Za-z0-9_]{1,10}$")
_BAREWORD = re.compile(r"^[\w][\w./-]*$")


def parse_files(report: str | None) -> tuple[str, list[str]]:
    """The `files:` line of a worker report: ("missing", []) when there is
    no such line, ("none", []) for "none"/"нет", ("list", [paths]) and
    ("unparsed", []) when the line holds something that is not a path list
    ("см. выше", prose) — then nothing can be judged from it.

    Only one line is read, paths separated by commas or semicolons (the
    report format asks for exactly that). A piece of several words keeps
    only its path-like tokens; a parenthesised remark is dropped."""
    if not report:
        return "missing", []
    for line in report.splitlines():
        s = line.strip().lstrip("-*• ").strip()
        if not s.lower().startswith("files:"):
            continue
        body = s.split(":", 1)[1].strip()
        if body.lower().strip(" .") in _NONE_WORDS:
            return "none", []
        out: list[str] = []
        for piece in re.split(r"[,;]", body):
            piece = re.sub(r"\(.*?\)", "", piece).strip()
            toks = [t.strip("`'\"") for t in piece.split()]
            if len(toks) == 1:
                keep = [t for t in toks if _BAREWORD.match(t)
                        and not t.endswith(".")]
            else:
                keep = [t for t in toks if _PATHLIKE.search(t)
                        and not t.endswith(".")]
            out += [t for t in keep if t.lower() not in _NONE_WORDS]
        return ("list", out) if out else ("unparsed", [])
    return "missing", []


def reported_files(report: str | None) -> list[str] | None:
    """Paths of the `files:` line; [] for none; None when the line is
    missing or cannot be read as a path list."""
    status, paths = parse_files(report)
    if status in ("missing", "unparsed"):
        return None
    return paths


def _matches(entry: str, path: str) -> bool:
    entry = entry.rstrip("/")
    if not entry:
        return False
    if os.path.isabs(entry):
        return path == entry or path.startswith(entry + "/")
    return path.endswith("/" + entry) or ("/" + entry + "/") in path


def write_check(report: str | None, blocked: bool,
                changed: list[str], partial: bool = False) -> str | None:
    """Compare what the worker SAID it wrote with what changed on disk.
    Returns a one-line warning or None when the two agree. Paths only.

    partial: the "before" snapshot was taken mid-run (a re-attached
    worker), so files it edited earlier are invisible — only "changed but
    not reported" can be judged, never "reported but unchanged"."""
    status, listed = parse_files(report)
    if blocked and changed:
        return ("отчёт blocked/не применено, но файлы на диске изменены")
    if status == "unparsed":
        return None  # prose instead of paths: nothing to compare, no noise
    if status == "missing":
        return ("в отчёте нет строки files:, а файлы изменены"
                if changed else None)
    if listed and not changed:
        return None if partial else \
            "отчёт перечисляет файлы, но на диске ничего не изменилось"
    if not listed and changed:
        return "отчёт files: none, но файлы на диске изменены"
    unreported = [c for c in changed if not any(_matches(e, c)
                                                for e in listed)]
    if unreported:
        return "изменены файлы, которых нет в отчёте"
    phantom = [e for e in listed if not any(_matches(e, c) for c in changed)]
    if phantom and not partial:
        return "в отчёте есть файлы, которые не изменились"
    return None
