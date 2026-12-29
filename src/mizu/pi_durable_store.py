"""SQLite durable execution store: persisted turns/tasks and recovery.

Mechanism: a small local SQLite file isolated by project, role and
compatible session identity under data_dir. Every policy choice
(backend, location, retention, recovery) is explicit configuration;
this module only enforces the configured bounds and refuses to revive
obsolete authority.

Trust: local operator state only, never model input. Managed directories and
single-link SQLite files/sidecars are checked before open; this does not pin
against concurrent privileged path changes. Failure: refuses (resume mismatch,
unknown completion) rather than guessing.
"""
from __future__ import annotations

import re
import shutil
import sqlite3
import stat
import time
from contextlib import closing
from pathlib import Path

from .errors import AuthorityGrantMismatch, ConfigError, DurableRecoveryRefused
from .fs import (DIGEST, canonical, digest, loads_finite, managed_directory,
                 prepare_sqlite_path, unique_object)

BACKENDS = ("sqlite",)
RESUME_MODES = ("compatible", "fresh")
MAX_PAYLOAD_BYTES = 262144

_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}")


def _safe_name(value: str, field: str) -> str:
    if not isinstance(value, str) or not _ID.fullmatch(value):
        raise ConfigError(f"Durable store {field} must be a bounded identifier")
    return value


def store_path_for(data_dir: Path, project: str, role: str, session_key: str) -> Path:
    """Isolated store path under data_dir/durable/<project>/<role>/<key>."""
    return (Path(data_dir) / "durable" / _safe_name(project, "project")
            / _safe_name(role, "role") / _safe_name(session_key, "session")
            / "store.sqlite")


#: Suffix matching an older conversation generation of one session key.
_GENERATION = re.compile(r"-g(\d{1,10})\Z")


#: The only run/turn states this module ever produces as settled
#: (``complete_run``/``complete_turn``); anything else — active,
#: started, unknown, corrupt, or future values — still carries
#: unresolved recovery or side-effect evidence and is never pruned.
_TERMINAL_RUN = ("completed", "interrupted", "cancelled")
_TERMINAL_TURN = ("completed", "cancelled")


def _column(name):
    # Only internal SQL column names. Keep SQL NULL distinct from invalid or
    # oversized data, without loading the latter into the host process.
    return f"""CASE WHEN {name} IS NULL THEN NULL
               WHEN typeof({name})='text' AND length(CAST({name} AS BLOB)) <= {MAX_PAYLOAD_BYTES}
               THEN {name} ELSE '' END"""


_RESULT = _column("result_json")
_PAYLOAD = _column("payload_json")


def _object(raw):
    if raw is None:
        raise ConfigError("Missing durable JSON object")
    try:
        value = loads_finite(raw, object_pairs_hook=unique_object)
    except (TypeError, ValueError) as exc:
        raise ConfigError("Invalid durable JSON object") from exc
    if not isinstance(value, dict):
        raise ConfigError("Invalid durable JSON object")
    return value


def _settled(state, result, terminal):
    if state not in terminal:
        return False
    try:
        _object(result)
        return True
    except ConfigError:
        return False


def _turns_settled(conn, key=None):
    query = f"SELECT state, {_RESULT} FROM durable_turns"
    rows = conn.execute(query) if key is None else conn.execute(query + " WHERE run_key=?", (key,))
    return all(_settled(state, result, _TERMINAL_TURN) for state, result in rows)


def _reader(path: Path):
    """Read the named database including committed WAL entries, without waiting.

    SQLite may create shared-memory and WAL sidecars even in mode=ro.
    Never use immutable mode to suppress them: it can miss recovery evidence.
    """
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise ValueError("Unsafe durable store")
    return closing(sqlite3.connect(path.absolute().as_uri() + "?mode=ro", uri=True, timeout=0))


def generation_terminal(directory: Path) -> bool:
    """Only known settled run and turn states in one read snapshot allow removal."""
    try:
        info = directory.lstat()
        if not stat.S_ISDIR(info.st_mode) or getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT:
            return False
        with _reader(directory / "store.sqlite") as conn:
            conn.execute("BEGIN")
            runs = conn.execute(f"SELECT status, {_RESULT} FROM durable_runs")
            return (all(_settled(status, result, _TERMINAL_RUN) for status, result in runs)
                    and _turns_settled(conn))
    except (OSError, ValueError, sqlite3.Error):
        return False


def prune_generations(data_dir: Path, *, project: str, role: str,
                      base_key: str, generation: int) -> list[str]:
    """Remove verified-terminal older-generation stores of one session key.

    Schema: under ``durable/<project>/<role>/``, directories named
    exactly ``base_key`` (generation zero) or ``base_key-g<N>`` with
    ``N`` below ``generation`` hold conversations a rotation already
    abandoned. Rotation only freshens context: a directory is removed
    solely when its store verifies as terminal (every run and turn in
    the known terminal sets). Active, unknown-completion, corrupt,
    future-valued, or otherwise uninspectable generations are retained
    for the operator;
    time-based reaping stays the separate per-store
    ``prune`` policy, never this path.
    Bounds: one session key, older generations only, whole directories;
    symlinks and non-directories are never touched. Trust: local
    operator state only. Failure: a missing role directory is nothing
    to prune; removal I/O errors propagate; unverifiable candidates are
    retained, not forced. Returns the removed names.
    """
    if type(generation) is not int or generation < 1:
        raise ConfigError("Durable prune generation must be a positive integer")
    base = _safe_name(base_key, "session")
    data_dir = Path(data_dir)
    relative = f"durable/{_safe_name(project, 'project')}/{_safe_name(role, 'role')}"
    removed = []
    try:
        if not managed_directory(data_dir, relative):
            return []
        children = list((data_dir / relative).iterdir())
    except FileNotFoundError:
        return []
    for child in children:
        name = child.name
        if name == base:
            old = 0
        else:
            if not name.startswith(base + "-g"):
                continue
            match = _GENERATION.fullmatch(name[len(base):])
            if match is None:
                continue
            old = int(match.group(1))
        if old >= generation:
            continue
        if not generation_terminal(child):
            continue
        try:
            shutil.rmtree(child)
        except FileNotFoundError:
            continue
        removed.append(name)
    return sorted(removed)


def grant_digest(*, policy_text: str, capabilities: tuple, model: dict,
                 adapter_digest_value: str, options_digest: str) -> str:
    """Authority fingerprint that resume binds to.

    A store path alone never authorizes resuming: the saved grant must
    equal the current grant or resume is refused (fresh start required).
    """
    return digest(canonical({
        "policy": digest(policy_text.encode()),
        "capabilities": sorted(capabilities),
        "provider": model.get("provider", ""),
        "model": model.get("model", ""),
        "adapter": adapter_digest_value,
        "options": options_digest,
    }))


def open_store(root: Path, name: str) -> sqlite3.Connection:
    path = prepare_sqlite_path(root, name)
    conn = sqlite3.connect(str(path))
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("""CREATE TABLE IF NOT EXISTS durable_runs (
        run_key TEXT PRIMARY KEY, session_key TEXT NOT NULL,
        project TEXT NOT NULL, role TEXT NOT NULL,
        grant_digest TEXT NOT NULL, status TEXT NOT NULL,
        created_at REAL NOT NULL, updated_at REAL NOT NULL,
        result_json TEXT)""")
    conn.execute("""CREATE TABLE IF NOT EXISTS durable_turns (
        id INTEGER PRIMARY KEY AUTOINCREMENT, run_key TEXT NOT NULL,
        seq INTEGER NOT NULL, kind TEXT NOT NULL,
        payload_json TEXT NOT NULL, result_json TEXT,
        state TEXT NOT NULL,
        UNIQUE(run_key, seq))""")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_runs_age ON durable_runs(updated_at)")
    conn.commit()
    return conn


def latest_opening(data_dir: Path, project: str, role: str, session_key: str) -> str | None:
    """Read the last issued turn, not the last *surviving* successful turn.

    The autoincrement watermark survives retention. An interrupted, pruned or
    continued submission therefore cannot expose an older opening as current.
    Missing or uncertain evidence is never grounds to suppress prompt content.
    """
    try:
        with _reader(store_path_for(data_dir, project, role, session_key)) as conn:
            row = conn.execute(f"""
                SELECT {_column('t.result_json')}, {_column('r.result_json')}
                FROM durable_turns t JOIN durable_runs r USING(run_key)
                WHERE t.id=(SELECT seq FROM sqlite_sequence WHERE name='durable_turns')
                AND t.seq=1 AND t.kind='prompt' AND t.state='completed'
                AND r.status='completed' AND r.session_key=? AND r.project=? AND r.role=?
            """, (session_key, project, role)).fetchone()
        if row and _object(row[1]).get("sealed") is True:
            result = _object(row[0])
            identity = result.get("opening_identity")
            if result.get("engine") == "pi-durable" and isinstance(identity, str) and DIGEST.fullmatch(identity):
                return identity
    except (OSError, sqlite3.Error, ValueError, ConfigError):
        pass
    return None


def _bounded_json(value: dict) -> str:
    try:
        raw = canonical(value)
    except (ValueError, TypeError, RecursionError) as exc:
        raise ConfigError("Invalid durable JSON object") from exc
    if len(raw) > MAX_PAYLOAD_BYTES:
        raise ConfigError("Durable turn payload exceeds byte bound")
    _object(raw)  # Enforce the same depth and shape as replay.
    return raw.decode()


def begin_run(conn: sqlite3.Connection, *, run_key: str, session_key: str,
              project: str, role: str, grant: str) -> dict:
    """Idempotent run creation: duplicate submission returns the saved row."""
    now = time.time()
    row = conn.execute(f"""SELECT session_key, project, role, grant_digest, status, {_RESULT}
                          FROM durable_runs WHERE run_key=?""", (run_key,)).fetchone()
    if row is not None:
        if row[:3] != (session_key, project, role):
            raise DurableRecoveryRefused("Durable resume refused: persisted session, project or role differs")
        if row[3] != grant:
            raise AuthorityGrantMismatch("Durable resume refused: current authority differs from persisted grant")
        status, raw = row[4:]
        if status not in (*_TERMINAL_RUN, "active"):
            raise ConfigError("Unknown durable run status")
        return {"run_key": run_key, "status": status, "resumed": True,
                "result": None if status == "active" and raw is None else _object(raw)}
    conn.execute("INSERT INTO durable_runs(run_key, session_key, project, role, grant_digest, status, created_at, updated_at) VALUES(?,?,?,?,?,?,?,?)",
                 (run_key, session_key, project, role, grant, "active", now, now))
    conn.commit()
    return {"run_key": run_key, "status": "active", "resumed": False, "result": None}


def check_grant(conn: sqlite3.Connection, run_key: str, grant: str) -> None:
    row = conn.execute("SELECT grant_digest FROM durable_runs WHERE run_key=?", (run_key,)).fetchone()
    if row is None:
        raise ConfigError("Unknown durable run; resume cannot invent history")
    if row[0] != grant:
        raise AuthorityGrantMismatch("Durable resume refused: current authority differs from persisted grant")


def record_turn(conn: sqlite3.Connection, run_key: str, seq: int, kind: str, payload: dict) -> dict:
    """Record one turn/task; duplicate seq returns the saved entry (no double count)."""
    if kind not in ("prompt", "tool", "model", "finish"):
        raise ConfigError("Unknown durable turn kind")
    if type(seq) is not int or seq < 1:
        raise ConfigError("Durable sequence must be a positive integer")
    encoded = _bounded_json(payload)
    existing = conn.execute(f"""SELECT kind, {_PAYLOAD}, {_RESULT}, state FROM durable_turns
                               WHERE run_key=? AND seq=?""", (run_key, seq)).fetchone()
    if existing is not None:
        saved = _object(existing[1])
        if existing[0] != kind or canonical(saved) != encoded.encode():
            raise ConfigError("Durable turn conflicts with persisted submission")
        result = None if existing[3] == "started" and existing[2] is None else _object(existing[2])
        return {"duplicate": True, "payload": saved, "result": result, "state": existing[3]}
    conn.execute("INSERT INTO durable_turns(run_key, seq, kind, payload_json, state) VALUES(?,?,?,?,?)",
                 (run_key, seq, kind, encoded, "started"))
    conn.execute("UPDATE durable_runs SET updated_at=?, status='active', result_json=NULL WHERE run_key=?", (time.time(), run_key))
    conn.commit()
    return {"duplicate": False, "state": "started"}


def complete_turn(conn: sqlite3.Connection, run_key: str, seq: int, result: dict, state: str = "completed") -> None:
    if state not in ("completed", "unknown", "cancelled"):
        raise ConfigError("Unknown durable turn state")
    # Interrupted side effects are marked unknown, never assumed exactly-once.
    conn.execute("UPDATE durable_turns SET result_json=?, state=? WHERE run_key=? AND seq=?",
                 (_bounded_json(result), state, run_key, seq))
    conn.execute("UPDATE durable_runs SET updated_at=? WHERE run_key=?", (time.time(), run_key))
    conn.commit()


def complete_run(conn: sqlite3.Connection, run_key: str, result: dict, status: str = "completed") -> None:
    if status not in _TERMINAL_RUN:
        raise ConfigError("Unknown durable run status")
    conn.execute("UPDATE durable_runs SET status=?, updated_at=?, result_json=? WHERE run_key=?",
                 (status, time.time(), _bounded_json(result), run_key))
    conn.commit()


def run_status(conn: sqlite3.Connection, run_key: str) -> str | None:
    row = conn.execute("SELECT status FROM durable_runs WHERE run_key=?", (run_key,)).fetchone()
    return row[0] if row else None


def last_prompt(conn: sqlite3.Connection, run_key: str) -> dict | None:
    """Require a contiguous sequence before reusing or advancing a submission id."""
    count, first, last, integers = conn.execute("""
        SELECT count(*), min(seq), max(seq), sum(typeof(seq)='integer')
        FROM durable_turns WHERE run_key=?""", (run_key,)).fetchone()
    if not count:
        return None
    # UNIQUE(run_key, seq) plus integer range 1..count rules out gaps.
    if first != 1 or last != count or integers != count:
        raise ConfigError("Durable submission sequence is incomplete")
    row = conn.execute(f"""SELECT state, {_PAYLOAD} FROM durable_turns
                          WHERE run_key=? AND seq=? AND kind='prompt'""", (run_key, last)).fetchone()
    if row is None:
        raise ConfigError("Invalid durable prompt")
    return {"seq": last, "state": row[0], "payload": _object(row[1])}


def project_context(conn: sqlite3.Connection, run_key: str) -> dict:
    """Counts and terminal states only; never read turn payloads or results."""
    status = run_status(conn, run_key)
    if status is None:
        return {"run_key": run_key, "turns": 0}
    counts = conn.execute("""
        SELECT count(*), count(*) FILTER (WHERE state='started'),
               count(*) FILTER (WHERE state='completed'), count(*) FILTER (WHERE state='unknown'),
               count(*) FILTER (WHERE state='cancelled') FROM durable_turns WHERE run_key=?
    """, (run_key,)).fetchone()
    if counts[0] != sum(counts[1:]):
        raise ConfigError("Unknown durable turn state")
    states = dict(zip(("started", "completed", "unknown", "cancelled"), counts[1:]))
    return {"run_key": run_key, "status": status, "turns": counts[0], "states": states}


def prune(conn: sqlite3.Connection, *, retention_days: int, current_run: str,
          dry_run: bool = True) -> dict:
    """Preview or retire settled runs. A preview never authorizes deletion.

    Apply takes the SQLite writer slot before selecting so a new turn cannot
    race the age and settlement checks. The caller's own run may be resuming.
    """
    keys = []
    if retention_days:
        conn.execute("BEGIN" if dry_run else "BEGIN IMMEDIATE")
        with conn:
            cutoff = time.time() - retention_days * 86400
            rows = conn.execute(f"""
                SELECT run_key, status, {_RESULT} FROM durable_runs
                WHERE updated_at < ? AND run_key != ?
            """, (cutoff, current_run))
            keys = [key for key, status, result in rows
                    if _settled(status, result, _TERMINAL_RUN) and _turns_settled(conn, key)]
            if not dry_run:
                for key in keys:
                    conn.execute("DELETE FROM durable_turns WHERE run_key=?", (key,))
                    conn.execute("DELETE FROM durable_runs WHERE run_key=?", (key,))
    return {"dry_run": dry_run, "candidates" if dry_run else "removed": sorted(keys)}
