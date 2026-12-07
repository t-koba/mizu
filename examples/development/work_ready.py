"""Conservative, pre-cutover queue projection of role-ready work candidates."""
from __future__ import annotations

from collections.abc import Mapping
import datetime as dt
import heapq
import re

from convert_work import ConversionError, ITEM_ID, MESSAGE_ID, canonical, timestamp
from mizu.work_item_seed import MAX_ORIGIN_CHARS
from mizu.work_item_waits import stored_wait as validate_stored_wait
from work_object_waits import exact_work_reader, object_wait_target
from work_outside_fact_liveness import observe_outside_fact_wait
import work_view

MAX_PAGE_ROWS = 100
MAX_CURSOR_CHARS = 67
MAX_ACTIVE = 32_768  # work_catalog's 64-page by 512-row query ceiling
STATUS_ORDER = {"doing": 0, "blocked": 1, "open": 2}
_CURSOR_TIME = re.compile(r"-?(?:0|[1-9][0-9]{0,17})\Z")
_ROLE = re.compile(r"role:[a-z][a-z0-9_-]{0,62}\Z")
_DIGEST = re.compile(r"[0-9a-f]{64}\Z")


def _is_digest(value):
    return isinstance(value, str) and _DIGEST.fullmatch(value) is not None


def _validate_ci_wait(wait):
    """Validate a stored receipt-pinned ``ci`` wait in normalized form."""
    from mizu import ci_waits, vcs
    from mizu.publication import SHA
    from mizu.smoke_refs import validate_refs

    # WorkItems._stored_wait strips, validates and reattaches this outer field
    # around the core ci_waits.normalize(..., stored=True) schema.
    allowed = {"kind", "publication_id", "branch", "sha", "checks", "smoke_refs"}
    required = {"kind", "publication_id", "branch", "sha", "checks"}
    if (not isinstance(wait, dict) or wait.get("kind") != "ci"
            or set(wait) - allowed or not required <= set(wait)):
        raise ConversionError("invalid ready-work ci wait")
    if not _is_digest(wait["publication_id"]):
        raise ConversionError("invalid ready-work ci wait")
    try:
        vcs.check_branch(wait["branch"])
    except Exception as exc:
        raise ConversionError("invalid ready-work ci wait branch") from exc
    if not isinstance(wait["sha"], str) or SHA.fullmatch(wait["sha"]) is None:
        raise ConversionError("invalid ready-work ci wait SHA")
    checks = wait["checks"]
    try:
        ci_waits._check_names(checks)
    except Exception as exc:
        raise ConversionError("invalid ready-work ci wait checks") from exc
    if checks != sorted(checks):
        raise ConversionError("invalid ready-work ci wait check order")
    normalized = {"kind": "ci", "publication_id": wait["publication_id"],
                  "branch": wait["branch"], "sha": wait["sha"], "checks": list(checks)}
    if "smoke_refs" in wait:
        try:
            normalized["smoke_refs"] = validate_refs(wait["smoke_refs"])
        except Exception as exc:
            raise ConversionError("invalid ready-work ci wait smoke_refs") from exc
    return normalized


def _ci_verdict(wait, evidence):
    """Assess receipt-pinned CI evidence as ``due``, ``pending`` or unknown."""
    if not isinstance(evidence, dict):
        return None
    receipt = evidence.get("publication")
    if (not isinstance(receipt, dict)
            or receipt.get("publication_id") != wait["publication_id"]
            or receipt.get("branch") != wait["branch"]
            or receipt.get("published_sha") != wait["sha"]
            or not _is_digest(receipt.get("code_digest"))):
        return None
    if evidence.get("branch") != wait["branch"] or evidence.get("sha") != wait["sha"]:
        return None
    if (evidence.get("complete") is not True
            or evidence.get("truncated") is not False
            or evidence.get("scan_stopped") is not False
            or "cursor" not in evidence or evidence.get("cursor") is not None):
        return None
    # Reuse the wait resolver's exact check parsing and terminal rules. Only
    # success/failure is terminal; a complete exact set with other observed
    # states remains pending. Parse failures and partial/ambiguous sets are
    # unknown rather than pending or due.
    from mizu import ci_waits
    try:
        diagnostics = ci_waits.diagnose(wait, evidence)
        terminal = ci_waits.terminal(wait, evidence)
    except Exception:
        return None
    observations = [entry.get("observation") for entry in diagnostics]
    if terminal is not None:
        return "due"
    if (len(observations) == len(wait["checks"])
            and all(state in ("terminal", "nonterminal") for state in observations)):
        return "pending"
    return None


class _ReverseKey:
    """Let a min-heap retain the greatest key at its root."""

    def __init__(self, value):
        self.value = value

    def __lt__(self, other):
        return self.value > other.value


def _timestamp_order(value):
    """Return exact UTC microseconds, matching the store's ready-page key."""
    moment = timestamp(value, "ready-work created_at")
    try:
        delta = moment - dt.datetime(1, 1, 1, tzinfo=dt.timezone.utc)
    except (OverflowError, TypeError, ValueError) as exc:
        raise ConversionError("invalid ready-work created_at") from exc
    return ((delta.days * 86400 + delta.seconds) * 1_000_000) + delta.microseconds


def _cursor_key(cursor):
    if cursor is None:
        return None
    if not isinstance(cursor, str) or len(cursor) > MAX_CURSOR_CHARS:
        raise ConversionError("invalid ready-work cursor")
    parts = cursor.split("|")
    if (len(parts) != 4 or parts[0] != "wr2" or parts[1] not in STATUS_ORDER
            or not ITEM_ID.fullmatch(parts[3])):
        raise ConversionError("invalid ready-work cursor")
    if parts[2] == "-":
        instant_rank, instant = 1, 0
    elif _CURSOR_TIME.fullmatch(parts[2]):
        instant_rank, instant = 0, int(parts[2])
    else:
        raise ConversionError("invalid ready-work cursor")
    return STATUS_ORDER[parts[1]], instant_rank, instant, int(parts[3][3:], 16)


def _principal(value):
    return value is None or (isinstance(value, str) and _ROLE.fullmatch(value) is not None)


def _origin(value):
    try:
        if value is None:
            return True
        if isinstance(value, str):
            return (1 <= len(value) <= MAX_ORIGIN_CHARS and value.strip()
                    and "\x00" not in value)
        # Stored legacy dict origins use the same bound on canonical bytes as the store.
        return isinstance(value, dict) and len(canonical(value)) <= MAX_ORIGIN_CHARS
    except (TypeError, ValueError, RecursionError):
        return False


def _row(entry):
    if (not isinstance(entry, dict) or not isinstance(entry.get("view"), dict)
            or not isinstance(entry.get("item"), str) or not ITEM_ID.fullmatch(entry["item"])
            or not isinstance(entry.get("seed_event"), str)
            or not MESSAGE_ID.fullmatch(entry["seed_event"])
            or not isinstance(entry.get("id"), str)
            or not MESSAGE_ID.fullmatch(entry["id"])):
        raise ConversionError("malformed ready-work catalog candidate")
    view = entry["view"]
    if (view.get("item") != entry["item"]
            or not isinstance(view.get("status"), str) or view["status"] not in STATUS_ORDER
            or type(view.get("rev")) is not int or not 1 <= view["rev"] <= 256
            or not isinstance(view.get("title"), str) or not 1 <= len(view["title"]) <= 200
            or not view["title"].strip() or "\x00" in view["title"]
            or not _principal(view.get("holder")) or not _origin(view.get("origin"))):
        raise ConversionError("invalid ready-work item view")
    wait = view.get("wait")
    if wait is not None and (view["status"] not in {"blocked", "doing"}
                             or not isinstance(wait, dict)
                             or not isinstance(wait.get("kind"), str)):
        raise ConversionError("invalid ready-work wait")
    if view["status"] == "doing" and view.get("holder") is None:
        raise ConversionError("doing work has no holder")
    if view["status"] == "blocked" and not isinstance(wait, dict):
        raise ConversionError("blocked work has no validated wait")
    created_order = (_timestamp_order(view["created_at"]) if "created_at" in view else None)
    row = {"id": entry["item"], "title": view["title"], "origin": view.get("origin"),
           "status": view["status"], "rev": view["rev"], "holder": view.get("holder"),
           "ordering_fallback": created_order is None}
    if created_order is not None:
        row["created_at"] = view["created_at"]
    if "wait_resolution" in view:
        row["wait_resolution"] = view["wait_resolution"]
    key = (STATUS_ORDER[view["status"]], 1 if created_order is None else 0,
           0 if created_order is None else created_order, int(entry["item"][3:], 16))
    return view, row, key


def _cursor_token(row):
    instant = "-" if "created_at" not in row else str(_timestamp_order(row["created_at"]))
    return f"wr2|{row['status']}|{instant}|{row['id']}"


def project_ready(catalog: dict, *, role: str, capacity_limit: int,
                  limit: int = 25, cursor: str | None = None,
                  queue_query=None, schema: dict | None = None,
                  snapshot_lookup=None, message_lookup=None,
                  replay_budget: int | None = None,
                  current_snapshot_id: str | None = None,
                  queue_declarations: Mapping | None = None,
                  outside_fact_budget: int | None = None,
                  current_time: str | None = None,
                  ci_status_lookup=None,
                  ci_budget: int | None = None) -> dict:
    """Project ready candidates, with bounded object, code-change, outside-fact, deadline, and ci slices.

    The global catalog is mandatory. Open work and held doing work without a
    wait are decided exactly. Role-visible blocked or wait-bearing doing work
    with an exact ``object_resolved`` work-item subject is revalidated through a
    readiness-specific exact queue replay (``work_view.project_thread`` with the
    injected trusted, authorized, non-consuming ``queue_query``,
    ``snapshot_lookup`` and ``message_lookup``): a validated terminal
    ``done``/``dropped`` target is due and included preserving the recorded
    ``blocked``/``doing`` status, a validated active target is known pending and
    excluded, and an absent, malformed, unavailable or ambiguous replay is
    excluded with coverage incomplete. Role-visible blocked or held-doing work
    with an exact ``code_change`` wait has a separate preparation-only exact
    snapshot comparison that never touches the queue: the recorded baseline
    ``wait.digest`` and the explicit caller-supplied ``current_snapshot_id``
    must both be 64-hex digests, and the already injected trusted
    ``snapshot_lookup`` is asked for exactly that snapshot id (never local
    files, environment or wall-clock). The binding is accepted only when the
    returned record's ``id`` equals the requested id and its ``code_digest``
    is a valid 64-hex digest; an equal digest proves the wait pending and the
    candidate is excluded without coverage loss, while a different digest
    proves changed code and the candidate is due and included preserving the
    recorded ``blocked``/``doing`` status and wait. Missing, malformed,
    unavailable, mismatched or untrusted binding evidence excludes that
    candidate with coverage incomplete, never promoting it. The code-change
    slice spends no object-wait ``replay_budget`` and performs no queue replay.
    Role-visible blocked or held-doing work with a validated ``outside_fact`` wait
    has a separate preparation-only exact observation that queries only the
    wait-named queue's declared ``body.outside_fact_digest`` index via
    ``work_outside_fact_liveness.observe_outside_fact_wait`` with the injected
    trusted, authorized, non-consuming ``queue_query`` and the caller-supplied
    ``queue_declarations``: the SHA-256 of the exact UTF-8 ``observation`` text
    must match the declared digest index, the stored row's digest and verbatim
    ``body.body`` text must both match, and the author must be ``host`` or
    ``operator``. Only exactly one due live match is due and included preserving
    the recorded ``blocked``/``doing`` status and wait; unknown, no match,
    missing or malformed index/digest, duplicate/ambiguous, removed/pending, or
    unavailable evidence excludes that candidate with coverage incomplete, never
    promoting it and never inferring source-wide absence or turning unknown
    into pending/due. The outside-fact slice spends no object-wait
    ``replay_budget`` and performs no work-thread replay. Role-visible blocked
    or held-doing work with a validated ``deadline`` wait has a separate
    preparation-only instant comparison that never touches the queue and spends
    no budget: the stored wait must equal its validated form (optional
    ``smoke_refs`` must also validate), and the explicit caller-supplied
    timezone-aware ``current_time`` is validated and parsed once with the
    existing trusted instant parser (never wall-clock, time, or environment).
    When ``now >= wait.at`` the wait is due and the candidate is included
    preserving the recorded ``blocked``/``doing`` status and wait, while a
    valid future deadline is pending and excluded without coverage loss.
    Missing, malformed, or unavailable ``current_time`` or wait evidence
    excludes that candidate with coverage incomplete, never promoting it, while
    known no-wait results are preserved; no queue queries or replay budgets are
    needed. Role-visible blocked or held-doing work with a validated ``ci``
    wait has a separate preparation-only exact status lookup that never touches
    the queue and never dispatches CI: the stored wait must equal the
    authoritative outer stored form: core ``kind``, ``publication_id``,
    ``branch``, ``sha`` and sorted ``checks``, plus optional validated
    ``smoke_refs``. The injected
    trusted, authorized, non-consuming ``ci_status_lookup`` is asked for exactly
    that wait's ``publication_id`` (never direct VCS/network calls). The
    returned normalized envelope must include a ``publication`` receipt with
    the matching ``publication_id``, ``branch``, ``published_sha`` and a valid
    ``code_digest``; its explicit status ``branch``/``sha`` must also match the
    wait. A complete status view explicitly carries ``complete=True``,
    ``truncated=False``, ``scan_stopped=False`` and ``cursor=None``; missing
    completeness fields are unknown. Checks are validated and assessed with
    the established ``mizu.ci_waits`` parser and terminal semantics: one exact
    row per named check, all at the pinned SHA, with complete status coverage.
    When every selected row is terminal
    ``success`` or ``failure`` the wait is due and the candidate is included
    preserving the recorded ``blocked``/``doing`` status and wait, while a
    complete exact set containing recognized nonterminal rows is pending and
    excluded without coverage loss. Missing, duplicated, wrong-SHA, malformed,
    incomplete, mismatched or unavailable evidence excludes that candidate with
    coverage incomplete, never promoting it, while known no-wait results are
    kept. The ``ci`` slice spends no ``replay_budget`` or ``outside_fact_budget``
    and performs no queue replay. All other wait kinds
    stay unsupported, never promoted from missing evidence. For ``done``
    targets, replay validates the recorded terminal structure and
    proof-bundle format, not retained snapshot acceptance or CI; the dedicated
    store remains authoritative. No resolution planner output is
    readiness authority, and no ``reopen``/``manual`` transition is performed
    here; returned rows preserve the currently recorded status.

    ``coverage_complete`` describes only handling of candidates in the supplied
    validated catalog; ``source_coverage_proved`` is always false because that
    catalog is advisory and does not establish a complete source inventory.
    ``total`` counts only proven eligible rows after role and capacity filters.
    ``overflow_count`` and ``truncated`` describe pagination within that proven
    subset, starting after ``cursor``; if coverage is incomplete, an exhausted
    cursor does not mean every supplied candidate was counted. Raising
    ``replay_budget``, ``outside_fact_budget`` or ``ci_budget`` on a later call can evaluate
    more lower-priority waits of that kind; missing or invalid evidence remains
    unsupported regardless of budget. ``deadline`` waits never require a budget
    or configuration: a later call with a valid ``current_time`` re-evaluates
    them without extra budget.

    Extra proof work is bounded by the explicit caller-supplied ``replay_budget``:
    one unit per relevant object-wait candidate. When relevant candidates are
    present the budget must be an explicit positive integer (no environment
    default); it is consumed in the same ordering key as returned rows,
    independent of catalog enumeration. The key is status, normalized
    UTC-microsecond creation time, then item id; legacy candidates without a
    timestamp follow timestamped candidates of the same status and use item id.
    After exhaustion the lower-priority relevant waits are unsupported while
    known no-wait results are kept. Invisible items never consume budget or
    queries, and the legacy timestamp fallback is reported rather than hidden.
    ``code_change`` candidates never consume budget or queue queries: they are
    decided only by the exact ``current_snapshot_id`` binding above, and no
    snapshot lookup runs when no role-visible blocked or held-doing
    ``code_change`` waiter exists. ``deadline`` candidates likewise never
    consume budget or queue queries: they are decided only by the explicit
    ``current_time`` instant above, and no wall-clock, time, or environment
    read ever supplies it. Extra outside-fact observation work is
    bounded separately by the explicit caller-supplied ``outside_fact_budget``:
    one unit per visible ``outside_fact`` candidate, consumed in the same ordering
    key as returned rows, independent of catalog enumeration and of
    ``replay_budget``. When relevant outside-fact candidates are present the
    budget must be an explicit positive integer (no environment default); after
    exhaustion the lower-priority relevant outside-fact waits are unsupported
    while known no-wait results are kept. Invisible items never consume
    outside-fact budget or queries. Missing, malformed, or unavailable
    outside-fact evidence stays unsupported regardless of budget. Missing or
    invalid required budget/configuration raises ``ConversionError``; it never
    implies that a waiter is pending. ``outside_fact_budget`` never pays for
    object-wait replay (nor does
    ``replay_budget`` pay for outside-fact queries). Extra exact CI status work
    is bounded separately by the explicit caller-supplied ``ci_budget``: one
    unit per visible valid ``ci`` candidate, consumed in the same ordering key
    as returned rows, independent of catalog enumeration and of the other
    budgets. When relevant ``ci`` candidates are present the budget must be an
    explicit positive integer (no environment default) and ``ci_status_lookup``
    must be callable; after exhaustion the lower-priority ``ci`` waits are
    unsupported while known no-wait results are kept. Invisible items never
    consume ``ci_budget`` or status lookups, and no status lookup runs when no
    role-visible blocked or held-doing ``ci`` waiter exists. Missing, malformed,
    or unavailable ``ci`` evidence stays unsupported regardless of budget. No
    budget pays for another kind's work: ``ci_budget`` never pays for
    object-wait replay or outside-fact queries, and neither ``replay_budget``
    nor ``outside_fact_budget`` pays for CI status lookups. This is advisory migration
    evidence, not a runtime or authority switch.
    The global catalog and the exact waiter/target replays are not one atomic
    snapshot; concurrent queue changes can stale a result, so rerun before a
    separate action. The projection is pure: no writes, reconciliation, status
    changes, delivery, acknowledgement, wake or runtime wiring, and
    ``runtime_parity`` remains false.
    """
    if (not isinstance(catalog, dict) or "item_filter" not in catalog
            or catalog["item_filter"] is not None):
        raise ConversionError("ready-work projection requires a global unfiltered catalog")
    if (catalog.get("coverage_incomplete") is not False
            or catalog.get("incomplete") != []
            or not isinstance(catalog.get("active"), list)
            or not isinstance(catalog.get("stale"), list)
            or len(catalog["active"]) > MAX_ACTIVE):
        raise ConversionError("ready-work projection requires complete catalog coverage")
    if not isinstance(role, str) or _ROLE.fullmatch(role) is None:
        raise ConversionError("invalid ready-work role principal")
    if type(capacity_limit) is not int or not 1 <= capacity_limit <= MAX_PAGE_ROWS:
        raise ConversionError("invalid ready-work capacity limit")
    if type(limit) is not int or not 1 <= limit <= MAX_PAGE_ROWS:
        raise ConversionError("invalid ready-work page size")
    if queue_query is not None and not callable(queue_query):
        raise ConversionError("invalid ready-work queue query")
    if schema is not None and not isinstance(schema, dict):
        raise ConversionError("invalid ready-work schema")
    if snapshot_lookup is not None and not callable(snapshot_lookup):
        raise ConversionError("invalid ready-work snapshot lookup")
    if message_lookup is not None and not callable(message_lookup):
        raise ConversionError("invalid ready-work message lookup")
    if replay_budget is not None and type(replay_budget) is not int:
        raise ConversionError("invalid ready-work replay budget")
    if replay_budget is not None and replay_budget < 0:
        raise ConversionError("invalid ready-work replay budget")
    if queue_declarations is not None and not isinstance(queue_declarations, Mapping):
        raise ConversionError("invalid ready-work queue declarations")
    if outside_fact_budget is not None and type(outside_fact_budget) is not int:
        raise ConversionError("invalid ready-work outside-fact budget")
    if outside_fact_budget is not None and outside_fact_budget < 0:
        raise ConversionError("invalid ready-work outside-fact budget")
    if ci_status_lookup is not None and not callable(ci_status_lookup):
        raise ConversionError("invalid ready-work ci status lookup")
    if ci_budget is not None and type(ci_budget) is not int:
        raise ConversionError("invalid ready-work ci budget")
    if ci_budget is not None and ci_budget < 0:
        raise ConversionError("invalid ready-work ci budget")
    try:
        current_moment = (timestamp(current_time, "ready-work current_time")
                          if current_time is not None else None)
    except ConversionError:
        current_moment = None
    after = _cursor_key(cursor)
    doing_in_use = sum(
        isinstance(entry, dict) and isinstance(entry.get("view"), dict)
        and entry["view"].get("status") == "doing"
        and entry["view"].get("holder") == role
        for entry in catalog["active"])
    parsed = []
    seen = set()
    for entry in catalog["active"]:
        view, row, key = _row(entry)
        item_id = row["id"]
        if item_id in seen:
            raise ConversionError("duplicate ready-work item")
        seen.add(item_id)
        parsed.append((view, row, key))
    def _visible(status, holder):
        if status == "open":
            return holder in (None, role)
        if status == "doing":
            return holder == role
        return holder in (None, role)
    has_relevant = False
    has_code_change = False
    has_outside_fact = False
    has_deadline = False
    has_ci = False
    validated_outside_waits = {}
    validated_ci_waits = {}
    for view, row, key in parsed:
        status, holder = row["status"], row["holder"]
        if not _visible(status, holder):
            continue
        if status != "blocked" and view.get("wait") is None:
            continue
        wait_value = view.get("wait")
        if isinstance(wait_value, dict) and wait_value.get("kind") == "deadline":
            if status in ("blocked", "doing"):
                has_deadline = True
            continue
        if isinstance(wait_value, dict) and wait_value.get("kind") == "outside_fact":
            if status in ("blocked", "doing"):
                try:
                    validated_wait = validate_stored_wait(wait_value)
                except Exception:
                    continue
                if validated_wait != wait_value:
                    continue
                has_outside_fact = True
                validated_outside_waits[row["id"]] = validated_wait
            continue
        if isinstance(wait_value, dict) and wait_value.get("kind") == "code_change":
            if status in ("blocked", "doing"):
                has_code_change = True
            continue
        if isinstance(wait_value, dict) and wait_value.get("kind") == "ci":
            if status in ("blocked", "doing"):
                try:
                    validated_ci = _validate_ci_wait(wait_value)
                except Exception:
                    continue
                if validated_ci != wait_value:
                    continue
                has_ci = True
                validated_ci_waits[row["id"]] = validated_ci
            continue
        try:
            target = object_wait_target(view.get("wait"))
        except ConversionError:
            continue
        if target is not None:
            has_relevant = True
    if has_relevant:
        if replay_budget is None or type(replay_budget) is not int or replay_budget < 1:
            raise ConversionError("ready-work object waits require a positive replay budget")
        if queue_query is None or not callable(queue_query):
            raise ConversionError("ready-work object waits require a queue query")
        if not isinstance(schema, dict):
            raise ConversionError("ready-work object waits require a declared schema")
    if has_outside_fact:
        if (outside_fact_budget is None or type(outside_fact_budget) is not int
                or outside_fact_budget < 1):
            raise ConversionError("ready-work outside-fact waits require a positive outside-fact budget")
        if queue_query is None or not callable(queue_query):
            raise ConversionError("ready-work outside-fact waits require a queue query")
        if not isinstance(queue_declarations, Mapping):
            raise ConversionError("ready-work outside-fact waits require queue declarations")
    if has_ci:
        if ci_budget is None or type(ci_budget) is not int or ci_budget < 1:
            raise ConversionError("ready-work ci waits require a positive ci budget")
        if ci_status_lookup is None or not callable(ci_status_lookup):
            raise ConversionError("ready-work ci waits require a ci status lookup")
    if has_relevant or has_code_change or has_outside_fact or has_deadline or has_ci:
        parsed.sort(key=lambda candidate: candidate[2])
    read_item = exact_work_reader(queue_query) if has_relevant else None
    remaining = replay_budget if replay_budget is not None else 0
    remaining_outside = outside_fact_budget if outside_fact_budget is not None else 0
    remaining_ci = ci_budget if ci_budget is not None else 0
    unsupported = total = eligible = ordering_fallback_count = 0
    selected = []
    snapshot_lookup_attempted = False
    snapshot_code_digest = None

    def select(row, key):
        nonlocal total, eligible, ordering_fallback_count
        if row["status"] == "open" and doing_in_use >= capacity_limit:
            return
        total += 1
        if row["ordering_fallback"]:
            ordering_fallback_count += 1
        if after is not None and key <= after:
            return
        eligible += 1
        candidate = (_ReverseKey(key), key, row)
        if len(selected) < limit:
            heapq.heappush(selected, candidate)
        elif key < selected[0][1]:
            heapq.heapreplace(selected, candidate)

    for view, row, key in parsed:
        status, holder = row["status"], row["holder"]
        visible = _visible(status, holder)
        if not visible:
            continue
        wait = view.get("wait")
        is_wait_bearing = (status == "blocked" or wait is not None)
        if not is_wait_bearing:
            select(row, key)
            continue
        if isinstance(wait, dict) and wait.get("kind") == "deadline":
            try:
                validated_wait = validate_stored_wait(wait)
            except Exception:
                unsupported += 1
                continue
            if validated_wait != wait:
                unsupported += 1
                continue
            if current_moment is None:
                unsupported += 1
                continue
            try:
                due_at = timestamp(validated_wait["at"], "ready-work deadline wait")
            except ConversionError:
                unsupported += 1
                continue
            if current_moment >= due_at:
                due_row = dict(row)
                due_row["wait"] = wait
                select(due_row, key)
            continue
        if isinstance(wait, dict) and wait.get("kind") == "code_change":
            try:
                validated_wait = validate_stored_wait(wait)
            except Exception:
                unsupported += 1
                continue
            if validated_wait != wait:
                unsupported += 1
                continue
            baseline = validated_wait["digest"]
            if not _is_digest(baseline) or not _is_digest(current_snapshot_id):
                unsupported += 1
                continue
            if snapshot_lookup is None or not callable(snapshot_lookup):
                unsupported += 1
                continue
            if not snapshot_lookup_attempted:
                snapshot_lookup_attempted = True
                try:
                    binding = snapshot_lookup(current_snapshot_id)
                except Exception:
                    binding = None
                if (isinstance(binding, dict)
                        and binding.get("id") == current_snapshot_id
                        and _is_digest(binding.get("code_digest"))):
                    snapshot_code_digest = binding["code_digest"]
            if snapshot_code_digest is None:
                unsupported += 1
                continue
            if snapshot_code_digest == baseline:
                continue
            due_row = dict(row)
            due_row["wait"] = wait
            select(due_row, key)
            continue
        if isinstance(wait, dict) and wait.get("kind") == "outside_fact":
            validated_wait = validated_outside_waits.get(row["id"])
            if validated_wait is None:
                unsupported += 1
                continue
            if remaining_outside < 1:
                unsupported += 1
                continue
            remaining_outside -= 1
            try:
                observation = observe_outside_fact_wait(
                    queue_query, validated_wait, queue_declarations)
            except ConversionError:
                unsupported += 1
                continue
            except Exception:
                # Unreadable observation evidence never promotes a waiter; keep known rows.
                unsupported += 1
                continue
            if (not isinstance(observation, dict)
                    or observation.get("status") != "due"
                    or observation.get("reason") != "single_due_match"):
                unsupported += 1
                continue
            candidate = observation.get("candidate")
            if not isinstance(candidate, str) or MESSAGE_ID.fullmatch(candidate) is None:
                unsupported += 1
                continue
            due_row = dict(row)
            due_row["wait"] = wait
            select(due_row, key)
            continue
        if isinstance(wait, dict) and wait.get("kind") == "ci":
            validated_wait = validated_ci_waits.get(row["id"])
            if validated_wait is None:
                unsupported += 1
                continue
            if remaining_ci < 1:
                unsupported += 1
                continue
            remaining_ci -= 1
            try:
                evidence = ci_status_lookup(validated_wait["publication_id"])
            except Exception:
                # Unreadable status evidence never promotes a waiter; keep known rows.
                unsupported += 1
                continue
            verdict = _ci_verdict(validated_wait, evidence)
            if verdict == "due":
                due_row = dict(row)
                due_row["wait"] = wait
                select(due_row, key)
                continue
            if verdict == "pending":
                continue
            unsupported += 1
            continue
        try:
            target = object_wait_target(wait)
        except ConversionError:
            unsupported += 1
            continue
        if target is None:
            unsupported += 1
            continue
        if remaining < 1:
            unsupported += 1
            continue
        remaining -= 1
        try:
            waiter_thread = work_view.project_thread(
                read_item, row["id"], schema,
                snapshot_lookup=snapshot_lookup, message_lookup=message_lookup)
            if waiter_thread is None:
                unsupported += 1
                continue
            waiter_view = waiter_thread.get("item")
            if (not isinstance(waiter_view, dict) or waiter_view.get("item") != row["id"]
                    or waiter_view.get("status") != status
                    or waiter_view.get("rev") != row["rev"]
                    or waiter_view.get("title") != row["title"]
                    or waiter_view.get("holder") != holder
                    or waiter_view.get("origin") != view.get("origin")
                    or waiter_view.get("created_at") != view.get("created_at")
                    or waiter_view.get("wait") != wait
                    or waiter_view.get("wait_resolution") != view.get("wait_resolution")):
                unsupported += 1
                continue
            try:
                replay_target = object_wait_target(waiter_view.get("wait"))
            except ConversionError:
                unsupported += 1
                continue
            if replay_target != target:
                unsupported += 1
                continue
            target_thread = work_view.project_thread(
                read_item, target, schema,
                snapshot_lookup=snapshot_lookup, message_lookup=message_lookup)
            if target_thread is None:
                unsupported += 1
                continue
            target_view = target_thread.get("item")
            if not isinstance(target_view, dict) or target_view.get("item") != target:
                unsupported += 1
                continue
            target_status = target_view.get("status")
            if target_status in work_view.TERMINAL:
                due_row = dict(row)
                due_row["wait"] = wait
                select(due_row, key)
                continue
            if isinstance(target_status, str) and target_status in work_view.STATUS_STATES:
                continue
            unsupported += 1
            continue
        except ConversionError:
            unsupported += 1
            continue
        except Exception:
            # Unreadable replay evidence never promotes a waiter; keep known rows.
            unsupported += 1
            continue
    ordered = sorted(selected, key=lambda value: value[1])
    rows = [value[2] for value in ordered]
    overflow = max(0, eligible - len(rows))
    truncated = overflow > 0
    next_cursor = _cursor_token(rows[-1]) if truncated and rows else None
    fallback = ordering_fallback_count > 0
    return {"items": rows, "total": total, "cursor": cursor,
            "next_cursor": next_cursor, "overflow_count": overflow,
            "truncated": truncated, "coverage_complete": unsupported == 0,
            "source_coverage_proved": False,
            "unsupported_count": unsupported, "capacity_in_use": doing_in_use,
            "capacity_limit": capacity_limit,
            "ordering_basis": ("status_created_at_item_id_legacy_id_fallback_v1"
                               if fallback else "status_created_at_item_id_v1"),
            "ordering_fallback_count": ordering_fallback_count,
            "ordering_complete": not fallback, "runtime_parity": False}
