"""Development-owned CI status and proposal response schemas and read boundary.

The kernel keeps the generic VCS adapter transport (``mizu.vcs.invoke``) and
shared text/SHA/path validation. This module owns the status-run/check and
proposal response shapes, exact-SHA filtering, strict wait metadata, proposal
observation facts and the single status/proposal read boundary built on
``mizu.vcs.invoke``. Acquisition uses ``vcs_proposals.acquire``.
"""
from __future__ import annotations

import datetime as dt

from mizu import lineage, vcs as _vcs
from mizu.errors import Denied
from .vcs_proposals import check_id, check_repo
from mizu.fs import DIGEST, canonical, digest, read_json

_SHA = _vcs._SHA
_reject_terminal_controls = _vcs._reject_terminal_controls
check_branch = _vcs.check_branch
_short_branch_name = _vcs._short_branch_name

#: Tool-schema maximum opaque proposal-pagination cursor characters.
MAX_PROPOSAL_CURSOR = 256


def check_ci_name(check) -> str:
    """Validate a CI check name: 1-256 characters without terminal controls."""
    if not isinstance(check, str) or not check or len(check) > 256:
        raise Denied("Invalid CI check name")
    _reject_terminal_controls(check, "Invalid CI check name")
    return check


def read_via(settings: dict, op: str, params: dict, *, cancel=lambda: False,
             preserve_status_rows: bool = False, defer_run_validation: bool = False,
             transport=None) -> dict:
    """Read ``status`` or ``proposals`` through a configured provider transport.

    By default this uses the generic VCS transport; the host wait driver uses
    the same request builder and response validator through ``transport``.
    Schema and bounds match the adapter response contracts in this module.
    ``status`` requires ``branch`` and accepts an optional exact ``sha`` and
    host-only ``publication_id``; exact-SHA queries filter other-commit rows
    unless the host sets ``preserve_status_rows`` to keep strict wait evidence.
    The CI poller also preserves the raw branch/SHA/completeness envelope for
    exact head-coverage accounting; public status reads keep their existing
    response shape. Only the CI poller defers run-row validation to each exact request sharing
    a response. ``proposals`` enumerates with an optional ``branch`` filter and
    opaque ``cursor``, returning completeness never inferred from row counts.
    Trust: adapter facts stay external-untrusted; lineage observation stays a
    bounded fact. Failure: ``Denied`` on other ops, bad parameters or any
    adapter contract violation. Never publishes.
    """
    if op not in {"status", "proposals"}:
        raise Denied("VCS status/proposal boundary serves only status and proposals")
    if not isinstance(params, dict):
        raise Denied("Invalid VCS read parameters")
    if "check" in params:
        raise Denied("check is only valid for log reads")
    branch = params.get("branch")
    request = {"op": op}
    if op == "proposals":
        # Proposals are enumerated, not addressed: an optional branch only
        # filters the adapter query, so head/base movement is observable.
        # An optional cursor resumes a truncated enumeration; the response
        # reports completeness, never inferred from row counts.
        if branch is not None:
            check_branch(branch)
            request["branch"] = branch
        cursor = params.get("cursor")
        if cursor is not None:
            if (not isinstance(cursor, str) or not cursor
                    or len(cursor) > MAX_PROPOSAL_CURSOR):
                raise Denied("Invalid VCS proposals cursor")
            _reject_terminal_controls(cursor, "Invalid VCS proposals cursor")
            request["cursor"] = cursor
    else:
        if not isinstance(branch, str) or not branch:
            raise Denied(f"VCS {op} read requires a branch")
        check_branch(branch)
        request["branch"] = branch
    sha = params.get("sha")
    if sha is not None:
        if not isinstance(sha, str) or not _SHA.fullmatch(sha):
            raise Denied("Invalid VCS sha filter")
        request["sha"] = sha
    expected = None
    if op == "status" and "publication_id" in params:
        # This is a host-only signal to validate an optional lineage response;
        # keep the established adapter request shape (branch + exact SHA).
        # When a promotion target is configured, carry its versioned identity
        # so the adapter observes the expected remote ref; the product still
        # compares the response independently and binds the descriptor.
        publication_id = params["publication_id"]
        if (not isinstance(publication_id, str) or not DIGEST.fullmatch(publication_id)
                or sha is None):
            raise Denied("Invalid publication status binding")
        expected = lineage.check_target(settings.get("lineage_target"))
        if expected is not None:
            request["lineage_target"] = expected
    if transport is not None and not callable(transport):
        raise Denied("Invalid VCS response transport")
    started = dt.datetime.now(dt.timezone.utc)
    invoke = _vcs.invoke if transport is None else transport
    data = invoke(settings, request, cancel=cancel)
    ended = dt.datetime.now(dt.timezone.utc)
    if op == "status":
        checks = parse_status_checks(data)
        runs = _status_runs(data) if defer_run_validation else parse_status_runs(data)
        if sha is not None and not preserve_status_rows:
            # An adapter may return a branch rollup with checks for other
            # commits; never let those rows satisfy an exact-SHA query.
            checks = [row for row in checks if row["sha"] == sha]
        result = {"op": op, "branch": branch, "checks": checks,
                  "trust": "external-untrusted"}
        if preserve_status_rows:
            if "runs" in data:
                result["runs"] = runs
            # Host poll/wait consumers can refuse partial or mismatched evidence;
            # ordinary VCS reads retain their existing public response shape.
            result.update({key: data[key] for key in
                           ("branch", "sha", "complete", "truncated", "scan_stopped", "cursor",
                            "ci_inventory")
                           if key in data})
        if "publication_id" in params:
            raw = data.get("lineage")
            result["lineage_observation"] = lineage.observe(raw, sha, started, ended, expected)
            result["lineage_reason"] = ('observation_missing' if raw is None
                                        else 'observation_invalid')
        return result
    complete = data.get("complete", None)
    if complete is not None and not isinstance(complete, bool):
        raise Denied("Invalid VCS proposals completeness flag")
    cursor_out = data.get("cursor", None)
    if cursor_out is not None and (
            not isinstance(cursor_out, str) or not cursor_out
            or len(cursor_out) > MAX_PROPOSAL_CURSOR):
        raise Denied("Invalid VCS proposals cursor")
    if isinstance(cursor_out, str) and cursor_out:
        _reject_terminal_controls(cursor_out, "Invalid VCS proposals cursor")
    return {"op": op, "branch": branch, "proposals": parse_proposals(data),
            "complete": complete, "cursor": cursor_out,
            "trust": "external-untrusted"}


def read_via_driver(config, op: str, params: dict, *, cancel=lambda: False,
                    preserve_status_rows: bool = False,
                    defer_run_validation: bool = False) -> dict:
    """Read a status/proposal response through the configured host-only driver.

    The driver receives the same normalized adapter request as the generic
    transport; this policy retains the single response validator and leaves
    the returned provider data external-untrusted. Missing or model-callable
    drivers fail closed. The caller owns any durable evidence and retry policy.
    """
    from mizu.host_drivers import invoke as invoke_host_driver

    name = config.vcs.get("wait_driver")
    driver = config.drivers.get(name) if isinstance(name, str) and name else None
    if driver is None or driver.roles or driver.observation_queue is not None:
        raise Denied("Receipt-backed VCS polling requires its configured host-only action driver")

    def transport(_settings, request, *, cancel):
        return invoke_host_driver(config, name, request, cancel=cancel)

    return read_via(config.vcs, op, params, cancel=cancel,
                    preserve_status_rows=preserve_status_rows,
                    defer_run_validation=defer_run_validation,
                    transport=transport)


#: Maximum CI checks per status response (adapter payload already capped).
MAX_CHECKS = 1024


def _ci_timestamp(value, label: str) -> dt.datetime:
    """Validate one CI check timestamp: a bounded timezone-aware ISO 8601 text.

    A provider that reports when a check started or completed lets every role
    derive the job time of a run without a project-specific reporter. The
    value stays external-untrusted: only its shape is checked here. The
    parsed instant is returned so a completion can be compared with its start.
    """
    if not isinstance(value, str) or not value or len(value) > 64:
        raise Denied(f"Invalid CI {label} time")
    try:
        parsed = dt.datetime.fromisoformat(value)
    except ValueError as exc:
        raise Denied(f"Invalid CI {label} time") from exc
    if parsed.tzinfo is None:
        raise Denied(f"Invalid CI {label} time")
    return parsed


def validate_ci_utf8(*values: str) -> None:
    """Refuse CI evidence strings that cannot be represented as UTF-8."""
    try:
        for value in values:
            value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise Denied("Invalid UTF-8 in CI workflow evidence") from exc


def _status_runs(data):
    runs = data.get("runs", [])
    if not isinstance(runs, list) or len(runs) > MAX_CHECKS:
        raise Denied("VCS status runs must be an array with at most 1024 entries")
    return runs


#: A reported check cannot have run for longer than a week.
MAX_CI_JOB_SECONDS = 7 * 86400

def parse_status_runs(data: dict, *, expected=None) -> list:
    """Validate only the requested identities, including any duplicate rows."""
    seen = set()
    out = []
    for row in _status_runs(data):
        if expected is not None and (not isinstance(row, dict)
                                     or not isinstance(row.get("run_id"), str)
                                     or row["run_id"] not in expected):
            continue
        if not isinstance(row, dict) or set(row) != {"run_id", "sha", "status", "conclusion"}:
            raise Denied("Invalid CI run observation")
        run = row["run_id"]
        if not isinstance(run, str) or not 1 <= len(run) <= 128 or run in seen:
            raise Denied("Invalid or duplicate CI run identity")
        _reject_terminal_controls(run, "Invalid CI run identity")
        validate_ci_utf8(run)
        seen.add(run)
        sha = row["sha"]
        if not isinstance(sha, str) or not _SHA.fullmatch(sha):
            raise Denied("Invalid CI run sha")
        status = row["status"]
        if status not in ("queued", "in_progress", "completed"):
            raise Denied("Invalid CI run status")
        conclusion = row["conclusion"]
        if status == "completed":
            if not isinstance(conclusion, str) or not 1 <= len(conclusion) <= 64:
                raise Denied("Invalid CI run conclusion")
            _reject_terminal_controls(conclusion, "Invalid CI run conclusion")
            validate_ci_utf8(conclusion)
            # A CI gate is green only on explicit success; provider-specific
            # terminal alternatives (cancelled, skipped, timed out, etc.) fail.
            conclusion = "success" if conclusion == "success" else "failure"
        elif conclusion is not None:
            raise Denied("Nonterminal CI run cannot carry a conclusion")
        out.append({"run_id": run, "sha": sha, "status": status, "conclusion": conclusion})
    return out


def parse_status_checks(data: dict) -> list:
    """Validate a ``status`` adapter response into normalized check rows.

    Schema: ``{"checks": [{check, state, sha, url?, run?, started_at?,
    completed_at?, job_seconds?, group?, namespace?, attempt?, terminal?}]}``; ``check`` 1-256
    chars without newline/NUL, ``state`` 1-64 chars without newline/NUL,
    ``sha`` 40/64 lowercase hex, optional ``url`` at most 4096 chars
    without newline/NUL, optional ``run`` 1-128 chars without
    newline/NUL (opaque adapter run identity, stable per CI run across
    polls), optional ``started_at``/``completed_at`` timezone-aware ISO 8601
    timestamps of at most 64 chars (the check's start and completion, so the
    job time of a run is derivable from the rows). When both times are
    present the completion must not precede the start; the comparison is on
    the parsed instants, so the same instants in another offset are accepted.
    A row then carries the derived ``job_seconds`` (at most seven days),
    which this function recomputes: a supplied value is only accepted when
    it matches the recomputed one. Bounds: at most 1024
    checks. Optional typed execution identity is all-or-nothing:
    run plus group (1-128 chars), namespace (1-256 chars), and attempt
    (integer in [1, 1073741824]). Text identities are opaque and reject
    terminal controls; group need not equal run. The adapter attests its fixed
    namespace; legacy rows without the bundle stay unattributed.
    Optional ``terminal`` is a boolean the adapter sets when it knows
    whether the check has concluded (its state vocabulary is the provider's):
    ``true`` settles the row for exact waits, ``false`` keeps it unresolved,
    and an absent value leaves the product's legacy conclusion vocabulary in
    charge. Partial/malformed bundles deny the whole response. Trust: adapter
    facts stay external-untrusted; this only validates shape. Failure:
    ``Denied`` on missing/malformed shapes, on a completion that precedes
    its start, on a job longer than seven days, and on a supplied
    ``job_seconds`` that does not match the recomputed one. The refusal
    covers the whole response: a row that cannot be trusted denies the
    status call, never a silently dropped row.
    """
    if not isinstance(data, dict):
        raise Denied("VCS status must be a JSON object")
    checks = data.get("checks")
    if not isinstance(checks, list) or len(checks) > MAX_CHECKS:
        raise Denied("VCS status must carry a checks array with at most 1024 entries")
    out = []
    for entry in checks:
        if not isinstance(entry, dict) or set(entry) - {"check", "state", "sha", "url", "run",
                                                       "started_at", "completed_at", "job_seconds",
                                                       "group", "namespace", "attempt",
                                                       "terminal"}:
            raise Denied("Invalid VCS status check entry")
        check = check_ci_name(entry.get("check"))
        state = entry.get("state")
        sha = entry.get("sha")
        url = entry.get("url", "")
        if (not isinstance(state, str) or not state or len(state) > 64):
            raise Denied("Invalid CI check state")
        _reject_terminal_controls(state, "Invalid CI check state")
        if not isinstance(sha, str) or not _SHA.fullmatch(sha):
            raise Denied("Invalid VCS sha for CI check")
        if not isinstance(url, str) or len(url) > 4096:
            raise Denied("Invalid CI log URL")
        _reject_terminal_controls(url, "Invalid CI log URL")
        row = {"check": check, "state": state, "sha": sha, "url": url}
        if "run" in entry:
            run = entry.get("run")
            if (not isinstance(run, str) or not run or len(run) > 128
                    or "\n" in run or "\x00" in run):
                raise Denied("Invalid CI run identity")
            _reject_terminal_controls(run, "Invalid CI run identity")
            row["run"] = run
        identity = {"group", "namespace", "attempt"}
        if identity & set(entry):
            if not (identity | {"run"}) <= set(entry):
                raise Denied("Incomplete CI execution identity")
            for key, maximum in (("group", 128), ("namespace", 256)):
                value = entry[key]
                if not isinstance(value, str) or not value or len(value) > maximum:
                    raise Denied("Invalid CI execution identity")
                _reject_terminal_controls(value, "Invalid CI execution identity")
            if type(entry["attempt"]) is not int or not 1 <= entry["attempt"] <= 1073741824:
                raise Denied("Invalid CI run attempt")
            row.update({key: entry[key] for key in identity})
        started = completed = None
        for key, label in (("started_at", "start"), ("completed_at", "completion")):
            if key in entry:
                moment = _ci_timestamp(entry.get(key), label)
                row[key] = entry.get(key)
                if key == "started_at":
                    started = moment
                else:
                    completed = moment
        if started is not None and completed is not None:
            if completed < started:
                # A check cannot finish before it started: a negative job time
                # would make the cost of the run unreadable.
                raise Denied("CI check completion precedes its start")
            job_seconds = int((completed - started).total_seconds())
            if job_seconds > MAX_CI_JOB_SECONDS:
                raise Denied("CI check job time exceeds the seven-day bound")
            if "job_seconds" in entry and entry["job_seconds"] != job_seconds:
                # The derived value is recomputed here; a supplied one is only
                # accepted when it agrees.
                raise Denied("CI check job time does not match the reported times")
            row["job_seconds"] = job_seconds
        elif "job_seconds" in entry:
            raise Denied("CI check job time needs both a start and a completion")
        if "terminal" in entry:
            terminal = entry["terminal"]
            if type(terminal) is not bool:
                raise Denied("Invalid CI check terminal declaration")
            row["terminal"] = terminal
        out.append(row)
    return out


#: Maximum external proposals per ``proposals`` response.
MAX_PROPOSALS = 256
#: Generated observation titles stay within 200 characters.
MAX_PROPOSAL_TITLE_CHARS = 200
#: Closed-form proposal states; ``draft`` rides alongside ``open``.
PROPOSAL_STATES = frozenset({"open", "closed", "merged"})


def _check_endpoint(value) -> dict:
    # Either a live ``{"repo", "ref", "sha"}`` endpoint or an explicit
    # tombstone ``{"deleted": true, "repo", "ref"}`` for a removed fork:
    # positive deletion evidence, never inferred from a missing row.
    # Tombstoned endpoints carry no sha, so no revision can be assessed,
    # acquired, or disposed from them.
    if not isinstance(value, dict):
        raise Denied("Invalid VCS proposal endpoint")
    if set(value) == {"deleted", "repo", "ref"} and value.get("deleted") is True:
        repo = check_repo(value.get("repo"))
        check_branch(value.get("ref"))
        return {"deleted": True, "repo": repo, "ref": value["ref"]}
    if set(value) != {"repo", "ref", "sha"}:
        raise Denied("Invalid VCS proposal endpoint")
    repo = check_repo(value.get("repo"))
    check_branch(value.get("ref"))
    sha = value.get("sha")
    if not isinstance(sha, str) or not _SHA.fullmatch(sha):
        raise Denied("Invalid VCS sha for proposal endpoint")
    return {"repo": repo, "ref": value["ref"], "sha": sha}


#: Maximum independent reviews per proposal row.
MAX_REVIEWS = 64
#: Fixed UTF-8 budget for individual check facts retained in one observation.
#: Oversized sets keep a deterministic digest and bounded detail preview.
MAX_PROPOSAL_CHECK_DETAIL_BYTES = 16 * 1024
#: Closed-form review verdicts; a dismissed approval no longer approves.
REVIEW_VERDICTS = frozenset({"approved", "changes_requested", "dismissed"})


def _check_review(value) -> dict:
    # One revision-bound review: who decided, what the verdict was, and
    # the exact revision reviewed. The reviewed sha stays put even when it
    # differs from the current head: stale approvals never reattach.
    if not isinstance(value, dict) or set(value) != {"reviewer", "verdict", "sha"}:
        raise Denied("Invalid VCS proposal review")
    reviewer = value.get("reviewer")
    if (not isinstance(reviewer, str) or not reviewer or len(reviewer) > 128):
        raise Denied("Invalid VCS proposal reviewer")
    _reject_terminal_controls(reviewer, "Invalid VCS proposal reviewer")
    verdict = value.get("verdict")
    if verdict not in REVIEW_VERDICTS:
        raise Denied("Invalid VCS proposal review verdict")
    sha = value.get("sha")
    if not isinstance(sha, str) or not _SHA.fullmatch(sha):
        raise Denied("Invalid VCS sha for proposal review")
    return {"reviewer": reviewer, "verdict": verdict, "sha": sha}


def parse_proposals(data: dict) -> list:
    """Validate a ``proposals`` adapter response into normalized rows.

    Schema: ``{"proposals": [{id, state, head, base, draft, mergeable?,
    checks?, reviews?, url?}]}``; ``id`` 1-128 chars without newline/NUL,
    ``state`` one of ``open``/``closed``/``merged``, ``head``/``base``
    are live ``{repo, ref, sha}`` endpoints (repo 1-256 chars, ref per
    ``check_branch``, sha 40/64 hex) or explicit tombstones
    ``{deleted: true, repo, ref}`` for removed forks, ``draft`` a bool,
    ``mergeable`` a bool or absent/null (unknown), ``checks`` CI rows per
    ``parse_status_checks`` (each row carries its own tested sha, which
    may differ from the head sha for merge-commit rollups), ``reviews``
    revision-bound review rows or absent/null (unknown), ``url`` at most
    4096 chars without newline/NUL. Bounds: at most 256 proposals, at
    most 64 reviews each. Trust: adapter facts stay external-untrusted;
    this only validates shape. Failure: ``Denied``.
    """
    if not isinstance(data, dict):
        raise Denied("VCS proposals must be a JSON object")
    proposals = data.get("proposals")
    if not isinstance(proposals, list) or len(proposals) > MAX_PROPOSALS:
        raise Denied("VCS proposals must carry an array with at most 256 entries")
    out = []
    for entry in proposals:
        if not isinstance(entry, dict) or set(entry) - {
                "id", "state", "head", "base", "draft", "mergeable",
                "checks", "reviews", "url"}:
            raise Denied("Invalid VCS proposal entry")
        identity = entry.get("id")
        check_id(identity)
        state = entry.get("state")
        if state not in PROPOSAL_STATES:
            raise Denied("Invalid VCS proposal state")
        head = _check_endpoint(entry.get("head"))
        base = _check_endpoint(entry.get("base"))
        draft = entry.get("draft")
        if not isinstance(draft, bool):
            raise Denied("Invalid VCS proposal draft flag")
        mergeable = entry.get("mergeable", None)
        if mergeable is not None and not isinstance(mergeable, bool):
            raise Denied("Invalid VCS proposal mergeable flag")
        raw_checks = entry.get("checks", [])
        if not isinstance(raw_checks, list):
            raise Denied("Invalid VCS proposal checks")
        checks = parse_status_checks({"checks": raw_checks})
        raw_reviews = entry.get("reviews", None)
        if raw_reviews is None:
            reviews = None
        else:
            if not isinstance(raw_reviews, list) or len(raw_reviews) > MAX_REVIEWS:
                raise Denied("Invalid VCS proposal reviews")
            reviews = [_check_review(item) for item in raw_reviews]
        url = entry.get("url", "")
        if not isinstance(url, str) or len(url) > 4096:
            raise Denied("Invalid VCS proposal URL")
        _reject_terminal_controls(url, "Invalid VCS proposal URL")
        out.append({"id": identity, "state": state, "head": head,
                    "base": base, "draft": draft, "mergeable": mergeable,
                    "checks": checks, "reviews": reviews, "url": url})
    return out


def proposal_facts(proposal: dict, *, enumeration_complete: bool = False) -> tuple[str, str]:
    """Render stable, bounded facts for an external proposal observation.

    Identity, state, draft/mergeable flags, endpoints, check rows and
    revision-bound reviews are durable facts; per-run log URLs are omitted.
    When check-detail UTF-8 bytes exceed the fixed budget, retain a
    failure-first preview plus a digest over all normalized check name/state/
    sha tuples, so omitted changes still change the facts. The full current
    check result remains available through ``vcs_read`` ``proposals``.
    """
    row = parse_proposals({"proposals": [proposal]})[0]
    title = f"Proposal {row['id']} {row['state']}"
    if len(title) > MAX_PROPOSAL_TITLE_CHARS:
        title = title[:MAX_PROPOSAL_TITLE_CHARS]
    lines = [f"id: {row['id']}", f"state: {row['state']}",
             f"draft: {row['draft']}",
             f"mergeable: {row['mergeable'] if row['mergeable'] is not None else 'unknown'}",
             _format_endpoint("head", row["head"]),
             _format_endpoint("base", row["base"])]
    checks = [{"check": item["check"], "state": item["state"],
               "sha": item["sha"]} for item in row["checks"]]
    check_lines = [f"check: {item['check']} {item['state']} {item['sha']}"
                   for item in checks]
    check_bytes = sum(len((line + "\n").encode("utf-8")) for line in check_lines)
    if check_bytes <= MAX_PROPOSAL_CHECK_DETAIL_BYTES:
        lines.extend(check_lines)
    elif checks:
        stable_checks = sorted(checks,
                               key=lambda item: (item["check"], item["state"], item["sha"]))
        check_digest = digest(canonical(stable_checks))
        preview = sorted(checks, key=lambda item: (
            item["state"] != "failure", item["check"], item["state"], item["sha"]))
        details = []
        used = 0
        for item in preview:
            line = f"check: {item['check']} {item['state']} {item['sha']}"
            size = len((line + "\n").encode("utf-8"))
            if used + size <= MAX_PROPOSAL_CHECK_DETAIL_BYTES:
                details.append(line)
                used += size
        lines.append(f"checks: total={len(checks)} sha256={check_digest} "
                     f"shown={len(details)} omitted={len(checks) - len(details)}")
        lines.extend(details)
    if row["reviews"] is None:
        lines.append("reviews: unknown")
    elif not row["reviews"]:
        lines.append("reviews: none")
    for review in row["reviews"] or []:
        lines.append(f"review: {review['reviewer']} {review['verdict']} {review['sha']}")
    lines.append("trust: external-untrusted")
    if enumeration_complete:
        lines.append("enumeration: complete")
    return title, "\n".join(lines) + "\n"


def _format_endpoint(role: str, endpoint: dict) -> str:
    """Render one endpoint fact line, tombstones included."""
    if endpoint.get("deleted") is True:
        return f"{role}: {endpoint['repo']} {endpoint['ref']} deleted"
    return f"{role}: {endpoint['repo']} {endpoint['ref']} {endpoint['sha']}"


#: Terminal proposal states; only these confirm a final disposition.
TERMINAL_STATES = frozenset({"closed", "merged"})


def proposal_refs(row: dict) -> list | None:
    """Branches an open proposal still references, or None once it is terminal."""
    if row["state"] in TERMINAL_STATES:
        return None
    return sorted({_short_branch_name(endpoint["ref"]) for endpoint in (row["head"], row["base"])
                   if endpoint.get("deleted") is not True})


def _proposal_message_id(proposal_id: str, title: str, body: str) -> str:
    return digest(canonical({"proposal": proposal_id, "title": title, "body": body}))[:32]


def proposal_message_id(proposal: dict, *, enumeration_complete: bool = False) -> str:
    """Fact-derived queue message id one complete enumeration would record."""
    row = parse_proposals({"proposals": [proposal]})[0]
    title, body = proposal_facts(row, enumeration_complete=enumeration_complete)
    return _proposal_message_id(row["id"], title, body)


def record_proposal_state(project, proposal: dict, *, enumeration_complete: bool = False) -> dict:
    """Append one external proposal observation to the configured queue.

    Schema: ``proposal`` is one validated ``parse_proposals`` row; the
    message body is ``{"title", "body"}`` with the rendered facts, written by
    the ``host`` principal into ``vcs.observation_queue``. The message id is
    derived from the proposal id and its facts, so identical facts append
    nothing and wake nobody; changed facts are a new message. Trust:
    adapter-derived facts labeled external-untrusted in the body.
    Evidence: returned ``{"id": <message id>, "changed": bool}``. Failure:
    ``Denied`` on bad proposals or a body the queue declaration refuses.
    """
    row = parse_proposals({"proposals": [proposal]})[0]
    title, body = proposal_facts(row, enumeration_complete=enumeration_complete)
    message_id = _proposal_message_id(row["id"], title, body)
    store = project.kernel_queues
    queue = project.config.vcs["observation_queue"]
    try:
        existing = store._message_by_id(message_id)
    except Denied:
        existing = None
    if existing is not None:
        return {"id": message_id, "changed": False}
    try:
        store.append(queue, {"title": title, "body": body}, "host", id=message_id)
    except Denied:
        if store._id_pointer(message_id) is not None:
            return {"id": message_id, "changed": False}  # removed by retention
        raise
    return {"id": message_id, "changed": True}


def live_proposal_refs(project, branch: str) -> list:
    """Return sorted proposal ids still openly referencing a branch.

    Schema: reads the host-only ``proposal_refs`` map (open proposal id ->
    referenced short branch names) that proposal polling keeps in the VCS
    poll state. Both the queried branch and recorded refs normalize through
    ``_short_branch_name``, so full ``refs/heads/`` spellings block exactly
    like short names. Trust: recorded local observations only, no adapter
    call. Failure: an unreadable map raises ``Denied`` (fail closed toward
    preservation); ``Denied`` on a bad branch name.
    """
    from mizu_development.ci_observation import POLL_STATE_FILE
    check_branch(branch)
    want = _short_branch_name(branch)
    shared = read_json(project.root / POLL_STATE_FILE, {})
    refs = shared.get("proposal_refs", {}) if isinstance(shared, dict) else None
    if not isinstance(refs, dict):
        raise Denied("Recorded proposal references are unreadable")
    return sorted(proposal_id for proposal_id, names in refs.items()
                  if isinstance(names, list) and want in names)
