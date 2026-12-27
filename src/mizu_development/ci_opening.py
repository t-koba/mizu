"""Development CI projections for full and resumed openings.

One opening reads at most one poll generation for head, gap and aggregate
facts. Each projection selects its own branches and retains its own bounds.
The optional summary driver receives retained failure subject/revision pairs,
validated check summaries and a partial flag. It returns at most MAX_CI_WAKE_ROWS
unique sorted aggregate facts. Driver failure yields no facts, not a verdict.

The host caller assembles only evidence inputs: exact branch heads, the exact
publication pairs and page flags at each head, receipt instants, cleaned observed checks
(check, result and optional run identity), exact branch/revision poll bindings and
validated CI request pages. A configured operator driver projects
those inputs into bounded prompt facts through the generic host seam; this
module never recomputes or repairs the returned rows.

Schema: ``ci_head_state_facts(project, config=None)`` returns a list of at most
one plain row object per configured branch with exactly
``{subject, revision, runs, requests, checks, no_head, no_evidence, may_be_incomplete}``;
identity arrays hold at most eight unique strings and ``checks`` holds at most
four unique exact-head ``{check, result}`` facts. Bounds: the request carries at
most ``MAX_CI_WAKE_BRANCHES`` configured branches, bounded receipt pages, one
proof-bound CI request lookup for all exact heads and one cleaned poll-cache
read. Trust: refs, receipts, cache rows and driver output are
untrusted evidence; the kernel-owned queue records the observation as
external-untrusted. Retry/cancellation: one driver call, no replay. Evidence:
the driver observation is appended to its declared queue by the host seam.
Failure: an undeclared/refused/failing driver, an invalid observation or a
branch set beyond the bound returns ``[]``; no projected fact is invented in
the kernel.
"""
from __future__ import annotations

import datetime as dt
import math
import time

from mizu import host_drivers, prompt_sections, queue_facts
from mizu.errors import MizuError
from .ci_dispatch import MAX_CI_WORKFLOWS
from . import ci_conclusions, reviews, vcs_protocol, work_order, work_review
from .ci_wake import event_facts
from mizu_development import ci_observation
from mizu_development.ci_observation import (
    MAX_CI_WAKE_BRANCHES, MAX_CI_WAKE_ROWS, _valid_ci_summary_fact,
    _clean_ci_head_coverage, _valid_ci_run)
from mizu_development.ci_requests import CiRequests
from mizu.fs import loads_finite, read_json
from mizu_development.publication import ObsoletePublicationKeyIndex, Publication
from mizu_development.vcs import REF_STORE_NAME, read_ref
from mizu_development.vcs_responses import check_ci_name
from mizu_development.vcs_poll_policy import vcs_poll_enabled, vcs_poll_interval

#: Matches the example driver's projection and response bounds.
MAX_BRANCHES = MAX_CI_WAKE_BRANCHES
MAX_IDENTITIES = 8
MAX_HEAD_CHECKS = 4
_ROW_KEYS = frozenset({"subject", "revision", "runs", "requests", "checks",
                       "no_head", "no_evidence", "may_be_incomplete"})


def _identity(value):
    return isinstance(value, str) and value and len(value) <= 128 and not any(
        character.isspace() or character == "\x00" for character in value)


def _receipts(project_root, branch, limit, *, published_sha=None):
    """Return ``(pairs, truncated, scan_stopped)``; pairs are newest first.

    Each pair is ``(publication_id, published_sha)``: request attribution needs
    the publication identity, not just the SHA. An exact-SHA query bounds one
    head, so its truncation can hide another publication ID for that head.
    """
    try:
        page = Publication.list_receipts(project_root, branch=branch,
                                         published_sha=published_sha, limit=limit)
    except ObsoletePublicationKeyIndex:
        raise
    except Exception:
        return [], False, True
    if not isinstance(page, dict) or not isinstance(page.get("publications"), list):
        return [], False, True
    rows = []
    for entry in page["publications"]:
        if not isinstance(entry, dict):
            return [], False, True
        identity, sha = entry.get("publication_id"), entry.get("published_sha")
        if not _identity(identity) or not _identity(sha):
            return [], False, True
        rows.append((identity, sha))
    return (rows, bool(page.get("truncated")), bool(page.get("scan_stopped")))


def _ref_head(project, branch):
    """Injected ref sha, plus whether an existing ref could not be read."""
    try:
        return read_ref(project.root, branch), False
    except Exception:
        path = project.root / REF_STORE_NAME / branch
        return "", path.exists() or path.is_symlink()


def _recordings(project, publication_ids):
    """Exact publication instants as UTC strings, paired with unreadable IDs."""
    rows, incomplete = [], False
    for identity in publication_ids:
        try:
            record = Publication.read_receipt(project.root, identity)
            instant = dt.datetime.fromisoformat(
                record["recorded_at"]).astimezone(dt.timezone.utc)
            rows.append([identity, instant.isoformat()])
        except Exception:
            rows.append([identity, None])
            incomplete = True
    return rows, incomplete


def _read_poll(project):
    try:
        raw = read_json(project.root / ci_observation.POLL_STATE_FILE, {})
        return raw if isinstance(raw, dict) else {}
    except Exception:
        return {}


def _wake_messages(context):
    queued = getattr(context, "queues", [])
    name = context.config.vcs.get("ci_wake_queue")
    if isinstance(name, str) and name and isinstance(queued, list):
        for row in queued:
            if isinstance(row, dict) and row.get("queue") == name:
                return row.get("messages")
    return None


def _external_check_wake(context, messages, raw, requester):
    """Only the wake queue supplies failure events; conclusions are role-bound."""
    facts = event_facts(context.project, context.config, messages, raw=raw)
    details = None
    if "vcs_read" in context.role.capabilities and vcs_protocol.remote_reads(context.config, context.role):
        details = {"tool": "mizu_vcs_read", "operations": ["status", "log"]}
    wake = {"facts": facts, "details": details}
    stored = ci_conclusions.deliverable(context.project, context.config, context.role.name) if requester else []
    if isinstance(stored, list):
        conclusions = [dict(entry) for entry in stored[:ci_conclusions.MAX_PENDING] if ci_conclusions.valid_entry(entry)]
        if conclusions:
            wake["conclusions"] = conclusions
    return wake


def deliveries(project, role_name, fitted):
    """Pin nonempty wake data and defer requester credit to actual handoff.

    The host keeps each returned section whole through delta rendering, then
    calls its delivery hook once. Freeze IDs from fitted JSON, never the
    candidate list: rejected or omitted rows remain pending.
    """
    wake = fitted.get("external_check_wake", {})
    ids = tuple(row["request_id"] for row in wake.get("conclusions", ()))
    if not ids and not wake.get("facts"):
        return {}
    return {"external_check_wake": lambda: ci_conclusions.consume_pending(project, role_name, ids)}


def opening(context, *, requester=False):
    """Gather only granted projections and refresh pending messages once."""
    config, project = context.config, context.project
    caps = context.role.capabilities
    subjects = bool(ci_observation.effective_ci_wake_branches(config))
    head = subjects and "vcs_request" in caps and "ci_head_state" in config.drivers
    sections = prompt_sections.included(context.role, config.deployment)
    summary = "ci" in sections and "ci_summary" in config.drivers
    review = subjects and "work_order" in caps
    raw = _read_poll(project) if head or summary or review else None
    heads = ci_head_state_facts(project, config, raw=raw) if head else []
    aggregates = ci_summary_facts(project, config, raw=raw) if summary else []
    # Unit start already captured pending messages. Only a readable observation
    # can change that view as a result of these driver calls.
    outputs = {config.drivers[name].observation_queue for name, enabled in
               (("ci_head_state", head), ("ci_summary", summary)) if enabled}
    if outputs and outputs.intersection(queue_facts.readable(config, context.role.name)):
        context.queues = queue_facts.opening(project, context.role.name)
    messages = _wake_messages(context) if subjects else None
    if messages and raw is None:
        raw = _read_poll(project)
    fields = {**reviews.prompt(context),
              "external_check_wake": _external_check_wake(context, messages, raw, requester),
              "ci_branch": (config.vcs.get("ci_branch") or None) if "vcs_read" in caps else None,
              "ci_head_state": heads,
              **({"ci_summary": aggregates} if "ci" in sections else {}),
              "publish_gap": publish_gap_fact(context, raw=raw)}
    # Freeze the review only after driver observations enter the displayed queues.
    inputs = work_review.capture_opening(context, poll=raw, sections=sections)
    if "work_order" in sections:
        plan = work_order.projection_for(context)
        if plan is not None:
            fields["work_order"] = plan
    return sections, fields, inputs


def _observe(project, config, driver, request, key):
    """Accept exactly one observation containing only the requested detail key."""
    if not request:
        return []
    response = host_drivers.observe(config, project, driver, request)
    observations = response.get("observations") if isinstance(response, dict) else None
    if (not isinstance(observations, list) or len(observations) != 1
            or type(observations[0]) is not dict
            or not isinstance(observations[0].get("detail"), str)):
        return []
    detail = loads_finite(observations[0]["detail"].encode("utf-8"))
    return detail[key] if isinstance(detail, dict) and set(detail) == {key} else []


def _poll_cache(raw, config, branches):
    """Observed checks by ``(branch, sha)`` from the validated cache, plus incompleteness.

    Each entry is ``{check, result, run_id?}`` with ``result`` ``failure`` for
    the failures map and ``success`` for the successes map. Rows without an
    identity are kept when the shared validation retains them; they simply
    contribute no run identity to the driver. The cache is read once with the
    same bounds the writer uses; dropped or malformed rows, invalid run
    identities, and a summary row that already admits dropped checks make the
    observation conservatively incomplete. Disabled, failed, never-completed,
    or overdue polling also makes coverage incomplete. No result is interpreted
    as a verdict.
    """
    global_incomplete = False
    branch_incomplete = {branch: False for branch in branches}
    observed = {branch: {} for branch in branches}
    try:
        last_poll = float(raw.get("last_poll"))
        poll_age = time.time() - last_poll
    except (TypeError, ValueError, OverflowError):
        poll_age = math.inf
    if (not math.isfinite(poll_age) or poll_age < 0
            or poll_age >= vcs_poll_interval(config)
            or not vcs_poll_enabled(config)
            or raw.get("last_poll_ok") is not True):
        global_incomplete = True
    for name, clean, result in (("failures", ci_observation._clean_ci_failures, "failure"),
                                ("successes", ci_observation._clean_ci_successes, "success")):
        value = raw.get(name, {})
        if not isinstance(value, dict):
            global_incomplete = True
            value = {}
        try:
            kept = clean(value, config)
        except Exception:
            kept = {}
            global_incomplete = True
        for branch in branches:
            rows = value.get(branch, [])
            if not isinstance(rows, list):
                global_incomplete = True
                continue
            if len(kept.get(branch, [])) < len(rows):
                branch_incomplete[branch] = True
            if any(isinstance(entry, dict) and "run" in entry
                   and _valid_ci_run(entry.get("run")) is None for entry in rows):
                branch_incomplete[branch] = True
            for entry in kept.get(branch, []):
                item = {"check": entry["check"], "result": result}
                if "run" in entry:
                    item["run_id"] = entry["run"]
                observed[branch].setdefault(entry["sha"], []).append(item)
    summaries = raw.get("ci_check_summaries", {})
    if not isinstance(summaries, dict):
        global_incomplete = True
    else:
        for branch in branches:
            rows = summaries.get(branch, [])
            if not isinstance(rows, list):
                global_incomplete = True
                continue
            if any(isinstance(row, dict) and row.get("may_be_incomplete") is True
                   for row in rows):
                branch_incomplete[branch] = True
    coverage = _clean_ci_head_coverage(raw.get("head_coverage"), config)
    return observed, global_incomplete, branch_incomplete, coverage


def _request_page(result):
    """Validate one proof-bound page: request identities plus incompleteness."""
    if not isinstance(result, dict):
        return {"items": [], "incomplete": True}
    items, incomplete = result.get("items"), result.get("incomplete")
    if (not isinstance(items, list)
            or any(not _identity(value) for value in items)
            or not isinstance(incomplete, bool)):
        return {"items": [], "incomplete": True}
    return {"items": items, "incomplete": incomplete}


def head_state_request(project, config=None, *, raw=None):
    """Assemble one bounded plain JSON request from local raw evidence."""
    if config is None:
        config = getattr(project, "config", None)
    branches = ci_observation.effective_ci_wake_branches(config)
    if not branches or len(branches) > MAX_BRANCHES:
        return {}
    observed, cache_incomplete, cache_branch_incomplete, coverage = _poll_cache(
        _read_poll(project) if raw is None else raw, config, branches)
    entries, by_branch, queries = [], {}, {}
    observed_at = time.time()
    poll_interval = vcs_poll_interval(config)
    for branch in branches:
        head, ref_incomplete = _ref_head(project, branch)
        head_page_scan_stopped = False
        if not head:
            pairs, _, head_page_scan_stopped = _receipts(project.root, branch, 1)
            if pairs:
                head = pairs[0][1]
        receipt_pairs, truncated, exact_stopped = [], False, False
        if head:
            receipt_pairs, truncated, exact_stopped = _receipts(
                project.root, branch, 100, published_sha=head)
        publication_ids = [identity for identity, sha in receipt_pairs if sha == head]
        recordings = []
        if head and publication_ids:
            recordings, _ = _recordings(project, publication_ids)
            instants = [dt.datetime.fromisoformat(stamp) for _, stamp in recordings
                        if stamp is not None]
            if instants:
                queries[branch] = (publication_ids, min(instants))
        head_checks = sorted({(row["check"], row["result"])
                              for row in observed[branch].get(head, ())})
        entry = {
            "subject": branch,
            "head": head,
            "head_unreadable": bool(ref_incomplete),
            "head_page_scan_stopped": bool(head_page_scan_stopped),
            "exact_page": {
                "pairs": [list(pair) for pair in receipt_pairs],
                "truncated": bool(truncated),
                "scan_stopped": bool(exact_stopped),
            },
            "recordings": recordings,
            "runs": list(dict.fromkeys(row["run_id"] for row in observed[branch].get(head, ())
                                       if "run_id" in row)),
            "checks": [{"check": check, "result": result}
                       for check, result in head_checks[:MAX_HEAD_CHECKS]],
            "checks_incomplete": len(head_checks) > MAX_HEAD_CHECKS,
            "cache_incomplete": bool(cache_incomplete),
            "branch_incomplete": bool(cache_branch_incomplete[branch]),
            "head_coverage": bool(
                head and branch in coverage and coverage[branch]["sha"] == head
                and 0 <= observed_at - coverage[branch]["polled_at"] < poll_interval),
            "requests": None,
        }
        entries.append(entry)
        by_branch[branch] = entry

    if queries:
        try:
            shared_pages = CiRequests(
                project.root, getattr(config, "ci_requests", None)).matching_many(queries)
        except Exception:
            shared_pages = {}
        if not isinstance(shared_pages, dict):
            shared_pages = {}
        for branch in queries:
            by_branch[branch]["requests"] = _request_page(shared_pages.get(branch))
    return {"branches": entries}



def ci_head_state_facts(project, config=None, *, raw=None) -> list:
    """Return the driver's bounded head-state rows, or ``[]`` when refused."""
    if config is None:
        config = getattr(project, "config", None)
    try:
        request = head_state_request(project, config, raw=raw)
        rows = _observe(project, config, "ci_head_state", request, "branches")
        if (not isinstance(rows, list) or not rows or len(rows) > MAX_BRANCHES
                or any(type(row) is not dict or set(row) != _ROW_KEYS for row in rows)):
            return []
        subjects = [row["subject"] for row in rows]
        configured = {entry["subject"] for entry in request["branches"]}
        if (len(set(subjects)) != len(subjects)
                or not set(subjects) <= configured
                or subjects != sorted(subjects)):
            return []
        for row in rows:
            if (not _identity(row["subject"]) or not isinstance(row["revision"], str)
                    or (row["revision"] and not _identity(row["revision"]))
                    or any(type(row[key]) is not bool for key in
                           ("no_head", "no_evidence", "may_be_incomplete"))):
                return []
            runs = row["runs"]
            if (not isinstance(runs, list) or len(runs) > MAX_IDENTITIES
                    or any(_valid_ci_run(value) is None for value in runs)
                    or len(set(runs)) != len(runs)):
                return []
            requests = row["requests"]
            if (not isinstance(requests, list) or len(requests) > MAX_IDENTITIES
                    or any(not _identity(value) for value in requests)
                    or len(set(requests)) != len(requests)):
                return []
            checks = row["checks"]
            if not isinstance(checks, list) or len(checks) > MAX_HEAD_CHECKS:
                return []
            pairs = []
            for check in checks:
                if (type(check) is not dict or set(check) != {"check", "result"}
                        or not isinstance(check["check"], str)
                        or not isinstance(check["result"], str)
                        or check["result"] not in {"success", "failure"}):
                    return []
                check_ci_name(check["check"])
                pairs.append((check["check"], check["result"]))
            if len(set(pairs)) != len(pairs):
                return []
            if (row["no_head"] != (not row["revision"])
                    or (row["no_head"] and (runs or requests or checks))):
                return []
            expected_no_evidence = bool(row["revision"]) and not (runs or requests or checks)
            if row["no_evidence"] != expected_no_evidence:
                return []
        return rows
    except Exception:
        return []


def summary_request(project, config=None, *, raw=None) -> dict:
    """Assemble one bounded plain JSON request from one coherent cache read."""
    if config is None:
        config = getattr(project, "config", None)
    try:
        if raw is None:
            raw = _read_poll(project)
        rows, partial = ci_observation._ci_failures_projection(
            raw, limit=MAX_CI_WAKE_ROWS, branches=None, config=config)
        if not rows:
            return {}
        cleaned = ci_observation._clean_ci_check_summaries(
            raw.get("ci_check_summaries"), config)
        summaries = [[branch, entry["sha"], entry["non_passing_checks"],
                      entry["may_be_incomplete"]]
                     for branch in sorted(cleaned) for entry in cleaned[branch]]
        # Only (subject, revision) identifies a failure for aggregation; the
        # check name is host-validated and deliberately not sent to the driver.
        return {"rows": [[row["branch"], row["sha"]] for row in rows],
                "summaries": summaries, "partial": partial}
    except Exception:
        return {}


def ci_summary_facts(project, config=None, *, raw=None) -> list:
    """Return the driver's bounded aggregate facts, or ``[]`` when refused."""
    if config is None:
        config = getattr(project, "config", None)
    try:
        request = summary_request(project, config, raw=raw)
        facts = _observe(project, config, "ci_summary", request, "facts")
        if (not isinstance(facts, list) or len(facts) > MAX_CI_WAKE_ROWS
                or any(not _valid_ci_summary_fact(fact) for fact in facts)):
            return []
        subjects = [(fact["subject"], fact["revision"]) for fact in facts]
        if len(set(subjects)) != len(subjects) or subjects != sorted(subjects):
            return []
        return facts
    except Exception:
        return []


#: Distinguishes an absent line assertion from an asserted line start (None).
_ABSENT = object()


def _correlated_workflows(runs):
    """Workflow results from each request record's own terminal conclusion."""
    workflows = []
    for run in runs[:MAX_CI_WORKFLOWS]:
        conclusion = run.get("conclusion")
        result = conclusion if conclusion in ("success", "failure") else "unknown"
        workflows.append({"workflow": run["workflow"], "run_id": run["run_id"], "result": result})
    return workflows


def publish_gap_fact(context, *, raw=None):
    config, project = context.config, context.project
    if not {"vcs_publish", "vcs_request"}.intersection(context.role.capabilities):
        return None
    try:
        pages, omitted = Publication.branch_pages(project.root, config.publication_evidence)
    except ObsoletePublicationKeyIndex:
        raise
    except (MizuError, OSError, ValueError, RecursionError):
        pages, omitted = {}, True
    rows = []
    if pages:
        cache, invalid, partial, _coverage = _poll_cache(
            _read_poll(project) if raw is None else raw, config, pages)
        store = CiRequests(project.root, config.ci_requests)
        for branch, page in pages.items():
            rows.append(_branch_gap(branch, page, store, cache[branch],
                                    invalid or partial[branch]))
    return {"branches": rows, "trust": "recorded-local-untrusted",
            "may_be_incomplete": omitted or any(row["may_be_incomplete"] for row in rows)}


def _branch_gap(branch, page, store, observed_by_sha, incomplete):
    """Distance from the head to the newest publication with CI evidence.

    A receipt's place in its branch's history is the order the branch itself
    recorded: the page is newest first, so the first receipt with a recorded
    run (or an observed check) is the newest tested publication, and the
    receipts before it are the publications since then. No snapshot ancestry
    is involved, and a receipt without a snapshot binding is no less exact.
    """
    fact = {"branch": branch, "head": None, "ancestor": None, "gap": None, "reason": None,
            "pending": [], "workflows": [], "observed_checks": [],
            "may_be_incomplete": True}

    def revision(receipt):
        return {key: receipt[key] for key in
                ("publication_id", "published_sha", "snapshot_id", "recorded_at")
                if key in receipt}

    try:
        head = next(page)
        fact["head"] = revision(head)

        def following():
            # The page is consumed one receipt at a time: a tested receipt ends
            # the walk before any older receipt is read.
            receipts, budget_exhausted = next(page)
            yield from receipts
            return budget_exhausted

        stream = following()
        pending = []
        current = head
        while True:
            sha = current["published_sha"]
            rows, uncertain = store.exact_rows(current["publication_id"], sha)
            runs = [{**run, "conclusion": row["conclusion"]} if "conclusion" in row else run
                    for row in rows for run in row["runs"]]
            observed = observed_by_sha.get(sha, [])
            if runs or observed:
                fact.update(ancestor=revision(current), gap=len(pending),
                            workflows=_correlated_workflows(runs),
                            observed_checks=observed[:MAX_IDENTITIES],
                            may_be_incomplete=(incomplete or uncertain or len(runs) > MAX_CI_WORKFLOWS
                                               or len(observed) > MAX_IDENTITIES
                                               or len(pending) > MAX_IDENTITIES))
                return fact
            if uncertain or incomplete:
                fact["reason"] = ("unreadable_request_evidence" if uncertain
                                  else "incomplete_observation")
                return fact
            pending.append(revision(current))
            fact["pending"] = pending[:MAX_IDENTITIES]
            # Only an asserted line places older receipts under this one: a
            # rewritten branch starts a new line and an unrecorded one is
            # unknown, so neither inherits an older run.
            parent = current.get("branch_parent", _ABSENT)
            if parent is _ABSENT:
                fact["reason"] = "unrecorded_line"
                return fact
            if parent is None:
                # The line is complete and has no run: the count is what is
                # known, and the reason explains the empty ancestor.
                fact.update(gap=len(pending), reason="no_run_on_line",
                            may_be_incomplete=len(pending) > MAX_IDENTITIES)
                return fact
            try:
                current = next(stream)
            except StopIteration as end:
                budget_exhausted = end.value
                break
            if current["publication_id"] != parent:
                fact["reason"] = "line_broken"
                return fact
        # The walk ended before the asserted parent was reached. A truncated
        # page may still hold it; a complete history proves the line broken,
        # and neither is a line start or a known gap.
        fact["reason"] = ("incomplete_observation" if incomplete
                          else "history_budget_exhausted" if budget_exhausted
                          else "line_broken")
    except ObsoletePublicationKeyIndex:
        raise
    except (MizuError, OSError, ValueError, KeyError, RecursionError):
        # Unreadable evidence cannot establish a gap; the row says why.
        fact["reason"] = "unreadable_publication_evidence"
    return fact
