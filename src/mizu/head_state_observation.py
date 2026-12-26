"""Trusted host gathering of raw CI head evidence for an observation driver.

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

from . import host_drivers
from mizu_development import ci_observation
from mizu_development.ci_observation import (
    MAX_CI_WAKE_BRANCHES, _clean_ci_head_coverage, _valid_ci_run)
from mizu_development.ci_requests import CiRequests
from .context_vcs_read_tools import _RECORD_ENVELOPE_KEYS
from .fs import loads_finite, read_json
from .publication import ObsoletePublicationKeyIndex, Publication
from .vcs import REF_STORE_NAME, read_ref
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


def _poll_cache(project, config, branches):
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
        raw = read_json(project.root / ci_observation.POLL_STATE_FILE, {})
    except Exception:
        raw = None
    if not isinstance(raw, dict):
        return observed, True, branch_incomplete, {}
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


def head_state_request(project, config=None):
    """Assemble one bounded plain JSON request from local raw evidence."""
    if config is None:
        config = getattr(project, "config", None)
    branches = ci_observation.effective_ci_wake_branches(config)
    if not branches or len(branches) > MAX_BRANCHES:
        return {}
    observed, cache_incomplete, cache_branch_incomplete, coverage = _poll_cache(
        project, config, branches)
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



def ci_head_state_facts(project, config=None) -> list:
    """Return the driver's bounded head-state rows, or ``[]`` when refused."""
    if config is None:
        config = getattr(project, "config", None)
    try:
        request = head_state_request(project, config)
        if not request:
            return []
        response = host_drivers.observe(config, project, "ci_head_state", request)
        observations = response.get("observations") if isinstance(response, dict) else None
        if (not isinstance(observations, list) or len(observations) != 1
                or type(observations[0]) is not dict
                or not isinstance(observations[0].get("detail"), str)):
            return []
        detail = loads_finite(observations[0]["detail"].encode("utf-8"))
        if (not isinstance(detail, dict) or set(detail) != {"branches"}
                or _RECORD_ENVELOPE_KEYS.intersection(detail)):
            return []
        rows = detail["branches"]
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
