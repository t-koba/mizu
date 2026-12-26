"""Read-only validation and projection of cached CI observations.

This module owns bounded normalization and presentation of the shared CI poll
cache, including exact branch/revision bindings for complete head status reads.
Status polling lives in ``mizu_development.ci_polling``; queue-event
publication and unchanged-red re-wake policy live in
``mizu_development.ci_wake``.
"""
from __future__ import annotations

import math

from mizu.config import (DEFAULT_CI_CACHE_MAX_BRANCHES, DEFAULT_CI_CACHE_MAX_CHECKS_PER_BRANCH,
                     MAX_CI_CACHE_ROWS, MAX_CI_WAKE_EXTRA_BRANCHES)
from mizu.fs import read_json

#: Shared per-project poll state filename (timestamps, cursors, bounded CI
#: facts). Runtime persists it; this module only reads it. Single source so
#: the read projection and runtime poll-state persister cannot disagree on the
#: filename; ``mizu_development.ci_polling`` only updates the bounded CI fields in memory.
POLL_STATE_FILE = "vcs-poll.json"

#: Prompt-only flattened failure projection cap; independent of cache retention.
#: A reached cap conservatively reports possible truncation.
MAX_CI_FAILURES = 32
#: No-config retention defaults; runtime settings may redistribute the same row envelope.
MAX_CI_CHECKS_PER_BRANCH = DEFAULT_CI_CACHE_MAX_CHECKS_PER_BRANCH
MAX_CI_FAILURE_BRANCHES = DEFAULT_CI_CACHE_MAX_BRANCHES
#: Maximum selected wake branches: ci_branch plus 64 configured extras.
MAX_CI_WAKE_BRANCHES = MAX_CI_WAKE_EXTRA_BRANCHES + 1
#: Wake projection must cover every retained selected row, not the prompt's 32 rows.
MAX_CI_WAKE_ROWS = MAX_CI_CACHE_ROWS


def ci_cache_limits(config=None) -> tuple[int, int]:
    """Effective branches/checks retention; malformed runtime settings use defaults.

    Selected wake branches always fit. The per-map row envelope is fixed, and
    checks cannot exceed the local VCS status-parser cap (not a provider limit).
    """
    settings = getattr(config, "vcs", config)
    if not isinstance(settings, dict):
        settings = {}
    branches = settings.get("ci_cache_max_branches", MAX_CI_FAILURE_BRANCHES)
    checks = settings.get("ci_cache_max_checks_per_branch", MAX_CI_CHECKS_PER_BRANCH)
    from mizu_development.vcs_responses import MAX_CHECKS
    if (type(branches) is not int or not 1 <= branches <= MAX_CI_CACHE_ROWS
            or type(checks) is not int or not 1 <= checks <= MAX_CHECKS):
        return MAX_CI_FAILURE_BRANCHES, MAX_CI_CHECKS_PER_BRANCH
    branches = max(branches, len(effective_ci_wake_branches(config)), 1)
    if branches * checks > MAX_CI_CACHE_ROWS:
        return MAX_CI_FAILURE_BRANCHES, MAX_CI_CHECKS_PER_BRANCH
    return branches, checks


def _valid_ci_run(value) -> str | None:
    """Return a valid adapter run identity or ``None`` (never raises).

    Schema: opaque string 1-128 chars without newline/NUL or terminal
    controls. Invalid reads as absent so rows without identity keep
    exactly ``{sha, check}`` and all existing behavior holds.
    """
    try:
        if not isinstance(value, str) or not value or len(value) > 128:
            return None
        if "\n" in value or "\x00" in value:
            return None
        from mizu.vcs import _reject_terminal_controls as _reject_controls
        _reject_controls(value, "Invalid CI run identity")
        return value
    except Exception:
        return None


def _clean_ci_failures(value, config=None, *, live_branches=None, defer_branch_cap=False) -> dict:
    """Normalize stored CI rows, pruning known-deleted refs before capacity selection.

    ``live_branches=None`` means no complete inventory is available: retain the
    existing capacity/wake-priority policy without inferring any deletions.
    ``defer_branch_cap=True`` preserves live rows until a complete inventory is
    available by enforcing the fixed row envelope instead of the configured
    branch cap; per-branch validation still applies.
    """
    if not isinstance(value, dict):
        return {}
    out: dict = {}
    try:
        from mizu.vcs import check_branch as _check_branch
        from mizu.vcs import _SHA as _sha_re
    except Exception:
        return {}
    max_branches, max_checks = ci_cache_limits(config)
    if defer_branch_cap:
        # Until a complete ref inventory is available, retain old branches up
        # to the fixed safety envelope. Count actual validated rows below; a
        # worst-case per-branch estimate would evict sparse live branches when
        # the configured per-branch cap is large. Count inspected rows below.
        max_branches = MAX_CI_CACHE_ROWS
    remaining_entries = MAX_CI_CACHE_ROWS if defer_branch_cap else None
    protected = effective_ci_wake_branches(config)
    # Reserve selected branches before unrelated cache entries consume capacity.
    names = list(dict.fromkeys([b for b in protected if b in value] + list(value)))
    if live_branches is not None:
        names = [branch for branch in names if branch in live_branches]
    for branch in names[:max_branches]:
        if remaining_entries == 0:
            break
        rows = value[branch]
        try:
            _check_branch(branch)
        except Exception:
            continue
        if not isinstance(rows, list):
            continue
        kept = []
        for entry in rows[:max_checks]:
            if remaining_entries is not None:
                if remaining_entries == 0:
                    break
                remaining_entries -= 1
            if not isinstance(entry, dict):
                continue
            sha = entry.get("sha")
            check = entry.get("check")
            try:
                if not isinstance(sha, str) or not _sha_re.fullmatch(sha):
                    continue
                if (not isinstance(check, str) or not check
                        or len(check) > 256 or "\n" in check or "\x00" in check):
                    continue
            except Exception:
                continue
            row = {"sha": sha, "check": check}
            kept_run = _valid_ci_run(entry.get("run"))
            if kept_run is not None:
                row["run"] = kept_run
            kept.append(row)
        out[branch] = kept
    return out


def _clean_ci_successes(value, config=None, *, live_branches=None, defer_branch_cap=False) -> dict:
    """Normalize bounded persisted success evidence (same schema as failures)."""
    return _clean_ci_failures(
        value, config, live_branches=live_branches, defer_branch_cap=defer_branch_cap)


def _clean_ci_check_summaries(value, config=None, *, live_branches=None) -> dict:
    """Validate current-observation summaries; never treat malformed counts as exact.

    Schema: branch -> [{sha, non_passing_checks, may_be_incomplete}]. Counts
    are positive integers bounded by the status parser's row cap. Duplicate
    revisions or malformed rows invalidate a branch's summaries, not its red
    evidence. Retention uses the same branch/check envelope and wake priority
    as failures; this mapping contains no history or check/run identities.
    """
    from mizu_development.vcs_responses import MAX_CHECKS
    from mizu.vcs import _SHA, check_branch
    if not isinstance(value, dict):
        return {}
    max_branches, max_checks = ci_cache_limits(config)
    protected = effective_ci_wake_branches(config)
    names = list(dict.fromkeys([b for b in protected if b in value] + list(value)))
    if live_branches is not None:
        names = [branch for branch in names if branch in live_branches]
    out = {}
    for branch in names[:max_branches]:
        try:
            check_branch(branch)
            rows = value[branch]
            if not isinstance(rows, list):
                continue
            kept = {}
            for row in rows[:max_checks]:
                if not isinstance(row, dict):
                    raise ValueError("Invalid CI check summary")
                sha = row.get("sha")
                count = row.get("non_passing_checks")
                incomplete = row.get("may_be_incomplete")
                if (not isinstance(sha, str) or not _SHA.fullmatch(sha)
                        or type(count) is not int or not 1 <= count <= MAX_CHECKS
                        or type(incomplete) is not bool or sha in kept):
                    raise ValueError("Invalid CI check summary")
                kept[sha] = {"sha": sha, "non_passing_checks": count,
                             "may_be_incomplete": incomplete or len(rows) > max_checks}
            if kept:
                out[branch] = [kept[sha] for sha in sorted(kept)]
        except Exception:
            continue
    return out


def _clean_ci_head_coverage(value, config=None, *, live_branches=None,
                             defer_branch_cap=False, now=None) -> dict:
    """Validate one exact branch/revision poll record per retained branch.

    A row is only a binding record; the poller creates it after an adapter
    response identifies its revision and declares the status view complete.
    Missing or malformed rows prove no absence. The fixed entry bound applies
    even when configured branch retention waits for a complete ref inventory.
    """
    if not isinstance(value, dict):
        return {}
    from mizu.vcs import _SHA, check_branch
    interval = None
    if now is not None:
        from mizu_development.vcs_poll_policy import vcs_poll_interval
        if type(now) not in (int, float):
            return {}
        try:
            current = float(now)
            if not math.isfinite(current):
                return {}
        except (OverflowError, TypeError, ValueError):
            return {}
        interval = vcs_poll_interval(config)
    max_branches = MAX_CI_CACHE_ROWS if defer_branch_cap else ci_cache_limits(config)[0]
    protected = effective_ci_wake_branches(config)
    present = {name for name in value if isinstance(name, str)}
    names = [name for name in protected if name in present]
    names.extend(sorted(present - set(names)))
    if live_branches is not None:
        names = [name for name in names if name in live_branches]
    out = {}
    for branch in names[:max_branches]:
        try:
            check_branch(branch)
            row = value[branch]
            if type(row) is not dict or set(row) != {"sha", "polled_at"}:
                continue
            sha, polled_at = row["sha"], row["polled_at"]
            if (not isinstance(sha, str) or not _SHA.fullmatch(sha)
                    or type(polled_at) not in (int, float)
                    or not math.isfinite(polled_at)):
                continue
            polled_at = float(polled_at)
            if not math.isfinite(polled_at):
                continue
            if interval is not None and not 0 <= current - polled_at < interval:
                continue
            out[branch] = {"sha": sha, "polled_at": polled_at}
        except Exception:
            continue
    return out


def ci_failures_projection(project, *, limit: int = MAX_CI_FAILURES,
                           branches: tuple[str, ...] | None = None, config=None) -> tuple[list, bool | None]:
    """Return bounded cached CI rows and whether a retention/projection bound may have sliced them.

    Schema: ``(rows, may_be_truncated)`` for the shared
    ``vcs-poll.json`` cache. An optional selected-branch filter is applied
    to raw cache keys before configured branch/check retention and
    flattened-row bounds; prompt projections omit it to preserve visibility
    of unrelated refs, while CI wake selection uses configured branches.
    Retained same-SHA/check success evidence annotates a failure with one
    validated ``passed_on`` branch; a missing annotation does not prove
    determinism because success history is bounded. Reaching a failure cap is
    conservatively marked because a cache may already have been sliced and
    the exact omitted count is unknowable. Trust: host-side poll cache;
    adapter facts remain external-untrusted. Failure: an unreadable or
    malformed top-level cache returns ``([], None)``; the boolean is ``None``
    when truncation cannot be determined.
    """
    try:
        raw = read_json(project.root / POLL_STATE_FILE, {})
        if config is None:
            config = getattr(project, "config", None)
    except Exception:
        return [], None
    return _ci_failures_projection(raw, limit=limit, branches=branches, config=config)


def _ci_failures_projection(raw, *, limit=MAX_CI_FAILURES, branches=None, config=None):
    """Project an already-read cache, so wake rows and facts share one observation."""
    try:
        if not isinstance(raw, dict):
            return [], None
        stored = raw.get("failures")
        if stored is not None and not isinstance(stored, dict):
            return [], None
        if branches is not None:
            if not isinstance(branches, tuple) or len(branches) > MAX_CI_WAKE_BRANCHES:
                return [], None
            from mizu.vcs import check_branch as _check_branch
            try:
                wanted = {_check_branch(item) for item in branches}
            except Exception:
                return [], None
            # Probe only the configured keys; unrelated raw rows cannot consume
            # the branch or flattened-row bounds for wake selection.
            stored = ({name: stored[name] for name in wanted if name in stored}
                      if isinstance(stored, dict) else {})
        max_branches, max_checks = ci_cache_limits(config)
        may_be_truncated = False
        if isinstance(stored, dict):
            # At a reached retention cap the original full size cannot be
            # recovered from an old or already-cleaned cache.
            may_be_truncated = len(stored) >= max_branches
            if not may_be_truncated:
                may_be_truncated = any(
                    isinstance(rows, list) and len(rows) >= max_checks
                    for rows in stored.values())
        cleaned = _clean_ci_failures(stored, config)
        raw_successes = raw.get("successes")
        successes = _clean_ci_successes(raw_successes, config)
        passed_on = {}
        for success_branch in sorted(successes):
            # _clean_ci_successes has already checked the citation syntax;
            # revalidate at projection boundary before rendering it.
            try:
                from mizu.vcs import check_branch as _check_branch
                citation = _check_branch(success_branch)
                if any(character.isspace() for character in citation):
                    continue
            except Exception:
                continue
            for success in successes[success_branch]:
                passed_on.setdefault((success["sha"], success["check"]), citation)
        flat = []
        for failure_branch in sorted(cleaned):
            for entry in cleaned[failure_branch]:
                row = {"branch": failure_branch, "sha": entry["sha"], "check": entry["check"]}
                kept_run = _valid_ci_run(entry.get("run"))
                if kept_run is not None:
                    row["run"] = kept_run
                citation = passed_on.get((entry["sha"], entry["check"]))
                if citation is not None:
                    row["nondeterministic"] = True
                    row["passed_on"] = citation
                flat.append(row)
        row_limit = max(0, int(limit))
        if row_limit:
            may_be_truncated = may_be_truncated or len(flat) >= row_limit
        elif flat:
            may_be_truncated = True
        return flat[:row_limit], may_be_truncated
    except Exception:
        return [], None


def current_ci_failures(project, *, limit: int = MAX_CI_FAILURES) -> list:
    """Return cached current CI failures as ``[{branch, sha, check, run?}]`` (never raises).

    Schema: best-effort read of the shared ``vcs-poll.json`` ``failures``
    mapping written by :func:`poll_ci`; flattened branch-major, sorted,
    capped at ``limit`` and optionally annotated from retained successes.
    Empty means no observed red (poll disabled,
    never polled, unreadable, or last ticks green). Trust: host-side poll
    cache, adapter facts stay external-untrusted; recorded decisions
    are deliberately ignored so a failure stays current until
    green or superseded. Failure: never raises (unreadable reads as none).
    """
    return ci_failures_projection(project, limit=limit)[0]


def effective_ci_wake_branches(project_config) -> tuple[str, ...]:
    """Deduplicated configured CI wake branches, fail-closed on bad runtime values."""
    try:
        settings = getattr(project_config, "vcs", None)
        if settings is None and isinstance(project_config, dict):
            settings = project_config
        if not isinstance(settings, dict):
            return ()
        from mizu.vcs import check_branch as _check_branch
        primary = settings.get("ci_branch", "")
        extras = settings.get("ci_wake_extra_branches", ())
        if (not isinstance(primary, str)
                or not isinstance(extras, (list, tuple))
                or len(extras) > MAX_CI_WAKE_EXTRA_BRANCHES):
            return ()
        candidates = ([primary] if primary else []) + list(extras)
        result = set()
        for candidate in candidates:
            try:
                valid = _check_branch(candidate)
                if any(character.isspace() for character in valid):
                    return ()
            except Exception:
                return ()
            result.add(valid)
        return tuple(sorted(result))
    except Exception:
        return ()


def _ci_summary_observation(raw, config=None, *, branches=None) -> tuple[list, list]:
    """Aggregate one already-read cache; None selects all observed subjects.

    A tuple selects configured wake subjects before retention bounds. Both
    projections share the same counting, lower-bound and incompleteness rules.
    """
    rows, partial = _ci_failures_projection(
        raw, limit=MAX_CI_WAKE_ROWS, branches=branches, config=config)
    if not rows:
        return [], []
    stored = raw.get("ci_check_summaries")
    selected = {}
    if isinstance(stored, dict):
        selected = (stored if branches is None else
                    {branch: stored[branch] for branch in branches if branch in stored})
    summaries = _clean_ci_check_summaries(selected, config)
    exact = {(branch, row["sha"]): row
             for branch, entries in summaries.items() for row in entries}
    counts = {}
    for row in rows:
        key = (row["branch"], row["sha"])
        counts[key] = counts.get(key, 0) + 1
    facts = []
    for (branch, sha), lower_bound in sorted(counts.items()):
        summary = exact.get((branch, sha))
        if summary is not None and summary["non_passing_checks"] < lower_bound:
            summary = None
        facts.append({"subject": branch, "revision": sha, "outcome": "failure",
                      "non_passing_checks": (summary["non_passing_checks"]
                                             if summary else lower_bound),
                      "may_be_incomplete": bool(partial is not False or not summary
                          or summary["may_be_incomplete"])})
    return rows, facts[:MAX_CI_WAKE_ROWS]


def wake_ci_observation(project, config=None) -> tuple[list, list]:
    """Read one coherent cache snapshot into selected wake rows and frozen facts.

    Facts are sorted by (subject, exact revision), capped by MAX_CI_WAKE_ROWS,
    and only describe revisions with validated retained failure evidence.
    A valid observation summary supplies the full non-passing count; missing,
    inconsistent or malformed summaries fall back to a retained-row lower bound
    marked incomplete. Missing evidence never establishes success. External
    adapter facts remain untrusted; unreadable caches yield two empty lists.
    """
    try:
        if config is None:
            config = getattr(project, "config", None)
        branches = effective_ci_wake_branches(config)
        if not branches:
            return [], []
        raw = read_json(project.root / POLL_STATE_FILE, {})
        return _ci_summary_observation(raw, config, branches=branches)
    except Exception:
        return [], []


def wake_ci_failures(project, config=None) -> list:
    """Cached failures on configured wake branches (never raises).

    Select raw cache keys before caps; retain every selected row (at most
    MAX_CI_WAKE_ROWS), including check/run identities for wake suppression.
    """
    return wake_ci_observation(project, config)[0]


def wake_ci_facts(project, config=None) -> list:
    """Bounded per-subject/revision external-check wake facts (never raises)."""
    return wake_ci_observation(project, config)[1]


def _valid_ci_summary_fact(value) -> bool:
    """Exact aggregate schema, shared by prompt copies and generation validation."""
    return (isinstance(value, dict)
            and set(value) == {"subject", "revision", "outcome",
                               "non_passing_checks", "may_be_incomplete"}
            and all(isinstance(value[key], str) for key in ("subject", "revision", "outcome"))
            and type(value["non_passing_checks"]) is int
            and type(value["may_be_incomplete"]) is bool)
