"""Bounded CI branch polling and per-branch success-cache merging.

This leaf owns periodic CI status polling into the dedicated CI
notification cache plus its bounded cache merge/prune helpers. Poll coordination
(``poll_project_vcs``), shared poll-state persistence and deadlines
live in ``vcs_poll``; CI cache projection stays in ``ci_observation`` and
queue-event publication/re-wake policy stays in ``ci_wake``. This module never
imports runtime.
"""
from __future__ import annotations

from time import monotonic

from mizu_development import vcs as _vcs
from mizu_development.ci_observation import (ci_cache_limits, _clean_ci_failures,
                             _clean_ci_successes, _clean_ci_check_summaries,
                             _clean_ci_head_coverage, _valid_ci_run,
                             effective_ci_wake_branches)
from mizu_development.ci_requests import CiRequests
from .vcs_settings import MAX_CI_CACHE_ROWS
from mizu.errors import Denied, MizuError
from mizu.fs import now as now_iso
from mizu_development.publication import Publication, repository_ancestors
from mizu_development.vcs_poll_policy import (_vcs_poll_number, capped_vcs_settings,
                              upstream_fetch_due, vcs_default_branch,
                              vcs_poll_status_timeout)
from mizu_development import vcs_responses

MAX_CI_BRANCHES = 4


def ci_poll_max_branches(config) -> int:
    """Configured CI branches per daemon tick (default 4)."""
    try:
        settings = config.vcs
    except AttributeError:
        return MAX_CI_BRANCHES
    return _vcs_poll_number(settings, "poll_max_branches", MAX_CI_BRANCHES)


#: Distinguishes an absent line assertion from an asserted line start (None).
_ABSENT = object()


def _merge_ci_success_rows(existing, incoming, config=None) -> list:
    """Keep the newest same-branch evidence first, unique by sha/check."""
    _, max_checks = ci_cache_limits(config)
    out = []
    seen = set()
    for rows in (incoming, existing):
        if not isinstance(rows, list):
            continue
        for row in rows:
            if not isinstance(row, dict):
                continue
            identity = (row.get("sha"), row.get("check"))
            if identity in seen:
                continue
            seen.add(identity)
            out.append({"sha": identity[0], "check": identity[1]})
            if len(out) >= max_checks:
                return out
    return out


def _merge_ci_success_maps(existing, incoming, config=None, *, live_branches=None,
                             defer_branch_cap=False) -> dict:
    """Merge bounded success evidence by branch, favoring newer rows."""
    merged = _clean_ci_successes(
        existing, config, live_branches=live_branches, defer_branch_cap=defer_branch_cap)
    for branch, rows in _clean_ci_successes(
            incoming, config, live_branches=live_branches,
            defer_branch_cap=defer_branch_cap).items():
        combined = _merge_ci_success_rows(merged.get(branch), rows, config)
        if combined:
            merged[branch] = combined
        else:
            merged.pop(branch, None)
    for branch in [name for name, rows in merged.items() if not rows]:
        merged.pop(branch, None)
    _prune_ci_branch_map(merged, effective_ci_wake_branches(config), config,
                         defer_branch_cap=defer_branch_cap)
    return merged


def _prune_ci_branch_map(mapping: dict, protected_branches, config=None, *,
                           defer_branch_cap=False) -> bool:
    """Trim to the effective branch cap without dropping configured wake branches."""
    max_branches, _ = ci_cache_limits(config)
    if defer_branch_cap:
        # The configured branch cap waits for a complete live-ref inventory;
        # the fixed cache envelope still bounds both branches and actual rows.
        max_branches = MAX_CI_CACHE_ROWS
    protected = set(protected_branches)
    pruned = False
    while len(mapping) > max_branches:
        removable = sorted(branch for branch in mapping if branch not in protected)
        if not removable:
            break
        mapping.pop(removable[0], None)
        pruned = True
    if defer_branch_cap:
        remaining_rows = MAX_CI_CACHE_ROWS
        branches = list(mapping)
        for index, branch in enumerate(branches):
            rows = mapping.get(branch)
            if not isinstance(rows, list):
                mapping.pop(branch, None)
                pruned = True
                continue
            if len(rows) > remaining_rows:
                mapping[branch] = rows[:remaining_rows]
                remaining_rows = 0
                pruned = True
            else:
                remaining_rows -= len(rows)
            if remaining_rows == 0:
                # No further nonempty row can fit; drop later branches instead
                # of retaining an over-envelope success cache.
                for candidate in branches[index + 1:]:
                    mapping.pop(candidate, None)
                    pruned = True
                break
    return pruned


def _refresh_ci_cache(ci_state, shared, config=None, *, live_branches=None,
                      defer_branch_cap=False, now=None):
    """Refresh bounded CI facts only after any known-deleted refs are excluded."""
    if not isinstance(shared, dict):
        return
    if isinstance(shared.get("failures"), dict):
        ci_state["failures"] = _clean_ci_failures(
            shared["failures"], config, live_branches=live_branches,
            defer_branch_cap=defer_branch_cap)
    ci_state["successes"] = _merge_ci_success_maps(
        ci_state.get("successes"), shared.get("successes"), config,
        live_branches=live_branches, defer_branch_cap=defer_branch_cap)
    ci_state["head_coverage"] = _clean_ci_head_coverage(
        shared.get("head_coverage"), config, live_branches=live_branches,
        defer_branch_cap=defer_branch_cap, now=now)


def _live_ci_branches(config, names):
    """Complete local ref inventory plus the configured default branch."""
    live = set(names)
    # Preserve the fresh-workspace fallback used by CI target selection only
    # when an operator has configured a default branch; otherwise add nothing.
    default_branch = vcs_default_branch(config)
    if default_branch and len(live) <= ci_poll_max_branches(config):
        live.add(default_branch)
    return live


def _status_tick(checks, max_checks) -> tuple[list, list, list]:
    """Parse one ordered status observation into failure, success and summary rows."""
    non_passing = {}
    rows = []
    passed_rows = []
    for entry in checks:
        if entry.get("state") == "success":
            # The nondeterminism identity is exactly this SHA/check;
            # run IDs add no evidence and are not retained for passes.
            passed_rows.append({"sha": entry["sha"], "check": entry["check"]})
            continue
        # Status states are an open adapter vocabulary. Only explicit
        # success is passing; pending/cancelled/skipped/neutral etc.
        # contribute to the count but do not create failure rows.
        sha = entry["sha"]
        non_passing[sha] = non_passing.get(sha, 0) + 1
        if entry.get("state") != "failure":
            continue
        tick_row = {"sha": entry["sha"], "check": entry["check"]}
        tick_run = _valid_ci_run(entry.get("run"))
        if tick_run is not None:
            tick_row["run"] = tick_run
        rows.append(tick_row)
    # Facts remain anchored to retained red revisions; other states
    # contribute to their counts but do not change wake eligibility.
    summaries = [
        {"sha": sha, "non_passing_checks": non_passing[sha],
         "may_be_incomplete": len(rows) > max_checks}
        for sha in sorted({row["sha"] for row in rows})]
    return rows, passed_rows, summaries


def _exact_head_coverage(data, branch, checks, polled_at):
    """Bind a projection-complete status view to the branch and SHA it identifies."""
    if (not isinstance(data, dict) or data.get("branch", branch) != branch
            or data.get("complete") is not True
            or data.get("truncated", False) is not False
            or data.get("scan_stopped", False) is not False
            or data.get("cursor") is not None):
        return None
    sha = data.get("sha")
    if not isinstance(sha, str) or not _vcs.SHA.fullmatch(sha):
        return None
    if any(row.get("sha") != sha for row in checks):
        return None
    # Explicit terminal flags cover provider-specific final states such as
    # skipped; legacy rows fall back to the two known terminal state names.
    if not all(row.get("terminal") is True if "terminal" in row
               else row.get("state") in ("success", "failure")
               for row in checks):
        return None
    return {"sha": sha, "polled_at": float(polled_at)}


def publication_order(project, config, wanted: dict, *, key: str) -> tuple[dict, set, set]:
    """Rank distinct keys newest first on each branch's asserted head line.

    Status precedence compares commits; movement counts publication receipts,
    even when commits repeat. A complete branch has found every wanted key
    or exhausted its line. Only an explicit line start proves it closed.
    """
    ranks: dict = {}
    complete: set = set()
    closed: set = set()
    if not wanted:
        return ranks, complete, closed
    try:
        pages, _omitted = Publication.branch_pages(
            project.root, config.publication_evidence)
    except (MizuError, OSError, ValueError, RecursionError):
        return ranks, complete, closed
    for branch, keys in wanted.items():
        page = pages.get(branch)
        if page is None:
            continue
        try:
            head = next(page)
            order = {head[key]: 0}
            missing = keys.difference(order)
            parent = head.get("branch_parent", _ABSENT)
            exhausted = False
            if missing and parent is not None:
                receipts, budget_exhausted = next(page)
                for receipt in receipts:
                    if receipt["publication_id"] != parent:
                        break  # No asserted link; older history is unknown.
                    identity = receipt[key]
                    order.setdefault(identity, len(order))
                    missing.discard(identity)
                    parent = receipt.get("branch_parent", _ABSENT)
                    if not missing or parent is None:
                        break
                else:
                    exhausted = not budget_exhausted
        except (MizuError, OSError, ValueError, RecursionError):
            continue
        ranks[branch] = order
        if parent is None:
            closed.add(branch)
        if exhausted or parent is None or not missing:
            complete.add(branch)
    return ranks, complete, closed


def poll_ci(config, project, state: dict, *, now: float, interval: float,
            branches=None, reader=None, shared=None) -> dict | None:
    """Best-effort periodic CI polling into the dedicated CI notification cache.

    Schema: ``branches=None`` derives from injected upstream refs
    (``vcs.list_refs``): all of them when they fit ``poll_max_branches``,
    else a rotating window tracked in ``state["ci_offset"]`` so every branch
    is covered within ceil(refs/max) ticks instead of pinning the sorted
    tail; explicit lists are validated as branch names. Returns a ``ci_poll``
    event dict or ``None`` when skipped (disabled or not due). Bounds: one
    adapter call per branch per due poll under the adapter timeout; status
    checks capped at 1024 rows each. Trust: host side only; adapter facts
    stay external-untrusted. Bounded failure and success facts are cached for
    dedicated CI wake selection and prompts; neither creates work items. Exact
    branch-head coverage is recorded only from a complete status envelope bound
    to its SHA; other positive rows remain useful without proving absence.
    Receipt-pinned CI wait delivery is independent of this branch-head cache.
    Retry/cancellation: no retry; ``last_poll`` and the rotation cursor
    advance even on failure so one bad adapter cannot busy-loop or pin the
    window. Evidence: the event names ok/branches/counts/total or
    error; this helper never publishes a snapshot. Failure: ``Denied``,
    ``OSError`` and ``ValueError`` become ``ok=False`` events, never raised.
    """
    if not config.vcs.get("command") or not upstream_fetch_due(state.get("last_poll"), now, interval):
        # No inventory on skipped ticks: defer capacity selection rather than
        # evicting live rows in favour of an obsolete wake branch.
        _refresh_ci_cache(state, shared, config, defer_branch_cap=True, now=now)
        return None
    state["last_poll"] = now
    max_branches = ci_poll_max_branches(config)
    wake_branches = set(effective_ci_wake_branches(config))
    cache_branches, max_checks = ci_cache_limits(config)
    def _default_reader(settings, op, params):
        return vcs_responses.read_via(
            capped_vcs_settings(settings, vcs_poll_status_timeout(config)), op, params,
            preserve_status_rows=True)
    do_read = reader if reader is not None else _default_reader
    targets = []
    try:
        if branches is None:
            # One post-fetch view determines both capacity and targets. Even
            # on failure import shared facts, but infer no branch deletion.
            live = None
            try:
                names = _vcs.list_refs(project.root)
                live = _live_ci_branches(config, names)
            finally:
                _refresh_ci_cache(state, shared, config, live_branches=live, now=now)
            branches_total = len(names)
            if len(names) <= max_branches:
                # Fall back to the configured default so a fresh workspace
                # still polls; no default means no target at all.
                default_branch = vcs_default_branch(config)
                targets = names or ([default_branch] if default_branch else [])
            else:
                offset = state.get("ci_offset", 0)
                if not isinstance(offset, int) or offset < 0:
                    offset = 0
                start = offset % len(names)
                targets = [names[(start + i) % len(names)] for i in range(max_branches)]
                state["ci_offset"] = (start + max_branches) % len(names)
        else:
            if len(branches) > max_branches:
                raise Denied("Too many CI branches per poll")
            targets = [_vcs.check_branch(b) for b in branches]
            branches_total = len(targets)
        failures = 0
        check_rows_dropped = False
        success_tick: dict = {}
        summary_tick: dict = {}
        failure_branches_pruned = (
            isinstance(state.get("failures"), dict)
            and len(state["failures"]) > cache_branches)
        tick: dict = {}
        answered: dict = {}
        read_rank: dict = {}
        head_reads = []
        coverage_tick = {}
        head_passes = {}
        for branch in targets:
            data = do_read(config.vcs, "status", {"branch": branch})
            # Validate injected readers too: malformed entries never contribute
            # to a count, and the parser bounds the complete observation.
            checks = vcs_responses.parse_status_checks(data)
            head_reads.append((branch, checks))
            coverage = _exact_head_coverage(data, branch, checks, now)
            if coverage is not None:
                coverage_tick[branch] = coverage
                head_passes[branch] = (
                    coverage["sha"],
                    {row["check"] for row in checks
                     if row["sha"] == coverage["sha"] and row["state"] == "success"})
        # Follow this installation's dispatched requests to their end, newest
        # dispatch first: a concluded run's result belongs to the published
        # history even after a newer head moved on. Bounded by one exact-SHA
        # read per distinct followed SHA (at most max_branches) and
        # best-effort like the head reads.
        followed: dict = {}
        try:
            ledger = CiRequests(project.root, config.ci_requests)
            pending = []
            for publication, owner in ledger.active():
                try:
                    receipt = Publication.read_receipt(project.root, publication)
                except (MizuError, OSError, ValueError, RecursionError):
                    continue
                pending.append((receipt.get("recorded_at") or "", publication,
                                owner, receipt["branch"], receipt["published_sha"]))
            pending.sort(key=lambda item: item[0], reverse=True)
            indexed: dict = {}
            for _, publication, owner, branch, sha in pending:
                if sha in followed or len(followed) >= max_branches:
                    continue
                if publication not in indexed:
                    try:
                        indexed[publication] = ledger.exact_rows(publication, sha)[0]
                    except (MizuError, OSError, ValueError, TypeError, RecursionError):
                        indexed[publication] = []
                # An active owner is a singleton identity or a batch id; only
                # validated markers whose owner matches map exactly.
                if not any(row.get("owner") == owner for row in indexed[publication]):
                    continue
                followed[sha] = branch
        except (MizuError, OSError, ValueError, TypeError, RecursionError):
            pass
        # Rank every read against the branch's own publication order so an
        # older read can never overwrite a newer cached answer. The head is
        # always ranked; the rest of a branch's history is read only for the
        # SHAs in play, stopping as soon as they are found. A branch with
        # nothing cached and nothing followed needs no order at all.
        polled = {branch for branch, _ in head_reads}
        wanted: dict = {}
        for sha, branch in followed.items():
            wanted.setdefault(branch, set()).add(sha)
        for cached in (state.get("failures"), state.get("successes")):
            if isinstance(cached, dict):
                for branch, cached_rows in cached.items():
                    if branch not in polled or not isinstance(cached_rows, list):
                        continue
                    for row in cached_rows:
                        if isinstance(row, dict) and isinstance(row.get("sha"), str):
                            wanted.setdefault(branch, set()).add(row["sha"])
        # Every polled head is read so its rows carry their line identity,
        # even when nothing is cached or followed yet.
        for branch in polled:
            wanted.setdefault(branch, set())
        ranks, _, closed = publication_order(project, config, wanted, key="published_sha")
        def _published_rank(branch, sha):
            # Only an exact SHA in the retained publication line has a known
            # rank. A complete receipt page cannot place an external commit.
            return ranks.get(branch, {}).get(sha)
        _ABSENT = object()
        def _absorb(branch, checks, rank_of):
            # Merge one ordered read (newest first). Only two explicit ranks
            # establish which read is newer; unknown ages stay incomparable
            # and cannot hide a red result. Rows within one read remain
            # distinct observations on their own commits.
            nonlocal failures, check_rows_dropped
            rows, passed_rows, summaries = _status_tick(checks, max_checks)
            seen = answered.setdefault(branch, {})
            def _newest(check, rank):
                best = seen.get(check, _ABSENT)
                return best is _ABSENT or rank is None or best is None or rank < best
            fresh = [row for row in rows if _newest(row["check"], rank_of(row))]
            for row in [*rows, *passed_rows]:
                rank = rank_of(row)
                best = seen.get(row["check"], _ABSENT)
                if best is _ABSENT or rank is None or best is None or rank < best:
                    seen[row["check"]] = rank
            for row in fresh + passed_rows:
                # Preserve only the exact publication rank for cache comparisons.
                # Unknown external history remains unranked.
                read_rank.setdefault((branch, row["sha"], row["check"]),
                                     _published_rank(branch, row["sha"]))
            failures += len(fresh)
            combined = tick.get(branch, []) + fresh
            if len(combined) > max_checks:
                check_rows_dropped = True
            tick[branch] = combined[:max_checks]
            success_tick[branch] = (success_tick.get(branch, []) + passed_rows)[:max_checks]
            known = {row["sha"] for row in summary_tick.get(branch, ())}
            fresh_shas = {row["sha"] for row in fresh}
            summary_tick[branch] = summary_tick.get(branch, []) + [
                row for row in summaries if row["sha"] in fresh_shas and row["sha"] not in known]
        for branch, checks in head_reads:
            _absorb(branch, checks,
                    lambda row, branch=branch: _published_rank(branch, row["sha"]))
        for sha, branch in followed.items():
            try:
                data = do_read(config.vcs, "status", {"branch": branch, "sha": sha})
                _absorb(branch, vcs_responses.parse_status_checks(data),
                        lambda row, branch=branch, sha=sha: _published_rank(branch, sha))
            except (Denied, OSError, ValueError):
                continue
        live = None
        if branches is None:
            try:
                # A writer sync may have changed refs during adapter I/O.
                live = _live_ci_branches(config, _vcs.list_refs(project.root))
            except OSError:
                pass
        previous_failures = state.get("failures")
        failures_map = _clean_ci_failures(previous_failures, config, live_branches=live)
        cached_successes = _clean_ci_successes(
            state.get("successes"), config, live_branches=live)
        def _tick_rank(branch, row):
            return read_rank.get((branch, row.get("sha"), row.get("check")))
        def _cached_rank(branch, row):
            return _published_rank(branch, row.get("sha"))
        graph_deadline = monotonic() + vcs_poll_status_timeout(config)
        for branch, rows in tick.items():
            if live is None or branch in live:
                # Exact-SHA refreshes and explicit newer publication ranks can
                # update cached red. Unknown relations stay incomparable; a
                # complete exact-head pass needs the local-ancestry proof below,
                # and a moved head with no matching result answers nothing.
                passes = success_tick.get(branch, ())
                cached = list(failures_map.get(branch, ()))
                cached_success = list(cached_successes.get(branch, ()))
                if branch in closed:
                    # The head asserts a line start and every publication on its
                    # line was visited: a cached row whose own SHA was not
                    # found on that line speaks for an older one, and failures
                    # and successes are kept and dropped by the same rule. The
                    # filtered success map is what the poll persists.
                    on_line = ranks.get(branch, {})
                    cached = [row for row in cached if row["sha"] in on_line]
                    cached_success = [row for row in cached_success if row["sha"] in on_line]
                    if cached_success:
                        cached_successes[branch] = cached_success
                    else:
                        cached_successes.pop(branch, None)
                # A complete exact-head pass supersedes an older failure only
                # when publication order places both commits, or the local
                # Git graph proves the failed SHA is an ancestor. Bounded
                # pairwise queries cover relevant SHAs; unavailable or
                # incomplete history leaves each failure untouched.
                head_superseded = set()
                head = head_passes.get(branch)
                if head is not None:
                    head_sha, passed_checks = head
                    candidate_rows = [*cached, *rows]
                    candidates = set()
                    head_rank = _published_rank(branch, head_sha)
                    for candidate in candidate_rows:
                        if (candidate["check"] not in passed_checks
                                or candidate["sha"] == head_sha):
                            continue
                        failure_rank = _published_rank(branch, candidate["sha"])
                        if head_rank is not None and failure_rank is not None:
                            if head_rank < failure_rank:
                                head_superseded.add((candidate["sha"], candidate["check"]))
                        else:
                            candidates.add(candidate["sha"])
                    if candidates:
                        remaining = graph_deadline - monotonic()
                        if remaining > 0:
                            try:
                                proven = repository_ancestors(
                                    project.workspace, head_sha, candidates,
                                    timeout=remaining,
                                    maximum=config.vcs.get("max_bytes", 524288))
                            except (Denied, OSError, TypeError, ValueError):
                                proven = set()
                            head_superseded.update(
                                (candidate["sha"], candidate["check"])
                                for candidate in candidate_rows
                                if candidate["sha"] in proven
                                and candidate["check"] in passed_checks)
                kept = []
                for row in cached:
                    if (row["sha"], row["check"]) in head_superseded:
                        continue
                    ages = [_tick_rank(branch, answer) for answer in [*rows, *passes]
                            if answer["check"] == row["check"]]
                    ages = [age for age in ages if age is not None]
                    cached_rank = _cached_rank(branch, row)
                    if (cached_rank is not None and ages
                            and min(ages) < cached_rank):
                        continue
                    if any(answer["sha"] == row["sha"]
                           and answer["check"] == row["check"]
                           for answer in [*rows, *passes]):
                        # The fresh read of this very commit and check
                        # replaces the cached row; it is not a second one.
                        continue
                    kept.append(row)
                # A row already superseded above must not remain an answer that
                # can suppress a distinct fresh failure from this same tick.
                cached_answers = [*kept, *cached_success]
                kept_rows = []
                for row in rows:
                    if (row["sha"], row["check"]) in head_superseded:
                        continue
                    rank = _tick_rank(branch, row)
                    is_exact_head = head is not None and row["sha"] == head[0]
                    if is_exact_head:
                        # A failure reported on the exact complete head is a
                        # current red fact, not an older rollup to suppress.
                        blocked = False
                    elif rank is None:
                        # An unplaced rollup may add red only when no other
                        # same-check answer exists; its age cannot resolve one.
                        blocked = any(answer["check"] == row["check"]
                                      and answer["sha"] != row["sha"]
                                      for answer in cached_answers)
                    else:
                        blocked = False
                        for answer in cached_answers:
                            if (answer["check"] != row["check"]
                                    or answer["sha"] == row["sha"]):
                                continue
                            cached_rank = _cached_rank(branch, answer)
                            if cached_rank is None or cached_rank < rank:
                                blocked = True
                                break
                    if not blocked:
                        kept_rows.append(row)
                failures_map[branch] = kept_rows + kept
        for empty in [b for b, rows in failures_map.items() if not rows]:
            failures_map.pop(empty, None)
        merged = _clean_ci_failures(failures_map, config, live_branches=live)
        check_rows_dropped = check_rows_dropped or any(
            len(merged.get(branch, ())) < len(rows) for branch, rows in failures_map.items())
        failures_map = merged
        # Old rows can only hide current failures while an unrefreshed branch
        # remains in the cache after live-ref pruning.
        if isinstance(previous_failures, dict):
            check_rows_dropped = check_rows_dropped or any(
                branch not in tick
                and isinstance(previous_failures.get(branch), list)
                and len(previous_failures[branch]) > max_checks
                for branch in failures_map)
        failure_branches_pruned = (
            _prune_ci_branch_map(failures_map, wake_branches, config)
            or failure_branches_pruned)
        state["failures"] = failures_map
        summaries_map = _clean_ci_check_summaries(
            state.get("ci_check_summaries"), config, live_branches=live)
        for branch, rows in summary_tick.items():
            if live is None or branch in live:
                fresh = {row["sha"] for row in rows}
                alive = {row["sha"] for row in failures_map.get(branch, ())}
                kept = [row for row in summaries_map.get(branch, ())
                        if row["sha"] not in fresh and row["sha"] in alive]
                if kept or rows:
                    summaries_map[branch] = kept + rows
                else:
                    summaries_map.pop(branch, None)
        # Summary lifetime is exactly its source failure observation: no
        # history, and nothing retained for evicted/deleted/green branches.
        for branch in list(summaries_map):
            if branch not in failures_map:
                summaries_map.pop(branch, None)
        _prune_ci_branch_map(summaries_map, wake_branches, config)
        if check_rows_dropped or failure_branches_pruned:
            for rows in summaries_map.values():
                for row in rows:
                    row["may_be_incomplete"] = True
        state["ci_check_summaries"] = summaries_map
        successes_map = _merge_ci_success_maps(
            cached_successes, {}, config, live_branches=live)
        for branch, rows in success_tick.items():
            combined = _merge_ci_success_rows(successes_map.get(branch), rows, config)
            if combined:
                successes_map[branch] = combined
            else:
                successes_map.pop(branch, None)
        if branches is None and live is not None:
            for stale in [name for name in successes_map if name not in live]:
                successes_map.pop(stale, None)
        _prune_ci_branch_map(successes_map, wake_branches, config)
        state["successes"] = successes_map
        coverage_map = _clean_ci_head_coverage(
            state.get("head_coverage"), config, defer_branch_cap=True)
        for branch in targets:
            coverage_map.pop(branch, None)
        coverage_map.update(coverage_tick)
        state["head_coverage"] = _clean_ci_head_coverage(
            coverage_map, config, live_branches=live,
            defer_branch_cap=live is None, now=now)
        state["last_error"] = ""
        state["last_ok"] = now
        return {"event": "ci_poll", "ok": True, "branches": list(targets),
                "branches_total": branches_total,
                "failures": failures,
                "ci_failures_may_be_truncated": bool(
                    check_rows_dropped or failure_branches_pruned),
                "trust": "external-untrusted", "time": now_iso()}
    except (Denied, OSError, ValueError) as exc:
        # A failed/partial tick keeps existing red rows, but cannot claim its
        # old summary is an exact description of the attempted refresh.
        summaries = _clean_ci_check_summaries(state.get("ci_check_summaries"), config)
        for branch in targets:
            summaries.pop(branch, None)
        state["ci_check_summaries"] = summaries
        coverage_map = _clean_ci_head_coverage(
            state.get("head_coverage"), config, defer_branch_cap=True)
        for branch in targets:
            coverage_map.pop(branch, None)
        state["head_coverage"] = _clean_ci_head_coverage(
            coverage_map, config, defer_branch_cap=True, now=now)
        state["last_error"] = str(exc)
        return {"event": "ci_poll", "ok": False,
                "error": str(exc), "ci_failures_may_be_truncated": False,
                "time": now_iso()}
