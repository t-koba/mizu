"""Read-only opening projection of local publication and CI evidence."""
from mizu_development.ci_requests import CiRequests
from .errors import MizuError
from .head_state_observation import MAX_IDENTITIES, _poll_cache
from .publication import ObsoletePublicationKeyIndex, Publication
from mizu_development.ci_dispatch import MAX_CI_WORKFLOWS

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


def publish_gap_fact(context):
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
        cache, invalid, partial, _coverage = _poll_cache(project, config, pages)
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
