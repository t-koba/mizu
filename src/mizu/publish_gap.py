"""Read-only opening projection of local publication and CI evidence."""
from .ci_requests import CiRequests
from .errors import MizuError
from .head_state_observation import MAX_IDENTITIES, _poll_cache
from .publication import ObsoletePublicationKeyIndex, Publication
from .vcs import MAX_CI_WORKFLOWS


def _correlated_workflows(runs, observed):
    """Workflow results only for an exact check and run identity match."""
    by_identity = {}
    for entry in observed:
        if "run_id" not in entry:
            continue
        by_identity.setdefault((entry["check"], entry["run_id"]), set()).add(entry["result"])
    workflows = []
    for run in runs[:MAX_CI_WORKFLOWS]:
        results = by_identity.get((run["workflow"], run["run_id"]), ())
        result = next(iter(results)) if len(results) == 1 else "unknown"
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
        cache, invalid, partial = _poll_cache(project, config, pages)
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

        def ordered():
            # The page is consumed one receipt at a time: a tested head ends
            # the walk before any older receipt is read.
            yield head
            receipts, off = next(page)
            yield from receipts
            return off

        stream = ordered()
        pending = []
        while True:
            try:
                receipt = next(stream)
            except StopIteration as end:
                off_page = end.value
                break
            sha = receipt["published_sha"]
            rows, uncertain = store.exact_rows(receipt["publication_id"], sha)
            runs = [run for row in rows for run in row["runs"]]
            observed = observed_by_sha.get(sha, [])
            if runs or observed:
                fact.update(ancestor=revision(receipt), gap=len(pending),
                            workflows=_correlated_workflows(runs, observed),
                            observed_checks=observed[:MAX_IDENTITIES],
                            may_be_incomplete=(incomplete or uncertain or len(runs) > MAX_CI_WORKFLOWS
                                               or len(observed) > MAX_IDENTITIES
                                               or len(pending) > MAX_IDENTITIES))
                return fact
            if uncertain or incomplete:
                fact["reason"] = ("unreadable_request_evidence" if uncertain
                                  else "incomplete_observation")
                return fact
            pending.append(revision(receipt))
            fact["pending"] = pending[:MAX_IDENTITIES]
        if not incomplete and not off_page:
            # Complete source history with no recorded run yet.
            fact.update(gap=len(pending), may_be_incomplete=len(pending) > MAX_IDENTITIES)
        else:
            fact["reason"] = ("incomplete_observation" if incomplete
                              else "history_page_truncated")
    except ObsoletePublicationKeyIndex:
        raise
    except (MizuError, OSError, ValueError, KeyError, RecursionError):
        # Unreadable evidence cannot establish a gap; the row says why.
        fact["reason"] = "unreadable_publication_evidence"
    return fact
