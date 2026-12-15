"""Read-only opening projection of local publication and CI evidence."""
from .ci_requests import CiRequests
from .errors import MizuError
from .head_state_observation import MAX_IDENTITIES, _poll_cache
from .publication import ObsoletePublicationKeyIndex, Publication, _check_snapshot_binding
from .vcs import MAX_CI_WORKFLOWS


def _lineage(project, page):
    """Try the latest receipt alone before proving distances for a full page."""
    head = next(page)
    snapshots = project.snapshots
    yield head  # Exact SHA evidence needs no ancestry proof.
    _check_snapshot_binding(snapshots, head)
    receipts, off_page = next(page)
    by_distance = {}
    for receipt in receipts:
        _check_snapshot_binding(snapshots, receipt)
        _, distance = snapshots.require_descendant_proof(
            receipt["snapshot_id"], head["snapshot_id"])
        if not distance or distance in by_distance:
            raise ValueError("Ambiguous publication distance")
        by_distance[distance] = receipt
    previous, depth = head, 0
    budget = snapshots.history_index
    for distance, receipt in sorted(by_distance.items()):
        if off_page and distance > depth + 1:
            # An unbound receipt could occupy any skipped position.
            if None in off_page:
                raise ValueError("Ambiguous publication ancestry")
            # A receipt outside the page may be closer in source order. Only
            # inspect skipped parents, sharing one walk budget across gaps.
            budget -= distance - depth
            if budget < 0:
                break
            current = snapshots.binding(previous["snapshot_id"])
            for _ in range(distance - depth - 1):
                current = snapshots.binding(current["parent"])
                if current["id"] in off_page:
                    raise ValueError("Possible closer publication outside page")
            if current["parent"] != receipt["snapshot_id"]:
                raise ValueError("Publication ancestry mismatch")
        yield receipt
        previous, depth = receipt, distance
    if off_page:
        raise ValueError("Publication history continues")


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
            rows.append(_branch_gap(project, branch, page, store, cache[branch],
                                    invalid or partial[branch]))
    return {"branches": rows, "trust": "recorded-local-untrusted",
            "may_be_incomplete": omitted or any(row["may_be_incomplete"] for row in rows)}


def _branch_gap(project, branch, page, store, observed_by_sha, incomplete):
    fact = {"branch": branch, "head": None, "ancestor": None, "gap": None,
            "pending": [], "workflows": [], "observed_checks": [],
            "may_be_incomplete": True}

    def revision(receipt):
        return {key: receipt.get(key) for key in ("publication_id", "published_sha", "snapshot_id")}

    try:
        pending = []
        for receipt in _lineage(project, page):
            if fact["head"] is None:
                fact["head"] = revision(receipt)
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
                break
            if uncertain or incomplete:
                break
            pending.append(revision(receipt))
            fact["pending"] = pending[:MAX_IDENTITIES]
        else:
            # Complete, proved source history with no recorded run yet.
            fact.update(gap=len(pending), may_be_incomplete=len(pending) > MAX_IDENTITIES)
    except ObsoletePublicationKeyIndex:
        raise
    except (MizuError, OSError, ValueError, KeyError, RecursionError):
        # Missing bindings or unavailable proof cannot establish a gap.
        pass
    return fact
