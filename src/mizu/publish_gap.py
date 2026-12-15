"""Read-only opening projection of local publication and CI evidence."""
from .ci_requests import CiRequests
from .errors import MizuError
from .head_state_observation import MAX_IDENTITIES, _poll_cache
from .publication import ObsoletePublicationKeyIndex, Publication, _check_snapshot_binding
from .vcs import MAX_CI_WORKFLOWS


def _lineage(project, page, first, policy):
    """Try the latest receipt alone before proving distances for a full page."""
    head = first["publications"][0]
    snapshots = project.snapshots
    yield head  # Exact SHA evidence needs no ancestry proof.
    _check_snapshot_binding(snapshots, head)
    if not first["truncated"]:
        return
    history = page(100)  # Publication.list_receipts page maximum.
    receipts = history["publications"]
    if history["scan_stopped"] or receipts[:1] != [head]:
        raise ValueError("Incomplete or changed publication page")
    by_distance = {}
    for receipt in receipts[1:]:
        _check_snapshot_binding(snapshots, receipt)
        _, distance = snapshots.require_descendant_proof(
            receipt["snapshot_id"], head["snapshot_id"])
        if not distance or distance in by_distance:
            raise ValueError("Ambiguous publication distance")
        by_distance[distance] = receipt
    previous, depth = head, 0
    off_page = None
    budget = snapshots.history_index
    for distance, receipt in sorted(by_distance.items()):
        if history["truncated"] and distance > depth + 1:
            # A receipt outside the page may be closer in source order. Only
            # inspect skipped parents, sharing one walk budget across gaps.
            budget -= distance - depth
            if budget < 0:
                break
            if off_page is None:
                off_page = Publication.off_page_digests(
                    project.root, head["branch"], history, policy)
            current = snapshots.binding(previous["snapshot_id"])
            for _ in range(distance - depth - 1):
                current = snapshots.binding(current["parent"])
                if current["code_digest"] in off_page:
                    raise ValueError("Possible closer publication outside page")
            if current["parent"] != receipt["snapshot_id"]:
                raise ValueError("Publication ancestry mismatch")
        yield receipt
        previous, depth = receipt, distance
    if history["truncated"]:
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
    branch = config.vcs.get("ci_branch")
    if not branch or not {"vcs_publish", "vcs_request"}.intersection(context.role.capabilities):
        return None
    fact = {"branch": branch, "head": None, "ancestor": None, "gap": None,
            "pending": [], "workflows": [], "observed_checks": [],
            "may_be_incomplete": True, "trust": "recorded-local-untrusted"}

    def page(limit):
        return Publication.list_receipts(project.root, branch=branch, limit=limit,
                                         policy=config.publication_evidence)

    def revision(receipt):
        return {key: receipt.get(key) for key in ("publication_id", "published_sha", "snapshot_id")}

    try:
        first = page(1)
        if first["scan_stopped"]:
            return fact
        if not first["publications"]:
            return None
        fact["head"] = revision(first["publications"][0])
        cache, invalid, partial = _poll_cache(project, config, [branch])
        incomplete = invalid or partial[branch]
        store = CiRequests(project.root, config.ci_requests)
        pending = []
        for receipt in _lineage(project, page, first, config.publication_evidence):
            sha = receipt["published_sha"]
            rows, uncertain = store.exact_rows(receipt["publication_id"], sha)
            runs = [run for row in rows for run in row["runs"]]
            observed = cache[branch].get(sha, [])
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
