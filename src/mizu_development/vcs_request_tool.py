"""Exact-publication CI requests and their covered work-item waits."""
from __future__ import annotations

from functools import partial

from mizu_development import ci_dispatch as _ci
from mizu import host_drivers
from mizu_development.ci_conclusions import consume_for_roles, register_pending
from mizu_development.ci_requests import (MAX_COVERED_ITEMS, CiRequests, check_coverage_size,
                                          coverage_decisions, member_id,
                                          request_id as ci_request_id)
from mizu.errors import Denied, LimitExceeded
from mizu.fs import canonical, digest, now, write_json
from mizu_development import lifecycle
from mizu_development.publication import Publication


# Detail window in the run record; the durable dispatch ledger is independent.
RUN_REQUEST_DETAILS = 16


class RunActivity:
    """Per-context dispatch accounting, accessed under the context mutex."""

    def __init__(self):
        self.seen = set()
        self.recent = {}

    def begin(self, marker):
        key = marker["request_id"]
        if key in self.seen:
            return
        self.seen.add(key)
        if len(self.recent) == RUN_REQUEST_DETAILS:
            del self.recent[next(iter(self.recent))]
        self.recent[key] = {
            "request_id": key, "date": marker["dispatched_at"][:10],
            "workflows": list(marker["workflows"]), "attempt": marker["attempt"],
            "covered": [entry["id"] for entry in marker["covered"]],
            "state": "unresolved", "reason_code": None}

    def settle(self, record):
        # Reconciliation never attributes a dispatch to another run or
        # moves an older request back into the detail window.
        key = record["request_id"]
        if key in self.recent:
            self.recent[key] = {**self.recent[key],
                                "state": "resolved" if record["runs"] else "not_dispatched",
                                "reason_code": record.get("reason_code")}

    def summary(self):
        return {"ci_requests": {"requests": list(self.recent.values()), "total": len(self.seen)}}


def _replay_owner(rows, sha, workflows, attempt, batch):
    """Prefer an exact action; otherwise require a unique covering action."""
    owners = {}
    for row in rows.values():
        name, = row["workflows"]
        if row["sha"] == sha and row["attempt"] == attempt and name in workflows:
            owners.setdefault(row["owner"], set()).add(name)
    if not owners:
        return None
    candidates = [owner for owner, names in owners.items() if len(names) == len(workflows)]
    if batch in candidates:
        return batch
    if batch in owners or len(candidates) != 1:
        raise Denied("Replay recorded CI workflow attempts separately from other workflows")
    return candidates[0]


def _publication_for_snapshot(context, snapshot_id: str) -> str:
    """The one recorded publication of a snapshot's code, or refuse.

    A role already knows the snapshot it works under, so naming it avoids
    copying a receipt identity out of a listing. Ambiguity is refused
    rather than guessed: the caller can still name the exact publication.
    """
    snapshot = context.project.snapshots.get(snapshot_id)
    observation = Publication.key_observation(
        context.project.root, policy=context.config.publication_evidence)
    publication_id = observation.resolve_digest(snapshot["code_digest"])
    if publication_id is None:
        raise Denied("Snapshot has no unique recorded publication; pass publication_id")
    return publication_id


def _latest_publication(context, branch: str) -> dict | None:
    """The newest recorded publication of a branch, for a refused request.

    A caller whose exact publication is no longer the remote head can
    retry on the current one without another status read. This is
    recorded evidence only: nothing is dispatched from it.
    """
    page = Publication.list_receipts(
        context.project.root, branch=branch, limit=1,
        policy=context.config.publication_evidence)
    rows = page["publications"]
    if not rows:
        return None
    return {key: rows[0][key] for key in ("publication_id", "published_sha", "snapshot_id")
            if key in rows[0]}


def request(context, args: dict) -> dict:
    publication_id = args.get("publication_id")
    branch = args.get("branch")
    if branch is not None:
        if publication_id is not None or args.get("snapshot_id") is not None:
            raise Denied("vcs_request takes a branch, a publication_id or a snapshot_id, not several")
        head = _latest_publication(context, branch)
        if head is None:
            raise Denied("No recorded publication on the branch")
        result = _request_publication(context, head["publication_id"], args)
        latest = result.get("latest_publication")
        if (latest is not None and latest["publication_id"] != head["publication_id"]
                and any(row.get("reason_code") == "pre_dispatch_refusal"
                        for row in result["outcomes"])):
            # The head moved between resolution and dispatch: retry once on
            # the current head. The refused attempt stays durably recorded.
            result = _request_publication(context, latest["publication_id"], args)
        return result
    if args.get("snapshot_id") is not None:
        if publication_id is not None:
            raise Denied("vcs_request takes a publication_id or a snapshot_id, not both")
        publication_id = _publication_for_snapshot(context, args["snapshot_id"])
    if publication_id is None:
        raise Denied("vcs_request needs a branch, a publication_id or a snapshot_id")
    return _request_publication(context, publication_id, args)


def _request_publication(context, publication_id: str, args: dict) -> dict:
    receipt = Publication.read_receipt(context.project.root, publication_id)
    publication, sha = receipt["publication_id"], receipt["published_sha"]
    _ci.validate_ci_request(sha, args["workflows"])
    driver = _ci.dispatch_driver(context.config)
    invoke = partial(host_drivers.invoke, context.config, _ci.DRIVER)
    workflows = sorted(args["workflows"])
    attempt = args.get("attempt", 1)
    batch = ci_request_id(publication, sha, workflows, attempt)
    requests = CiRequests(context.project.root, context.config.ci_requests)
    covered = _covered_waits(context, args.get("covered"), receipt, batch)

    def coverage(record, owner, has_runs):
        if not has_runs:
            return {"registered": [], "waiting": [], "moved": [], "refused": [],
                    "not_applied": [entry["id"] for entry in covered]}
        state = _coverage_state(context, _bind_coverage(record["covered"], owner, receipt), owner, register=True)
        recorded = {entry["id"] for entry in record["covered"]}
        state["not_applied"] = [entry["id"] for entry in covered if entry["id"] not in recorded]
        return state

    def dispatch_activity(markers):
        register_pending(context.project, context.role.name, markers,
                         recover_from=context.config.roles if pending_batch else ())
        with context.mutex:
            for marker in markers:
                context.driver_activity.begin(marker)

    pending_batch = requests.pending_batch(publication)
    if pending_batch is not None and pending_batch != batch:
        raise Denied("A different CI workflow reservation is still pending")
    # A pending prefix can include dangling proof entries. Only recovery
    # can validate those against the complete intent, under lock.
    rows = requests.indexed_dispatches(publication) if pending_batch is None else {}
    replay = _replay_owner(rows, sha, workflows, attempt, batch)
    owner = replay or batch
    calls, markers, records = [], {}, {}
    for workflow in workflows:
        singleton = ci_request_id(publication, sha, [workflow], attempt)
        identity = member_id(singleton, owner)
        calls.append({"workflow": workflow, "attempt": attempt, "request_id": identity})
        marker, records[identity] = requests.attempt_records(identity)
        if replay:
            if marker is None or identity not in rows:
                raise Denied("Missing indexed CI workflow attempt")
            markers[identity] = marker
        elif marker is not None and pending_batch is None:
            raise Denied("CI request seek proof omits a recorded workflow")

    def _build_template():
        dispatched_at = now()
        covered_records = [entry["record"] for entry in covered]
        template: dict = {}
        for call in calls:
            workflow, identity = call["workflow"], call["request_id"]
            if attempt > 1 and pending_batch is None:
                requests.require_all_prior_not_dispatched(
                    publication, sha, workflow, attempt, rows=rows)
            marker = {"request_id": identity, "publication_id": publication, "sha": sha,
                      "workflows": [workflow], "dispatched_at": dispatched_at, "attempt": attempt,
                      "covered": covered_records}
            if len(calls) > 1:
                marker.update(batch_id=batch, batch_workflows=sorted(workflows))
            template[identity] = marker
        return template

    replayed = replay is not None
    if replayed:
        # A reservation could have started during the unlocked proof read.
        if requests.pending_batch(publication) == owner:
            raise Denied("A CI workflow reservation is still pending")
        pending = [call for call in calls if records[call["request_id"]] is None]
        response = (_ci.reconcile_runs_via(driver, publication, sha, pending, invoke=invoke,
                                            cancel=context.tools_cancelled) if pending else [])
    else:
        markers = _build_template()
        _coverage_state(context, covered, owner, register=False)

        def before_invoke():
            template = list(markers.values())
            if pending_batch is None:
                requests.mark_workflows(template, before_commit=dispatch_activity)
            else:
                recovered = requests.recover_uncommitted(batch, template, before_commit=dispatch_activity)
                markers.update((marker["request_id"], marker) for marker in recovered)

        response = _ci.request_runs_via(
            driver, publication, sha, calls,
            invoke=invoke,
            cancel=context.tools_cancelled, before_invoke=before_invoke)

    observed = {}
    for row in response:
        identity = row["request_id"]
        observed[identity] = row
        if row["outcome"] == "unknown":
            continue  # The marker durably represents the unresolved attempt.
        marker = markers[identity]
        record = {key: value for key, value in marker.items() if key != "dispatched_at"}
        record.update(requested_at=now(), runs=[row["run"]] if "run" in row else [])
        if row["outcome"] == "not_dispatched":
            record.update({key: row[key] for key in ("outcome", "reason_code", "diagnostic")
                           if key in row})
        try:
            requests.record_outcome(identity, record)
        except LimitExceeded:
            # An over-budget outcome is unknown; still retain its siblings.
            observed.pop(identity)
            continue
        records[identity] = record
        with context.mutex:
            context.driver_activity.settle(record)
    # The original requester was enrolled before dispatch; only a sealed
    # run becomes a prompt fact, and the opening handoff consumes it once.
    outcomes, runs, times = [], [], []
    for call in calls:
        identity = call["request_id"]
        record = records[identity]
        if record is None:
            row = observed.get(identity, {**call, "outcome": "unknown"})
        elif record["runs"]:
            runs.extend(record["runs"])
            row = {**call, "outcome": "run", "run": record["runs"][0]}
        else:
            row = {**call, **{key: record[key] for key in ("outcome", "reason_code", "diagnostic")
                              if key in record}}
        if record is not None:
            times.append(record["requested_at"])
        outcomes.append(row)
    not_dispatched = [row["request_id"] for row in outcomes
                      if row["outcome"] == "not_dispatched"]
    consume_for_roles(context.project, context.config.roles, not_dispatched)
    # Coverage is recorded identically on every sibling; only a validated
    # run can apply it, and the wait still names the full requested check set.
    source = next((record for record in records.values() if record and record["runs"]),
                  next(iter(markers.values())))
    result = {"request_id": batch, "publication_id": publication, "sha": sha,
              "workflows": workflows, "attempt": attempt, "outcomes": outcomes,
              "runs": runs, "covered": coverage_decisions(source["covered"])}
    if times:
        result["requested_at"] = max(times)
    if all(row["outcome"] == "not_dispatched" for row in outcomes):
        result["outcome"] = "not_dispatched"
        if len(outcomes) == 1:
            result.update({key: outcomes[0][key] for key in ("reason_code", "diagnostic")
                           if key in outcomes[0]})
    if any(row.get("reason_code") == "pre_dispatch_refusal" for row in outcomes):
        # The exact publication is not the remote head any more. Name the
        # latest recorded one so the caller can retry on it directly.
        result["latest_publication"] = _latest_publication(context, receipt["branch"])
    _record_ci_outcomes(context, outcomes, publication, sha)
    if response:
        evidence_id, evidence = context._new_invocation_evidence("vcs-request")
        write_json(context.run_dir / evidence,
                   {**result, "trust": "external-untrusted", "evidence_id": evidence_id})
    return {**result, "replayed": replayed, "coverage": coverage(source, owner, bool(runs))}


def _record_ci_outcomes(context, outcomes, publication, sha):
    """Expose normalized outcomes as idempotent queue projections.

    The file-backed CiRequests ledger remains authoritative for retry and
    wait decisions. Queue facts are a bounded, readable projection only.
    """
    for row in outcomes:
        body = {
            "driver": _ci.DRIVER,
            "kind": "ci_request_outcome",
            "summary": f"CI workflow outcome: {row['outcome']}",
            "publication_id": publication,
            "sha": sha,
            "request_id": row["request_id"],
            "workflow": row["workflow"],
            "attempt": row["attempt"],
            "outcome": row["outcome"],
        }
        if row["outcome"] == "run":
            body["run_id"] = row["run"]["run_id"]
        elif row["outcome"] == "not_dispatched":
            body["reason_code"] = row["reason_code"]
        identity = digest(canonical(body))[:32]
        host_drivers.report(context.config, context.project, _ci.DRIVER, body, id=identity)


def _covered_waits(context, raw, receipt, request_id):
    """Validate the covered work items and the CI waits they carry.

    Each covered item names the revision it is covered at and the checks
    whose result settles it. The wait is pinned to the published receipt,
    so it observes exactly that commit, and the holder of the item keeps
    the completion decision. Bounds: at most 16 items, at most 64 checks
    each, 2 KiB of decisions and 6 KiB including the receipt pins.
    """
    if raw is None:
        return []
    if not isinstance(raw, list) or len(raw) > MAX_COVERED_ITEMS:
        raise Denied(f"A CI request covers at most {MAX_COVERED_ITEMS} work items")
    from mizu_development.ci_waits import _check_names
    records = []
    seen = set()
    for entry in raw:
        item_id = entry["id"]
        if item_id in seen:
            raise Denied("Duplicate covered work item")
        seen.add(item_id)
        _check_names(entry["checks"])
        records.append({"id": item_id, "rev": entry["rev"], "checks": sorted(entry["checks"]),
                        "kind": "ci", "publication_id": receipt["publication_id"],
                        "branch": receipt["branch"], "sha": receipt["published_sha"]})
    check_coverage_size(records)
    return _bind_coverage(records, request_id, receipt)


def _bind_coverage(records, request_id, receipt):
    """Bind validated new or replayed decisions to the already-read receipt."""
    waits = []
    for record in records:
        if (record["publication_id"] != receipt["publication_id"] or record["branch"] != receipt["branch"]
                or record["sha"] != receipt["published_sha"]):
            raise Denied("CI coverage differs from its publication receipt")
        value = {"kind": "ci", "publication_id": receipt["publication_id"],
                 "checks": record["checks"], "request_id": request_id}
        wait = {**value, "branch": receipt["branch"], "sha": receipt["published_sha"]}
        waits.append({"id": record["id"], "rev": record["rev"], "wait": wait,
                      "input": value, "record": record})
    return waits


def _coverage_state(context, waits, identity, *, register):
    """Report the covered items' state and register the pending waits.

    A covered item that cannot take the CI wait is refused before the
    provider is called, so a bad coverage never spends a run. Once the
    run is spent the state is only reported: a holder that resumed an
    item keeps that decision, and the recorded outcome is still returned.
    """
    from .installed_tools import check_request
    from .work_history import MAX_REVISIONS

    registered, waiting, moved, refused = [], [], [], []
    reason = f"Waits for the CI request {identity}"
    for entry in waits:
        # Reconciliation can apply recorded coverage even when this caller
        # supplied none. Check the current unit's public transition contract
        # before adding the host-only request binding.
        try:
            if not (context.config.vcs.get("poll_enabled") and context.config.vcs.get("command")
                    and context.config.vcs.get("wait_driver")):
                raise Denied("Covering work items requires automatic VCS polling and a host wait driver")
            if entry["rev"] >= MAX_REVISIONS:
                raise Denied("Covered work item cannot append a wait revision")
            check_request(context, "work_items_transition", {
                "id": entry["id"], "expected_rev": entry["rev"], "status": "blocked", "reason": reason,
                "wait": {k: v for k, v in entry["input"].items() if k != "request_id"}})
        except Denied:
            if not register:
                raise
            refused.append(entry["id"])
            continue
        item = context.project.work_items.get(entry["id"])
        if item["status"] == "blocked" and item.get("wait") == entry["wait"]:
            # Already registered: the item's revision moved with the wait.
            waiting.append(entry["id"])
            continue
        if item["status"] in lifecycle.TERMINALS or item["status"] == "blocked":
            # A finished item takes no wait, and a blocked item carries
            # another wait that only its holder may replace.
            refused.append(entry["id"])
            if not register:
                raise Denied(f"Covered work item {entry['id']} cannot take the CI wait")
            continue
        if item["rev"] != entry["rev"]:
            moved.append(entry["id"])
            if not register:
                raise Denied(f"Covered work item {entry['id']} changed; "
                             "re-read it before registering the wait")
            continue
        if register:
            context.project.work_items.transition(
                entry["id"], expected_rev=entry["rev"], status="blocked",
                actor=context.role.name, wait=entry["input"],
                reason=reason)
            registered.append(entry["id"])
    return {"registered": registered, "waiting": waiting,
            "moved": moved, "refused": refused, "not_applied": []}
