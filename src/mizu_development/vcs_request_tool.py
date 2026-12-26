"""Exact-publication CI requests and their covered work-item waits."""
from __future__ import annotations

from functools import partial

from mizu_development import ci_dispatch as _ci
from mizu import host_drivers
from mizu_development.ci_conclusions import consume_for_roles, register_pending
from mizu_development.ci_requests import (MAX_COVERED_BYTES, MAX_COVERED_ITEMS, CiRequests, member_id,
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
    page = Publication.list_receipts(
        context.project.root, code_digest=snapshot["code_digest"], limit=1,
        strict=True, policy=context.config.publication_evidence)
    if page["total"] != 1 or page["scan_stopped"] or len(page["publications"]) != 1:
        raise Denied("Snapshot has no unique recorded publication; pass publication_id")
    return page["publications"][0]["publication_id"]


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
        state = _coverage_state(context, _recorded_coverage(record, owner), owner, register=True)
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
              "runs": runs, "covered": source["covered"]}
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
    each, and at most 2048 UTF-8 bytes of covered records.
    """
    if raw is None:
        return []
    if not isinstance(raw, list) or len(raw) > MAX_COVERED_ITEMS:
        raise Denied(f"A CI request covers at most {MAX_COVERED_ITEMS} work items")
    if raw and "work_items_transition" not in set(context.role.capabilities):
        raise Denied("Covering work items requires the work-item capability")
    if raw and not (context.config.vcs.get("poll_enabled") and context.config.vcs.get("command")
                    and context.config.vcs.get("wait_driver")):
        raise Denied("Covering work items requires automatic VCS polling and a host wait driver")
    from mizu_development.ci_waits import normalize as normalize_ci_wait
    waits = []
    seen = set()
    for entry in raw:
        item_id = entry["id"]
        if item_id in seen:
            raise Denied("Duplicate covered work item")
        seen.add(item_id)
        request_wait = {"kind": "ci", "publication_id": receipt["publication_id"],
                        "checks": entry["checks"], "request_id": request_id}
        wait = normalize_ci_wait(context.project.root, request_wait)
        covered_record = {"id": item_id, "rev": entry["rev"],
                          **{key: wait[key] for key in
                             ("kind", "publication_id", "branch", "sha", "checks")}}
        waits.append({"id": item_id, "rev": entry["rev"], "wait": wait,
                      "input": request_wait, "record": covered_record})
    if len(canonical([entry["record"] for entry in waits])) > MAX_COVERED_BYTES:
        raise Denied(f"The covered work-item set exceeds {MAX_COVERED_BYTES} UTF-8 bytes")
    return waits


def _coverage_state(context, waits, identity, *, register):
    """Report the covered items' state and register the pending waits.

    A covered item that cannot take the CI wait is refused before the
    provider is called, so a bad coverage never spends a run. Once the
    run is spent the state is only reported: a holder that resumed an
    item keeps that decision, and the recorded outcome is still returned.
    """
    registered, waiting, moved, refused = [], [], [], []
    for entry in waits:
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
                reason=f"Waits for the CI request {identity}")
            registered.append(entry["id"])
    if not register and len(waiting) < len(waits):
        # Refuse before spending a run. Transition checks again under records.lock.
        context.project.work_items.require_writes_allowed()
    return {"registered": registered, "waiting": waiting,
            "moved": moved, "refused": refused, "not_applied": []}


def _recorded_coverage(recorded, request_id):
    """The waits a recorded request covered, rebuilt from its own record."""
    waits = []
    for entry in recorded["covered"]:
        wait = {key: entry[key]
                for key in ("kind", "publication_id", "branch", "sha", "checks")}
        wait["request_id"] = request_id
        waits.append({"id": entry["id"], "rev": entry["rev"], "wait": wait,
                      "input": {"kind": "ci", "publication_id": wait["publication_id"],
                                "checks": wait["checks"], "request_id": request_id}})
    return waits
