"""Exact-publication CI requests and their covered work-item waits."""
from __future__ import annotations

from datetime import datetime, timezone
from functools import partial

from mizu_development import ci_dispatch as _ci
from mizu import host_drivers
from mizu_development.ci_conclusions import consume_for_roles, register_pending
from mizu_development.ci_requests import (CiRequests, coverage_decisions, member_id,
                                          request_id as ci_request_id)
from mizu.errors import Denied, LimitExceeded
from mizu.fs import canonical, digest, write_json
from mizu_development import lifecycle
from mizu_development.publication import Publication


# Detail window in the run record; the durable dispatch ledger is independent.
RUN_REQUEST_DETAILS = 16


def now():
    """CI request timestamps retain sub-second order for retry audit."""
    return datetime.now(timezone.utc).isoformat()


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


def _retry_after_unresolved(requests, publication_id, sha, markers):
    """Describe earlier attempts that were unresolved when these were marked."""
    if not markers:
        return []
    try:
        rows = requests.indexed_dispatches(publication_id)
        result = []
        for marker in markers.values():
            workflow, attempt = marker["workflows"][0], marker["attempt"]
            if attempt == 1:
                continue
            started = datetime.fromisoformat(marker["dispatched_at"])
            if started.tzinfo is None:
                return []
            prior = []
            for identity, row in rows.items():
                if (row["sha"] != sha or workflow not in row["workflows"]
                        or row["attempt"] >= attempt):
                    continue
                outcome = requests.outcome(identity)
                if outcome is None:
                    unresolved_at_mark = True
                else:
                    recorded = datetime.fromisoformat(outcome["requested_at"])
                    unresolved_at_mark = recorded.tzinfo is not None and recorded >= started
                if unresolved_at_mark:
                    prior.append({"request_id": identity, "attempt": row["attempt"]})
            if prior:
                result.append({"request_id": marker["request_id"], "workflow": workflow,
                               "attempt": attempt,
                               "prior_attempts": sorted(prior, key=lambda row: (row["attempt"],
                                                                                 row["request_id"]))})
        return result
    except (Denied, LimitExceeded, OSError, ValueError, TypeError, KeyError, OverflowError):
        # The ledger remains authoritative; omit only this descriptive result
        # rather than failing a request after its provider outcome is recorded.
        return []


def _request_publication(context, publication_id: str, args: dict) -> dict:
    from .ci_waits import bind_coverage

    receipt = Publication.read_receipt(context.project.root, publication_id)
    publication, sha = receipt["publication_id"], receipt["published_sha"]
    _ci.validate_ci_request(sha, args["workflows"])
    driver = _ci.dispatch_driver(context.config)
    invoke = partial(host_drivers.invoke, context.config, _ci.DRIVER)
    workflows = sorted(args["workflows"])
    attempt = args.get("attempt", 1)
    batch = ci_request_id(publication, sha, workflows, attempt)
    requests = CiRequests(context.project.root, context.config.ci_requests,
                          allow_unresolved_retry=context.config.vcs.get("ci_retry_unresolved", False))
    target = {"kind": "ci", "publication_id": publication, "branch": receipt["branch"], "sha": sha}
    covered = [{**target, "id": row["id"], "rev": row["rev"], "checks": sorted(row["checks"])}
               for row in args.get("covered", [])]
    requested = bind_coverage(covered, {**target, "request_id": batch})

    def coverage(record, owner, has_runs):
        if not has_runs:
            return {"registered": [], "waiting": [], "moved": [], "refused": [],
                    "not_applied": [entry["id"] for entry in covered]}
        waits = bind_coverage(record["covered"], {**target, "request_id": owner})
        state = _coverage_state(context, waits, register=True)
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
        # Preserve sub-second ordering so retry audit can distinguish a late
        # predecessor outcome from one that was already settled.
        dispatched_at = now()
        template: dict = {}
        for call in calls:
            workflow, identity = call["workflow"], call["request_id"]
            # Give an early refusal before driver invocation; the ledger repeats
            # this exact policy check while holding its reservation lock.
            if attempt > 1 and pending_batch is None:
                requests.require_prior_attempts_for_retry(
                    publication, sha, workflow, attempt, rows=rows,
                    allow_unresolved=requests.allow_unresolved_retry)
            marker = {"request_id": identity, "publication_id": publication, "sha": sha,
                      "workflows": [workflow], "dispatched_at": dispatched_at, "attempt": attempt,
                      "covered": covered}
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
        _coverage_state(context, requested, register=False)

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
        record.update(requested_at=now(),
                        runs=[row["run"]] if "run" in row else [])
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
    retry_history = _retry_after_unresolved(requests, publication, sha, markers)
    if retry_history:
        result["retry_after_unresolved"] = retry_history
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


def _coverage_state(context, waits, *, register):
    """Report the covered items' state and register the pending waits.

    A covered item that cannot take the CI wait is refused before the
    provider is called, so a bad coverage never spends a run. Once the
    run is spent the state is only reported: a holder that resumed an
    item keeps that decision, and the recorded outcome is still returned.
    """
    from .installed_tools import check_request

    registered, waiting, moved, refused = [], [], [], []
    for entry, wait in waits:
        identity = wait["request_id"]
        reason = f"Waits for the CI request {identity}"
        decision = {key: wait[key] for key in ("kind", "publication_id", "checks")}
        # Reconciliation can apply recorded coverage even when this caller
        # supplied none. Check the current unit's public transition contract
        # before adding the host-only request binding.
        try:
            if not (context.config.vcs.get("poll_enabled") and context.config.vcs.get("command")
                    and context.config.vcs.get("wait_driver")):
                raise Denied("Covering work items requires automatic VCS polling and a host wait driver")
            check_request(context, "work_items_transition", {
                "id": entry["id"], "expected_rev": entry["rev"], "status": "blocked", "reason": reason,
                "wait": decision})
        except Denied:
            if not register:
                raise
            refused.append(entry["id"])
            continue
        item = context.project.work_items.get(entry["id"])
        if (register and item["status"] == "blocked" and item["rev"] == entry["rev"] + 1
                and item.get("wait") == wait):
            # Already registered: the item's revision moved with the wait.
            waiting.append(entry["id"])
            continue
        if (item["status"] in lifecycle.TERMINALS or item["status"] == "blocked"
                or lifecycle.held_open_by_other(item, context.role.name)):
            # Automatic reopening may reserve an open item for its holder.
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
                actor=context.role.name, wait={**decision, "request_id": identity},
                reason=reason)
            registered.append(entry["id"])
    return {"registered": registered, "waiting": waiting,
            "moved": moved, "refused": refused, "not_applied": []}
