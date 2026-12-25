"""Exact-publication CI requests and their covered work-item waits."""
from __future__ import annotations

from mizu_development import ci_dispatch as _ci
from . import host_drivers
from mizu_development.ci_conclusions import consume_pending, note_pending, read_pending
from mizu_development.ci_requests import (MAX_COVERED_BYTES, CiRequests, member_id,
                          request_id as ci_request_id)
from .errors import Denied, LimitExceeded
from .fs import canonical, digest, now, write_json
from mizu_development import lifecycle
from .publication import Publication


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


def _driver_invoke(config, request, *, cancel=lambda: False, before_invoke=None):
    """Invoke the configured host-only CI driver."""
    return host_drivers.invoke(config, "ci_dispatch", request, cancel=cancel,
                               before_invoke=before_invoke)


def _reconcile(config, publication, sha, pending, cancel):
    """Query actual provider keys; return results under durable ledger IDs."""
    driver = config.drivers.get("ci_dispatch")
    return _ci.reconcile_runs_via(
        driver, publication, sha, pending,
        invoke=lambda request, **kwargs: _driver_invoke(config, request, **kwargs),
        cancel=cancel)


class ContextVcsRequestToolsMixin:
    def _publication_for_snapshot(self, snapshot_id: str) -> str:
        """The one recorded publication of a snapshot's code, or refuse.

        A role already knows the snapshot it works under, so naming it avoids
        copying a receipt identity out of a listing. Ambiguity is refused
        rather than guessed: the caller can still name the exact publication.
        """
        snapshot = self.project.snapshots.get(snapshot_id)
        page = Publication.list_receipts(
            self.project.root, code_digest=snapshot["code_digest"], limit=1,
            strict=True, policy=self.config.publication_evidence)
        if page["total"] != 1 or page["scan_stopped"] or len(page["publications"]) != 1:
            raise Denied("Snapshot has no unique recorded publication; pass publication_id")
        return page["publications"][0]["publication_id"]

    def _latest_publication(self, branch: str) -> dict | None:
        """The newest recorded publication of a branch, for a refused request.

        A caller whose exact publication is no longer the remote head can
        retry on the current one without another status read. This is
        recorded evidence only: nothing is dispatched from it.
        """
        page = Publication.list_receipts(
            self.project.root, branch=branch, limit=1,
            policy=self.config.publication_evidence)
        rows = page["publications"]
        if not rows:
            return None
        return {key: rows[0][key] for key in ("publication_id", "published_sha", "snapshot_id")
                if key in rows[0]}

    def _op_vcs_request(self, args: dict) -> dict:
        publication_id = args.get("publication_id")
        branch = args.get("branch")
        if branch is not None:
            if publication_id is not None or args.get("snapshot_id") is not None:
                raise Denied("vcs_request takes a branch, a publication_id or a snapshot_id, not several")
            head = self._latest_publication(branch)
            if head is None:
                raise Denied("No recorded publication on the branch")
            result = self._request_publication(head["publication_id"], args)
            latest = result.get("latest_publication")
            if (latest is not None and latest["publication_id"] != head["publication_id"]
                    and any(row.get("reason_code") == "pre_dispatch_refusal"
                            for row in result["outcomes"])):
                # The head moved between resolution and dispatch: retry once on
                # the current head. The refused attempt stays durably recorded.
                result = self._request_publication(latest["publication_id"], args)
            return result
        if args.get("snapshot_id") is not None:
            if publication_id is not None:
                raise Denied("vcs_request takes a publication_id or a snapshot_id, not both")
            publication_id = self._publication_for_snapshot(args["snapshot_id"])
        if publication_id is None:
            raise Denied("vcs_request needs a branch, a publication_id or a snapshot_id")
        return self._request_publication(publication_id, args)

    def _request_publication(self, publication_id: str, args: dict) -> dict:
        receipt = Publication.read_receipt(self.project.root, publication_id)
        publication, sha = receipt["publication_id"], receipt["published_sha"]
        _ci.validate_ci_request(sha, args["workflows"])
        workflows = sorted(args["workflows"])
        attempt = args.get("attempt", 1)
        batch = ci_request_id(publication, sha, workflows, attempt)
        requests = CiRequests(self.project.root, self.config.ci_requests)
        covered = self._covered_waits(args.get("covered"), receipt, batch)

        def coverage(record, owner, has_runs):
            if not has_runs:
                return {"registered": [], "waiting": [], "moved": [], "refused": [],
                        "not_applied": [entry["id"] for entry in covered]}
            state = self._coverage_state(self._recorded_coverage(record, owner), owner, register=True)
            recorded = {entry["id"] for entry in record["covered"]}
            state["not_applied"] = [entry["id"] for entry in covered if entry["id"] not in recorded]
            return state

        def activity(marker, record=None, *, existing_only=False):
            self.record_ci_request(
                marker["request_id"], marker["dispatched_at"][:10], marker["workflows"],
                [entry["id"] for entry in marker["covered"]],
                state=("unresolved" if record is None else
                       "resolved" if record["runs"] else "not_dispatched"),
                attempt=attempt, reason_code=None if record is None else record.get("reason_code"),
                existing_only=existing_only)

        def dispatch_activity(markers):
            # Bind each identity before the reservation permits provider spend;
            # a recovery preserves any requester already registered for it.
            pending = {name: set(read_pending(self.project, name))
                       for name in self.config.roles}
            registrations = {}
            for marker in markers:
                identity = marker["request_id"]
                owners = [name for name, identities in pending.items() if identity in identities]
                if len(owners) > 1:
                    raise Denied("CI conclusion requester is ambiguous")
                owner = owners[0] if owners else self.role.name
                if identity not in pending.get(owner, set()):
                    registrations.setdefault(owner, []).append(identity)
                    pending.setdefault(owner, set()).add(identity)
            for owner, identities in registrations.items():
                if not note_pending(self.project, owner, identities):
                    raise Denied("Cannot persist CI conclusion requester before dispatch")
            for marker in markers:
                activity(marker)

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
            response = (_reconcile(self.config, publication, sha, pending,
                                   self.tools_cancelled) if pending else [])
        else:
            markers = _build_template()
            self._coverage_state(covered, owner, register=False)

            def before_invoke():
                template = list(markers.values())
                if pending_batch is None:
                    requests.mark_workflows(template, before_commit=dispatch_activity)
                else:
                    recovered = requests.recover_uncommitted(batch, template, before_commit=dispatch_activity)
                    markers.update((marker["request_id"], marker) for marker in recovered)

            driver = self.config.drivers.get("ci_dispatch")
            response = _ci.request_runs_via(
                driver, publication, sha, calls,
                invoke=lambda request, **kwargs: _driver_invoke(self.config, request, **kwargs),
                cancel=self.tools_cancelled, before_invoke=before_invoke)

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
            activity(marker, record, existing_only=replayed)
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
        if not_dispatched:
            for role_name in self.config.roles:
                consume_pending(self.project, role_name, not_dispatched)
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
            result["latest_publication"] = self._latest_publication(receipt["branch"])
        self._record_ci_outcomes(outcomes, publication, sha)
        if response:
            evidence_id, evidence = self._new_invocation_evidence("vcs-request")
            write_json(self.run_dir / evidence,
                       {**result, "trust": "external-untrusted", "evidence_id": evidence_id})
        return {**result, "replayed": replayed, "coverage": coverage(source, owner, bool(runs))}

    def _record_ci_outcomes(self, outcomes, publication, sha):
        """Expose normalized outcomes as idempotent queue projections.

        The file-backed CiRequests ledger remains authoritative for retry and
        wait decisions. Queue facts are a bounded, readable projection only.
        """
        for row in outcomes:
            body = {
                "driver": "ci_dispatch",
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
            host_drivers.report(self.config, self.project, "ci_dispatch", body, id=identity)

    def _covered_waits(self, raw, receipt, request_id):
        """Validate the covered work items and the CI waits they carry.

        Each covered item names the revision it is covered at and the checks
        whose result settles it. The wait is pinned to the published receipt,
        so it observes exactly that commit, and the holder of the item keeps
        the completion decision. Bounds: at most 16 items, at most 64 checks
        each, and at most 2048 UTF-8 bytes of covered records.
        """
        if raw is None:
            return []
        if not isinstance(raw, list) or len(raw) > 16:
            raise Denied("A CI request covers at most 16 work items")
        if raw and "work_items_transition" not in set(self.role.capabilities):
            raise Denied("Covering work items requires the work-item capability")
        if raw and not (self.config.vcs.get("poll_enabled") and self.config.vcs.get("command")
                        and self.config.vcs.get("wait_driver")):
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
            wait = normalize_ci_wait(self.project.root, request_wait)
            covered_record = {"id": item_id, "rev": entry["rev"],
                              **{key: wait[key] for key in
                                 ("kind", "publication_id", "branch", "sha", "checks")}}
            waits.append({"id": item_id, "rev": entry["rev"], "wait": wait,
                          "input": request_wait, "record": covered_record})
        if len(canonical([entry["record"] for entry in waits])) > MAX_COVERED_BYTES:
            raise Denied("The covered work-item set exceeds 2048 UTF-8 bytes")
        return waits

    def _coverage_state(self, waits, identity, *, register):
        """Report the covered items' state and register the pending waits.

        A covered item that cannot take the CI wait is refused before the
        provider is called, so a bad coverage never spends a run. Once the
        run is spent the state is only reported: a holder that resumed an
        item keeps that decision, and the recorded outcome is still returned.
        """
        registered, waiting, moved, refused = [], [], [], []
        for entry in waits:
            item = self.project.work_items.get(entry["id"])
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
                self.project.work_items.transition(
                    entry["id"], expected_rev=entry["rev"], status="blocked",
                    actor=self.role.name, wait=entry["input"],
                    reason=f"Waits for the CI request {identity}")
                registered.append(entry["id"])
        if not register and len(waiting) < len(waits):
            # Refuse before spending a run. Transition checks again under records.lock.
            self.project.work_items.require_writes_allowed()
        return {"registered": registered, "waiting": waiting,
                "moved": moved, "refused": refused, "not_applied": []}

    def _recorded_coverage(self, recorded, request_id):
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
