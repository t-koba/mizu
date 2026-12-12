"""Exact-publication CI requests and their covered work-item waits."""
from __future__ import annotations

from . import vcs as _vcs
from .ci_requests import CiRequests, request_id as ci_request_id
from .errors import Denied, LimitExceeded
from .fs import canonical, now, write_json
from .publication import Publication

#: Bounded serialized size of the work items a CI request covers.
MAX_COVERED_BYTES = 2048


class ContextVcsRequestToolsMixin:
    def _op_vcs_request(self, args: dict) -> dict:
        receipt = Publication.read_receipt(self.project.root, args["publication_id"])
        publication, sha = receipt["publication_id"], receipt["published_sha"]
        _vcs.validate_ci_request(sha, args["workflows"])
        workflows = sorted(args["workflows"])
        attempt = args.get("attempt", 1)
        batch = ci_request_id(publication, sha, workflows, attempt)
        requests = CiRequests(self.project.root, self.config.ci_requests)
        journal, invalid = requests._reserve_read(publication)
        if invalid:
            raise Denied("Invalid CI request reservation journal")
        covered = self._covered_waits(args.get("covered"), receipt)

        def coverage(record, owner, has_runs):
            if not has_runs:
                return {"registered": [], "waiting": [], "moved": [], "refused": [],
                        "not_applied": [entry["id"] for entry in covered]}
            state = self._coverage_state(self._recorded_coverage(record), owner, register=True)
            recorded = {entry["id"] for entry in record.get("covered", [])}
            state["not_applied"] = [entry["id"] for entry in covered if entry["id"] not in recorded]
            return state

        def activity(marker, record=None, *, existing_only=False):
            self.record_ci_request(
                marker["request_id"], marker["dispatched_at"][:10], marker["workflows"],
                [entry["id"] for entry in marker.get("covered", [])],
                state=("unresolved" if record is None else
                       "resolved" if record["runs"] else "not_dispatched"),
                attempt=attempt, reason_code=None if record is None else record.get("reason_code"),
                possibly_duplicate_spend=marker.get("possibly_duplicate_spend", False),
                existing_only=existing_only)

        def dispatch_activity(markers):
            for marker in markers:
                activity(marker)

        if len(workflows) > 1:
            # Resolved old batches replay as-is. An unresolved legacy batch is
            # observed through its original batch request_id (repeated once
            # per workflow) via observation-only reconcile_runs; the adapter
            # sees only the old batch id and no dispatch occurs. Each
            # validated run or not_dispatched is then materialized as a
            # singleton proof digest-bound to the immutable legacy marker
            # (and any legacy outcome/resolution that affects interpretation).
            # The old marker is never rewritten and the batch stays unresolved
            # as an aggregate. Missing, unknown or corrupt results stay
            # unresolved; only a workflow whose singleton proof is
            # not_dispatched may be retried, alone, at the next attempt.
            batch_marker = requests.dispatched(batch)
            if batch_marker is not None:
                batch_outcome = requests.outcome(batch)
                if batch_outcome is not None:
                    return {**batch_outcome, "replayed": True,
                            "coverage": coverage(batch_outcome, batch, bool(batch_outcome["runs"]))}
                if (sorted(batch_marker.get("workflows", [])) != workflows
                        or batch_marker.get("attempt", 1) != attempt):
                    raise Denied("Replay recorded CI workflow attempts separately from other workflows")
                singleton_ids = {workflow: ci_request_id(publication, sha, [workflow], attempt)
                                 for workflow in workflows}
                singleton_markers: dict = {}
                singleton_records: dict = {}
                for workflow in workflows:
                    identity = singleton_ids[workflow]
                    singleton_records[identity] = requests.outcome(identity)
                    marker = requests.dispatched(identity)
                    if marker is not None:
                        singleton_markers[identity] = marker
                # A crash between per-workflow singleton writes leaves a partial
                # prefix with no outcomes; it is recoverable because the
                # singletons are deterministic from the immutable legacy marker
                # and reconcile never spends. Existing proofs must still share
                # the same batch owner; any other overlap stays refused.
                if singleton_markers:
                    owners = {marker.get("batch_id", identity)
                              for identity, marker in singleton_markers.items()}
                    if len(owners) != 1 or next(iter(owners)) != batch:
                        raise Denied("Replay recorded CI workflow attempts separately from other workflows")
                if singleton_records and all(record is not None for record in singleton_records.values()):
                    # Every workflow already has a digest-bound proof; no adapter call.
                    outcomes, runs, times = [], [], []
                    for workflow in workflows:
                        identity = singleton_ids[workflow]
                        record = singleton_records[identity]
                        runs.extend(record["runs"])
                        if record["runs"]:
                            row = {"workflow": workflow, "request_id": identity,
                                   "attempt": attempt, "outcome": "run",
                                   "run": record["runs"][0]}
                        else:
                            row = {"workflow": workflow, "request_id": identity,
                                   "attempt": attempt,
                                   **{key: record[key] for key in ("outcome", "reason_code", "diagnostic")
                                      if key in record}}
                            if not row.get("outcome"):
                                row["outcome"] = "not_dispatched"
                        if singleton_markers[identity].get("possibly_duplicate_spend"):
                            row = {**row, "possibly_duplicate_spend": True}
                        outcomes.append(row)
                        times.append(record["requested_at"])
                    source = next((record for record in singleton_records.values() if record["runs"]),
                                  next(iter(singleton_markers.values())))
                    result = {"request_id": batch, "publication_id": publication, "sha": sha,
                              "workflows": workflows, "attempt": attempt, "outcomes": outcomes,
                              "runs": runs, "covered": source.get("covered", [])}
                    if times:
                        result["requested_at"] = max(times)
                    if any(row.get("possibly_duplicate_spend") for row in outcomes):
                        result["possibly_duplicate_spend"] = True
                    if all(row["outcome"] == "not_dispatched" for row in outcomes):
                        result["outcome"] = "not_dispatched"
                        if len(outcomes) == 1:
                            result.update({key: outcomes[0][key] for key in ("reason_code", "diagnostic")
                                           if key in outcomes[0]})
                    return {**result, "replayed": True,
                            "coverage": coverage(source, batch, bool(runs))}
                # Observe only the still-unresolved workflows through the old batch id.
                legacy_pending = [{"workflow": workflow, "request_id": batch, "attempt": attempt}
                                  for workflow in workflows
                                  if singleton_records.get(singleton_ids[workflow]) is None]
                # An exact replay with no stored proofs observes every workflow;
                # a follow-up observes only its unresolved siblings, never resending resolved runs.
                if not legacy_pending:
                    legacy_pending = [{"workflow": workflow, "request_id": batch, "attempt": attempt}
                                      for workflow in workflows]
                legacy_response = _vcs.reconcile_runs_via(
                    self.config.vcs, publication, sha, legacy_pending,
                    cancel=self.tools_cancelled)
                # The writer links each new proof to the bytes it just validated.
                requests.migrate_legacy_batch(batch)
                for workflow in workflows:
                    identity = singleton_ids[workflow]
                    if identity not in singleton_markers:
                        singleton_markers[identity] = requests.dispatched(identity)
                    if singleton_records.get(identity) is None:
                        try:
                            singleton_records[identity] = requests.outcome(identity)
                        except Denied:
                            # A binding failure stays unresolved; fail closed below.
                            singleton_records[identity] = None
                observed: dict = {}
                requested_at = now() if legacy_response else None
                for req, row in zip(legacy_pending, legacy_response):
                    workflow = req["workflow"]
                    identity = singleton_ids[workflow]
                    observed[identity] = row
                    if row["outcome"] == "unknown":
                        continue
                    marker = singleton_markers[identity]
                    record = {key: value for key, value in marker.items() if key != "dispatched_at"}
                    record.update(requested_at=requested_at,
                                  runs=[row["run"]] if "run" in row else [])
                    if row["outcome"] == "not_dispatched":
                        record.update({key: row[key] for key in ("outcome", "reason_code", "diagnostic")
                                       if key in row})
                    try:
                        requests.resolve(identity, record)
                    except LimitExceeded:
                        observed.pop(identity, None)
                        continue
                    singleton_records[identity] = record
                    activity(marker, record, existing_only=True)
                outcomes, runs, times = [], [], []
                for workflow in workflows:
                    identity = singleton_ids[workflow]
                    record = singleton_records.get(identity)
                    call = {"workflow": workflow, "request_id": identity, "attempt": attempt}
                    if record is None:
                        legacy_row = observed.get(identity, {"outcome": "unknown"})
                        # Adapter rows echo the old batch id; proofs are keyed by singleton id.
                        row = {**call, "outcome": legacy_row.get("outcome", "unknown")}
                        if "diagnostic" in legacy_row:
                            row["diagnostic"] = legacy_row["diagnostic"]
                    elif record["runs"]:
                        runs.extend(record["runs"])
                        row = {**call, "outcome": "run", "run": record["runs"][0]}
                    else:
                        row = {**call, **{key: record[key] for key in ("outcome", "reason_code", "diagnostic")
                                          if key in record}}
                    if record is not None:
                        times.append(record["requested_at"])
                    if singleton_markers[identity].get("possibly_duplicate_spend"):
                        row = {**row, "possibly_duplicate_spend": True}
                    outcomes.append(row)
                source = next((record for record in singleton_records.values() if record and record["runs"]),
                              next(iter(singleton_markers.values())))
                result = {"request_id": batch, "publication_id": publication, "sha": sha,
                          "workflows": workflows, "attempt": attempt, "outcomes": outcomes,
                          "runs": runs, "covered": source.get("covered", [])}
                if times:
                    result["requested_at"] = max(times)
                if any(row.get("possibly_duplicate_spend") for row in outcomes):
                    result["possibly_duplicate_spend"] = True
                if all(row["outcome"] == "not_dispatched" for row in outcomes):
                    result["outcome"] = "not_dispatched"
                    if len(outcomes) == 1:
                        result.update({key: outcomes[0][key] for key in ("reason_code", "diagnostic")
                                       if key in outcomes[0]})
                if legacy_response:
                    evidence_id, evidence = self._new_invocation_evidence("vcs-request")
                    write_json(self.run_dir / evidence,
                               {**result, "trust": "external-untrusted", "evidence_id": evidence_id})
                return {**result, "replayed": True,
                        "coverage": coverage(source, batch, bool(runs))}

        calls = [{"workflow": workflow, "attempt": attempt,
                  "request_id": ci_request_id(publication, sha, [workflow], attempt)}
                 for workflow in workflows]
        markers, records = {}, {}
        for call in calls:
            identity = call["request_id"]
            records[identity] = requests.outcome(identity)
            marker = requests.dispatched(identity)
            if marker is not None:
                markers[identity] = marker

        def _build_template():
            dispatched_at = now()
            covered_records = [entry["record"] for entry in covered]
            template: dict = {}
            for call in calls:
                workflow, identity = call["workflow"], call["request_id"]
                if attempt > 1:
                    requests.require_all_prior_not_dispatched(
                        publication, sha, workflow, attempt)
                marker = {"request_id": identity, "publication_id": publication, "sha": sha,
                          "workflows": [workflow], "dispatched_at": dispatched_at, "attempt": attempt,
                          "covered": covered_records}
                if len(calls) > 1:
                    marker["batch_id"] = batch
                if requests.prior_spend_possible(publication, sha, workflow, attempt):
                    marker["possibly_duplicate_spend"] = True
                template[identity] = marker
            return template

        replayed = bool(markers)
        uncommitted = journal is not None and journal["batch"] == batch
        if replayed:
            owners = {marker.get("batch_id", identity) for identity, marker in markers.items()}
            if len(markers) == len(calls) and len(owners) == 1 and not uncommitted:
                owner, = owners
                pending = [call for call in calls if records[call["request_id"]] is None]
                response = (_vcs.reconcile_runs_via(self.config.vcs, publication, sha, pending,
                                                    cancel=self.tools_cancelled) if pending else [])
            else:
                # A crash between per-workflow writes leaves a partial prefix
                # plus an uncommitted journal. The journal proves the adapter
                # was never invoked, so an exact replay may complete the same
                # set and dispatch once. Any recorded outcome or
                # corrupt/ambiguous evidence refuses spend.
                if any(records[identity] is not None for identity in markers):
                    raise Denied("Replay recorded CI workflow attempts separately from other workflows")
                template = _build_template()
                self._coverage_state(covered, batch, register=False)
                recovered = requests.recover_uncommitted(
                    batch, list(template.values()), before_commit=dispatch_activity)
                markers = {marker["request_id"]: marker for marker in recovered}
                for identity in [call["request_id"] for call in calls]:
                    if identity not in records:
                        records[identity] = None
                owner = batch
                replayed = False
                response = _vcs.request_runs_via(
                    self.config.vcs, publication, sha, calls, cancel=self.tools_cancelled)
        else:
            template = _build_template()
            if journal is not None:
                # A matching pre-adapter intent completes the same set; a
                # different batch was rejected before this point.
                self._coverage_state(covered, batch, register=False)
                recovered = requests.recover_uncommitted(
                    batch, list(template.values()), before_commit=dispatch_activity)
                markers = {marker["request_id"]: marker for marker in recovered}
                owner = batch
                replayed = False
                response = _vcs.request_runs_via(
                    self.config.vcs, publication, sha, calls, cancel=self.tools_cancelled)
            else:
                owner = batch
                for identity, marker in template.items():
                    markers[identity] = marker
                self._coverage_state(covered, owner, register=False)

                def before_invoke():
                    requests.mark_workflows(list(markers.values()),
                                            before_commit=dispatch_activity)

                response = _vcs.request_runs_via(self.config.vcs, publication, sha, calls,
                                                 cancel=self.tools_cancelled, before_invoke=before_invoke)

        observed = {}
        requested_at = now() if response else None
        for row in response:
            identity = row["request_id"]
            observed[identity] = row
            if row["outcome"] == "unknown":
                continue  # The marker durably represents the unresolved attempt.
            marker = markers[identity]
            record = {key: value for key, value in marker.items() if key != "dispatched_at"}
            record.update(requested_at=requested_at, runs=[row["run"]] if "run" in row else [])
            if row["outcome"] == "not_dispatched":
                record.update({key: row[key] for key in ("outcome", "reason_code", "diagnostic")
                               if key in row})
            try:
                requests.resolve(identity, record)
            except LimitExceeded:
                # An over-budget outcome is unknown; still retain its siblings.
                observed.pop(identity)
                continue
            records[identity] = record
            activity(marker, record, existing_only=replayed)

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
            if markers[identity].get("possibly_duplicate_spend"):
                row = {**row, "possibly_duplicate_spend": True}
            outcomes.append(row)
        # Coverage is recorded identically on every sibling; only a validated
        # run can apply it, and the wait still names the full requested check set.
        source = next((record for record in records.values() if record and record["runs"]),
                      next(iter(markers.values())))
        result = {"request_id": batch, "publication_id": publication, "sha": sha,
                  "workflows": workflows, "attempt": attempt, "outcomes": outcomes,
                  "runs": runs, "covered": source.get("covered", [])}
        if times:
            result["requested_at"] = max(times)
        if any(row.get("possibly_duplicate_spend") for row in outcomes):
            result["possibly_duplicate_spend"] = True
        if all(row["outcome"] == "not_dispatched" for row in outcomes):
            result["outcome"] = "not_dispatched"
            if len(outcomes) == 1:
                result.update({key: outcomes[0][key] for key in ("reason_code", "diagnostic")
                               if key in outcomes[0]})
        if response:
            evidence_id, evidence = self._new_invocation_evidence("vcs-request")
            write_json(self.run_dir / evidence,
                       {**result, "trust": "external-untrusted", "evidence_id": evidence_id})
        return {**result, "replayed": replayed, "coverage": coverage(source, owner, bool(runs))}

    def _covered_waits(self, raw, receipt):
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
        if raw and not (self.config.vcs.get("poll_enabled") and self.config.vcs.get("command")):
            raise Denied("Covering work items requires automatic VCS polling and an adapter")
        from .ci_waits import normalize as normalize_ci_wait
        waits = []
        seen = set()
        for entry in raw:
            item_id = entry["id"]
            if item_id in seen:
                raise Denied("Duplicate covered work item")
            seen.add(item_id)
            request_wait = {"kind": "ci", "publication_id": receipt["publication_id"],
                            "checks": entry["checks"]}
            wait = normalize_ci_wait(self.project.root, request_wait)
            waits.append({"id": item_id, "rev": entry["rev"], "wait": wait,
                          "input": request_wait,
                          "record": {"id": item_id, "rev": entry["rev"], **wait}})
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
            if item["status"] in ("done", "dropped") or item["status"] == "blocked":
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
            self.project.work_items.require_native_writer()
        return {"registered": registered, "waiting": waiting,
                "moved": moved, "refused": refused, "not_applied": []}

    def _recorded_coverage(self, recorded):
        """The waits a recorded request covered, rebuilt from its own record."""
        waits = []
        for entry in recorded.get("covered", []):
            wait = {key: entry[key]
                    for key in ("kind", "publication_id", "branch", "sha", "checks")}
            waits.append({"id": entry["id"], "rev": entry["rev"], "wait": wait,
                          "input": {"kind": "ci", "publication_id": wait["publication_id"],
                                    "checks": wait["checks"]}})
        return waits
