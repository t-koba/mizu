"""Pre-cutover worker action; stdin is the trusted host's driver_call envelope."""
from contextlib import nullcontext
from dataclasses import dataclass
from functools import cached_property
import hashlib
import json
from pathlib import Path
import sys
import tomllib
from types import SimpleNamespace

if __name__ == "__main__":
    if not (sys.flags.isolated and sys.flags.no_site and len(sys.argv) == 1):
        sys.exit("Use the installed isolated action command")
    HERE = Path(__file__).resolve().parent
    sys.dont_write_bytecode = True
    sys.path.extend((str(HERE.parents[1] / "src"), str(HERE)))

from mizu import acceptance, ci_waits, proposal_waits, smoke_retention, vcs
from mizu.config import load, role_policy_parts, wait_writer_roles
from mizu.errors import Denied
from mizu.fs import atomic_write, digest, identifier, lock, now, read_json
from mizu.kernel.drivers import _loads, validate_request
from mizu.kernel.queue_query import _sequence, query_queue
from mizu.kernel.queues import QueueStore, allows_authority, parse_queues
from mizu.project import ProjectSettings
from mizu.publication import Publication
from mizu.snapshot import open_store
from mizu.smoke_refs import project_record_lock, require_pairs, validate_refs
import work_records
import work_catalog as catalog
from work_code_change_resolutions import build_code_change_resolution
from work_outside_fact_resolutions import build_outside_fact_resolution
from work_object_waits import object_wait_target
from work_wait_resolutions import build_object_wait_resolution
from work_outside_fact_liveness import LIVE_AUTHORS, outside_fact_queue_supported
import work_open_requests
import work_ready
import work_view
import work_writer


def check_done(body, lookup, receipt, *, transition=None, sealed=False):
    """Reconstruct exact queue proof bytes from immutable facts, never live policy."""
    try:
        bundle = work_view.checked_completion_bundle(body, sealed=sealed and transition is None)
        source = transition if transition is not None else body
        if "delivery_schema" not in source:
            raise ValueError
        delivery = work_view.delivery_value(source)
        expected = dict(delivery_schema=1, completion_policy=bundle["completion_policy"])
        if delivery is not None:
            expected["delivery"] = delivery
        if not sealed and bundle.get("completion_evidence") is not None:
            expected["completion_evidence"] = bundle["completion_evidence"]
        expected["completion_rule"] = bundle["completion_rule"]
        if "snapshot" in body or sealed:
            sid, code = body.get("snapshot"), bundle.get("delivered_tree")
            proof = bundle.get("verification")
            if (not work_view.is_digest(sid) or not work_view.is_digest(code)
                    or not isinstance(proof, dict) or type(proof.get("passed")) is not bool
                    or proof.get("code_digest") != code):
                raise ValueError
            fact = work_writer._trusted_snapshot(lookup, sid, code, "completion")
            embedded = work_writer.passing(fact) if sealed else None
            if sealed and (not delivery or delivery["snapshot_id"] != sid or delivery["code_digest"] != code
                           or not proof["passed"] or transition is not None and embedded is None):
                raise ValueError
            if proof.get("source") == "retained_acceptance":
                rid = proof.get("receipt_id")
                if not work_view.is_digest(rid):
                    raise ValueError
                _, expected["verification_scope"] = work_writer._trusted_acceptance(receipt, rid, code, sid)
                verified = dict(source="retained_acceptance", passed=True, code_digest=code, receipt_id=rid)
                if embedded is not None and work_writer.canonical(embedded) != work_writer.canonical(verified):
                    raise ValueError
            else:
                verified = fact.get("verification")
            expected.update(delivered_tree=code, verification=verified)
        if work_writer.canonical(expected) != body["proof_bundle"].encode():
            raise ValueError
    except work_records.ConversionError as exc:
        raise ValueError(str(exc)) from exc


VCS_WAITS = ("ci", "publication_ci", proposal_waits.KIND)


def check_fact_source(store, actor, wait):
    # The selector describes a future observation, never evidence of one.
    queue = wait["queue"]
    source = store._grant(queue, "role:" + actor, write=False)
    if (not outside_fact_queue_supported(store.queues, queue)
            or LIVE_AUTHORS.isdisjoint(source.write)):
        raise ValueError
    source.fields["body"].validate(wait["observation"])


def live_reader(store, schema, actor, *, config, request, selected, vcs_wait, lookup, receipt):
    """Allow a marked import and its exact adopted object target."""
    action = request["action"]
    # Exact indexed pages arrive newest first, one complete thread at a time.
    newer = None
    sealed_tail = sealed_target = sealed_done = reopened = None
    legacy_for = None
    newer_open = False
    claim_seal = {}
    pending_native = {}

    def query(args):
        nonlocal newer, reopened, sealed_done, sealed_tail, sealed_target, newer_open
        nonlocal legacy_for
        scope = args["query"]["scope"]
        if args["queue"] != work_view.QUEUE or scope["field"] != "body.item":
            raise ValueError
        item = scope["value"]
        page = query_queue(store, actor="role:" + actor, **args)
        if "cursor" not in args:
            newer = reopened = sealed_done = sealed_tail = None
            legacy_for = None
            newer_open = False
            if item == selected:
                sealed_target = None
        for row in page["rows"]:
            body = row["message"]["body"]
            rev = body["rev"]
            if row.get("author") == "host":
                if sealed_tail:
                    # Only the row immediately beneath a direct terminal v3
                    # may be its legacy seal. Replay binds both to the events.
                    if legacy_for is not None:
                        native, legacy_for = legacy_for, None
                        if body.get("reason") == work_records.CHAIN_SEAL_REASON:
                            legacy = work_view.checked_seal(
                                dict(id=row["id"], refs=row["message"]["refs"]), body)
                            if (body["kind"] != "transition" or "native_digest" in legacy
                                    or any(legacy.get(k) != native.get(k) for k in ("last", "count", "reopens"))):
                                raise ValueError
                            continue
                    if sealed_done is not None:
                        # Native completions split the proof and delivery over
                        # two rows. Replay proves their linkage and scope.
                        if sealed_done.get("reason") == work_records.CHAIN_SEAL_REASON:
                            if (row["id"] != sealed_tail or body["kind"] != "completion"
                                    or body["status"] != "done" or "snapshot" not in body):
                                raise ValueError
                            sealed_done = body
                        elif sealed_done["kind"] == "completion":
                            if body["kind"] != "transition" or body.get("snapshot") != sealed_done["snapshot"]:
                                raise ValueError
                            check_done(sealed_done, lookup, receipt, sealed=True, transition=body)
                            sealed_done = body
                        else:
                            # A drop correction requires different verification.
                            if body["status"] not in ("doing", "blocked"):
                                raise ValueError
                            sealed_done = None
                    # Scope the exception to the selected split wait, never
                    # to an arbitrary proof bundle or an older converted wait.
                    wait = None
                    if row["id"] == sealed_tail and body["kind"] == "wait" and not newer_open:
                        wait = work_view.parsed_wait(body.get("body"), schema)
                        if (item == selected and body["status"] == "blocked" and body.get("holder") == catalog.WORKER
                                and (newer or (action == "resolve" and request["expected_event"] == sealed_tail))):
                            sealed_target = object_wait_target(wait)
                    # Replay binds the converted proof to the preceding split wait.
                    # Only adoption needs the independent retained snapshot fact.
                    # Object reopens additionally need the independent exact terminal.
                    if reopened is not None:
                        if (body["kind"] != "wait" or body["status"] != "blocked"
                                or body.get("holder") != catalog.WORKER):
                            raise ValueError
                        baseline = work_view.parsed_wait(body["body"], schema)
                        if (baseline.get("kind") not in work_writer.SEALED_HELD_OPEN_KINDS
                                or work_writer._normalized_wait(baseline) != baseline):
                            raise ValueError
                        evidence = work_writer._checked_resolution_evidence(baseline, reopened["evidence"])
                        if baseline.get("kind") == "code_change":
                            work_writer._trusted_snapshot(lookup, evidence["snapshot_id"], evidence["code_digest"],
                                                          "sealed reopen")
                        else:
                            # Indexed replay fetches this exact dependency next.
                            # Require its direct host seal, including normal done checks.
                            if item != selected or evidence["event"] == selected:
                                raise ValueError
                            sealed_target = evidence["event"]
                            pending_native.update(evidence)
                        reopened = None
                    if row["id"] == sealed_tail and body["status"] == "open" and body.get("holder") is not None:
                        if (actor != "worker" or body.get("holder") != catalog.WORKER or body["kind"] != "transition"
                                or body.get("reason") != work_records.WAIT_RESOLUTION_REASON
                                or "wait" in body or "proof_bundle" not in body):
                            raise ValueError
                        if newer:
                            if (newer["status"] != "doing" or newer.get("holder") != catalog.WORKER
                                    or newer.get("scope") != body.get("scope")):
                                raise ValueError
                            newer = None
                        elif action not in ("read", "doing"):
                            raise ValueError
                        reopened = work_view.checked_proof_bundle(body)
                    # Check the converted holder beneath any overlay.
                    if newer and not newer_open:
                        holder = catalog.WORKER if body["status"] in ("doing", "blocked") else None
                        if (body.get("holder") != holder or "wait" in body
                                or (newer["kind"] == "wait" and newer.get("scope") != body.get("scope"))):
                            raise ValueError
                        if body["kind"] == "wait":
                            if wait is None:
                                raise ValueError
                            delivery = work_view.delivery_value(newer)
                            if ((delivery and delivery["binding_rev"] == newer["rev"])
                                    or work_writer.sealed_successor(body, wait, newer)
                                    != (body["status"], body["body"])):
                                raise ValueError
                            newer = body  # Check the underlying transition on the next row.
                        else:
                            if newer["status"] in ("open", "dropped"):
                                work_writer.sealed_successor(body, None, newer)
                            elif newer["status"] == "done":
                                if holder != catalog.WORKER or "snapshot" not in newer:
                                    raise ValueError
                                check_done(newer, lookup, receipt, sealed=True)
                            newer = None
                    if row["id"] != work_records.chain_message_id_v5(item, rev, body["kind"]):
                        raise ValueError
                else:
                    status = body["status"]
                    manifest = work_view.checked_seal(
                        dict(id=row["id"], refs=row["message"]["refs"]), body)
                    sealed_tail = manifest["last"]
                    if pending_native:
                        if pending_native != dict(event=item, rev=rev, state=status,
                                                  digest=manifest.get("native_digest")):
                            raise ValueError
                        pending_native.clear()
                    if (item == request.get("target_item") or config is None or smoke_retention._marker_name(
                            smoke_retention.Metadata(config.data), store.root) not in config.smoke_ownership):
                        raise ValueError
                    dependency = item != selected
                    if dependency and item != sealed_target:
                        raise ValueError
                    if status in work_view.TERMINAL:
                        # A terminal seal proves only the direct target, never a suffix.
                        if not dependency or newer:
                            raise ValueError
                        if manifest["version"] == 3:
                            legacy_for = manifest
                        if status == "done":
                            if sealed_tail != work_records.chain_message_id_v5(item, rev, "completion"):
                                raise ValueError
                            sealed_done = body
                    elif status not in ("blocked", "open", "doing"):
                        raise ValueError
                    elif newer is None:
                        if status == "blocked":
                            allowed = ("read", "open_request", "resolve", "doing", "open", "dropped")
                        elif status == "doing":
                            allowed = ("read", "doing", "done", "bind", "open", "dropped")
                        else:
                            allowed = ("read", "doing", "done", "bind", "dropped")
                        if dependency or action not in allowed:
                            raise ValueError
                    # A live completion was checked below as a ceiling retirement.
                    elif newer["kind"] == "completion":
                        if newer["rev"] != rev:
                            raise ValueError
                    elif newer["kind"] != "transition" or newer["rev"] != rev + 1:
                        raise ValueError
                    elif newer_open:
                        if status != "blocked":
                            raise ValueError
                    elif newer["status"] == "open":
                        if (not dependency and action == "open" and request["expected_rev"] == rev
                                and newer.get("reason") != work_records.WAIT_RESOLUTION_REASON):
                            claim_seal.update(id=row["id"], refs=row["message"]["refs"], body=body)
                    elif newer["status"] == "doing" and newer.get("holder") == catalog.WORKER:
                        if status == "blocked" and sealed_tail != work_records.chain_message_id_v5(item, rev, "wait"):
                            raise ValueError
                        retry = action == "doing" or (action == "bind" and status != "blocked")
                        if not dependency and retry and request["expected_rev"] == rev:
                            claim_seal.update(id=row["id"], refs=row["message"]["refs"], body=body)
                    elif newer["status"] != "dropped" and (newer["status"] != "done" or status != "doing"):
                        raise ValueError
                continue
            if sealed_tail:
                raise ValueError
            overlay = body["kind"] == "wait"
            kind = "wait" if overlay else ("item" if rev == 1 else "transition")
            status = body["status"]
            if body["kind"] == "completion":
                if newer or rev != work_view.MAX_REVISIONS or status != "dropped":
                    raise ValueError
                kind = "completion"
            if newer and newer["kind"] == "completion":
                if rev != newer["rev"] or status in work_view.TERMINAL:
                    raise ValueError
            elif newer and newer["kind"] == "wait":
                if (kind != "transition" or status != "doing" or newer["rev"] != rev
                        or newer["holder"] != body.get("holder")):
                    raise ValueError
            elif newer and (newer["rev"] != rev + 1
                            or (overlay and newer["status"] == "blocked")):
                raise ValueError
            link = dict(author=row["author"], refs=row["message"]["refs"])
            open_link = work_open_requests.is_request_transition(link, body)
            expected = (work_open_requests.transition_id(link["refs"][1]) if open_link
                        else work_writer._message_id(item, rev, kind))
            if (row["author"] != "role:" + actor or body["kind"] != kind
                    or (newer and newer["status"] == "blocked" and status != "doing")
                    or row["id"] != expected
                    or (rev == 1 and work_view.delivery_value(body) is not None)):
                raise ValueError
            if newer and newer["status"] == "done":
                if status not in ("doing", "blocked", "dropped"):
                    raise ValueError
                check_done(newer, lookup, receipt)
            if not open_link and body.get("reason") == work_records.WAIT_RESOLUTION_REASON:
                evidence = work_view.checked_proof_bundle(body)["evidence"]
                if body.get("snapshot") != evidence.get("snapshot_id"):
                    raise ValueError
            if overlay and (status != "doing" or "wait" in body or body.get("holder") != row["author"]):
                raise ValueError
            if overlay or status == "blocked":
                payload = body.get("body" if overlay else "wait")
                wait = work_view.parsed_wait(payload, schema)
                if (rev == 1 or wait.get("kind") not in ("deadline", "code_change", "object_resolved",
                                                               "outside_fact", *VCS_WAITS)
                        or work_writer.canonical(work_writer._normalized_wait(wait)) != payload.encode() + b"\n"):
                    raise ValueError
                if wait["kind"] in VCS_WAITS:
                    vcs_wait(work_writer.wait_selector(wait), stored=True)
                elif wait["kind"] == "outside_fact":
                    check_fact_source(store, actor, wait)
                work_writer._refuse_self_object_wait(item, wait)
            elif "wait" in body:
                raise ValueError
            elif status not in ("open", "doing"):
                if rev == 1 or status not in work_view.TERMINAL:
                    raise ValueError
                if newer and (status, newer["status"]) not in (("dropped", "done"), ("done", "open")):
                    raise ValueError
                if newer and (status, newer["status"]) == ("done", "open"):
                    # The newer open event was already checked as a reopen above
                    # when it was the newest row; validate the pair here as well
                    # so dependency hops cannot smuggle a terminal reopen.
                    reopen = newer
                    if (reopen.get("holder") is not None or reopen.get("snapshot") is not None
                            or "wait" in reopen or "proof" in reopen or "proof_bundle" in reopen):
                        raise ValueError
                    if not work_writer._checked_reason(reopen.get("reason")):
                        raise ValueError
                    if rev > work_view.MAX_REOPEN_REV:
                        raise ValueError
                if not newer and item == selected and action not in ("read", "create", "done", "reopen", "open_request", status):
                    raise ValueError
                if item == request.get("target_item"):
                    # Replay terminal proof dependencies, but don't register a closed target.
                    raise ValueError
                if status == "dropped" and (not work_writer._checked_reason(body.get("reason"))
                                            or {"proof", "proof_bundle", "snapshot"}.intersection(body)):
                    raise ValueError
            newer, newer_open = body, open_link
        return page

    return query, claim_seal, pending_native


def read_event(thread, request, schema, lookups):
    events = thread["events"]
    index = len(events) - 1
    current = thread["item"]
    # Select only after full validation, including evidence after this event.
    if "event" in request:
        for index, (row, _) in enumerate(events):
            if row["id"] == request["event"]:
                break
        else:
            raise ValueError
        if index + 1 < len(events):
            # The full thread already proved every resolution, including cross-item claims.
            current = work_view.replay_item(events[:index + 1], schema, set(), **lookups,
                                            verify_resolution=lambda *_: None)
    row, tail = events[index]
    facts = {key: current[key] for key in ("item", "rev", "status", "title", "scope", "holder", "smoke_refs")
             if key in current}
    facts.update(event=row["id"], at=row["at"])
    if index:
        facts["previous_event"] = events[index - 1][0]["id"]
    if "body" in current:
        facts["description"] = current["body"]
    if "origin" in current:
        facts["origin"] = json.loads(current["origin"])
    if "reason" in tail:
        facts["reason"] = tail["reason"]
    if "wait" in current:
        facts["wait"] = tail["body" if tail["kind"] == "wait" else "wait"]
    if tail["status"] == "done":
        bundle = json.loads(tail["proof_bundle"])
        facts["completion_policy"] = bundle["completion_policy"]
        facts["completion_rule"] = bundle["completion_rule"]
        facts["proof"] = tail["proof"]
    if work_view.delivery_value(current) is not None:
        facts["delivery"] = current["delivery"]
    return facts


CATALOG_QUEUES = (catalog.QUEUE, catalog.ACTIVATIONS_QUEUE, catalog.ABORTS_QUEUE, catalog.RETIREMENTS_QUEUE)


def catalog_access(store, principal, *, creating):
    if principal != catalog.WORKER:
        raise ValueError
    store._grant(work_view.QUEUE, principal, write=True)
    writes = (catalog.QUEUE, catalog.ACTIVATIONS_QUEUE) if creating else (catalog.RETIREMENTS_QUEUE,)
    remove = catalog.ACTIVATIONS_QUEUE if creating else catalog.QUEUE
    for name in CATALOG_QUEUES:
        policy = store._grant(name, principal, write=False)
        if name in writes:
            store._grant(name, principal, write=True)
        if name == remove and not allows_authority(policy.remove, principal, principal):
            raise Denied(f"{principal} may not remove {name}")


def catalog_query(store):
    return lambda args: query_queue(store, actor=catalog.WORKER, **args)


def catalog_lookup(store):
    def lookup(key):
        return store.message(key, catalog.WORKER)

    return lambda key: work_view.optional_message(lookup, key)


def _publish_activation_intent(store, schema, item, lookup, write, seed_event):
    """Publish ordered chunks then candidate for one exact work request."""
    query = catalog_query(store)
    message = catalog_lookup(store)
    facts = dict(snapshot_lookup=lookup, message_lookup=message)
    if seed_event is not None:
        # A stale candidate belongs to the prior generation. An incomplete
        # intent instead goes through activation_writes' exact retry checks.
        if catalog.project_catalog(query, schema, item=item, **facts)["stale"]:
            update_catalog(store, schema, item, lookup)
    chunks, candidate, event = catalog.activation_writes(
        query, write, schema, seed_event=seed_event, message_lookup=message)
    for chunk in chunks:
        store.append(**chunk, actor=catalog.WORKER)
    plan = catalog.recover_activation(query, schema, item, **facts)
    if not plan or plan["writes"] != (*chunks, candidate, event):
        raise ValueError
    store.append(**candidate, actor=catalog.WORKER)


def create_seed(store, schema, item, lookup, seed, thread):
    guarded = thread is None and seed.get("smoke_refs")
    with project_record_lock(store.root) if guarded else nullcontext():
        _, write = work_writer.seed_request(
            schema, **seed, root=store.root, committed=thread["events"][0] if thread else None)
        if thread is None:
            _publish_activation_intent(store, schema, item, lookup, write, None)
        committed = store.append(**write, actor=catalog.WORKER)
    active = not thread or thread["item"]["status"] not in work_view.TERMINAL
    update_catalog(store, schema, item, lookup, active=active, retry=bool(thread))
    return committed


def update_catalog(store, schema, item, lookup, *, active=False, retry=False):
    """Finish only proven commits, then retire closed work under the action lock."""
    query = catalog_query(store)
    facts = dict(snapshot_lookup=lookup, message_lookup=catalog_lookup(store))
    plan = catalog.recover_activation(query, schema, item, committed_only=True, **facts)
    if plan:
        for entry in plan["writes"]:
            store.append(**entry, actor=catalog.WORKER)
        for removal in plan["remove"]:
            store.remove(removal["id"], catalog.WORKER)
    if active:
        if retry and not plan:
            # Older committed work may predate catalog integration.
            candidate = catalog.existing_candidate_write(query, schema, item, **facts)
            store.append(**candidate, actor=catalog.WORKER)
        return
    view = catalog.project_catalog(query, schema, item=item, **facts)
    if view["active"] or view["incomplete"]:
        raise ValueError
    if view["stale"]:
        receipt = catalog.retirement_write(query, schema, item, **facts)
        store.append(**receipt, actor=catalog.WORKER)
        store.remove(receipt["body"]["candidate"], catalog.WORKER)


LIST_ACTIONS = ("discover", "ready")


def work_policy():
    return tomllib.loads(Path(__file__).with_name("work_policy.toml").read_text(encoding="utf-8"))


def proposal_source(store, config, actor, *, inspect):
    if inspect:
        store._grant(config.vcs["observation_queue"], "role:" + actor, write=False)
    return SimpleNamespace(root=store.root, queues=store.queues, vcs=config.vcs)


MERGE_REFS = "work_merge_refs"
CI_REFS = "work_ci_refs"


def pin_key(store, queue, event):
    policy = store._grant(queue, catalog.WORKER, write=False)
    if (policy.generic_write is not False or policy.remove or policy.replace or policy.wake
            or policy.retain_days or policy.retain_last is not None or policy.ack_queue):
        raise Denied("Wait references require immutable retained non-waking storage")
    if queue == CI_REFS and "publication_id" not in policy.publication_refs:
        raise Denied("Missing receipt retention")
    return hashlib.sha256(work_writer.canonical([queue, event])).hexdigest()[:32]


def pinned(store, queue, key, event):
    pointer = work_view.optional_message(lambda k: store.message(k, catalog.WORKER, no_recovery=True), key)
    if pointer is not None:
        body = pointer["body"]
        refs = [event, body["observation_id"]] if queue == MERGE_REFS else [event]
        if (pointer["queue"] != queue or pointer["id"] != key or pointer["author"] != catalog.WORKER
                or pointer["refs"] != refs or "replaced_by" in pointer or "removed" in pointer):
            raise Denied("Conflicting wait reference")
        return body


def pin_merge(store, config, row, wait, event):
    if wait["kind"] != proposal_waits.KIND:
        raise ValueError
    key = pin_key(store, MERGE_REFS, event)
    request = dict(work_ready.proposal_request(row, wait), wait_event=event)
    facts = proposal_status(store, config, request)
    body = dict(wait_event=event, wait_digest=request["wait_digest"], observation_id=facts["observation_id"])
    # Validate the proposed link and any existing native evidence before writing.
    facts.setdefault("merge_ref", body)
    if work_ready._proposal_merged_verdict(wait, row, facts, local_report=True, event=event) != "due":
        raise Denied("No matching complete merge observation")
    store.append(MERGE_REFS, body, catalog.WORKER, id=key, refs=[event, facts["observation_id"]])


def proposal_status(store, config, request):
    """Bounded local lookup for one replayed worker wait; no poll or delivery."""
    if request["holder"] != catalog.WORKER or "vcs_read" not in config.roles["worker"].capabilities:
        raise Denied("Worker proposal inspection is unavailable")
    source = proposal_source(store, config, "worker", inspect=True)
    pins = {key: request[key] for key in ("publication_id", "proposal_id", "head", "base")}
    proposal_waits.normalize(source, dict(kind=proposal_waits.KIND, **pins), stored=True)
    item = dict(id=request["work_item"], rev=request["rev"], holder="worker")
    with lock(store.root / "locks" / "records.lock"):
        message, state, endpoints = proposal_waits.observation(source, pins["proposal_id"], actor=catalog.WORKER)
        observed = proposal_waits.merge_record(source, item)
    binding = {key: request[key] for key in ("work_item", "rev", "holder", "wait_digest")}
    event = request["wait_event"]
    key = pin_key(store, MERGE_REFS, event)
    pointer = pinned(store, MERGE_REFS, key, event)
    if pointer is not None:
        original = pointer["observation_id"]
        # Checks and reviews can change the fact ID without changing the merge.
        # Report the retained ID only if both messages attest the same pins.
        if original != message:
            message, prior_state, prior_endpoints = proposal_waits.exact_observation(
                source, pins["proposal_id"], original, actor=catalog.WORKER)
            if (prior_state, prior_endpoints) != (state, endpoints):
                raise Denied("Conflicting proposal observations")
        binding["merge_ref"] = pointer
    return dict(**binding, observation_id=message, complete=True, truncated=False, scan_stopped=False,
                cursor=None, proposal=dict(id=pins["proposal_id"], state=state, **endpoints),
                merge_record=None if observed is None else dict(envelope=observed[0], record_digest=observed[1]))


@dataclass(frozen=True)
class StatusRead:
    binding: dict
    target: dict


@dataclass
class SnapshotFacts:
    store: QueueStore
    snapshots: object
    config: object

    consulted: bool = False

    def __call__(self, key):
        self.consulted = True
        return self.snapshots.binding(key)

    @cached_property
    def ci_reader(self):
        return recorded_ci_reader(self.store, self.snapshots, self.config)

    def supersession(self, blocked, wait, event):
        self.consulted = True
        reader = self.ci_reader
        if reader is None:
            raise Denied("Publication reader unavailable")
        row = dict(id=blocked["item"], rev=blocked["rev"], holder=blocked["holder"])
        return reader(row, wait, event, delivery=work_view.delivery_value(blocked))


def recorded_ci_reader(store, snapshots, config):
    if "vcs_read" not in config.roles["worker"].capabilities:
        return None
    source = SimpleNamespace(root=store.root, snapshots=snapshots, record_kinds=config.record_kinds,
                             publication_evidence=config.publication_evidence)
    keys = ci_waits._receipt_keys(source)

    def read(row, wait, event, *, pin=False, observation=None, delivery=None):
        if row["holder"] != catalog.WORKER or wait["kind"] not in ("ci", "publication_ci"):
            raise ValueError
        if wait["kind"] == "publication_ci":
            if wait["branch"] != config.vcs["ci_branch"]:
                raise ValueError
            ci_waits.normalize_publication(work_writer.wait_selector(wait), snapshots=snapshots, stored=True)
        item = dict(id=row["id"], rev=row["rev"], holder="worker", wait=wait)
        native = ci_waits._evidence(source, item, sync=False, receipt_keys=keys)
        if pin:
            store._grant(CI_REFS, catalog.WORKER, write=True)
        key = pin_key(store, CI_REFS, event)
        body = pinned(store, CI_REFS, key, event)
        if delivery is not None:
            # A publisher replacement may itself be unpublished. Require both
            # the authenticated decision and its exact branch receipt.
            if (body is not None or not native or native["kind"] != "publication_outcome"
                    or native["outcome"]["outcome"] != "superseded"):
                raise Denied("Expected publisher supersession")
            replacement = native["outcome"]["replacement"]
            snapshots.require_descendant(delivery["snapshot_id"], replacement["snapshot_id"])
            resolved = ci_waits._resolved(source, wait, replacement, receipt_keys=keys)
            if resolved is None:
                raise Denied("Replacement publication unavailable")
            receipt = Publication.read_receipt(store.root, resolved["publication_id"])
            return dict(replacement, publication_id=resolved["publication_id"],
                        receipt_digest=digest(work_writer.canonical(receipt)),
                        source_digest=native["source_digest"])
        if not pin and body is None:
            if native and native.get("snapshot_relation") == "strict_descendant" and not config.vcs["ci_wait_descendants"]:
                return None
            return native

        exact = ci_waits._resolved(source, wait, receipt_keys=keys)
        if exact is None or (native and (native["kind"] != "ci"
                                         or native.get("snapshot_relation") == "strict_descendant")):
            raise Denied("Expected exact CI publication")
        receipt = Publication.read_receipt(store.root, exact["publication_id"])
        binding = dict(wait_event=event, wait_digest=hashlib.sha256(work_writer.canonical(wait)).hexdigest(),
                       publication_id=exact["publication_id"], code_digest=receipt["code_digest"])
        request = StatusRead(binding, dict(branch=exact["branch"], sha=exact["sha"]))
        if observation is not None:
            previous, data = observation
            checks = ci_waits.terminal(exact, data)
            if previous != request:
                raise Denied("CI pins changed during status read")
        elif body is not None:
            checks = ci_waits.terminal(exact, dict(checks=json.loads(body["checks"])))
        elif native is not None:
            checks = native["checks"]
        else:
            return request
        proposed = dict(binding, checks=work_writer.canonical(checks).decode())
        if (not checks or (native and native["checks"] != checks) or (body is not None and body != proposed)):
            raise Denied("Invalid or conflicting CI observation")
        if pin:
            store.append(CI_REFS, proposed, catalog.WORKER, id=key, refs=[event])
        return dict(kind="ci", publication_id=exact["publication_id"], sha=exact["sha"], checks=checks)

    return read


def ci_result(evidence):
    if not evidence:
        raise Denied("No validated terminal CI result")
    if evidence["kind"] == "publication_outcome":
        payload = evidence["outcome"]
        facts = dict(outcome=payload["outcome"], source_digest=evidence["source_digest"])
        if "replacement" in payload:
            facts["replacement_snapshot"] = payload["replacement"]["snapshot_id"]
        else:
            reason = payload["reason"]
            facts.update(reason=reason[:4000], reason_truncated=len(reason) > 4000)
        return facts
    checks = evidence["checks"]
    return dict(outcome=ci_waits._conclusion(checks), publication_id=evidence["publication_id"],
                sha=evidence["sha"], snapshot_relation=evidence.get("snapshot_relation", "exact"),
                checks=[dict(check=row["check"], state=row["state"]) for row in checks])


def capacity_limit(config, actor):
    role = config.roles[actor]
    matches = [i for i, part in enumerate(role.policy) if Path(part).name == "work_limit.toml"]
    if not matches:
        return 1
    if len(matches) > 1:
        raise Denied("Invalid work limit")
    try:
        data = tomllib.loads(role_policy_parts(role)[matches[0]])
    except tomllib.TOMLDecodeError as exc:
        raise Denied("Invalid work limit") from exc
    if set(data) != {"max_doing"}:
        raise Denied("Invalid work limit")
    value = data["max_doing"]
    if type(value) is not int or value < 1:
        raise Denied("Invalid work limit")
    return value


class AdmissionPending(Denied):
    """One page committed; no claim attempted."""


def admission_record(holders, cursor):
    state = dict(version=1, holders=sorted(holders), cursor=cursor)
    return dict(state, checksum=digest(work_writer.canonical(state)))


def require_capacity(store, schema, actor, config, lookup, current):
    """Checkpoint committed work only, under work-action.lock, before append."""
    principal = "role:" + actor
    if work_ready.occupies_slot(current, principal):
        return
    if principal != catalog.WORKER:
        raise Denied("Unsupported work holder")
    policy = work_policy()
    bound, size = policy["admission_rows"], policy["admission_bytes"]
    path = store.root / "work-admission.json"
    if path.is_symlink():
        raise Denied("Unsafe work checkpoint")
    missing = object()
    saved = read_json(path, missing, max_bytes=size)
    cursor, holders = None, set()
    if saved is not missing:
        cursor, holders = saved["cursor"], set(saved["holders"])
        if (not isinstance(cursor, str) or any(not work_records.ITEM_ID.fullmatch(i) for i in holders)
                or work_writer.canonical(saved) != work_writer.canonical(admission_record(holders, cursor))):
            raise Denied("Invalid work checkpoint")

    query = work_view._changes_replacement_guard(catalog_query(store))
    page, rows = work_view._fixed_fence_page(query, schema, cursor=cursor, limit=bound)
    changed = {}
    for item, row in rows:
        changed.setdefault(item, {})[row["seq"]] = row
    # A resumed window excludes later appends. Never admit at an old fence.
    complete = page["window_complete"]
    if complete and cursor and work_view._changes_cursor_decode(cursor)["inner"]:
        _, newer = work_view._fixed_fence_page(query, schema, cursor=page["next_cursor"], limit=bound)
        complete = not newer
    for item, expected in changed.items():
        view = work_view._changes_replay_one(
            item, page["fence"], page["generation"], page["view_at"], query, schema,
            snapshot_lookup=lookup, message_lookup=catalog_lookup(store), expected_rows=expected)["item"]
        if complete and item == current["item"] and view != current:
            raise Denied("Inconsistent work projection")
        if work_ready.occupies_slot(view, principal):
            holders.add(item)
        else:
            holders.discard(item)
    if rows:
        data = work_writer.canonical(admission_record(holders, page["next_cursor"]))
        if len(data) > size:
            raise Denied("Work checkpoint exceeds byte budget")
        atomic_write(path, data)
    if not complete:
        raise AdmissionPending("Work admission catching up; retry claim")
    if current["item"] in holders:
        raise Denied("Inconsistent work projection")
    if len(holders) >= capacity_limit(config, actor):
        raise Denied("Work-item doing slots full")


def ready_rows(store, schema, view, lookup, config, result, slots):
    result.update(scope="catalog_advisory", coverage_complete=False, source_coverage_proved=False)
    if view["coverage_incomplete"]:
        return [], None  # Even the number of occupied slots is uncertain.
    policy = work_policy()
    current = None
    if any(entry["view"].get("wait", {}).get("kind") == "code_change" for entry in view["active"]):
        try:
            current = lookup.snapshots.get()["id"]
        except (Denied, OSError):
            pass  # No validated publication; code-change waits stay unknown.
    project = ProjectSettings(config, store.root.name)
    ci = lookup.ci_reader
    report = work_ready.project_ready(
        view, role=catalog.WORKER, local_report=True,
        capacity_limit=slots,
        queue_query=catalog_query(store), schema=schema, queue_declarations=store.queues,
        snapshot_lookup=lookup, message_lookup=catalog_lookup(store),
        current_snapshot_id=current, current_time=now(), writer_roles=wait_writer_roles(config, project.roles),
        local_ci_due=(lambda *args: ci(*args) is not None) if ci else None,
        ci_budget=policy["ready_ci_budget"],
        proposal_merged_status_lookup=lambda request: proposal_status(store, config, request),
        proposal_merged_budget=policy["ready_proposal_budget"],
        replay_budget=policy["ready_object_budget"], outside_fact_budget=policy["ready_fact_budget"],
        object_wait_chain_limit=policy["object_wait_chain_limit"])
    result.update(coverage_complete=report["coverage_complete"], capacity_limit=report["capacity_limit"],
                  capacity_in_use=report["capacity_in_use"], pending_count=report["wait_outcomes"]["pending"],
                  unknown_count=report["unsupported_count"], ready_count=report["total"])
    rows = [dict(item=row["id"], kind="due" if "wait" in row else "ready", status=row["status"])
            for row in report["items"]]
    rows.extend(dict(item=item, kind="unknown", status=status) for item, status in report["unknown"].items())
    reusable = report["coverage_complete"] and all(
        entry["view"].get("wait", {}).get("kind") in (None, "deadline") for entry in view["active"])
    return rows, report["deadline_window"] if reusable else None


LIST_QUEUES = (work_view.QUEUE, *CATALOG_QUEUES)


def projection_key(store, schema, slots, action):
    # Negative activation-abort lookups use the global message id namespace:
    # even an append elsewhere can turn absence into a conflict or grant error.
    with store._locked(no_recovery=True):
        heads = {q: _sequence(store, q, "head.json") for q in store.queues}
        generations = {q: store._query_generation(q) for q in LIST_QUEUES}
        for q in LIST_QUEUES:
            pending = store.root / store._relative(q, "messages", f"{heads[q] + 1:020d}.json")
            if pending.exists() or pending.is_symlink():
                raise Denied("Queue contains a message beyond its published head")
    # Bump the format version for changes to projection semantics.
    return hashlib.sha256(work_writer.canonical([
        2, action, schema, repr(store.queues), slots, heads, generations,
    ])).digest()


def projection_bytes(key, pin, result, rows, window):
    # Fixed-width slots; bind each checksum to the header and absolute position.
    encoded = list(map(work_writer.canonical, rows))
    width = max(map(len, encoded))
    header = work_writer.canonical([pin, result, len(rows), width, window])
    tag = hashlib.sha256(key + header).digest()
    data = bytearray(tag + header)
    for i, row in enumerate(encoded):
        slot = row.ljust(width)
        data.extend(hashlib.sha256(tag + i.to_bytes(8) + slot).digest())
        data.extend(slot)
    return bytes(data)


def projection_page(path, key, pin, start, size, budget):
    try:
        with path.open("rb") as f:
            tag, header = f.read(32), f.readline(budget)
            if tag != hashlib.sha256(key + header).digest():
                return None
            saved, result, total, width, (lower, upper) = json.loads(header)
            if saved != pin or start >= total or width > budget:
                return None
            if lower or upper:
                moment = work_records.timestamp(now(), "ready-work current_time")
                if ((lower and moment < work_records.timestamp(lower, "latest due"))
                        or (upper and moment >= work_records.timestamp(upper, "earliest pending"))):
                    return None
            base = f.tell()
            if f.seek(0, 2) != base + total * (32 + width):
                return None
            f.seek(base + start * (32 + width))
            rows = []
            for i in range(start, min(start + size, total)):
                check, slot = f.read(32), f.read(width)
                if check != hashlib.sha256(tag + i.to_bytes(8) + slot).digest():
                    return None
                rows.append(json.loads(slot))
            return result, rows, total
    except (OSError, ValueError, work_records.ConversionError):
        return None


def require_listing(store, actor):
    if actor != "worker":
        raise ValueError
    for name in LIST_QUEUES:
        store._grant(name, catalog.WORKER, write=False)


def live_catalog(store, schema, snapshots, config):
    lookup = SnapshotFacts(store, snapshots, config)
    query, message = catalog_query(store), catalog_lookup(store)

    def indexed(args):
        if args["queue"] not in LIST_QUEUES:
            lookup.consulted = True
        return query(args)

    def fact(identifier):
        value = message(identifier)
        if value is not None:
            lookup.consulted = True
        return value

    view = catalog.project_catalog(indexed, schema, snapshot_lookup=lookup,
                                   message_lookup=fact, include_tail_event=True, live_only=True)
    summary = dict(scope="catalog_only", stale_count=len(view["stale"]), gap_count=len(view["incomplete"]))
    return view, lookup, summary


def reconcile_request(view, snapshots, hint):
    if view["coverage_incomplete"]:
        raise ValueError
    if hint is None:
        current = snapshots.get()
        if not current or not work_view.is_digest(current["id"]) or not work_view.is_digest(current["code_digest"]):
            raise ValueError
    for entry in view["active"]:
        item = entry["view"]
        wait = item.get("wait")
        if item["status"] != "blocked" or item.get("holder") != catalog.WORKER or not wait:
            continue
        if hint is None:
            if wait["kind"] != "code_change" or wait["digest"] == current["code_digest"]:
                continue
        elif object_wait_target(wait) != hint:
            continue
        return dict(action="resolve", item=entry["item"], expected_rev=item["rev"],
                    expected_event=entry["tail_event"])
    return None


def discover(store, schema, actor, request, snapshots, config):
    driver = config.drivers["work_action"]
    action = request["action"]
    if action not in LIST_ACTIONS or set(request) - {"action", "cursor", "limit"}:
        raise ValueError
    require_listing(store, actor)
    maximum = driver.tool.request_schema["properties"]["limit"]["maximum"]
    size = min(request.get("limit", maximum), driver.tool.response_schema["properties"]["rows"]["maxItems"])
    path = store.root / f"work-{action}.page"
    if path.is_symlink() or (path.exists() and not path.is_file()):
        raise Denied("Unsafe work projection")
    slots = capacity_limit(config, actor) if action == "ready" else None
    key = projection_key(store, schema, slots, action)
    pin, start = None, 0
    if "cursor" in request:
        pin, offset = request["cursor"].split(":")
        start = int(offset)
        if start <= 0 or str(start) != offset:
            raise ValueError
        page = projection_page(path, key, pin, start, size, driver.max_bytes)
        if page is not None:
            return list_page(driver, pin, start, size, *page)

    view, lookup, result = live_catalog(store, schema, snapshots, config)
    if action == "ready":
        rows, window = ready_rows(store, schema, view, lookup, config, result, slots)
    else:
        window = (None, None)
        rows = [dict(item=row["item"], kind=kind) for kind in ("active", "stale") for row in view[kind]]
        rows.extend(dict(item=row["item"], kind="incomplete", reason=row["reason"]) for row in view["incomplete"])
    # Pin only the visible projection, not mutable details behind exact reads.
    visible = digest(work_writer.canonical(dict(result, rows=rows)))
    if pin is not None and (pin != visible or start >= len(rows)):
        raise ValueError
    page = list_page(driver, visible, start, size, result, rows[start:start + size], len(rows))
    if ("next_cursor" in page and not lookup.consulted and not view["coverage_incomplete"]
            and window is not None
            and key == projection_key(store, schema, slots, action)):
        atomic_write(path, projection_bytes(key, visible, result, rows, window))
    else:
        path.unlink(missing_ok=True)
    return page


def list_page(driver, pin, start, size, summary, rows, total):
    while size > 0:
        result = dict(summary, rows=rows[:size])
        if start + size < total:
            result["next_cursor"] = f"{pin}:{start + size}"
        if len(work_writer.canonical(result)) <= driver.max_bytes:
            return result
        size //= 2
    raise ValueError


def event_queue(store, current, request, *, retirement=False, activate=None):
    """Guard only the writer's final append, not proof or target lookups."""
    item = validate_refs(request.get("smoke_refs", current.get("smoke_refs", [])))
    wait = validate_refs(request.get("wait_smoke_refs", []))
    guarded = item or wait
    if not guarded and not activate:
        return store

    def append(queue, body, actor, **kwargs):
        with project_record_lock(store.root) if guarded else nullcontext():
            # Retirement writes only a completion; the item IDs remain history.
            if not retirement:
                require_pairs(store.root, item)
            require_pairs(store.root, wait)
            if activate:
                activate(dict(queue=queue, body=body, id=kwargs["id"], refs=kwargs["refs"]))
            return store.append(queue, body, actor, **kwargs)

    return SimpleNamespace(message=store.message, append=append)


def resolve(store, schema, request, thread, query, snapshots, facts):
    current = thread["item"]
    rev, event = request["expected_rev"], request["expected_event"]
    if type(rev) is not int or current.get("holder") != catalog.WORKER:
        raise ValueError
    retry = "wait_resolution" in current
    blocked, body = thread["events"][-2 if retry else -1]
    if body["status"] != "blocked" or body["rev"] != rev or blocked["id"] != event:
        raise ValueError
    if retry:
        # Retry the proved transition, not today's (possibly different) observation.
        payload = body["body" if body["kind"] == "wait" else "wait"]
        if (work_view.parsed_wait(payload, schema)["kind"] in VCS_WAITS
                and "source_digest" not in current["wait_resolution"]["evidence"]):
            raise ValueError
        return {"message": thread["events"][-1][0]}
    queue = event_queue(store, current, request)
    kind = current["wait"]["kind"]
    item = current["item"]
    seal_event = thread.get("seal_event")
    if seal_event is not None:
        if kind not in work_writer.SEALED_BLOCKED_KINDS:
            raise ValueError
        require_sealed_activation(store, schema, thread, event, facts)
    if kind == "publication_ci":
        return work_writer.append_resolution(queue, schema, previous=current, previous_event_id=event,
                                             expected_rev=rev, actor="worker", evidence=None,
                                             seal_event=seal_event, **facts)
    if kind == "object_resolved":
        plan = build_object_wait_resolution(query, item, schema, **facts)
    elif kind == "code_change":
        plan = build_code_change_resolution(query, item, schema, snapshots.get()["id"], **facts)
    elif kind == "outside_fact":
        def read(args):
            if args["queue"] == work_view.QUEUE:
                return query(args)
            return query_queue(store, actor=catalog.WORKER, **args)

        plan = build_outside_fact_resolution(read, item, schema, store.queues, **facts)
    else:
        raise ValueError
    if plan["refs"][0] != event:
        raise ValueError
    evidence = work_view.checked_proof_bundle(plan["body"])["evidence"]
    return work_writer.append_resolution(queue, schema, previous=current, previous_event_id=event,
                                         expected_rev=rev, actor="worker", evidence=evidence,
                                         seal_event=seal_event, **facts)


def require_sealed_activation(store, schema, thread, tail_id, facts):
    """Reuse the scoped catalog proof before the first sealed append.

    The thread must still carry its direct seal with a host tail and no live
    suffix; work_view.appendable_tail proves the tail while the scoped
    catalog proves the matching active candidate.
    """
    try:
        tail = work_view.appendable_tail(thread)
    except work_records.ConversionError as exc:
        raise ValueError(str(exc)) from None
    if thread.get("seal_event") is None or tail["id"] != tail_id:
        raise ValueError
    if tail.get("author") != "host":
        raise ValueError
    scoped = catalog.project_catalog(
        catalog_query(store), schema, item=thread["item"]["item"], include_tail_event=True, **facts)
    active = scoped["active"]
    if (scoped["incomplete"] or scoped["stale"] or len(active) != 1
            or active[0]["view"] != thread["item"] or active[0]["tail_event"] != tail_id):
        raise ValueError
    return tail


def open_result(store, operator, thread, schema, facts):
    """Check the exact result slot before writing work, then its recoverable receipt."""
    worker = catalog.WORKER
    key = work_open_requests.result_id(operator["id"])
    store._grant(work_open_requests.RESULTS, worker, write=False)
    try:
        result = store.message(key, worker)
        if not isinstance(result, dict) or result.get("id") != key:
            raise ValueError
    except Denied as exc:
        if exc.args != (f"No message {key}",):
            raise
        # A withheld or lost body can also produce No message. Only an
        # unoccupied id permits a new work transition.
        with store._locked(migrate=False):
            if store._id_pointer(key) is not None:
                raise
        result = None
    work, receipt = work_open_requests.plan_open_request(operator, thread, result=result)
    if receipt:
        store._grant(work_open_requests.RESULTS, worker, write=True)
        if work:
            if thread is not None and thread.get("seal_event") is not None:
                require_sealed_activation(store, schema, thread, work["refs"][0], facts)
            queue = event_queue(store, thread["item"], {})
            if queue.append(work_view.QUEUE, actor=worker, **work)["id"] != work["id"]:
                raise ValueError
        result = store.append(work_open_requests.RESULTS, actor=worker, **receipt)
        if result["id"] != key:
            raise ValueError
    body = result["body"]
    request = operator["body"]
    response = dict(request_id=operator["id"], result=key, item=request["item"], outcome=body["outcome"])
    if "observed_rev" in body:
        response["observed_rev"] = body["observed_rev"]
    if "transition" in body:
        response.update(transition=body["transition"], event=body["transition"],
                        rev=request["expected_rev"] + 1, status="open")
    return response


def check_predecessor(request, event):
    # Pin split waits, sealed drops and retained claims even on retry.
    row, body = event
    sealed_pin = row["author"] == "host" and (
        request["action"] == "dropped" or (body["status"] == "open" and body.get("holder") is not None))
    pinned = sealed_pin or body["kind"] == "wait" or "expected_event" in request
    if pinned and request.get("expected_event") != row["id"]:
        raise ValueError


def apply(store, schema, actor, request, *, snapshots=None, config=None, observation=None):
    action = request["action"]
    if action in LIST_ACTIONS:
        return discover(store, schema, actor, request, snapshots, config)
    pulse = action == "reconcile"
    if pulse:
        if set(request) - {"action", "target_item"} or snapshots is None or config is None:
            raise ValueError
        hint = request.get("target_item")
        if "target_item" in request and (type(hint) is not str or not work_records.ITEM_ID.fullmatch(hint)):
            raise ValueError
        require_listing(store, actor)
        view, _, summary = live_catalog(store, schema, snapshots, config)
        request = reconcile_request(view, snapshots, hint)
        if request is None:
            return dict(summary, outcome="missing")
        # Continue through ordinary resolve admission and replay under the same locks.
        action = request["action"]
    if action == "open_request":
        if actor != "worker" or set(request) != {"action", "request_id"}:
            raise ValueError
        key = work_open_requests.check_request_id(request["request_id"])
        operator = catalog_lookup(store)(key)
        if not isinstance(operator, dict) or operator.get("id") != key:
            raise ValueError
        item = work_open_requests.check_request(operator)["item"]
    elif action == "create":
        if set(request) - {"action", "title", "idempotency_key", "description", "origin", "scope", "smoke_refs"}:
            raise ValueError
        key = work_records.text_field(request["idempotency_key"], "key", limit=128)
        title = work_records.text_field(request["title"], "title", limit=work_records.MAX_TITLE)
        item = work_writer._item_id(actor, key)
    else:
        fields = {"action", "item", "expected_rev", "reason"}
        if action in ("doing", "open", "bind", "blocked", "done", "dropped"):
            fields.add("smoke_refs")
        if action == "read":
            fields = {"action", "item", "event"}
        elif action in ("resolve", "pin_merge", "pin_ci", "ci_result"):
            fields = {"action", "item", "expected_rev", "expected_event"}
        elif action in ("doing", "open"):
            fields.update(("scope", "expected_event"))
        elif action in work_view.TERMINAL:
            fields.add("expected_event")
            if action == "done":
                fields.update(("evidence", "snapshot_id"))
        elif action == "bind":
            fields.update(("snapshot_id", "expected_event"))
        elif action in ("blocked", "wait"):
            fields.add("wait_smoke_refs")
            selector = set(request) - fields
            if selector not in ({"deadline"}, {"target_item"}, {"code_change"}, {"queue", "observation"},
                                {"publication_id", "proposal_id"}, {"publication_id", "checks"},
                                {"snapshot_id", "checks"}):
                raise ValueError
            fields.update(selector)
        elif action != "reopen":
            raise ValueError
        if set(request) - fields or not work_records.ITEM_ID.fullmatch(request["item"]):
            raise ValueError
        item = request["item"]
        # Evidence pins do not append to the work thread.
        if request.get("expected_rev") == work_view.MAX_REVISIONS:
            if action == "dropped" and "smoke_refs" not in request:
                reason = work_records.text_field(request.get("reason"), "retirement reason").strip()
                request = dict(request, reason=reason)
            elif action not in ("pin_merge", "pin_ci", "ci_result"):
                raise ValueError

    if action in ("create", "reopen", "done", "dropped"):
        catalog_access(store, "role:" + actor, creating=action in ("create", "reopen"))

    if action == "reopen":
        if config is None or "work_items_reopen" not in config.roles[actor].capabilities:
            raise Denied("Role has no capability: work_items_reopen")
        if actor not in config.completion_evidence.reopen_roles:
            raise Denied("Role is not allowed by completion_evidence.reopen_roles")

    if actor != "worker":
        raise ValueError
    if action == "resolve":
        store._grant(work_view.QUEUE, catalog.WORKER, write=True)
        project = ProjectSettings(config, store.root.name)
        if project.root != store.root or actor not in project.roles:
            raise ValueError
        from mizu_development.wait_resolutions import effective_mode
        policy = effective_mode(project.settings, actor)
        if pulse and policy == "manual":
            return dict(summary, outcome="refused")
        if policy != "reopen":
            raise ValueError

    def vcs_wait(value, *, stored=False):
        if config is None or "vcs_read" not in config.roles[actor].capabilities:
            raise ValueError
        if action not in ("read", "ci_result"):
            store._grant(work_view.QUEUE, "role:" + actor, write=True)
        if value["kind"] == proposal_waits.KIND:
            source = proposal_source(store, config, actor, inspect=not stored or action in ("read", "ci_result"))
            return proposal_waits.normalize(source, value, stored=stored)
        if value["kind"] == "publication_ci":
            if snapshots is None:
                raise ValueError
            return ci_waits.normalize_publication(value, snapshots=snapshots, stored=stored,
                                                  branch=config.vcs["ci_branch"])
        return ci_waits.normalize(store.root, value, stored=stored)

    def receipt(key):
        return acceptance.get(store.root, key)

    # Replay checks exact manifests, not the mutable publication window.
    lookup = SnapshotFacts(store, snapshots, config) if snapshots is not None else None
    query, claim_seal, pending_native = live_reader(
        store, schema, actor, config=config, request=request, selected=item,
        vcs_wait=vcs_wait, lookup=lookup, receipt=receipt)
    facts = dict(snapshot_lookup=lookup, message_lookup=catalog_lookup(store))
    thread = work_view.project_thread(query, item, schema, **facts)
    if pending_native:
        raise ValueError

    if action == "open_request":
        return open_result(store, operator, thread, schema, facts)

    if thread and thread["item"]["status"] in work_view.TERMINAL:
        row, body = thread["events"][-1]
        if action == body["status"]:
            previous = thread["events"][-2]
            check_predecessor(request, previous)
            if (type(request["expected_rev"]) is not int or request["expected_rev"] != previous[1]["rev"]
                    or request.get("reason") != body.get("reason")):
                raise ValueError
            if body["kind"] == "transition":
                # A wait overlay carries no item fields. Compare the effective
                # list against the committed transition, not today's pairs.
                base = thread["events"][-3][1] if previous[1]["kind"] == "wait" else previous[1]
                if request.get("smoke_refs", base.get("smoke_refs")) != body.get("smoke_refs"):
                    raise ValueError
            if action == "done":
                recorded = json.loads(body["proof_bundle"])
                original = {}
                if "snapshot" in body:
                    original["snapshot_id"] = body["snapshot"]
                if "completion_evidence" in recorded:
                    original["evidence"] = recorded["completion_evidence"]
                supplied = {k: request[k] for k in ("snapshot_id", "evidence") if k in request}
                if work_writer.canonical(original) != work_writer.canonical(supplied):
                    raise ValueError
            update_catalog(store, schema, item, lookup)
            return dict(item=item, rev=body["rev"], status=action, event=row["id"])
    if action == "reopen" and thread and len(thread["events"]) >= 2:
        # Replay proved the transition. Match the exact live operation before
        # repairing its catalog, without revalidating expired smoke pairs.
        (previous, done), (row, body) = thread["events"][-2:]
        if (done["status"] == "done" and body["status"] == "open" and body["kind"] == "transition"
                and type(request.get("expected_rev")) is int and request["expected_rev"] == done["rev"]
                and request.get("reason") == body.get("reason") and row["refs"] == [previous["id"]]
                and row["id"] == work_writer._message_id(item, done["rev"] + 1, "transition")):
            update_catalog(store, schema, item, lookup, active=True, retry=True)
            return dict(item=item, rev=body["rev"], status="open", event=row["id"])
    if action == "resolve" and thread:
        result = resolve(store, schema, request, thread, query, snapshots, facts)
    elif action == "create":
        seed = dict(actor=actor, idempotency_key=key, title=title, description=request.get("description"),
                    origin=request.get("origin"), scope=request.get("scope"), smoke_refs=request.get("smoke_refs"))
        result = {"message": create_seed(store, schema, item, lookup, seed, thread)}
    else:
        if not thread:
            raise ValueError
        current = thread["item"]
        if action == "read":
            return read_event(thread, request, schema, facts)
        if claim_seal:
            # Full replay proved the seal and its immediate worker claim.
            # Replay just the converted prefix so QueueStore can compare the
            # canonical transition, including inherited fields, on retry.
            manifest = work_view.checked_seal(claim_seal, claim_seal["body"])
            events = thread["events"][:manifest["count"]]
            current = work_view.replay_item(events, schema, set(), work_view.reopen_map(manifest), **facts)
            thread = dict(item=current, events=events, seal_event=claim_seal["id"])
        if type(request["expected_rev"]) is not int or current["rev"] != request["expected_rev"]:
            raise ValueError
        if action in ("pin_merge", "pin_ci", "ci_result"):
            event = thread["events"][-1][0]["id"]
            if actor != "worker" or request["expected_event"] != event:
                raise ValueError
            if current["status"] not in ("doing", "blocked") or current.get("holder") != catalog.WORKER:
                raise ValueError
            row = dict(id=item, rev=current["rev"], holder=current["holder"])
            wait = current["wait"]
            facts = dict(item=item, rev=row["rev"], status=current["status"], event=event)
            if action == "pin_merge":
                pin_merge(store, config, row, wait, event)
            else:
                reader = lookup.ci_reader if lookup is not None else None
                if reader is None:
                    raise Denied("CI inspection unavailable")
                if action == "ci_result":
                    return dict(facts, **ci_result(reader(row, wait, event)))
                result = reader(row, wait, event, pin=True, observation=observation)
                if isinstance(result, StatusRead):
                    return result
            return facts
        row, body = thread["events"][-1]
        tail = dict(actor=actor, previous=current, previous_event_id=row["id"],
                    expected_rev=current["rev"], reason=request.get("reason"))
        if action in ("doing", "open", "dropped") and work_open_requests.is_request_transition(row, body):
            tail["replayed_open"] = row
        if thread.get("seal_event") is not None and action in ("doing", "done", "bind", "open", "dropped"):
            if not claim_seal:
                require_sealed_activation(store, schema, thread, row["id"], facts)
                if action == "done" and "snapshot_id" not in request:
                    raise ValueError
            tail["seal_event"] = thread["seal_event"]
        overlay = body["kind"] == "wait"
        if action == "bind" and overlay:
            raise ValueError
        if action in ("doing", "open", "bind") or action in work_view.TERMINAL:
            check_predecessor(request, thread["events"][-1])
        elif overlay and action != "wait":
            raise ValueError
        retirement = action == "dropped" and current["rev"] == work_view.MAX_REVISIONS

        def activate(write):
            _publish_activation_intent(store, schema, item, lookup, write, thread["events"][0][0]["id"])

        # An overlay retry compares the committed event, even after expiry.
        queue = store if claim_seal or (overlay and action == "wait") else event_queue(
            store, current, request, retirement=retirement, activate=activate if action == "reopen" else None)
        if "smoke_refs" in request:
            tail["smoke_refs"] = request["smoke_refs"]
        if action == "done":
            if config is None:
                raise ValueError
            declared = config.completion_evidence
            _, rule = work_writer.completion_rule(declared, actor, current, seal_event=tail.get("seal_event"))
            snapshot = None
            if "snapshot_id" in request:
                if not rule.require_snapshot or snapshots is None or not work_view.is_digest(request["snapshot_id"]):
                    raise ValueError
                record = snapshots.get(request["snapshot_id"])
                if record["id"] != request["snapshot_id"]:
                    raise ValueError
                proof = work_writer.passing(record)
                if rule.require_retained or proof is None or proof.get("source") == "retained_acceptance":
                    project = ProjectSettings(config, store.root.name)
                    if project.root != store.root:
                        raise ValueError
                    proof = acceptance.effective(project, record)
                if proof is None:
                    raise ValueError
                snapshot = dict(id=record["id"], code_digest=record["code_digest"], verification=proof)
            result = work_writer.append_completion(
                queue, schema, **tail, evidence=request.get("evidence"), snapshot=snapshot,
                snapshot_lookup=lookup, acceptance_lookup=receipt,
                completion_evidence=declared, history_ids=snapshots._history_ids if snapshots else None)
        elif action == "bind":
            snapshot_id = request["snapshot_id"]
            if (snapshots is None or not work_view.is_digest(snapshot_id)
                    or snapshot_id not in snapshots._history_ids()):
                raise ValueError
            record = snapshots.get(snapshot_id)
            snapshot = {key: record[key] for key in ("id", "code_digest")}
            result = work_writer.append_binding(queue, schema, **tail, snapshot=snapshot,
                                                snapshot_lookup=lookup)
        elif action in ("blocked", "wait"):
            if "target_item" in request:
                wait = {"kind": "object_resolved",
                        "subject": {"type": "work_item", "id": request["target_item"]}}
                tail.update(object_wait_query=query, object_wait_snapshot_lookup=lookup,
                            object_wait_message_lookup=facts["message_lookup"],
                            object_wait_chain_limit=work_policy()["object_wait_chain_limit"])
            elif "queue" in request:
                wait = work_writer._normalized_wait(dict(kind="outside_fact", queue=request["queue"],
                                                         observation=request["observation"]))
                check_fact_source(store, actor, wait)
            elif "snapshot_id" in request:
                value = dict(kind="publication_ci", snapshot_id=request["snapshot_id"], checks=request["checks"])
                if overlay and current["wait"]["kind"] == "publication_ci":
                    # An exact retry cites the original selection, even after rotation.
                    pinned = current["wait"]
                    if (value["snapshot_id"] != pinned["snapshot_id"]
                            or work_writer._checked_checks(value["checks"]) != pinned["checks"]):
                        raise ValueError
                    wait = pinned
                else:
                    wait = vcs_wait(value)
            elif "proposal_id" in request:
                value = dict(kind=proposal_waits.KIND, publication_id=request["publication_id"],
                             proposal_id=request["proposal_id"])
                if overlay:
                    wait = current["wait"]
                    if any(wait.get(key) != val for key, val in value.items()):
                        raise ValueError
                else:
                    wait = vcs_wait(value)
            elif "publication_id" in request:
                wait = vcs_wait(dict(kind="ci", publication_id=request["publication_id"], checks=request["checks"]))
            elif "code_change" in request:
                if request["code_change"] is not True or snapshots is None:
                    raise ValueError
                if overlay and current["wait"]["kind"] == "code_change":
                    wait = current["wait"]
                else:
                    wait = {"kind": "code_change", "digest": snapshots.get()["code_digest"]}
            else:
                wait = {"kind": "deadline", "at": request["deadline"]}
            # Rebuild metadata from the request even when reusing immutable
            # derived pins. Omission and an explicit empty list are distinct.
            wait = work_writer.wait_selector(wait)
            if "wait_smoke_refs" in request:
                wait["smoke_refs"] = request["wait_smoke_refs"]
            if overlay:
                # Replay merges only the wait. Reconstruct its predecessor so
                # QueueStore compares the complete deterministic retry.
                previous = current.copy()
                del previous["wait"]
                previous["reason"] = thread["events"][-2][1].get("reason")
                tail.update(previous=previous, previous_event_id=thread["events"][-2][0]["id"])
            append = work_writer.append_wait if action == "wait" else work_writer.append_blocked
            result = append(queue, schema, **tail, wait=wait)
        elif action == "dropped":
            append = work_writer.append_retirement if retirement else work_writer.append_drop
            result = append(queue, schema, **tail)
        elif action == "reopen":
            result = work_writer.append_reopen(queue, schema, **tail)
            update_catalog(store, schema, item, lookup, active=True)
        else:
            if action == "doing" and not claim_seal:
                require_capacity(store, schema, actor, config, lookup, current)
            result = work_writer.append_transition(queue, schema, **tail, status=action,
                                                   scope=request.get("scope"))
    if action in work_view.TERMINAL:
        update_catalog(store, schema, item, lookup)
    message = result["message"]
    response = dict(item=item, rev=message["body"]["rev"], status=message["body"]["status"], event=message["id"])
    if pulse:
        response["outcome"] = "opened"
    return response


def main(envelope):
    context = envelope["context"]
    if (set(envelope) != {"context", "request"}
            or set(context) != {"project_root", "config_file", "project", "role", "run_id"}
            or context["role"] != "worker" or not Path(context["config_file"]).is_absolute()):
        raise ValueError
    identifier(context["run_id"])
    config = load(Path(context["config_file"]))
    root = config.data / "projects" / identifier(context["project"])
    driver = config.drivers["work_action"]
    policy = config.queues["work"]
    installed = tomllib.loads(work_records.SCHEMA_FILE.read_text(encoding="utf-8"))["queues"]
    declared = parse_queues(installed)
    required = declared["work"]
    if (root != Path(context["project_root"]) or root.resolve(strict=True) != root
            or not (root / "project.toml").is_file()
            or driver.tool.roles != ("worker",)
            or "driver_tools" not in config.roles["worker"].capabilities
            or policy.retain_days != 0 or policy.retain_last is not None
            or policy.generic_write is not False or "item" not in policy.query_indexes
            or not set(required.snapshot_refs).issubset(policy.snapshot_refs)
            or not set(required.publication_refs).issubset(policy.publication_refs)
            or policy.fields != required.fields):
        raise ValueError
    work_records.check_work_policy(root, policy, required)
    validate_request(driver, envelope["request"])
    action = envelope["request"]["action"]
    if action == "open_request":
        for name in (work_open_requests.REQUESTS, work_open_requests.RESULTS):
            actual = config.queues[name]
            if actual.retain_last is not None or actual.retain_days != 0 or actual.fields != declared[name].fields:
                raise ValueError
    elif action in (*LIST_ACTIONS, "create", "reopen", "done", "dropped", "reconcile"):
        for name in CATALOG_QUEUES:
            actual, expected = config.queues[name], declared[name]
            if (actual.retain_last is not None
                    or (actual.retain_days != 0 and (not expected.expire_with_ref_targets
                        or actual.expire_with_ref_targets != expected.expire_with_ref_targets))
                    or actual.fields != expected.fields
                    or not set(expected.query_indexes).issubset(actual.query_indexes)
                    or not set(expected.query_live_indexes).issubset(actual.query_live_indexes)):
                raise ValueError
    locks = root / "locks"

    def replay(observation=None):
        with lock(locks / "work-action.lock"), lock(locks / "publication.lock"):
            return apply(QueueStore(root, config.queues), installed["work"]["schema"],
                         context["role"], envelope["request"], config=config, observation=observation,
                         snapshots=open_store(root, config, create_dirs=False))

    result = replay()
    if isinstance(result, StatusRead):
        # Never hold project locks across the adapter. Recheck the entire tail and receipt on return.
        settings = ProjectSettings(config, root.name).vcs_settings()
        data = vcs.read_via(settings, "status", result.target, preserve_status_rows=True)
        if not ci_waits._complete_status(result.target, data):
            raise Denied("Incomplete CI observation")
        result = replay((result, data))
    # The driver schema describes multiple shapes but cannot express a union.
    if action in LIST_ACTIONS:
        fields = {"scope", "rows", "stale_count", "gap_count"}
    elif action == "reconcile":
        fields = {"outcome", "item", "rev", "status", "event"} if result["outcome"] == "opened" else {
            "outcome", "scope", "stale_count", "gap_count"}
    elif action == "open_request":
        fields = {"request_id", "result", "item", "outcome"}
    else:
        fields = {"item", "rev", "status", "event"}
    if not fields.issubset(result):
        raise ValueError
    return result


if __name__ == "__main__":
    try:
        result = main(_loads(sys.stdin.buffer.read().decode("utf-8")))
        sys.stdout.buffer.write(work_writer.canonical(result))
    except AdmissionPending as exc:
        sys.exit(str(exc))
    except Exception:
        sys.exit("Work action failed; inspect the exact queue thread before retrying")
