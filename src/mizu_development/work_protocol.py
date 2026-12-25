"""Shipped work tool manuals, wire schemas and inherited grants."""
from dataclasses import asdict
import json
from types import MappingProxyType

from mizu.prompt_sections import WORK_CAPABILITIES
from mizu.tool_schema import array, obj, text
from mizu_development.work_history import MAX_REVISIONS
from .work_bounds import MAX_CURSOR_CHARS, MAX_PAGE_ROWS

from . import lifecycle, waits
from .creation import MAX_ORIGIN_CHARS
from mizu.source_refs import MAX_SOURCE_REFS, SOURCE_REF_PATTERN

SMOKE_REFS_SCHEMA = dict(array({"type": "string", "minLength": 32, "maxLength": 32,
                                      "pattern": "^[0-9a-f]{32}$"}, 64), uniqueItems=True)
SOURCE_REFS_SCHEMA = dict(array({"type": "string", "minLength": 97, "maxLength": 97,
                                      "pattern": SOURCE_REF_PATTERN}, MAX_SOURCE_REFS), uniqueItems=True)

#: Optional description and scope notes must be nonblank when present.
NOTE_SCHEMA = {"type": "string", "minLength": 1, "maxLength": 4000,
                 "pattern": "[\\s\\S]*\\S[\\s\\S]*"}

#: Work-item wait arguments; store-side normalization validates each kind.
#: Holder-facing queue_reply takes only queue, message_id and responder; the host
#: binds reply_target_v1 at registration and stored validation checks them.
WORK_ITEM_WAIT_SCHEMA = obj({
    "kind": {"type": "string", "enum": list(waits.KINDS)},
    "smoke_refs": SMOKE_REFS_SCHEMA,
    "subject": obj({"type": {"type": "string", "enum": ["work_item"]}, "id": text(256)},
                   ("type", "id")),
    "publication_id": {"type": "string", "pattern": "^[0-9a-f]{64}$", "maxLength": 64},
    "snapshot_id": {"type": "string", "pattern": "^[0-9a-f]{64}$", "maxLength": 64},
    "proposal_id": {"type": "string", "minLength": 1, "maxLength": 128},
    "queue": {"type": "string", "pattern": "^[a-z][a-z0-9_-]{0,62}$", "maxLength": 63},
    "message_id": {"type": "string", "pattern": "^[0-9a-f]{32}$", "minLength": 32, "maxLength": 32},
    "responder": {"type": "string", "maxLength": 68,
                  "pattern": "^(role:[a-z][a-z0-9_-]{0,62}|operator|host)$"},
    "checks": dict(array({"type": "string", "minLength": 1, "maxLength": 256}, 64),
                   minItems=1, uniqueItems=True)}, ("kind",))

ITEM_ID = {"type": "string", "minLength": 35, "maxLength": 35, "pattern": "^wi_[0-9a-f]{32}$"}
COVERED = array(obj({"id": ITEM_ID,
                     "rev": {"type": "integer", "minimum": 1},
                     "checks": array(text(256), 64)}, ("id", "rev", "checks")), 16)

FINISH_WAIT_TEXT = (
    "CI/proposal waits: success records receipts only for selected tokens; bounds and check waits suppress "
    "receipts. Acknowledgement checks frozen record digests, not later item changes, and never transitions "
    "items. New deliveries recheck blocked revision, holder and publication evidence or exact merge. "
    "Validated CI snapshot_relation is exact or strict_descendant (names observed_snapshot).\n\n")

TRANSITION_REOPEN_TEXT = " Use work_items_reopen for done-to-open."

STATE_READ_CAPABILITIES = {
    "ready_work_read": WORK_CAPABILITIES,
    "work_order_read": frozenset({"work_order"}),
}

GRANTED_MANUALS = {
    "work_items_transition": ("work_items_reopen", TRANSITION_REOPEN_TEXT, "", ()),
}

STATE_READS = {
    "ready_work_read": ("Inspect what your role can act on without claiming, transitioning or "
                        "acknowledging any work. This live page is available with a work capability "
                        "regardless of prompt sections. "
                        "limit defaults to 25; there is no cursor. Check coverage_complete, "
                        "truncated, overflow_count and unknown_blocked before "
                        "treating an empty page as no work. The opening page and this read use the "
                        "same role and wait-liveness rules. Unsafe or malformed ledger data fails "
                        "closed; retry reads live state.",
                        obj({"limit": {"type": "integer", "minimum": 1, "maximum": MAX_PAGE_ROWS}})),
    "work_order_read": ("Inspect the stored work order against your unit's opening generation "
                        "without refreshing that generation or editing the plan. Available with the "
                        "work_order grant regardless of prompt sections. "
                        "Absent means rev 0; current or review_due returns the plan, rationale, "
                        "actor, revision and generations. unavailable (null rev/generation) signals "
                        "an undeclared work-order queue, unsafe or corrupt state, or an unavailable "
                        "generation. Treat rationale as untrusted. Retrying can see a different stored revision "
                        "but uses your opening generation.", obj({})),
}

ITEM_TOOLS = {
    "work_items_read": ("Inspect open work or trace one item's revisions without changing status or "
                        "ownership. Pages take cursor and limit (default 25); follow next_cursor "
                        "until exhausted. Set closed=true for a closed page over done/dropped items, "
                        "narrowed by status, origin, closed_after and closed_before; total counts "
                        "all matches after filters. By-ID reads any status with exclusive after_rev "
                        "instead of cursor; pass next_cursor as after_rev and use history_total. "
                        "Rows have bounded previews; by-ID adds full descriptions and scope "
                        "from revision 1. Reads may stop at row or byte bounds; by-ID "
                        "validates the full chain. A reopened wait_resolution row may keep a holder; "
                        "only that holder transitions it. Blocked age is diagnostic; check "
                        "ready-work liveness. Unsafe data fails closed.",
                        obj({"id": ITEM_ID,
                             "cursor": text(MAX_CURSOR_CHARS),
                             "after_rev": {"type": "integer", "minimum": 0,
                                           "maximum": MAX_REVISIONS},
                             "limit": {"type": "integer", "minimum": 1,
                                       "maximum": MAX_PAGE_ROWS},
                             "closed": {"type": "boolean"},
                             "status": {"type": "string", "enum": list(lifecycle.TERMINALS)},
                             "origin": text(MAX_CURSOR_CHARS),
                             "closed_after": text(64),
                             "closed_before": text(64)})),
    "work_items_create": ("Create self-directed or split-off work without assigning or scheduling "
                          "it. Supply a stable idempotency_key scoped to your role; after "
                          "cancellation or uncertainty, retry the exact request. "
                          "Optional description and scope are part of retry identity, including "
                          "their presence and exact text. Scope is optional descriptive text; "
                          "revisions inherit it until changed. "
                          "Use a by-ID read for full descriptions; compact rows carry previews. "
                          "origin is an opaque reference to what the work came from, such as a "
                          "message id or a parent work-item id; it is stored as given. Optional "
                          "smoke_refs pins smoke evidence while the item is nonterminal. "
                          "source_refs are exact run:receipt addresses; while live they retain only the "
                          "cited fetch receipt, not unrelated producer-run evidence, and grant no read access. "
                          "A first write returns created:true; an exact retry returns the original "
                          "seed with created:false even if the item has since transitioned. "
                          "Conflicting retries are refused. The host supplies the actor.",
                          obj({"idempotency_key": {"type": "string", "minLength": 1, "maxLength": 128},
                               "title": {"type": "string", "minLength": 1, "maxLength": 200},
                               "description": NOTE_SCHEMA,
                               "scope": NOTE_SCHEMA, "smoke_refs": SMOKE_REFS_SCHEMA,
                               "source_refs": SOURCE_REFS_SCHEMA,
                               "origin": {"type": "string", "minLength": 1, "maxLength": MAX_ORIGIN_CHARS,
                                          "pattern": "[\\s\\S]*\\S[\\s\\S]*"}},
                              ("idempotency_key", "title"))),
    "work_items_reopen": ("Challenge a done item by reopening it so it can be claimed and closed "
                          "again. The open revision clears holder, wait, active delivery and proof; "
                          "the audited closure remains in the item's history. "
                          "Requires work_items_reopen and membership in "
                          "completion_evidence.reopen_roles. Supply the exact expected_rev (at most "
                          "252, leaving room for reopen, claim, bind and close) and a nonblank "
                          "reason. Re-read on a stale revision; there is no automatic retry. "
                          "Bind again if the new closure requires delivery. This tool "
                          "does not affect writer finish verification.",
                            obj({"id": {"type": "string", "minLength": 35, "maxLength": 35},
                                     "expected_rev": {"type": "integer", "minimum": 1},
                                     "reason": {"type": "string", "minLength": 1, "maxLength": 4000}},
                                    ("id", "expected_rev", "reason"))),
    "work_items_transition": ("Move a work item to a new state or update scope, smoke pins or delivery in place. "
                              "Transitions are audited under your role; terminal "
                              "changes may wake subscribers but do not assign or schedule work.\n\n"
                              "Use current expected_rev; re-read if stale. "
                              "Only its holder can transition an automatically reopened item; moving to open releases the holder. "
                              "Drops need a nonempty reason. At revision 256, only retirement as dropped is allowed: "
                              "omit scope, evidence, wait, snapshot_id, smoke_refs and source_refs. "
                              "Retirement is separate from completion and revision; same-actor retries "
                              "replay it, conflicts fail.\n\n"
                              "Omit scope/smoke_refs/source_refs to inherit; pass [] to release pins. "
                              "Pin replacement can be same-status. Doing-to-doing can register a wait "
                              "without losing delivery.\n\n"
                              "Done follows your role's rule (dropped rule when correcting a drop). "
                              "require_holder closes as current holder; require_reason needs nonblank text. "
                              "Supply evidence only when required_keys is nonempty: finite JSON with "
                              "nonblank text at each key, within the canonical byte budget.\n\n"
                              "For require_delivery, bind a retained published snapshot with snapshot_id on doing-to-doing. "
                              "Set snapshot_id on done only for require_snapshot: if both are required, "
                              "use the exact binding; otherwise use a retained published snapshot. "
                              "Both require passing verification bound to the snapshot digest. "
                              "require_retained accepts only independent retained acceptance, even with "
                              "embedded proof. Item closure does not satisfy writer finish verification.\n\n"
                              "Blocking can omit wait for a subscribed snapshot change "
                              f"({waits.TOOL_HELP}), or use a work-item, queue or CI wait below. "
                              "For terminal or impossible waits, move to open with a reason before "
                              "renewing or moving via doing to register another; done/drop still need "
                              "their evidence or reason.\n\n"
                              "Use {kind:object_resolved, subject:{type:work_item,id}} to wait for another item; it is "
                              "due only on validated done/dropped history. Proven absence is impossible; "
                              "corrupt or unavailable evidence is unknown. Self-dependencies, cycles "
                              "and uncertain traversal are refused.\n\n"
                              "A receipt-bound {kind:ci, publication_id, checks} wait polls a complete receipt. "
                              "Before one exists, {kind:publication_ci, snapshot_id, checks} pins a "
                              "retained published snapshot and configured CI branch. Each takes 1–64 "
                              "unique exact check names in at most 2048 serialized UTF-8 bytes. "
                              "Only a unique complete receipt matching code digest and branch permits "
                              "exact-SHA observation; missing, ambiguous or unknown evidence stays pending. "
                              "An authenticated configured publisher record bound to snapshot/digest "
                              "can prove refusal or supersession by an exact retained snapshot. "
                              "Terminal receipt-route evidence wakes the holder without status change. "
                              "Configured consumers and project work_item_wait_resolution policy can "
                              "reopen due object, subscribed published or publication waits superseded "
                              "by an exact retained descendant, keeping holder and proof.\n\n"
                              "Use work-item-only {kind:proposal_merged, publication_id, proposal_id} with VCS polling "
                              "and a complete host-recorded observation matching the publication head. "
                              "It pins repo/ref/SHA and wakes only for an exact merge in a complete "
                              "enumeration.\n\n"
                              "Blocked only: {kind:queue_reply, queue, message_id, responder}. Name a live due message "
                              "on a role:* readable queue and another reader/writer (operator, host or "
                              "role:name). Requires holder queues capability, prompt and wake. Only that "
                              "responder's live due direct reply counts. Queue wakes apply; the wait "
                              "consumes no messages and changes no status. Reopen with a reason if the "
                              "target is gone."
                              + TRANSITION_REOPEN_TEXT,
                               obj({"id": text(64), "expected_rev": {"type": "integer", "minimum": 1},
                                    "status": {"type": "string", "enum": list(lifecycle.STATUSES)},
                                    "reason": {"type": "string", "minLength": 1, "maxLength": 4000},
                                    "wait": WORK_ITEM_WAIT_SCHEMA,
                                    "scope": NOTE_SCHEMA, "smoke_refs": SMOKE_REFS_SCHEMA,
                                    "source_refs": SOURCE_REFS_SCHEMA,
                                    "evidence": {"type": "object", "additionalProperties": True},
                                    "snapshot_id": {"type": "string", "minLength": 64, "maxLength": 64,
                                                    "pattern": "^[0-9a-f]{64}$"}},
                                   ("id", "expected_rev", "status"))),
}

ORDER_TOOLS = {
    "work_order": ("Record your ordered work-item plan without changing any item's priority, status "
                   "or scheduling. A successful write names the immutable audit receipt for that "
                   "revision. "
                   "Supply unique actionable IDs in order and a short rationale. Use the stored "
                   "expected_rev (0 if absent) and the exact expected_generation from unit opening. "
                   "Stale inputs or corrupt state are refused. The host supplies actor and "
                   "run identity.",
               obj({"items": {"type": "array", "minItems": 1, "maxItems": 100, "uniqueItems": True,
                              "items": ITEM_ID},
                    "rationale": text(1024),
                    "expected_rev": {"type": "integer", "minimum": 0},
                    "expected_generation": text(64)}, ("items", "rationale", "expected_rev", "expected_generation"))),
}


# Only the shipped work operations can be configured. Store compiled schemas
# as immutable JSON so listing a tool never lends out configuration state.
TOOLS = MappingProxyType({name: (manual, json.dumps(schema))
                          for group in (STATE_READS, ITEM_TOOLS, ORDER_TOOLS)
                          for name, (manual, schema) in group.items()})


def contracts(data, queues) -> tuple[tuple[str, str, str], ...]:
    from mizu.config import keys, strings, _prompt_statement
    from mizu.errors import ConfigError
    from mizu_development.work_history import HISTORY_QUEUE

    if "work_tools" not in data:
        return ()
    raw = data["work_tools"]
    keys(raw, set(TOOLS) | {"source"}, "work_tools")
    if raw.get("source") != HISTORY_QUEUE or HISTORY_QUEUE not in queues:
        raise ConfigError("work_tools.source must name the declared work_history queue")

    from mizu.kernel.queues import allows
    results = queues.get("work_wait_results")
    acknowledgements = queues.get("work_wait_result_acks")
    if (results is None or acknowledgements is None or results.ack_queue != "work_wait_result_acks"
            or results.until_ack is not True or not results.removal_binding
            or results.retain_days != 0 or results.retain_last is not None
            or results.write != ("host",) or results.generic_write
            or not allows(results.read, "role:worker") or not allows(results.wake, "role:worker")
            or not allows(results.remove, "host")
            or acknowledgements.until_ack or acknowledgements.ack_queue is not None
            or not acknowledgements.removal_binding or acknowledgements.retain_days != 0
            or acknowledgements.retain_last is not None
            or acknowledgements.write != ("host",) or acknowledgements.generic_write
            or not allows(acknowledgements.read, "host") or not allows(acknowledgements.remove, "host")
            or "wait_event" not in results.query_indexes
            or "wait_event" not in results.query_live_indexes
            or "source_id" not in acknowledgements.query_indexes):
        raise ConfigError("work_tools require host-produced, until-ack work_wait_results and its host acknowledgement queue")
    result_fields = {
        "kind": "string", "work_item": "string", "wait_event": "id",
        "wait_rev": "integer", "holder": "principal", "wait_digest": "digest",
        "source_digest": "digest", "observed_at": "instant", "detail": "string",
    }
    if any(name not in results.fields or results.fields[name].type != field_type
           or not results.fields[name].required for name, field_type in result_fields.items()):
        raise ConfigError("work_wait_results schema does not match the receipt-backed result contract")
    if (results.fields["kind"].values != ("ci", "publication_recorded", "publication_outcome", "proposal_merged")
            or results.fields["detail"].max is None or results.fields["detail"].max < 131072):
        raise ConfigError("work_wait_results kind or detail bounds do not match the result contract")
    ack_fields = {
        "source_queue": "string", "source_id": "id", "source_digest": "digest",
        "source_refs_digest": "digest", "ack_token": "digest", "principal": "principal",
    }
    if (any(name not in acknowledgements.fields
            or acknowledgements.fields[name].type != field_type
            or not acknowledgements.fields[name].required
            for name, field_type in ack_fields.items())
            or acknowledgements.fields["source_queue"].values != ("work_wait_results",)):
        raise ConfigError("work_wait_result_acks schema does not match the exact source binding contract")

    def subset(values, allowed, path):
        names = strings(values, path)
        if len(set(names)) != len(names) or not set(names) <= set(allowed):
            raise ConfigError(f"{path} must select distinct supported values")
        return list(names)

    result = []
    for name in sorted(raw.keys() - {"source"}):
        spec, path = raw[name], f"work_tools.{name}"
        keys(spec, {"help", "optional", "required", "enums"}, path)
        help_text, base = definition(name)
        if "help" in spec:
            help_text = _prompt_statement(spec["help"], path + ".help", 1)
            if not help_text.strip():
                raise ConfigError(f"{path}.help must be nonblank")
        fields, required = base["properties"], base["required"]
        optional = fields.keys() - set(required)
        if "optional" in spec:
            optional = set(subset(spec["optional"], optional, path + ".optional"))
        hidden = GRANTED_MANUALS[name][3] if name in GRANTED_MANUALS else ()
        extra = subset(spec.get("required", []), optional.difference(hidden), path + ".required")
        kept = {k: v for k, v in fields.items() if k in required or k in optional}
        enums = spec.get("enums", {})

        def enum_nodes(nodes, prefix=""):
            found = {}
            for key, value in nodes.items():
                dotted = prefix + key
                if "enum" in value:
                    found[dotted] = value["enum"]
                found.update(enum_nodes(value.get("properties", {}), dotted + "."))
            return found

        allowed_enums = enum_nodes(kept)

        def flatten(node, prefix=""):
            flat = {}
            for key, value in node.items():
                dotted = prefix + key
                if isinstance(value, dict):
                    flat.update(flatten(value, dotted + "."))
                else:
                    flat[dotted] = value
            return flat

        enums = flatten(enums)
        keys(enums, set(allowed_enums), path + ".enums")
        for field_path, values in enums.items():
            choices = subset(values, allowed_enums[field_path], f"{path}.enums.{field_path}")
            if not choices:
                raise ConfigError(f"{path}.enums.{field_path} cannot be empty")
            parts = field_path.split(".")
            node = kept
            for part in parts[:-1]:
                node[part] = dict(node[part], properties=dict(node[part].get("properties", {})))
                node = node[part]["properties"]
            node[parts[-1]] = dict(node[parts[-1]], enum=choices)
        schema = dict(base, properties=kept, required=required + extra)
        result.append((name, help_text, json.dumps(schema)))
    return tuple(result)


def completion_manual(config, actor):
    policy = config.for_actor(actor)
    contract = config.policies.get(policy)
    if contract is None:
        return "Done disabled: no completion policy configured."
    return "Your done policy: " + json.dumps({"id": policy, "maximum_evidence_bytes": config.maximum_evidence_bytes,
                                             **asdict(contract)}, separators=(",", ":"))


def definition(name, config=None, role=None):
    manual, encoded = TOOLS[name]
    if config is not None:
        for operation, help_text, spec in config.work_tools:
            if operation == name:
                manual, encoded = help_text, spec
                break
    schema = json.loads(encoded)
    if name == "work_items_transition" and role is not None:
        allowed = getattr(role, "allowed_wait_kinds", None)
        if allowed is not None:
            # Per-role narrowing only: never widen beyond the supported kinds.
            narrowed = [kind for kind in allowed if kind in waits.KINDS]
            wait = schema.get("properties", {}).get("wait", {})
            kind_schema = wait.get("properties", {}).get("kind", {})
            if isinstance(kind_schema.get("enum"), list):
                kind_schema["enum"] = narrowed
    if (name == "work_items_transition" and config is not None and role is not None
            and "done" in schema["properties"]["status"]["enum"]):
        manual += "\n\n" + completion_manual(config.completion_evidence, role.name)
    return manual, schema
