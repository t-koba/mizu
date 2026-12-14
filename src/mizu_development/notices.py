"""Development notice selection, routing and receipt conversion. No queue mutations."""
from mizu import queue_facts
from mizu.errors import Denied, LimitExceeded
from mizu.fs import canonical, digest, identifier
from mizu.kernel.queues import allows
from .completion import snapshot_completion
from .creation import ITEM_ID
from .lifecycle import TERMINALS
from .work_rows import MAX_ROW_BYTES, closed_row

SOURCE = "work_item"
UNKNOWN = ":unknown"
FIELDS = {"item": "string", "rev": "integer", "work_terminal": "string",
          "creator": "string", "detail": "string"}
RESOLUTION_FIELDS = {"item": "string", "rev": "integer", "work_resolution": "string",
                     "holder": "string"}


def _routes(queues, marker, required, payload, minimum):
    from mizu.work_items import MAX_REVISIONS
    for name, decl in queues.items():
        fields = decl.fields
        if marker not in fields:
            continue
        if ({k: f.type for k, f in fields.items() if f.required} != required
                or decl.name != name or decl.snapshot_refs or decl.publication_refs):
            raise Denied(f"Invalid work-notice schema for {name}")
        fields["rev"].validate(2)
        fields["rev"].validate(MAX_REVISIONS)
        for key, size in (("item", len("wi_") + 32), (payload, minimum)):
            field = fields[key]
            if field.values or (field.max is not None and field.max < size):
                raise Denied(f"Invalid work-notice {key} constraints for {name}")
        ack = queues.get(decl.ack_queue)
        if (decl.write != ("host",) or decl.remove != ("host",) or decl.replace
                or decl.retain_days or decl.retain_last is not None or not decl.until_ack
                or not ack or ack.retain_days or ack.retain_last is not None
                or ack.write != ("host",) or "host" not in ack.read
                or ack.remove != ("host",)):
            raise Denied(f"Queue {name} requires durable host-only notices and acknowledgements")
        yield name, decl


def notice_queues(store) -> dict:
    routes = dict(_routes(store.queues, "work_terminal", FIELDS, "detail", MAX_ROW_BYTES))
    for name, decl in routes.items():
        fields = decl.fields
        statuses = fields["work_terminal"].values
        if not statuses or not set(statuses).issubset(TERMINALS):
            raise Denied(f"Queue {name} work_terminal must list done/dropped")
        for status in statuses:
            fields["work_terminal"].validate(status)
        for creator in fields["creator"].values:
            fields["creator"].validate(creator)
            if creator != UNKNOWN:
                identifier(creator)
        if not decl.wake or any(not role.startswith("role:") or role == "role:*"
                                or not allows(decl.read, role) for role in decl.wake):
            raise Denied(f"Queue {name} must wake concrete reader roles")
    return routes


def resolution_queues(queues) -> dict:
    from .wait_resolutions import MAX_RESOLUTION_BYTES
    routes = dict(_routes(queues, "work_resolution", RESOLUTION_FIELDS, "work_resolution", MAX_RESOLUTION_BYTES))
    holders = set()
    for name, decl in routes.items():
        field = decl.fields["holder"]
        if len(field.values) != 1:
            raise Denied(f"Queue {name} holder must name exactly one role")
        holder = identifier(field.values[0])
        field.validate(holder)
        if holder in holders:
            raise Denied(f"Duplicate work-resolution route for {holder}")
        holders.add(holder)
        expected = f"role:{holder}"
        if set(decl.read) != {"host", expected} or decl.wake != (expected,):
            raise Denied(f"Queue {name} must read host plus {expected} and wake exactly it")
    return routes


def _creator(store, item):
    if (not isinstance(item, dict) or not isinstance(item.get("id"), str)
            or not ITEM_ID.fullmatch(item["id"])):
        raise Denied("Invalid work-notice item identity")
    creation = store._creation_record(item["id"])
    if creation is None:
        raise Denied("Work item has no immutable seed")
    if creation["kind"] == "imported":
        return None
    return identifier(creation["actor"])


def detail_payload(store, item: dict) -> dict:
    return _detail(item, _creator(store, item))


def _detail(item, creator):
    if not isinstance(item, dict) or item.get("status") not in TERMINALS:
        raise Denied("Work notice requires a terminal work item")
    _, row = closed_row(item)
    verification = None
    if snapshot_completion(item):
        proof = item.get("verification")
        if (not isinstance(proof, dict) or not isinstance(proof.get("code_digest"), str)):
            raise Denied("Closed done item lacks snapshot evidence")
        verification = {"sha256": digest(canonical(proof)),
                        "passed": True, "code_digest": proof["code_digest"]}
    row.update(event=f"{SOURCE}:{item['id']}:{item['rev']}", source=SOURCE,
               type=item["status"], terminal_at=item["updated_at"],
               transition=item.get("transition"), creator=creator,
               verification=verification)
    row["routing"] = "known" if creator is not None else "unknown"
    if len(canonical(row)) > MAX_ROW_BYTES:
        raise LimitExceeded("Work-item event exceeds row byte bound")
    return row


def eligible(item):
    return item["status"] in TERMINALS or _has_resolution(item)


def _has_resolution(item):
    return item["status"] == "open" and "wait_resolution" in item


def messages(store, item, *, routes=None, required=True, unknown=None):
    """One body per head. Superseded resolutions may lack a current route."""
    if _has_resolution(item):
        if routes is None:
            routes = resolution_queues(store.queues)
        holder = item["holder"]
        for name, decl in routes.items():
            if decl.fields["holder"].values == (holder,):
                return {name: {"item": item["id"], "rev": item["rev"], "holder": holder,
                               "work_resolution": canonical(item["wait_resolution"]).decode()}}
        if required:
            raise Denied("Wait resolution has no matching delivery route")
        return {}
    if item["status"] not in TERMINALS:
        return {}
    if routes is None:
        routes = notice_queues(store)
    if not routes:
        return {}
    creator = _creator(store, item)
    return _terminal(item, routes, creator, unknown)


def changes(store, previous, current):
    # A terminal correction shares its predecessor's immutable seed and routes.
    if previous["status"] in TERMINALS and current["status"] in TERMINALS:
        routes = notice_queues(store)
        if not routes:
            return {}, {}
        creator = _creator(store, current)
        return (_terminal(previous, routes, creator),
                _terminal(current, routes, creator))
    return messages(store, previous, required=False), messages(store, current)


def _terminal(item, routes, creator, unknown=None):
    sender = creator if creator is not None else UNKNOWN
    names = []
    for name, decl in routes.items():
        if item["status"] not in decl.fields["work_terminal"].values:
            continue
        if creator is None and unknown is not None:
            unknown.update(decl.wake)
        creators = decl.fields["creator"].values
        if not creators or sender in creators:
            names.append(name)
    if not names:
        return {}
    body = {"item": item["id"], "rev": item["rev"], "work_terminal": item["status"],
            "creator": sender, "detail": canonical(_detail(item, creator)).decode()}
    return dict.fromkeys(names, body)


def receipt_messages(items, routes, heads, project):
    checked = set()
    for head, received in heads:
        unknown = set()
        bodies = messages(items, head, routes=routes, unknown=unknown)
        if project is not None:
            for name in bodies:
                if name in checked:
                    continue
                for actor in routes[name].wake:
                    require_wake(project, name, actor.removeprefix("role:"))
                checked.add(name)
        yield head, received, bodies, unknown


def receipt_heads(items, receipts, selected, resolutions):
    if selected is None:
        histories = items._iter_items(recover=False)
    else:
        histories = [(selected, None, items._history_revisions_locked(selected, recover=False))]
    for key, _, revisions in histories:
        retirement = {}
        roles = ()
        for head in items._iter_chain(key, history_revisions=revisions, retirement=retirement):
            if not resolutions and head["status"] in TERMINALS:
                roles = receipts.pop(f"{SOURCE}:{key}:{head['rev']}", ())
        head = retirement["head"]
        if resolutions:
            if _has_resolution(head) and head["holder"] is not None:
                yield head, ()
        elif head["status"] in TERMINALS:
            if retirement["record"] is not None:
                roles = receipts.pop(f"{SOURCE}:{key}:{head['rev']}", ())
            yield head, roles
    if receipts:
        raise Denied("Receipt does not identify a terminal revision")


def require_wake(project, name, recipient):
    """A declared wake must reach an assigned role through its opening."""
    role = project.config.roles.get(recipient)
    if (recipient not in project.roles or role is None or "queues" not in role.capabilities
            or "queue" not in role.event_wakes or name not in queue_facts.waking(project.config, recipient)):
        raise Denied(f"Cannot wake {recipient} via {name}; check project assignment, queues grant, "
                     "queues prompt section and queue wake")


def receipt_routes(project, resolutions, report):
    from . import wait_resolutions
    if not resolutions:
        routes = notice_queues(project.work_items)
        if not routes:
            raise Denied("Configure work-notice queues first")
        if not report:
            for name, decl in routes.items():
                for actor in decl.wake:
                    recipient = actor.removeprefix("role:")
                    if recipient in project.roles:
                        require_wake(project, name, recipient)
        return routes
    routes = resolution_queues(project.work_items.queues)
    by_holder = {decl.fields["holder"].values[0]: name for name, decl in routes.items()}
    for name in project.roles:
        role = project.config.roles[name]
        if not wait_resolutions.writer(role):
            continue
        if wait_resolutions.effective_mode(project.settings, name) != "reopen":
            continue
        if name not in by_holder:
            raise Denied(f"Configure a work-resolution queue for assigned writer {name!r}")
        consumer = project.config.queue_consumers.get(by_holder[name])
        if (not isinstance(consumer, wait_resolutions.Consumer) or consumer.route.name != by_holder[name]
                or not consumer.matches(project.work_items.queues)):
            raise Denied(f"Configure queue_consumers.{by_holder[name]} for assigned writer {name!r}")
        if not wait_resolutions.authorized(role):
            raise Denied(f"Enable queues capability, queues prompt and queue wake for assigned writer {name!r}")
    return routes


def delivery(heads, progress):
    # Schema 4 exact receipts survive set changes. Only the compact overflow
    # prefix requires the entire current holder set and a still-live boundary.
    role = progress.get("role")
    exact = set(progress.get("wait_resolution_tokens", ()))
    high = progress.get("wait_resolution_high_water", {})
    boundary = high.get("token")
    current = {}
    for head, _ in heads:
        if head["holder"] != role:
            yield head, ()
            continue
        token = f"{head['id']}:{head['wait_resolution']['wait_rev']}"
        if boundary is None:
            yield head, (role,) if token in exact else ()
        else:
            current[token] = head
    if boundary in current:
        total = sum(int(digest(f"wait-resolution-token-v1\0{token}".encode()), 16) for token in current)
        signature = digest(canonical(["wait-resolution-set-v1", role, len(current), f"{total % (1 << 256):064x}"]))
        if signature == high["signature"]:
            exact.update(token for token in current if token <= boundary)
    for token, head in current.items():
        yield head, (role,) if token in exact else ()
