"""Replanning evidence only. Queue delivery and wake remain independent."""
from mizu.errors import Denied
from mizu.fs import DIGEST, canonical, digest, now
from mizu.prompt_sections import included
from mizu.kernel.queues import INTEGER_LIMIT, NAME, QueueStore, _id, _instant, allows

KIND = "queue_reply"
_REQUEST = {"kind", "queue", "message_id", "responder"}
_BINDING = "reply_target_v1"


def bound(wait):
    # Old unsupported waits (including holder-shaped requests) stay inert.
    return _BINDING in wait


def _validate(wait, fields):
    if (not isinstance(wait, dict) or wait.keys() != fields or wait.get("kind") != KIND
            or not isinstance(wait["queue"], str) or not NAME.fullmatch(wait["queue"])):
        raise Denied("Invalid queue-reply wait fields")
    _id(wait["message_id"], "Queue-reply message id")
    QueueStore._actor(wait["responder"])


def stored(wait):
    """Replay checks only the durable shape, never current grants or messages."""
    _validate(wait, _REQUEST | {_BINDING})
    target = wait[_BINDING]
    if not isinstance(target, dict) or target.keys() != {"seq", "digest"}:
        raise Denied("Invalid queue-reply target binding")
    seq, pin = target["seq"], target["digest"]
    if (type(seq) is not int or not 1 <= seq <= INTEGER_LIMIT
            or not isinstance(pin, str) or not DIGEST.fullmatch(pin)):
        raise Denied("Invalid queue-reply target binding")
    return wait


def receives_queues(role):
    return ("queue" in role.event_wakes and "queues" in role.capabilities
            and "queues" in included(role))


def require_receiver(role):
    if (role is None or role.workspace != "write" or "work_items_transition" not in role.capabilities
            or not receives_queues(role)):
        raise Denied("Queue-reply holder needs queues capability, prompt and wake")


def _authorized(store, wait, holder):
    if holder not in store.wait_settings().get("roles", ()):
        raise Denied("Queue-reply holder must be assigned to this project")
    require_receiver(store.roles.get(holder))
    principal, responder = f"role:{holder}", wait["responder"]
    if responder == principal:
        raise Denied("Queue-reply responder must differ from the holder")
    queue = store.queues.get(wait["queue"])
    if queue is None or "role:*" not in queue.read or not allows(queue.read, principal):
        raise Denied("Queue-reply queue must be declared and readable by role:*")
    # Same reply wake routes as queue_facts.waking, including explicit wakes.
    if principal not in queue.wake and not allows(queue.write, principal):
        raise Denied("No queue wake route for holder")
    if not allows(queue.read, responder) or not allows(queue.write, responder):
        raise Denied("Queue-reply responder must read and write its queue")
    return QueueStore(store.root, store.queues)


def _target(queues, wait):
    name, mid = wait["queue"], wait["message_id"]
    # Refuse pending intents without recovery, even on a read-only status call.
    history = queues._history(name)
    pointer = queues._id_pointer(mid)
    if pointer is None or pointer["queue"] != name or "removal" in pointer:
        return None
    seq = pointer["seq"]
    if history is None or seq > history[0]:
        raise Denied("Incomplete queue-reply target history")
    if (queues._replaced_by(name, seq) is not None or queues._proven_gap(name, seq)
            or (seq <= history[1] and not queues._present(queues._body_path(name, seq)))):
        return None
    message = queues._retained_row(name, seq)
    if message["id"] != mid:
        raise Denied("Inconsistent queue-reply target index")
    return message, history[0]


def _binding(target):
    return {"seq": target["seq"], "digest": digest(canonical(target))}


def register(store, wait, *, actor, holder, status):
    from mizu.work_items import _queue_read_stable
    if status != "blocked":
        raise Denied("Queue-reply waits are blocked only")
    if not holder or holder != actor:
        raise Denied("Queue-reply waits require holder equal to actor")
    _validate(wait, _REQUEST)
    queues = _authorized(store, wait, holder)
    with _queue_read_stable(store.root):
        found = _target(queues, wait)
        if found is None:
            raise Denied("Queue-reply target is missing or no longer live")
        target, _ = found
        if target["author"] != f"role:{holder}":
            raise Denied("Queue-reply target must be the holder's message")
        if not queues._due(target, _instant(now(), "now")):
            raise Denied("Queue-reply target is not due yet")
        return {**wait, _BINDING: _binding(target)}


def witness(store, wait, *, holder):
    from mizu.work_items import _queue_read_stable
    queues = _authorized(store, wait, holder)
    # A page may be streaming a ledger cursor. Never wait for a queue writer
    # here; the common liveness boundary reports contention as unknown.
    with _queue_read_stable(store.root, blocking=False):
        found = _target(queues, wait)
        if found is None or _binding(found[0]) != wait[_BINDING]:
            return "impossible", "target_gone"
        target, head = found
        stamp = _instant(now(), "now")
        if target["author"] != f"role:{holder}" or not queues._due(target, stamp):
            return "unknown", "target_unavailable"
        # The bounded reverse index validates each direct edge against its
        # live message. Older entries may omit author, so use the body header.
        for _, name, seq, author in queues._referrer_entries(target["id"]):
            if name != target["queue"] or author not in (None, wait["responder"]):
                continue
            if not target["seq"] < seq <= head:
                raise Denied("Reply outside queue history")
            reply = queues._retained_row(name, seq)
            if (reply["author"] == wait["responder"]
                    and queues._replaced_by(name, seq) is None and not queues._proven_gap(name, seq)
                    and queues._due(reply, stamp)):
                return "due", "reply_due"
        return "pending", "reply_pending"
