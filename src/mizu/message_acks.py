"""Exact unit-local queue handoffs and the deterministic acknowledgement append."""
from dataclasses import asdict, dataclass

from .errors import Denied
from .fs import canonical
from .kernel.queues import AckSource, NAME, ExpectedReferenceUnavailable, _DIGEST, _id, allows
from .shared_records import MANIFEST_ROWS, ack_handle

READS = frozenset({"queue_read", "message_read", "message_refs"})


class Source(AckSource):
    def managed(self, handler):
        return handler is not None and self.queue == handler.QUEUE

    def append(self, store, role, token):
        if token != self.token(role):
            raise Denied("Acknowledgement token mismatch")
        principal = f"role:{role}"
        host = "host"
        store._grant(self.queue, principal, write=False)
        source_decl = store._grant(self.queue, host, write=False)
        if source_decl.ack_queue != self.ack_queue:
            raise Denied("Acknowledgement queue no longer matches the delivery declaration")
        # The acknowledgement destination is host-write-only: role/operator
        # direct writes are denied by declaration. The host verifies the
        # exact source queue/id/body digest/refs digest/token before appending.
        store._grant(self.ack_queue, host, write=True)
        store._grant(self.ack_queue, host, write=False)
        try:
            store.append(self.ack_queue, self.body(principal, token),
                         host, id=token[:32], refs=[self.id],
                         _expected_ref=(self.queue, self.body_digest, self.refs_digest))
        except ExpectedReferenceUnavailable:
            return False
        return True


@dataclass(frozen=True)
class Selection:
    source: Source
    # Recovery must never downgrade a managed receipt to an ordinary append.
    managed: bool

    def settle(self, project, role, token):
        handler = project.config.wait_source
        if self.managed != (self.source.managed(handler)):
            raise Denied("Acknowledgement route changed after selection")
        if self.managed:
            return handler.settle_ack(project, self.source, role, token)
        return self.source.append(project.kernel_queues, role, token)


def manifest(role, rows):
    entries = {}
    for raw in rows:
        if type(raw) is not dict or set(raw) != {"source", "managed"} or type(raw["managed"]) is not bool:
            raise Denied("Invalid queue acknowledgement route")
        source = Source(**raw["source"])
        if (not NAME.fullmatch(source.queue) or not NAME.fullmatch(source.ack_queue)
                or not _DIGEST.fullmatch(source.body_digest)
                or not _DIGEST.fullmatch(source.refs_digest)):
            raise Denied("Invalid queue acknowledgement source binding")
        _id(source.id, "acknowledgement source")
        token = source.token(role)
        if token in entries:
            raise Denied("Duplicate queue acknowledgement binding")
        entries[token] = Selection(source, raw["managed"])
    return entries


class UnitHandoffs:
    def __init__(self):
        self.offered = {}
        self.delivered = set()
        self.pages = {}

    def project(self, context, message, offered=None):
        if "body" not in message:
            return
        offered = self.offered if offered is None else offered
        queues = context.config.queues
        try:
            source_decl = queues[message["queue"]]
        except KeyError:
            return
        queue = source_decl.ack_queue
        if queue is None:
            return
        try:
            dest = queues[queue]
        except KeyError:
            return
        # Host-write-only terminal destination; fail closed when the generic
        # host protocol cannot append to the destination or consume either end.
        if queue == message["queue"] or dest.ack_queue is not None:
            return
        if (not allows(dest.write, "host") or not allows(source_decl.read, "host")
                or not allows(dest.read, "host")):
            return
        role = context.role.name
        source = Source.bind(message, queue)
        token = source.token(role)
        if token not in offered and len(offered) == MANIFEST_ROWS:
            return
        offered[token] = source
        message["ack_token"] = token
        message["ack_handle"] = ack_handle(context, token)

    @staticmethod
    def _opening_messages(queues):
        for queue in queues:
            for row in queue.get("messages", ()):
                yield from (row, *row.get("refers", ()))

    def preview_opening(self, context, queues):
        """Project exact tokens without retaining sources before prompt fitting."""
        offered = dict(self.offered)
        tokens = set()
        for message in self._opening_messages(queues):
            self.project(context, message, offered)
            if "body" in message and "ack_token" in message:
                tokens.add(message["ack_token"])
        return tokens, offered

    def commit_opening(self, queues, candidates):
        """Retain only acknowledgements whose bodies remain in the opening."""
        tokens = {message["ack_token"] for message in self._opening_messages(queues)
                  if "body" in message and message.get("ack_token") in candidates}
        self.offered.update({token: candidates[token] for token in tokens})
        return tokens

    def opening(self, context, queues):
        tokens, candidates = self.preview_opening(context, queues)
        return self.commit_opening(queues, candidates)

    def result(self, context, op, result):
        rows = [result] if op == "message_read" else result["messages"]
        for message in rows:
            self.project(context, message)
        return rows

    def handoff(self, rows):
        self.delivered.update(row["ack_token"] for row in rows if "ack_token" in row)

    def paged(self, cursor, result, rows, text):
        pending = {row.get("ack_token") for row in rows} - self.delivered - {None}
        if not pending or cursor in self.pages:
            return
        start = 0 if "messages" not in result else text.index(b'"messages":[') + len(b'"messages":[')
        spans = []
        for row in rows:
            end = start + len(canonical(row)) - 1  # no trailing LF inside a JSON value
            if row.get("ack_token") in pending:
                spans.append((start, end, row["ack_token"]))
            start = end + 1  # comma between array values
        if len(self.pages) == MANIFEST_ROWS:
            del self.pages[next(iter(self.pages))]
        self.pages[cursor] = (spans, [])

    def page(self, response):
        cursor = response["cursor"]
        if cursor not in self.pages:
            return
        spans, ranges = self.pages[cursor]
        start = response["offset"]
        end = start + len(response["page"].encode("utf-8"))
        # Merge adjacent pages as well as arbitrary overlapping result_read
        # slices. Track only bytes intersecting remaining candidate messages.
        covered = []
        for lo, hi, token in spans:
            if token in self.delivered:
                continue
            if lo < end and start < hi:
                covered.append((max(start, lo), min(end, hi)))
        merged = []
        for lo, hi in sorted(ranges + covered):
            if merged and merged[-1][1] >= lo:
                merged[-1] = (merged[-1][0], max(hi, merged[-1][1]))
            else:
                merged.append((lo, hi))
        # A bound on fragmented reads, not on normal contiguous paging.
        if len(merged) > 2 * MANIFEST_ROWS:
            raise Denied("Too many disjoint queue result pages; read contiguous pages")
        spans_left = []
        for lo, hi, token in spans:
            if any(a <= lo and hi <= b for a, b in merged):
                self.delivered.add(token)
            if token not in self.delivered:
                spans_left.append((lo, hi, token))
        if spans_left:
            self.pages[cursor] = (spans_left, merged)
        else:
            del self.pages[cursor]

    def selected(self, finished, handler):
        sources = (self.offered[t] for t in finished.get("ack_events", ()) if t in self.delivered)
        return [asdict(Selection(source, source.managed(handler))) for source in sources]
