# Kernel

Mizu is an operating system for autonomous model roles. This document is the
normative specification of what the kernel provides. Everything not described
here is deployment policy: it lives in the deployment's configuration and
policy files, and the kernel neither knows nor enforces it.

## What the kernel is and is not

| Part | Provides | Never decides |
|---|---|---|
| Units | Start, stop, interrupt and resume a unit of model work for a configured role; engine drivers, sessions, resource bounds, sandboxed execution, isolation, tool grants; content-addressed workspace snapshots | Which role exists, what it should do, what a good result is |
| Scheduler | Execution slots, the admission queue, cache-aware placement; wakes a role only when a message arrives in a queue it is woken by, or when a delayed message becomes due | Priorities between kinds of work, what counts as progress |
| Queues | Named, declared message queues: authenticated append, durable per-reader delivery facts, delayed delivery, references between messages | What a queue is for, what a message means, what any message "closes" or "completes" |
| Accounting | Request budgets, token usage, time | Spending policy |
| Drivers | Opaque operations on external systems (version control, CI, search, dependency materialisation); what they observe arrives as messages in a configured queue | Forge, CI, branch or review semantics |
| Tools | Model-facing operations over the parts above | How a model should behave |

Rules for kernel code:

- No role, purpose, queue name, message kind, state, lifecycle, branch name or
  workflow appears in kernel code. Proposals, decisions, questions, answers,
  notices, work items, reviews, audits and completion are all deployment
  policy: queues the deployment declares, and the role policy text that says
  what to do with their messages.
- The kernel has no notion of a record's state. Nothing is "open", "accepted",
  "answered" or "done" to the kernel. A message is appended, delivered and
  delivered; anything more is a reading of messages that roles, the
  dashboard or operator tooling make.
- Documented defaults for mechanism parameters are fine; example
  configurations ship under `examples/`.
- The kernel enforces integrity only: authentication of the author,
  append-only history, fail-closed validation of declared message schemas,
  bounded reads and writes, isolation, grants, budgets, and the single holder
  of a writable workspace (a resource property, not a role type).
- Model-facing text states facts: which tools exist, what each does, what an
  outcome causes. Instructions about behaviour belong to role policy files.
- The kernel does no work on a fixed idle cadence. A daemon sleeps until a
  message arrives in a queue that wakes it or the earliest delayed message
  becomes due. The one-time bounded queue-identity migration is an explicit
  exception: while pending, its owner schedules maintenance passes. External
  systems that cannot notify the host are observed by a driver; the cost of an
  unchanged observation is one bounded driver call.

## Queues

A queue is declared by the deployment:

```toml
[queues.proposals]
write = ["role:*", "host", "operator"]   # principals that may append
read = ["role:writer", "operator"]       # principals that may read
wake = ["role:writer"]                   # readers woken by a new message (subset of read)
remove_wake = false                      # default false; wake prior readers on removal
# remove = ["role:writer"]                # explicit cleanup authority; default []
removal_binding = false                  # default false; bind removal tombstones to source and delivery
retain_days = 30                         # body age, default 30; 0 disables age-based removal
# expire_unread = true                  # opt in to expiry without delivery facts
# expire_with_ref_targets = ["evidence"]  # couple age expiry to refs into declared target queues
# generic_write = true                  # explicit opt-in to model-facing generic queue_write; omission denies it
# independent_delivery = true            # opt-in: each delayed message delivers on its own time; default false (FIFO head-of-line)
operation_retain_days = 30               # operation age, default 30 with either body policy
# ack_queue = "handled"                  # optional declared destination for finish acknowledgements
# until_ack = true                       # opt-in: role readers stay pending until they acknowledge; default false
# query_indexes = ["title"]              # exact candidate scopes on declared scalar fields
# query_live_indexes = ["title"]         # optional subset for explicit removed=false queries
# retain_last = 1                        # keep newest N (no wake or age-expiry options)
# [queues.proposals.delivery_audit]      # optional auditor -> delivery targets; default {}
# operator = ["role:writer"]             # both sides need queue read; explicit target selection is required
[queues.proposals.schema]                # optional; without it the body is any bounded JSON object
title = {type = "string", max = 200, required = true}
body = {type = "string", max = 65536}
```

- `snapshot_refs` (default `[]`) lists distinct snapshot citations in message
  bodies. Each entry names a declared `digest` field, or `field.member` for
  a declared `string` containing JSON. The single member uses queue field name
  syntax. For example, `snapshot_refs = ["snapshot", "delivery.snapshot_id"]`
  accepts a direct digest and a string encoding an object with a `snapshot_id`
  digest. Absent or null optional fields and encoded JSON `null` cite nothing.
  In an object the member is mandatory unless marked with a trailing `?`,
  as in `wait.snapshot_id?` or `kind=wait:body.snapshot_id?` (selector syntax
  below). Only snapshot members take `?`; do not list both forms of a path.
  Publication declarations have no effect on this requirement.
  Present members must be 64 lowercase hex digits; malformed or
  duplicate-key JSON is refused. Normal field and message bounds apply.
  Append checks syntax, not snapshot existence or publication. Grant writes
  only to trusted producers: citations can pin storage or prevent GC. Producers
  selecting a manifest must hold publication through append, before the queue
  lock. Keep declarations in force for as long as retained rows need protection.
- `publication_refs` (default `[]`) lists distinct exact receipt citations. As
  above, use a digest field or `field.member`. Here the encoded value must be
  an object: an absent member cites nothing, a present member must be a digest.
  Optional absent/null fields cite nothing. To reuse a field for different
  payloads, prefix the path with `tag=value:` where `tag` is a required string
  field and `value` a declared choice using field-name syntax. For example,
  `kind=wait:body.publication_id` parses `body` only on `kind="wait"` rows.
  The same bounds, duplicate-key rejection and trusted-writer rules apply:
  append checks syntax, not existence. Hold `publication.lock` from selecting
  a receipt through append. Every retained body counts, even after delivery or
  supersession. See [receipt retirement](operations.md) for scan limits.
- Principals: `role:<name>` (an authenticated unit of that role), `role:*`
  (any role), `host` (host components acting through the host: the check
  runner, drivers, operator tooling), `operator` (an operator-authenticated CLI
  call). The kernel binds the author; a message never names its own author.
- Schema field types: `string` (`max`, optional `values`), `integer`
  (`min`/`max`), `boolean`, `instant` (aware ISO time), `digest` (64 lowercase
  hex), `id` (a message id), `principal`, and `list` of one of these
  (`max_items`). `required` fields must be present. Unknown keys, unknown
  types and options that do not apply to a type refuse the configuration.
- The model-facing generic `queue_write` path additionally requires an
  explicit boolean `generic_write = true` on the queue. Omission or `false`
  refuses the path; it never inherits from `write`, and no queue name or
  branch changes the rule. `QueueStore.append` is the trusted programmatic
  path and stays governed by the existing `write` grant and schema; native
  work tools remain the current authority for work, and userland writer
  wiring or cutover is not established.

### Explicit message acknowledgements

A queue may set `ack_queue` to a declared destination. The destination is
host-write-only: its `write` must be host-only (no `role:*`, `role:<name>` or
`operator`), and the host must be able to read the source queue and the ack
queue and to write the ack destination. The deployment must not set
`ack_queue` to the source itself, and an acknowledgement destination must not
itself set `ack_queue` (no self or nested ack chains). A declaration that
leaves the host unable to append to the destination or to read either end
offers no tokens; the unit fails closed. This does not grant a new queue
capability or change wake accounting, and delivery is not ack: receiving or
recording delivery for a message never acknowledges it. The destination must
accept refs (so `retain_last` is not allowed) and the body fields
`source_queue` (name), `source_id` (id), `source_digest` (canonical source
body digest), `source_refs_digest` (canonical ordered source refs digest),
`ack_token` (digest) and `principal` (the authenticated handling principal,
`role:<name>`). If a destination schema is declared, it must require
these fields with those types, allow this source queue in `source_queue.values`
when constrained, and require no other fields.

A dispatched opening (including embedded referred messages), `queue_read`,
`message_read` or `message_refs` may expose `ack_token` alongside a message
body. Metadata-only references, removed rows, `queue_query` and writes do not
qualify. The token is SHA-256 of the canonical JSON array
`["queue-message-ack-v1", role_name, source_queue, source_id, body_digest, refs_digest]`;
the two digests are SHA-256 of canonical JSON (sorted keys, compact UTF-8,
trailing LF), with refs in their stored order. The token stays bound to the
handling role and the exact source message. A unit tracks at most 512
unique token bindings, including partial results; later new messages are
readable but have no token in that unit. For paged tool results the full
message must have been returned across pages. The tracker retains at most
512 in-flight page cursors, evicts the oldest incomplete one on overflow,
and accepts at most 1,024 disjoint byte ranges per cursor; re-read the message
or follow contiguous pages if needed.

Each actionable delivery includes its full `ack_token` (64 hex) and an opaque
`ack_handle` (16 hex) derived from the run, authenticated role and token.
In `finish.ack_events`, select up to 512 handled events by either exact value,
never by prefix. Only deliveries to this role in this unit qualify. Unknown,
ambiguous or duplicate selections refuse the entire finish before intent;
correct the reported zero-based indices and retry, using full tokens for any
handle collisions. Settlement uses only full tokens. A token alone is not
proof of delivery; it must match the current unit's handoff. Omitted tokens
are not acknowledged, and neither failure, a harness bound, nor joining a
check appends an acknowledgement. A successfully handled `blocked` finish
does acknowledge its explicitly selected tokens, like any other success.
Selected message bindings are persisted in the existing delivery settlement
at `begin`, before any effect; no parallel ledger is created. Only after a
successful finish and execution closure does the host append, authoring the
message as `host` with the handling principal in the body, `id =
ack_token[:32]`, `refs = [source_id]`, and the six body fields above. The
host verifies the exact source queue/id/body digest/refs digest/token before
appending. The normal queue ACL, schema, exact retry and operation retention
rules apply. Settlement retries the same deterministic ID, body and refs,
and will not create a new acknowledgement if the source is gone or changed.
A consumer can recompute the token from an authenticated retained ack even
if the source body and refs have been removed; this checks the receipt's
binding, not independent proof of delivery. The ack is a message, not a
source change or a work-state transition. A consumer
may read a retained source again in a later unit and select its token then;
by default `queue_read` without a cursor still skips already delivered messages,
and a host-authored ack credits the host on append, so page ack history
explicitly with a cursor.

With `ack_queue`, `until_ack = true` (default `false`) makes each role's
implicit reads, openings, wake scans and normal age retention wait for its
exact host acknowledgement instead of delivery. Omit a token and the body
remains pending for another unit. Prompt notices, delivery audit, explicit
history, non-role readers and source removal, replacement and expiry rules
are unchanged. Settlement rechecks the reader grant and destination.

Keep receipts while the source is live: set destination `retain_days = 0`
or include the source in `expire_with_ref_targets`. Separate acknowledgement
runs bind the destination and its content revision. Without a valid run,
the reader checks the host message by deterministic ID, body and reference.
Removing a receipt or switching destinations can reopen work; the old ID
remains reserved while its message or retry evidence survives, so drain
live sources before changing destinations.

### Messages

```json
{"queue": "<name>", "seq": 41, "id": "<32 hex>", "author": "<principal>",
 "at": "<instant>", "deliver_at": "<instant or null>", "refs": ["<id>", ...],
 "replaces": "<id, only when set>", "body": {...}}
```

- A message is immutable and stored create-only. `seq` is gap-free per queue.
  `id` is generated by the kernel or supplied by the writer for exact retries
  within the reservation window (see Operation retention). A generated id has
  no retry guarantee after body retirement.
- `refs` lists ids of earlier messages in any queue the author may read. The
  kernel records them and offers lookup in both directions; it attaches no
  meaning to a reference. An answer or a decision is
  simply a later message that refers to an earlier one, in whatever queue the
  deployment declares for it. References make threads: a message that refers
  to another wakes that message's author (when the author is a role that may
  read the reply), whatever the queue's `wake` list says. A unit opening may
  embed due, readable referenced bodies as context, each once and none already
  delivered, within the deployment's reference budget; the read budget bounds
  the immutable message-record bytes loaded through a bounded lookup under
  the queue lock (body plus id, queue, seq and other metadata, so metadata
  counts toward read I/O), while a separate embedded-body budget, never larger
  than the configured value, bounds body bytes embedded; these limits are
  separate, not additive. A record larger than the remaining read budget is
  refused without loading and becomes an exact-id `budget` stub without
  consuming read bytes, so later refs may still fit. A loaded delayed record
  still charges its record bytes while its body stays withheld without credit.
  Once either budget is actually spent later refs stay unexamined and the
  parent is marked `refers_truncated`.
  Exact `refs` ids remain visible, and `message_read(id)` retrieves an omitted
  body. Future or unreadable refs remain withheld. When the final serialized
  opening would exceed the selected driver's local prompt cap, the dispatch trims only
  queued bodies -- referenced bodies first, then newest top-level bodies so
  the oldest due messages fit first -- replacing each body with
  `body_omitted: "prompt_budget"` while keeping its exact `id`/`queue`/`seq`/`refs`
  metadata and no `ack_token`; `message_read(id)` retrieves any omitted body,
  and only serialized bodies are credited as delivered. When a dispatched
  handoff makes no new body-delivery progress, each handed stub records a
  per-reader retrieval notice bound to the exact body and reference digests, so
  the same unchanged stub does not wake repeatedly. A handoff that records
  other body deliveries leaves remaining stubs eligible for ordinary draining.
  A notice never counts as delivery, is retired with its message, and a later
  body handoff or read supersedes it. Its canonical record is bounded to 512
  bytes; invalid or oversized notices cannot suppress the pending stub.
  Openings prioritize pending messages without valid notices; noticed stubs
  remain pending and are shown when no
  unnotified message takes the bounded view, or can be retrieved by exact id.
  A question needs no
  waking queue for its answer to reach whoever asked.
- `deliver_at` delays delivery: the message is stored at once but is neither
  delivered nor wakes anyone before that instant. Delayed messages are the only
  timers: a deferral, a revisit or a deadline is a message to oneself or to
  another role with a delivery time. A delayed revisit is a hint, not
  authority: deployment consumers recheck the current decision chain with
  `message_refs` and may read a stale revisit without acting. A revisit that
  is no longer wanted is replaced (below), which ends its wake and its gate.
- `replaces` names an earlier message by the same author in the same queue.
  The new message is the current version; it is delivered and wakes like any
  message. The replaced one is no longer delivered to a reader that has not
  received it, no longer wakes, and no longer gates a contiguous read; every
  read of it (by id, by history page, through refs) carries `replaced_by`.
  Readers that did receive it get the new message. A rewrite and a withdrawal
  are both replacements; what the new body says is the deployment's business.
  Only the latest version can be replaced, so versions form one chain, and a
  queue with `retain_last` accepts no replacement. Who may replace is policy,
  declared per queue as `replace` beside `write`, `read` and `wake`; its default
  is `["author"]`, which reproduces the author-only rule. The linear chain,
  authenticated author and recorded order stay in the kernel. A supplied id
  makes replacement retries exact, including the original `replaces` id even
  after the target is gone (see Operation retention).
- `remove` deletes a message body under a queue's declared `remove` authority,
  whose default is the empty list (nobody). `mizu_queue_remove` uses the `queues`
  capability and that authority. A durable intent commits the removal before
  any removal fact or body mutation. Normal by-id access completes an
  interrupted intent before exposing a body; `queue_query` and an exact
  `QueueStore.message(..., no_recovery=True)` inspection instead return busy
  until recovery completes. The non-recovering point lookup still checks the
  actor's read grant and due time and cannot record delivery. While retained,
  a removal fact gives by-id, history and ref reads
  a minimal `{id, seq, queue, removed: {by, at, id}}` row, with no body, due
  check or delivery credit. With `removal_binding = true` (a boolean, default
  `false`), a new explicit removal also writes `removed.binding` in that row:
  `{author, body_digest, refs_digest, deliver_at}`. `author` is the original
  message's authenticated principal, not the remover (`by`); `deliver_at` is
  the exact scheduled-delivery timestamp, or `null` for immediate messages.
  The digests are lowercase SHA-256 hex of the exact stored body and ordered
  `refs` array, each encoded separately as canonical JSON (sorted keys,
  compact UTF-8, trailing newline). The binding is part of the removal
  intent's fingerprint, and replay verifies it against the captured message.
  It adds no body, reference list, access or retention. Existing content-only
  bindings remain readable as committed; they are not upgraded and cannot
  prove delivery timing that they did not retain. Unbound older tombstones
  never acquire a binding.
  A queue may declare `remove_wake = true` (default `false`) to wake only
  readers on its `wake` list who already received the message. Other authorized
  readers can still read the removal fact.

- Removal reach: the kernel removes message files, delivery facts, skip
  entries, obsolete replacement records, outgoing refs, and eligible id pointers
  under its root. Explicit removals keep their tombstones for operation retention
  and while a live dependency needs them. A removed message's bounded id pointer
  also retains exact `(id, queue, seq)` targets from its outgoing refs; this keeps
  a removed tail visible to scoped history queries while any preceding identity
  survives. The pins expire with those identities, and sequence matching prevents
  later id reuse from extending the hold. `message_refs(id, direction="to")` still
  lists readable referrers to an explicitly removed target; its incoming index
  is removed with the last ref.
  The retirement intent makes interrupted cleanup resumable. A body already
  handed to a model session, a stored unit opening, a run record, an external
  system or a backup is outside the kernel's reach and must be handled by its
  owner; the kernel does not rewrite it.

### Internal conditional append guards

Trusted callers may use the private `QueueStore.append` guards; they are not
exposed by `queue_write`. Both require one exact referenced message pinned by
its queue, canonical body digest and ordered-refs digest, checked under the
append lock even for an exact caller-ID retry. `_expected_tail=(queue, id)`
permits a new append only when the source has no same-queue incoming references.
The alternative `_expected_referrers=(queue, id, ids)` requires the bounded
same-queue incoming referrer-ID set to equal `ids`; each indexed referrer is
checked against its live message body. The set is bounded by `MAX_REFS`, and
cross-queue references are excluded. A changed source or referrer set raises
`ExpectedReferenceUnavailable`; malformed or conflicting pointers fail closed.
The guard checks a caller-supplied relation, not
its policy meaning, and the source check and append are atomic.

### Delivery

- Each reader principal has one create-only delivery fact per delivered
  message, stored beside that message. A read delivers the oldest messages in
  `seq` order that are due and pending for that reader, bounded per page.
  `next` never crosses a message that is not due yet: delivery is a contiguous
  run from the retained prefix, so a delayed message blocks later messages for
  that reader. A read stopped at one reports `delayed: true`, `next` at the last
  delivered message and `more: true`; wake on the message's due time to resume.
  A queue may instead declare `independent_delivery = true` (boolean, default
  `false`): each delayed message then delivers on its own time with no
  head-of-line blocking. Pending/opening views, consuming reads, `due` and
  `next_delivery` skip future rows instead of stopping at them, and
  `next_delivery` returns the minimum future wake-eligible deadline. Skipped
  rows are never counted, delivered or exposed before they are due; an explicit
  `cursor` history page keeps head-of-line semantics and never exposes a future
  body. For explicitly wake-listed readers using delivery facts on independent
  queues, `due` and `next_delivery` share a store-local idle prefix. Until its earliest deadline
  or clock rollback, scans recheck that minimum and inspect only appended rows,
  rescanning if the minimum retires. Prompt notices are always checked live.
  `cursor` is only a page position through history: it chooses where a read
  starts, and the rows any read returns are recorded delivered, cursor or
  not. Messages already removed by retention leave a gap that reads cross.
  A by-id `message_read` hands over a body only when it is due, including a
  body embedded in a response's referred thread. `message_refs` stays a
  listing: an authorized reader can find a pending reference, but its body is
  withheld until due; a due body returned by the listing is credited like any
  other handoff.
- Appending a due message, or a delayed message becoming due, touches
  `wake/<role>` for each role in the queue's `wake` list. A queue wakes while it
  holds a due, wake-eligible message pending for that reader. A dispatched unit records delivery for exactly
  the queue messages its serialized opening showed; a role whose prompt omits
  the optional `queues` section is handed no queue content, is not woken by
  queues, and credits nothing, so a shown message wakes once and an unshown
  one stays pending. A reader is not woken
  by its own message, except a delayed one, which is a wake its author asked
  for. A reply also wakes the author of the message it refers to (see `refs`).
  The service manager watches the wake files (systemd PathChanged, launchd
  WatchPaths, or the resident daemon's own watch). The scheduler sleeps until
  the next wake or the earliest `deliver_at`.
- Older `cursors/` and `woken/` files are converted to delivery facts once on
  first use and marked as migrated; afterwards delivery facts are the only
  reader state.

### Retention

With positive `retain_days`, an aged message can be removed when no retained
message refers to it. By default, every concrete reader in `read` must also have
a delivery fact (an acknowledgement for `until_ack` role readers), unless
a replacement fact says a newer version superseded it.
A replaced message is never delivered, so it can never gain a delivery fact; its
replacement fact ends its lifetime without waiting for delivery. A `role:*`
grant names no concrete reader and fails closed: it does not satisfy the default
delivery condition.

A queue may set `expire_unread = true` to make age expiry independent of reader
delivery, including when a reader is `role:*`. This opt-in defaults to false
and requires positive `retain_days`; it is incompatible with `retain_last` and
overrides only the delivery condition, not incoming references. An unread
message that is still referenced therefore remains available until its
referrers retire. When an unreferenced message expires, normal durable
retirement removes its body, delivery/replacement state and outgoing refs,
allowing messages pinned only by those refs to reach their own end of life.

`expire_with_ref_targets` is an optional list of distinct declared queue names
(default `[]`); a nonempty list requires positive `retain_days` and no
`retain_last`. It adds a condition to age expiry, independent of `expire_unread`.
An aged source stays live while an outgoing ref into a named queue points to a
live message or a tombstone that could not yet retire without that one ref.
The target queue's bounded operation housekeeping must have expired the
relevant operations; any other referrer or tombstone dependency still holds
both records. Refs to other queues do not add this condition. When age
retirement releases the last ref to an eligible named tombstone, the same
replayable cleanup retires it by exact id without waiting for its queue's
next tombstone sweep. The option changes neither access nor explicit removal.

`retain_days = 0` disables age-based body removal and cannot be combined with
`expire_unread = true` or a nonempty `expire_with_ref_targets`. Messages stay
until an authorized explicit `queue_remove` call. This is useful for durable
userland records whose end of life is decided by policy rather than a date;
the queue must declare an appropriate `remove` authority to retire those
records. Without one, bodies are intentionally permanent. Operation records
remain governed independently by `operation_retain_days`.

Age retention is done by the kernel when it next appends to, reads, or queries
that queue; it never runs on a timer of its own. Retention is per-queue
configuration with the default above; there is no total cap. When an older
referenced message holds the retained prefix back, retention continues past it
and later removals leave holes above the prefix.
`queues/<queue>/retain.json` records the contiguous retained prefix (`seq`),
scan high-water (`scanned`), and a retention `revision`. An optional `sweep`
cursor revisits the examined range in bounded chunks when a reference pins the
prefix. `scanned` schedules work; it does not prove a deletion. Before unlinking
a body, retention writes a prune intent and an exact
`queues/<queue>/pruned/<seq:020d>.json` fact (`{"seq": seq}`). Replay restores
missing proof for an already-absent body or cancels an uncompleted prune without
unlinking a live body. Explicit removals use their own removal fact instead.

Query skips an absent slot above the prefix only with a removal fact, an exact
prune fact, or a captured legacy boundary. Pruned slots consume a query candidate
but never match; unexplained gaps and malformed evidence fail closed. The prefix
and its pending compaction range are written durably before redundant markers
are removed by sequence. An interrupted pass replays just that range. Marker and
progress changes advance the revision and stale existing continuations,
including unfinished counts.

On upgrade, a previous `scanned` high-water is captured as `legacy_scanned`.
Bounded batches classify the range from `legacy_next`, recording exact markers
for missing bodies that lack removal facts and leaving live bodies intact.
Only the unprocessed part can still use the captured boundary as proof. Once
processed, the compatibility range is retired; older `{seq}`-only files retain
their prefix but supply no evidence above it. Each pass handles at most one
bounded window of sequence work. A young or undelivered message, an unexplained
gap, or a `role:*` grant still holds forward scanning.

A queue may instead declare `retain_last = N` (1..64) for writer-owned count
retention: only the newest N messages are kept, regardless of delivery facts.
This mode excludes both `wake` (removal must not drop a wake edge) and
`retain_days`, and refuses messages with refs or delayed delivery that would pin
older history. A message another queue refers to is kept for id-addressable
reads, but it does not hold the prefix back: removal advances past it so the
queue stays bounded and readers see the newest facts. Such a message is
removed when its last referrer goes away. Removal is bounded per append or
read and advances the retained prefix, so later scans skip the holes.

### Operation retention

`operation_retain_days` is a positive integer (default 30), independent of
`retain_days` and compatible with `retain_last`. Each committed append,
replacement and explicit removal writes one immutable record under
`queues/<queue>/operations/`. Its sequence is queue-local, distinct from the
message sequence, and never reused; its time is nondecreasing even if the clock
moves back. The record holds bounded metadata and a SHA-256 fingerprint of the
canonical authenticated request, not a copy of the body. Append fingerprints
include the queue, actor, resolved id, body, ordered refs, exact `deliver_at`
string and `replaces` id; JSON object key order is immaterial. Version-1
replacement facts also store the predecessor's exact `predecessor_id` and
`predecessor_seq`; commit and replay match these to the request and resolved
message. Versionless replacement facts from older stores remain readable but
their predecessor is unknown: readers never infer it from a body or relationship
index, and a partial version-1 target is corrupt. The shared intent replays the
same record and message, index, delivery and wake effects under the queue lock.
Wake files are repeatable hints, not additional events.

An exact caller-id retry does not append or revalidate old reference or
replacement targets. It returns the full message (including `replaced_by` if
set) while the body exists. If only the original operation is retained, it
returns `{id, queue, seq, operation, kind, at}`: `seq` is the original message
sequence, `operation` is its operation sequence, `kind` is `append` or
`replace`, and `at` is the recorded operation time. A version-1 replacement
receipt also includes `predecessor_id` and `predecessor_seq`; a legacy receipt
omits them because its target is unknown. This receipt contains no body and
supplies no delivery or query row. Different requests for a reserved
id are refused; if neither body nor operation proves a match, retries also
fail closed while the identity remains reserved. Once released, reuse is a
new append with a new sequence; do not rely on indefinite deduplication.

Records expire in order once their operation age is reached, even if the body
is still live. A caller id stays reserved while an operation on it is retained,
its body exists, or a live reference or replacement needs it. Outgoing refs
are retired with their source; a removed target retains its incoming index
while a referrer is live. A retained body's `replaces` or `replaced_by` pins
that exact id, including generated ids. Once a removal fact is no longer
needed and its operation and dependencies have expired, the writer records
exact prune proof above the retained prefix before deleting the fact. The old
row disappears, its slot still has proof, and affected query continuations
stale; changing only the operation journal does not change the query view.

Append, remove, page, by-id, ref and query access drive cleanup under the queue
lock, with no timer. Retained-record work for one access never exceeds
`MAX_RETENTION_SCAN` (256): operation maintenance (identity drain and message
high-water discovery, operation expiry, tombstone sweep) shares its remaining
budget with body retention, which also reconciles retirements within the same
bound. A coupled expiry check inspects only the examined source's bounded
outgoing refs and exact target metadata; it never scans a target queue. Legacy
root discovery adds only the fixed standard queue-root layout entries plus its
allocated scan batch, independent of retained message count.
A live exact-request retry need not do housekeeping. Held identities and
blocked retirement intents rotate behind unexamined work, so neither can
starve later cleanup. The
retirement pass processes at most its `limit` entries and returns that bounded
work count; blocked entries rotate out of the active bucket, and copies of
an already-quarantined ID move to unique evidence in
`retire-conflicts.d/` outside the scan buckets without overwriting any copy,
keeping the ID reserved via the stable marker. The active buckets are
`queues/retire-next.d/` and
`queues/retire.d/`, names that cannot overlap configured queue directories.
New intents enter the other bucket. Upgrade replay uses the same bounded
budget to inspect non-layout entries in the former `queues/retire/` bucket;
the finite standard queue-root files and directories are left untouched when
`retire` is a declared queue. Structurally valid intents for declared queues
replay, and valid intents for undeclared queues move intact into a reserved
bucket without replay authority. Malformed intents and non-intent entries move unchanged into
`retire-conflicts.d/` so they cannot pin discovery or authorize cleanup. That
directory is preserved evidence, not a cleanup source. Only a
validated intent for a declared queue licenses cleanup. Conflicting copies
hold the id for repair rather than overriding one another. Expiry and id
release may lag until enough accesses have driven those passes.

On upgrade, a frozen legacy id index is drained in bounded, replayable batches
while looking up both generations, and every captured message sequence
(including count-retained history) is scanned with the remaining budget to
reconstruct missing pointers with migration grace and verify known identities
and operation/relationship metadata. Discovery rebuilds both replacement
dependencies, even when the other endpoint's pointer is already gone. An old
body can prove an exact retry, but a bare legacy tombstone cannot mint a
receipt: its grace age starts at migration. Body pruning pauses until dependency
discovery finishes, so migration cannot lose an undiscovered identity. No ids
are released and new caller ids return busy until discovery finishes. History
never returns a partial row while discovery is pending; legacy facts without an
inline id fail closed. The in-progress roster is validated against declarations
and an unfinished migration fails closed if that roster changes. On completion
the roster is discarded; older completed markers discard it on first use, so
completed migration metadata does not pin later declarations. Removed queues
remain inaccessible, and live references to them still fail closed. Old pending
intents with known requests replay into the journal; corrupt or conflicting
metadata never licenses reuse or an unexplained gap.

The resident project daemon advances one bounded identity-discovery pass
independently of queue traffic, including while the project is paused or
disarmed. A pending scan schedules another pass after one second; normal queue
operations may also advance it. Project status reports the migration state and
next sequence cursors, and marks operator due counts unavailable while the
migration still holds queue history behind its write gate.

## Host writers

Host components write through the same append operation, into queues the
deployment names in their configuration:

- the check runner writes each finished check's result (command, snapshot,
  status, evidence digests);
- each driver writes what it observes (for example CI results or a changed
  remote ref);
- operator tooling and the dashboard write operator messages.

None of these queue names, and no message vocabulary, is known to the kernel.

## Ready work

The host's ready-work page is a role-scoped reading of recorded work, not a
queue of intentions. An open item visible to the role is ready; a held doing item stays actionable, and an item carrying a
registered wait re-enters the page only when recorded evidence makes that wait
due, impossible, absent or terminal. Pending, unknown and receipt-bound waits
stay held. The pending-wait count is a display fact; the change
fingerprint binds ready membership and terminal or resolution evidence.
Observer admission folds indexed static contributions and evaluates visible
waits; the finish page uses the same role-scoped eligibility and fingerprint.
Ready work and an unchanged progress record are observed facts: the
kernel records them at finish and never refuses a finish because of them. It
still refuses integrity failures — malformed or unbound evidence, a missing
grant, an undelivered acknowledgement, a broken continuation handoff, or an
unverified `done`.

## Finishing a unit

A unit ends with `finish`. The outcomes a role may use and their effects are
declared per role:

```toml
[roles.writer.outcomes]
continue = {readmit = true}
wait = {readmit = false}
```

- `readmit = true` asks the scheduler to admit the role again as soon as a
  slot is free. Otherwise the role sleeps until a message wakes it.
- A unit that is re-admitted on unchanged input and makes no progress is a
  no-progress unit whatever outcome it chose; the configured no-progress
  allowance and fresh-session recovery describe that fact, never a refusal.
- Every writer finish records bounded ready facts: all role-scoped ready rows,
  their total and signature when the complete page is readable, or an unknown
  fact on an evidence gap. It also records the count of pending held wake facts
  for its author, or unknown if that state cannot be read. Both facts are
  inspectable in snapshot progress and project status.
- The kernel attaches no other meaning to an outcome name.
- Snapshots created by a role run record that role as `author`, readable as
  `snapshot.get("author")`; system-created snapshots have no author. This fact
  serves wake subscriptions, not ownership or authority.

## Held snapshot facts

When a typed review verdict, a durable publication receipt, a passing CI
acceptance, or an exact terminal CI observation is recorded for a snapshot that
names an `author`, the trusted producer writes a bounded wake fact for that
role. Review rows name the reviewer and verdict. Other facts use
`<kind>:<snapshot-id>:<evidence-id>`: `published` identifies a publication
receipt, `ci_passed` identifies a retained passing acceptance, and
`ci_succeeded` / `ci_failed` identify terminal observations from the existing
CI-wait poll. The latter do not grant acceptance. An authorless snapshot has
no subscriber. The local `mizu publication record` command emits `published`
only when the durable receipt names an exact retained snapshot and its
whole-capture code digest matches. It uses that snapshot's author without
falling back to the current snapshot or matching by digest alone. Unbound
receipts are silent, and failure to record the fact does not invalidate the
receipt. Publication facts are separate from later CI poll results.

By default a held fact can wake its author in a standalone event dispatch.
The role may refuse the route with `held_fact_wake = false` or by omitting
`held_fact` from `event_wakes`. Each fact has an exact identity and an
observer-bound token: opening delivery records it once, and a completed unit
acknowledges it explicitly. The per-author file retains a bounded recent window;
ordinary publication and acceptance replay is suppressed while its fact is
retained. For CI poll recovery, the file also retains the last terminal replay
key so an interrupted append cannot be repeated even after event eviction.
These facts grant no ownership, review authority or publication right.

## Tools

| Tool | Effect |
|---|---|
| `queue_write(queue, body, refs?, deliver_at?, id?, replaces?)` | Append a message only to a queue with `generic_write = true` that the role may write to; `replaces` rewrites or withdraws the role's own latest message there. Trusted programmatic appends (`QueueStore.append` and the native work tools) stay governed by the `write` grant alone |
| `queue_read(queue, cursor?, limit?)` | Read the oldest due messages pending for the role, bounded, recording delivery; `cursor` only sets the page start (returned rows are still delivered); returns `next`, `head`, `more`, `delayed` |
| `queue_query(queue, query?, cursor?)` | Query retained message facts in descending sequence order without recording delivery |
| `message_read(id)` | Read one due message the role may read, recording delivery |
| `message_refs(id, direction)` | List readable references bounded and paged; pending bodies are withheld, due bodies are recorded as delivered |

Grants: the `queues` capability in the role's capability list, and the
per-queue `write` and `read` principals. No role holds either by default. The
host binds the acting principal; tools carry no actor or role argument. The
fixed traversal tools default to 64 messages per page and are capped at 512.

Each unit opening may also carry `operator_messages`, which supplements the
pending `queues` rows with current operator-authored messages not already shown
there. This avoids duplicating a pending message while keeping delivered
operator messages reachable. Preview text is original queue data: the author
label and projection grant no tool capability or policy authority. Each queue
row identifies the `operator` author;
each entry carries a stable `id`/`seq` and a `body_preview` of at most 2048 UTF-8
bytes or an exact-ID omission reason. A zero opening count leaves rows out but
still carries an exact query when matching rows exist. Metadata-only query pages
select current rows; due
bodies are fetched through the existing authorized, non-consuming `peek_ref`
path. Record bytes read and preview UTF-8 bytes each follow
`queue_opening_ref_bytes` in separate aggregates. Over-budget and malformed
bodies stay as exact-ID `budget` or `unreadable` stubs; delayed bodies remain
withheld. Removed, pruned and replaced rows do not appear.

Incomplete pages carry their exact `query` and opaque `next` continuation for
`queue_query`, with `pending`/`more`/`count`; complete pages need only the stable
IDs and existing `message_read` path. Roles without the `queues` capability, a
visible `queues` context section, or queue `read` authorization see no message
data. Previews use `body_preview` (never `body`), earn no delivery credit and
trim to `prompt_budget` stubs before queue bodies when over the driver cap.

### Queue query

`queue_query` checks the `queues` capability and the specified queue's read ACL
before accessing queue facts. It does not consume messages and writes no
delivery or wakes. It runs the same bounded retention and retirement
housekeeping as an append or read, so idle expired facts do not stay visible;
like the delivery readers it never recovers an interrupted append or removal,
returning busy until ordinary recovery completes instead of recording delivery
itself. It queries the root relation (`messages`) whose only order
is `[{"field":"seq","desc":true}]`. Both are defaults. A late append gets a
higher sequence regardless of its `at` timestamp. Other orders are refused
rather than sorting the whole queue. Top-level existence checks over
`references` and `deliveries` are allowed with the same bounded keyset
evaluation; their nested filters are scalar only:

* `references` lists incoming referrers from the bounded `refs/<to_id>/to.json`
  target-id index (at most 512 per target). A join must anchor `to_id` exactly
  once to the root `messages.id`; this keeps every affecting ref mutation in
  the root cursor's invalidation domain. Additional `on` equalities and nested
  scalar filters narrow the indexed referrers. Join with
  `{"op":"not_exists","relation":"references","on":{"id":"to_id"},"where":{"op":"eq","field":"author","value":"role:worker"}}`
  to find messages with no referrer by that author (or use `exists` for
  answered). Fields are `to_id`,
  `from_id`, `from_queue`, `from_seq` and `author`. Only referrers whose queue
  read grant allows the caller are included; pending referrers stay
  discoverable but expose no body and credit no delivery. Legacy pointers
  missing `author` are recovered by one exact `(queue, seq)` referrer read
  (no queue-history scan); unreadable entries are skipped before any read and
  corrupt or ambiguous authorized entries fail closed.
* `deliveries` lists the requesting actor's own delivery facts by default,
  using `_delivery(queue, seq, principal)` point lookups without creating facts
  or scanning queue history. Join with
  `{"op":"not_exists","relation":"deliveries","on":{"id":"msg_id"}}` (or
  `{"seq":"seq"}`) to find messages not delivered to the requesting actor. A
  delivery join must include one of these root-key anchors; additional `on`
  equalities and scalar nested filters constrain the indexed delivery facts.
  Fields are `msg_id`, `queue`, `seq`, `principal`, `unit` and `at`. A configured
  `delivery_audit = {auditor = [targets]}` does not widen an unqualified join:
  to include an audited target, explicitly select its `principal` with an exact
  nested `eq`/`in` filter or an `on` equality. Both auditor and selected target
  need queue `read`; configuration is refused if either side lacks it.
  Removing a target revokes visibility. Each selected principal costs at most
  one point lookup per candidate message; no queue history is scanned, and the
  existing query page and byte bounds still apply. The audit mapping and queue
  read grants are part of the joined cursor view, so a policy change stales
  continuations, like any delivery-fact change.

Joined pages never write delivery facts, even for already-due base rows, and
the whole lookup plan is validated before retention housekeeping runs.

For example, select recent matching ids and sequence numbers:

```json
{"queue":"notes","query":{"where":{"op":"eq","field":"body.topic","value":"build"},"select":["id","seq"],"limit":10}}
```

A queue may opt in to `query_indexes = ["topic"]` (default `[]`). At most 128
distinct declared scalar body fields may be indexed; each adds per-message
write and retained key cost. To select an exact candidate thread,
use `"scope":{"field":"body.topic","value":"build"}` in the query. A scope
is a single positive equality on a non-null value valid for the field, using
exact stored JSON scalar equality (including the original spelling of an
instant). It narrows the source before any ordinary `where` predicate; `where`
by itself never uses or exposes hidden body values. A scope deliberately
reveals membership for the given key to an authorized reader, including for
pending messages and explicit tombstones. Their body fields and `message`
remain null, even if the field used in the scope is selected.

A queue can also declare `query_live_indexes = ["topic"]` (default `[]`), a
subset of `query_indexes`. For a scope on one of those fields, an explicit
`"where":{"op":"eq","field":"removed","value":false}` (alone or in an `and`
chain) seeks a separate index of retained, non-removed messages. Tombstones and
pruned positions then cost no examined rows. The predicate still runs, and
pending messages are still candidates with hidden bodies. Without that scope
and explicit predicate, the query uses the ordinary source, including any
retained tombstones. No live-only behavior is inferred through `or`, `not`, or
joins.

The queue lock serializes index maintenance with append and removal recovery
and retention. Each indexed source maintains its own per-value witness count;
the signed continuation tracks candidates consumed before filtering, and the
exhausted page refuses a mismatch. Continue while `pending` is true: partial
pages do not prove completeness. Removal preserves the ordinary key but drops
the live key. Retention expires both with their candidates.

Each scoped request checks at most 64 sequence positions when backfilling its
source. An incomplete backfill returns busy without a partial page; retry.
An unexplained gap refuses either source. A proven historical removal whose
key is unknown blocks ordinary scopes for that field but does not block live
scopes. Upgrading an existing index preserves its ordinary keys and backfills
live fields from retained messages. Keep the index with the queue files: a
removed body's key may exist only there. Dropping all configured indexes
retires the index file on the next queue mutation. Rebuilding an indexed
source or changing the index declaration invalidates its scoped cursors.

Selectable metadata: `seq`, `queue`, `id`, `author`, `at`, `deliver_at`,
`replaces`, `replaced_by`, `removed`, `removed_by`, `removed_at`. Declared
scalar fields are named `body.<field>`; lists and undeclared fields cannot be
queried individually, and the internal `pruned` marker is reserved rather than
selectable. Instants use timezone-aware ISO strings. Without `select`, only
metadata and declared scalar body fields are returned.

Use `"select":["id","message"]` to opt in to the full stored body and the exact
outgoing reference list as `"message":{"body":{...},"refs":[...]}`. Lists in
the body and refs retain their order and duplicates. `message` is selection
only: it cannot be used in predicates, order or joins. It is null for removed
rows and messages not yet due at `view_at`; selected metadata is still
returned. Reading this projection does not record delivery.

Replacement does not remove a row; both links are available where recorded.
The view stops above the processed retention boundary. An explicit removal
inside that view contributes only its recorded id (if present), sequence,
queue, remover and removal time; other values are null. A retention-pruned
hole with durable proof is skipped. If the source includes the position, it
counts as an examined candidate and advances the continuation without rescanning.
A gap without a recorded tombstone or pruned proof above the boundary is
refused, not silently skipped.

The `where` expression supports `eq`, `lt`, `le`, `gt`, `ge` (`field`, `value`),
`between` (`field`, `low`, `high`, inclusive), `in` (`field`, `values`), and
`regex` (`field`, `pattern`, bounded linear-time syntax). Combine them with
`and`/`or` (`args`) or `not` (`arg`). `eq` and `in` can match an explicit null on
nullable fields. Range and regex predicates never match null; `not` negates
that result normally. Body values are null until due at `view_at`, or if absent
or removed. Neither predicates nor projections see a not-yet-due body.

Each page examines at most 64 root candidates (or sequence positions for an
unscoped traversal) and returns at most 256 KiB of serialized rows. Input
queries are capped at 16 KiB; `limit` can lower the
64-row result cap but cannot raise the work bound. The full selected `message`
counts toward the byte bound; rows are never cut. A row that does not fit the
remaining bytes is retried on the next page. If it cannot fit an empty page,
the query fails; narrow `select`. Results include `rows`, `view_at`, `next`,
`pending`, `more` and `count` (`null` by default). Set `count: true` to stream
an exact match count through the opaque continuation: `count` remains null
while `pending` is true and is the exact cumulative total on the exhausted page.
A page can have no matches and still be `pending` with `more: null`; continue
using the `next` cursor unchanged with the same query. When exhausted, `next`
is null and `more` and `pending` are false.
If the tool response is wrapped as truncated, use `result_read` to assemble
the complete query page before interpreting its rows or cursor. If a later
root would exceed the remaining examined-row budget, the query returns the
accumulated page (possibly empty) with a cursor after the last fully evaluated
root, and retries the unfinished root on the next page. A first root that
cannot fit a fresh budget is refused.

The cursor pins the query, schema, actor's view, time and queue revision,
including joined-source revisions. It is replayable deterministically on the
unchanged view; drop it to cancel or start a fresh view. Appends (including
replacements), removals, retention changes, incoming-reference changes,
changes to the caller's read access to referrer queues, and the caller's own
delivery changes refuse old cursors, including a retention sweep
that prunes a hole or advances the prefix and drops its covered proof. The
per-queue continuation key doubles as the joined-source revision token: it is
retired before incoming-ref or delivery-fact mutations, generated before
evaluation for a first-page joined query and persisted only when that page
returns a continuation. Only a query that needs a continuation creates signing
state; append publication does not consult it, and actual removal invalidates
it before unlinking the message. If a queue operation is
interrupted, queries return busy until ordinary queue recovery completes,
instead of recovering and possibly recording delivery themselves.

A query with a conjunctive root `seq` upper bound is a bounded sequence-window
read. Lower/upper bounds derive only from direct root `seq` comparisons joined
under conjunctive `and` nodes (`eq`/`lt`/`le`/`gt`/`ge`/`between` and contiguous `in`);
`or`, `not` and joined filters never narrow the window, sparse (non-contiguous)
`in` sets stay unbounded, and the predicate itself is never rewritten. The scan
covers `[lower, fence]` where `fence` is the resolved high-water
`min(upper, head)` at the first page clamped to never go below zero (valid
negative bounds read as empty results with `high_water` zero); unscoped
traversals and scoped index seeks both stop at the lower bound, and scoped
backfill covers only to the pinned fence so continuation pages never read or
index appends above it. Bounded pages expose `high_water` (the fence) and a
durable per-queue content `generation` token (`"<incarnation>:<counter>"`) for
client baselines; the opaque continuation pins that same fence and reuses it
despite later appends above it. The token lives in
`queues/<queue>/query-generation.json` as `{incarnation, generation}` and its
counter advances before retroactive sequence-content changes (explicit removals,
retention pruning, tombstone expiry/pruning, predecessor `replaced_by` changes
from replacement appends and legacy removal upgrades); ordinary appends without
predecessor mutation, deliveries or reference-index updates never advance it.
Deleting the generation file cannot repeat a previously issued revision: the
replacement file carries a fresh random incarnation, so old tokens and cursors
fail closed, and corrupt state refuses rather than resetting. Bounded
continuations are sealed with a stable `query-fence-key.json` (which never
rotates on deliveries or references; the rotating `query-key.json` is
unsuitable) and bind fence, retention prefix and revision, content token and
scoped epoch; any mismatch, a stale or malformed range, or incomplete scoped
coverage fails closed. Queries without a root `seq` upper bound stay unbounded
and unchanged: they expose no `high_water` or `generation` and still refuse old
cursors after appends.

## Drivers

A driver is an operator-configured command speaking a JSON request/response
protocol. The kernel passes requests and returns responses without
interpreting provider concepts. A driver that observes an external system
returns observations, which the kernel appends to the driver's configured
queue; a driver with a `tool` table is instead callable by explicitly granted
roles through the single `driver_call` bridge operation. Host-only
observations stay host-only by default: no action tool exists without both an
explicit `[drivers.<name>.tool]` declaration and the `driver_tools` role grant.
Version control, CI, pull requests, publication and review are driver
operations plus deployment policy; none of them is a kernel concept. The
development deployment projects its fixed `ci_head_state` rows and its opt-in
`ci_summary` aggregates this way: the trusted host gathers bounded raw
evidence, the declared driver owns the projection, and the caller validates
the returned facts. Wake and admission decisions never read those observations.

### Declaration

Each driver is a `[drivers.<name>]` table; a name is a lowercase identifier,
as queue names are. An absent or empty `[drivers]` table is valid and changes
nothing. All declarations are validated together: one bad declaration refuses
the whole configuration with a `ConfigError`.

| Key | Meaning | Default | Bound |
|---|---|---|---|
| `command` | argv array of the operator-owned program | required | nonempty array of nonempty strings without newline or NUL; action drivers require an absolute `command[0]` and run with the host-owned run directory as cwd |
| `timeout_seconds` | wall deadline of one call | `20` | finite number in [1, 86400] |
| `max_bytes` | canonical request and combined output byte cap | `524288` | integer in [1024, 16777216] |
| `observation_queue` | queue that receives observations | optional | a declared queue whose `write` principals include `host` |
| `diagnostic_bytes` | stderr tail attached to a nonzero-exit failure | `0` (disabled) | integer in [0, 8192] |

A declaration holds `observation_queue`, `[drivers.<name>.tool]`, or both;
without either it is refused. Existing observation-only declarations keep
their exact behavior.

An action driver adds `[drivers.<name>.tool]`:

| Key | Meaning | Bound |
|---|---|---|
| `roles` | concrete configured role names allowed to call it | nonempty array of existing role names, no wildcards or defaults |
| `description` | model-visible description | 1-2000 chars, no NUL or control characters |
| `max_value_nodes` | node budget per request or response, including object keys | integer 1–65536, default 4096 |
| `request_schema` / `response_schema` | typed object schemas | object, string, integer, boolean, array and bounded scalar enum; no `pattern`; schema at most 8192 bytes, 64 nodes and depth 8 |

Nested response objects may declare `type = ["object", "null"]` to accept
explicit null or an object checked against the usual field rules. This does
not make a required field optional or change request validation.

Action schemas make the protocol bounds explicit for model providers: omitted
`additionalProperties` is false; objects default to at most 64 properties,
strings to 8192 characters, arrays to 1024 items and integers to signed
64-bit bounds. Explicit `maxProperties`, `maxLength` and `maxItems` may reach
16384, 65536 and 8192 respectively without changing the schema size, value
node or transport byte limits. Enum values must match their scalar type (`True` is not `1`),
`min*`/`max*` pairs require `min <= max`, and the top-level request object
must be closed and cannot declare host fields (`command`, `argv`, `cwd`, `env`,
`path`, `project_root`, `config_file`, `project`, `role`, `run_id`, `actor`,
`code`, `context`, `driver`).

`tool.roles` holds exact configured role IDs (`fs.ID`, so a digit-leading name
such as `0lead` is valid when configured) and is validated against the roles in
the loaded project config. Callable driver names are limited to 52 characters
so `mizu_driver_<name>` remains within the 64-character limit supported by the
model tool transports; observation-only driver names retain their existing
limit.
The `driver_tools` role capability gates all action calls; it is strict config
validation and is never granted by default. No wildcard or default role grant
exists.

### Protocol and records

`invoke(driver, request, cancel=...)` takes one dict request, serializes it
canonically with `fs.canonical`, refuses NUL and a canonical request longer
than `max_bytes`, then runs `command` once with that request on stdin. The
program must print one JSON object on stdout. Any JSON object is a valid
response; the kernel returns it verbatim as an external-untrusted dict and
assigns no meaning to its keys. An observing driver returns an `observations`
key holding a list of at most 1024 plain objects. `record_observations(store,
driver, response)` appends each object to the declared queue as `host` and
returns only `{"appended": n}`; it refuses drivers without an observation
queue, so action-only drivers can never enter observation append logic.
Observation bodies stay opaque: the queue's own
declared schema and its 1 MiB body bound still apply, so a body the queue
refuses fails closed. Appends are sequential, not transactional: a refusal
raises `Denied` after any earlier appends remain in the queue.

A role-callable driver is exposed as one per-driver model tool
`mizu_driver_<name>` sharing the static `driver_call` bridge operation; the
generic operation never appears as an unscoped model tool. The tool appears
only when `driver_tools` is granted, a role is supplied, and that role is in
the driver's `tool.roles`. Its input schema is `{"driver": <name>, "request":
<declared request_schema>}`. Dispatch checks the capability, the exact driver
grant, and the request schema before invoking, then validates the response
schema before returning. The subprocess stdin is `{"request": <model request>,
"context": {"project_root", "config_file", "project", "role", "run_id"}}`;
context values are host-injected and never part of the model schema or
overridable by model args. The bridge does not let model input replace the
configured executable/argv, cwd, environment or host identity. Model input is
the declared typed request; its semantics belong to the trusted driver, which
must not execute request data as code or treat it as an unrestricted path.
Each call records a per-driver attempt in the run activity counts without
persisting raw arguments or trusted paths, and the returned JSON runs through
the existing tool-result bounds. State-changing drivers return their own queue or receipt
evidence.

### Trust, retry, evidence and failure

The command is operator configuration, never model-provided argv, and never
runs in the sandbox. For action calls the host also pins cwd to the host-owned
run directory, so the process does not inherit the model workspace as cwd.
Direct argv paths resolving inside the active model workspace are refused;
workspace PATH entries are removed. The program must be operator-trusted and
outside mutable workspace code. The host does not sandbox it, prove its
transitive import graph, or interpret its typed request as code; a configured
driver could choose to do so or load project files. Operators must audit the
program and its request handling/imports. It runs with the Mizu account's OS
permissions, so sanitized environment is not a sandbox and grants must stay
minimal.
Requests, responses and the bounded stderr tail attached to a nonzero-exit
failure are external-untrusted; the tail is labelled as such. Each call
invokes the program once under `timeout_seconds`, polling an optional `cancel`
callback (`Context.tools_cancelled` for model calls); there is no shell retry
or automatic replay after cancellation. The returned dict and the append receipt carry no
provider meaning: callers bind them to their own records and digests, and the
kernel records no driver-specific evidence.

Callable action-driver request/response values additionally pass an iterative
shape check (at most 32 container levels and `max_value_nodes` nodes, string keys, no NUL,
finite JSON-compatible scalars) before recursive schema validation. Deeper or
larger action values are denied without invoking the program and without
raising outside `Denied`; observation-only driver limits are unchanged.

Failures are fail-closed `Denied`: a non-dict request, NUL or oversize request,
timeout, output-limit, cancellation, any nonzero exit or reason other than a
clean exit, malformed/duplicate-key/non-finite/over-deep/non-object JSON on
stdout, plus any action request/response schema or shape violation.
`record_observations` refuses a non-dict response,
a missing, non-list or over-long `observations` value, a non-object body, and
any append the destination queue's schema or grants reject.

## Declared persistent directories

A `[persistent.<name>]` declaration names a directory without giving it a path
or purpose. Choose exactly one identity source: a nonempty `identity_from` list
whose facts are digested using `fs.canonical` and `fs.digest`, or an explicit
`identity_value` literal used only where facts cannot be established. Combining
the two is refused so a literal cannot silently override a declared manifest.
`identity_from` must name every fact that affects compatibility. Facts outside
that list cannot change the identity. No timestamp is added implicitly: mtime
is included only when an explicit configured fact carries it and is selected
by `identity_from`. Missing or invalid selected facts deny access. The format
allows up to 64 declarations, 32 identity facts, and 64 rules per declaration
with up to 32 equalities each. Fact strings and literal identities are bounded
to 255 characters.

Mount rules are ordered equalities over execution facts: the first rule whose
equalities all match grants its `ro` or `rw` mode. The kernel API is
`with access_persistent(root, declaration, facts, execution_facts) as access:`.
No match yields `None` without evaluating identity facts or touching storage.
A match yields a `PersistentAccess` with `path`, `identity`, `mode`, and
`was_complete`, or fails closed:

- `ro` holds a shared lock for the whole context. It requires an existing real
  data directory and a matching `complete` record. Missing, incomplete,
  mismatched, oversized, or corrupt state is refused without creating files.
- `rw` holds the same lock exclusively. It validates or creates the data
  directory, records whether the previous directory was complete in
  `was_complete`, and atomically installs an `incomplete` record before
  exposing the directory. If the data directory needs to be created, the
  record is invalidated first so a crash cannot revive stale completion.
  Call `access.commit()` after successful use; it only signals intent.
  Only normal exit after that signal publishes `complete` under the lock.
  An exception in the context or exit without the signal leaves it incomplete.
  A later writer can recover the existing data with `was_complete=False`;
  the kernel does not delete or reset it.

The caller supplies a host-owned root with an existing trusted parent and
stable ancestors. The kernel rejects symlinks, reparse points (including
junctions), and non-directories in the managed path. The caller gives commands
only the `data/` path in the selected mode and ends their access before leaving
the context. Never expose the root, ancestors, or sidecars to commands. The
stable lock at `state-<name>/access.lock` is outside all identity directories
and must not be replaced or unlinked. It is a control anchor retained for the
lifetime of the supplied root; removing its inode while a process may have
opened it could split waiters across different locks. Each instance lives at
`state-<name>/<sha256-of-utf8-identity>/`, with `data/` and a sibling
`status.json`. The marker is canonical JSON with `identity` and `status`
(`incomplete` or `complete`); reads are bounded by the encoded size of the
expected `incomplete` record. The marker proves completion of the access
protocol, not the contents of the directory. The protocol protects against
process death, not power-loss durability for arbitrary mounted writes.

Lock waits use the existing `fs` timeout policy; `blocking=False` opts out of
waiting. Contention raises `Busy`. Unsafe or unproven read-only state raises
`Denied`; storage failures can also propagate as I/O errors. There is no
implicit retry or recovery, and cancellation that exits the body with an
exception does not publish completion. The atomic replacement is the commit
point; as with `fs.safe_write`, an I/O error after replacement does not undo it.

An instance is a `(name, identity)` pair. Liveness is referential:
`unreferenced(instances, referenced)` returns only instances that no declaration
or execution still references. `remove_unreferenced_instance(root, instance,
is_referenced)` handles one explicit candidate: it creates no state, takes the
same stable exclusive lock as access, and invokes the supplied reference query
under that lock. The query must account for every declaration and execution
reference and return an exact boolean; errors and other return types fail
closed. The query must not reacquire persistent access. Mutations to that
reference view must be serialized by the same lock, so a reference cannot
appear between the check and deletion. The operation returns false if the
instance is absent or still referenced, and true only after removal. It can be
called by the current thread from an exclusive `rw`
context for the same declaration; do not call it from a `ro` context.

Before recursive deletion, the operation atomically changes the completion
marker to `incomplete`. A failed or interrupted deletion therefore cannot
leave partially removed data mountable as complete. The marker is removed with
the instance; the stable lock anchor remains for the lifetime of the supplied
root and must not be unlinked. The pure `unreferenced` helper and the removal
operation perform work only for the instances or candidate the caller supplies;
there is no scan or instance-count cap. Production check-cache routing does not
use this API yet.

## Bounds

Bounds are either fixed mechanism limits or configuration with documented
defaults: message and field sizes, page sizes, retention. Reads are bounded
per response, never in total reachability. Current mechanism defaults are a
1 MiB message body and pages of 64 messages capped at 512.
