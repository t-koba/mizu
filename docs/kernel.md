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
  becomes due. External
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
  below). Do not list both forms of a path.
  Present members must be 64 lowercase hex digits; malformed or
  duplicate-key JSON is refused. Normal field and message bounds apply.
  Append checks syntax, not snapshot existence or publication. Grant writes
  only to trusted producers: citations can pin storage or prevent GC. Producers
  selecting a manifest must hold publication through append, before the queue
  lock. Keep declarations in force for as long as retained rows need protection.
- `receipt_refs` (default `[]`) lists distinct digest citations for receipt retention.
  Use the same path syntax and explicit `?` for optional members. Unlike snapshot
  references, the encoded value must be an object even for optional members.
  A present member must always be a digest.
  Optional absent/null fields cite nothing. To reuse a field for different
  payloads, prefix the path with `tag=value:` where `tag` is a required string
  field and `value` a declared choice using field-name syntax. For example,
  `kind=wait:body.publication_id?` parses `body` only on `kind="wait"` rows.
  The same bounds, duplicate-key rejection and trusted-writer rules apply:
  append checks syntax, not existence. Every retained body counts, even after
  delivery or supersession. The resource owner interprets the digests and
  serializes selection through append with retirement. Development policy uses
  publication IDs and holds `publication.lock` before the queue lock; see
  [receipt retirement](operations.md) for scan limits.
- `source_ref` is an exact `<32-lowercase-hex-run>:<64-lowercase-hex-fetch-receipt>`
  address. It may be a scalar schema field or a `list` item type. Only current,
  retained message bodies with a declared `source_ref` field contribute live
  references; replaced, removed, pruned or expired bodies do not. This is
  retention metadata, never read authorization. Queue schema validation checks
  address syntax; prune discovers current queue-message references and
  nonterminal WorkItem heads from validated history (an index/history mismatch
  refuses retention), binds each address to a retained fetch record and
  validates bytes before moving a local receipt. A local receipt moves only with
  a producer run selected for retirement, so retained runs keep own-run replay.
  Replay verifies the body again. Prune archives only the cited receipt, not the
  producer run; a validated restore records a portable-scope marker so run-scoped
  receipt identity survives relocation, while `fetch_receipt_sources` still
  controls replay. Keep the field declaration
  while retained rows need protection
  and restrict its writers to trusted producers because citations retain storage.
- Principals: `role:<name>` (an authenticated unit of that role), `role:*`
  (any role), `host` (host components acting through the host: the check
  runner, drivers, operator tooling), `operator` (an operator-authenticated CLI
  call). The kernel binds the author; a message never names its own author.
- Schema field types: `string` (`max`, optional `values`), `integer`
  (`min`/`max`), `boolean`, `instant` (aware ISO time), `digest` (64 lowercase
  hex), `id` (a message id), `principal`, `source_ref`, and `list` of one of these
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
at `begin`, before any effect; no parallel ledger is created. Each message
selection records the exact `source` and whether a configured wait source
manages settlement (`managed`). Recovery refuses a change between managed
settlement and ordinary append, even if both queue names still match. Only after a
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
  It adds no body, reference list, access or retention. With the default
  setting the binding is absent. Replay preserves the committed choice even
  if configuration subsequently changes.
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

- The published head sets the message sequence boundary. A body at the next
  position cannot advance it by itself. A read-only scan that finds such a
  body rechecks the head once under the existing queue lock so a concurrent
  writer can finish. It refuses a still unpublished suffix. Under the
  queue lock, recovery completes an interrupted append at the next position
  or replays the same operation at the published head; it cannot skip ahead.
  Status reports an unavailable boundary as `head: null` with `head_error`,
  not as an empty queue.
- Each reader principal has one create-only delivery fact per delivered
  message (`queues/<queue>/delivery/<seq:020d>/<principal>.json`, with `unit`
  and `at`). Only a missing record means no fact. Readers reject null or
  duplicate-key delivery and replacement records rather than treating them
  as absent or choosing one value. Each fact commits separately. A page invalidates joined queries
  before the first new fact per queue and updates that queue's delivery index
  once at the end. If interrupted, retries still consult individual facts for
  positions the index does not cover. Retirement streams the delivery and
  notice files for that message, including abandoned staging files, without
  assuming that past readers still appear in the configuration. Interrupted
  cleanup resumes from the remaining files. A read delivers the oldest messages in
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
  starts, and root-unit reads record delivery for rows they return, cursor or
  not. Ephemeral child reads do not create delivery facts. Messages already
  removed by retention leave a gap that reads cross. A by-id `message_read`
  hands over a body only when it is due, including a body embedded in a
  response's referred thread. `message_refs` stays a listing: an authorized
  reader can find a pending reference, but its body is withheld until due; a
  due body returned to a root unit is credited like any other handoff.
- Appending a due message, or a delayed message becoming due, touches
  `wake/<role>` for each role in the queue's `wake` list. A queue wakes while it
  holds a due, wake-eligible message pending for that reader. At the actual
  driver handoff, the host records delivery for exactly the queue bodies in the
  serialized opening; a role whose prompt omits the optional `queues` section
  is handed no queue content and credits nothing. Before creating a delivery,
  the host durably journals that exact queue sequence under its unit. The role
  lock lets the next admission release only journaled deliveries, notices and
  routed failure generations from a unit without a durable finish; a finish
  intent preserves root-unit deliveries across restart. A child granted queue
  access uses the target role's exclusion but reads without creating delivery
  facts, so the root role keeps its own wake until a root unit reads the message.
  Successful root finish keeps delivery, and
  explicit acknowledgements remain separate. Consuming reads journal before
  recording delivery as they return bodies. A reader is not woken
  by its own message, except a delayed one, which is a wake its author asked
  for. A reply also wakes the author of the message it refers to (see `refs`).
  The service manager watches the wake files (systemd PathChanged, launchd
  WatchPaths, or the resident daemon's own watch). The scheduler sleeps until
  the next wake or the earliest `deliver_at`.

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

Query skips an absent slot above the prefix only with a removal fact or an exact
prune fact. Pruned slots consume a query candidate
but never match; unexplained gaps and malformed evidence fail closed. The prefix
and its pending compaction range are written durably before redundant markers
are removed by sequence. An interrupted pass replays just that range. Marker and
progress changes advance the revision and stale existing continuations,
including unfinished counts.

Each pass handles at most one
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
message. Missing version or predecessor fields invalidate the replacement
record. The shared intent replays the
same record and message, index, delivery and wake effects under the queue lock.
Wake files are repeatable hints, not additional events.

An exact caller-id retry does not append or revalidate old reference or
replacement targets. It returns the full message (including `replaced_by` if
set) while the body exists. If only the original operation is retained, it
returns `{id, queue, seq, operation, kind, at}`: `seq` is the original message
sequence, `operation` is its operation sequence, `kind` is `append` or
`replace`, and `at` is the recorded operation time. A version-1 replacement
receipt also includes `predecessor_id` and `predecessor_seq`. This receipt contains no body and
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
`MAX_RETENTION_SCAN` (256): operation maintenance (operation expiry,
tombstone sweep) shares its remaining
budget with body retention, which also reconciles retirements within the same
bound. A coupled expiry check inspects only the examined source's bounded
outgoing refs and exact target metadata; it never scans a target queue.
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
New intents enter the other bucket. Unresolved entries, including malformed
intents and intents for undeclared queues, rotate intact without replay
authority. Conflicting copies are preserved in `retire-conflicts.d/`, never
used as a cleanup source. Only a
validated intent for a declared queue licenses cleanup. Conflicting copies
hold the id for repair rather than overriding one another. Expiry and id
release may lag until enough accesses have driven those passes.

Removed queues remain inaccessible, and live references to them still fail
closed. A failed replay leaves the mutation intent in place for retry or
external repair; corrupt metadata never licenses reuse or an unexplained gap.

### Queue identity

Under `queues/`, `ids/<id>.json` stores `{queue, seq, operation}`. Generated
ids also carry `id_generated: true` until explicit removal, which adds
`removal` (the later operation number). Removed sources can retain exact
`retained_refs` triples `[id, queue, seq]`. Operation numbers remain even
after journal expiry. `refs/<id>/to.json` lists `{id, queue, seq, author}`
entries. A removal fact in `<queue>/removed/<seq>.json` requires `{by, at, id}`
and may include the complete binding described above. Point reads and queries
reject corrupt facts; best-effort history and reference listings omit invalid
facts rather than returning partial rows. They never prove a gap for cleanup.

The store reads only current records. It neither inventories nor converts
previous layouts. [Rewrite queue state before installation](operations.md#queue-state-before-installation).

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
  fact on an evidence gap. It also records the count of pending queue notices
  for its author, or unknown if that state cannot be read. Both facts are
  inspectable in snapshot progress and project status.
- The kernel attaches no other meaning to an outcome name.
- Snapshots created by a role run record that role as `author`, readable as
  `snapshot.get("author")`; system-created snapshots have no author. This fact
  serves wake subscriptions, not ownership or authority.

### Unit observations

To inspect earlier decisions, set `unit_queue = "timeline"` on each role
whose runs should be visible. Use a dedicated host-written queue with the
built-in bodies below (no custom schema or driver, editor or VCS observation
route). Several roles may report to the same queue. For example:

```toml
[queues.timeline]
write = ["host"]
read = ["role:writer"]
retain_last = 64
```

A reader with `queues` can use `queue_read` with `cursor = 0` to include
retained history even after an opening delivered it. Ordinary queue grants,
retention and wakes apply. The example wakes nobody; waking the producing
role on its own observations can cause a loop.

Match host messages by `role` and `run`. A top-level start reports `started_at`
and `admission`; a result reports `finished_at` and `status`. A settled finish
also includes `outcome`, effective `wait_seconds` and `summary` (model text,
not a host judgement). When progress was recorded, `signals` and `selected`
copy the observed flags and configured signal names. Where recorded,
`ready_total` and
`parked_with_undelivered_facts` report finish-time counts or null for unknown.
State notes, item contents and errors are not copied. The timestamps are
those of the run records, not queue delivery times. This is a best-effort
observation, not a transaction log: an interrupted run, storage failure or
retention may leave only part of a pair. Missing rows prove nothing.

Set `child_queue` on the **caller** to observe child results. It has the
same declaration requirements as `unit_queue` but is independent: sharing
one timeline requires explicitly selecting it for both. A child result has
`parent_run`, child `role` and `run`, input `snapshot`, `status` and, when
returned, `summary`. Asynchronous results also identify `job_id`. Tasks,
questions, state and error details are not copied as fields. Grant read
access only to principals trusted with the answers, which can quote inputs.

For both routes, the admitted role, project and engine must select the same
queue. The queue declaration, including its readers, must agree with the
project store in both configurations. A mismatch skips the observation.

These are best-effort result observations, not permission to access a
workspace. An asynchronous child emits only after proven handback, never
on a pending or repeated join. A join can return before delivery. Queue
failure or retention cannot undo handback; the ledger governs exact joins.

## Snapshot author notices

When a typed review verdict, a durable publication receipt, a passing CI
acceptance, or an exact terminal CI observation is recorded for a snapshot that
names an `author` mapped in `vcs.author_queues`, the host appends a private
queue message. `review` rows name the reviewer, verdict, reviewed snapshot and
receipt. Only a committed reviewer cursor triggers a notice, not receipt
creation alone; self-reviews are silent. Other facts use
`<kind>:<snapshot-id>:<evidence-id>`: `published` identifies a publication
receipt and `ci_passed` identifies a retained passing acceptance. Terminal
`ci_succeeded` / `ci_failed` observations from the CI-wait poll instead require
`<kind>:<snapshot-id>:<publication-id>:<evidence-id>` in `detail`. These observations do not grant acceptance. An authorless snapshot has
no subscriber. The local `mizu publication record` command emits `published`
only when the durable receipt names an exact retained snapshot and its
whole-capture code digest matches. It uses that snapshot's author without
falling back to the current snapshot or matching by digest alone. Unbound
receipts are silent, and failure to record the fact does not invalidate the
receipt. Publication facts are separate from later CI poll results.

The configured queue supplies admission and delivery. Opening handoff or a
queue read records delivery; these notices take no event acknowledgement.
The message ID is the first 32 hex digits of the SHA-256 of canonical
`[queue, author, body]`. Replaying the same evidence reuses the operation
while the body or operation receipt is retained. Once both expire, the queue
no longer deduplicates that notice. Notices grant no ownership, review
authority or publication right. They do not replace work wait results.

## Tools

| Tool | Effect |
|---|---|
| `queue_write(queue, body, refs?, deliver_at?, id?, replaces?)` | Append a message only to a queue with `generic_write = true` that the role may write to; `replaces` rewrites or withdraws the role's own latest message there. Trusted programmatic appends (`QueueStore.append` and the native work tools) stay governed by the `write` grant alone |
| `queue_read(queue, cursor?, limit?)` | Read the oldest due messages pending for the role, bounded; root units record delivery, while ephemeral child reads leave the root wake pending; `cursor` sets the page start; returns `next`, `head`, `more`, `delayed` |
| `queue_query(queue, query?, cursor?)` | Query retained message facts in descending sequence order without recording delivery |
| `message_read(id)` | Read one due message the role may read; root units record delivery, while ephemeral child reads leave the root wake pending |
| `message_refs(id, direction)` | List readable references bounded and paged; pending bodies are withheld; root-unit reads record due bodies as delivered, while ephemeral child reads leave the root wake pending |

Grants: the `queues` capability in the role's capability list, and the
per-queue `write` and `read` principals. No role holds either by default. The
host binds the acting principal; tools carry no actor or role argument. The
fixed traversal tools default to 64 messages per page and are capped at 512.

Each unit opening may also carry `operator_messages`, which supplements the
pending `queues` rows with current operator-authored messages not already shown
there. This avoids duplicating a pending message while keeping delivered
operator messages reachable. Preview text is original queue data: the author
label and projection grant no tool capability or policy authority. Each queue
row identifies the `operator` author; each entry carries a stable `id`/`seq`
and a `body_preview` of at most 2048 UTF-8 bytes or an exact-ID omission reason.
A zero opening count leaves rows out but still carries an exact query when
matching rows exist. Metadata-only query pages select current rows; due bodies
are fetched through the existing authorized, non-consuming `peek_ref` path.
Record bytes read and preview UTF-8 bytes each follow `queue_opening_ref_bytes`
in separate aggregates. Over-budget and malformed bodies stay as exact-ID
`budget` or `unreadable` stubs; delayed bodies remain withheld. Removed,
pruned and replaced rows do not appear.

Every message row shown in pending `queues`, embedded `refers`, or
`operator_messages` carries a `handling` projection. `latest_reply` is the ID
of the latest readable message by the current role that directly references
that message, or `null`; it follows the serialized order of the bounded
incoming-reference index and includes no reply body or delivery credit.
`work_item` is the latest visible work item whose origin exactly equals the
message ID, with its ID and status; `work_items` is the exact visible match
count. A `{"unavailable": true}` value means the relevant read or evidence
could not be established, while `null`/zero means no matching retained or
visible fact. These are recorded relationships, not semantic verdicts: the
role still decides whether another reply is warranted. The projection is part
of each row's delta fingerprint, so changed handling is sent even when an
unchanged preview body was previously seen.

Incomplete pages carry their exact `query` and opaque `next` continuation for
`queue_query`, with `pending`/`more`/`count`; complete pages need only the stable
IDs and existing `message_read` path. In a proven continued history, unchanged
previews (including previously handed full bodies) need not be sent again. A
refreshed query cursor alone does not resend a page; restart the query if an
old continuation is stale. A partial page names departed `queue/id` keys in
`changed_rows_only` without guessing whether they were replaced, withdrawn or
just outside the current page. Roles without the `queues` capability, a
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
  discoverable but expose no body and credit no delivery. Entries missing
  `author` fail closed; corrupt or ambiguous authorized entries also fail
  closed.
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
scopes. Adding live scopes preserves existing ordinary keys and backfills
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
from replacement appends); ordinary appends without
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

A driver is an operator-configured command that speaks a bounded JSON
request/response protocol. A driver may append observations to a declared
host-writable queue, be callable by explicitly granted roles, or do both.
Version control, CI, pull requests, publication and review are deployment
operations, not kernel concepts. Driver names and operation-specific request,
response and evidence meaning belong to configuration and userland. A driver
with a host-writable observation queue and no role grants can be invoked only
by trusted host policy; it does not appear in a model-facing driver tool.

### Declaration

Each `[drivers.<name>]` table declares a lowercase name, `command`, optional
`timeout_seconds` (default 20, range 1–86400), `max_bytes` (default 524288,
range 1024–16777216), `diagnostic_bytes` (default 0, range 0–8192),
`max_value_nodes` (default 4096, range 1–65536), and optional
`observation_queue` and `roles`. A driver with neither is an action available
only to trusted host code; it is not reachable from a role tool and records no
generic observation. The command is a nonempty argv of
strings without newline or NUL. An observation queue must be declared and
writable by `host`. `roles` is a nonempty list of exact configured role IDs;
no wildcard or default grants exist. A driver with `roles` must provide a
nonempty `description` of at most 2000 characters (newlines and tabs allowed,
other controls refused). Callable drivers require an absolute `command[0]`.
A role also needs the separate `driver_tools` capability, which is not granted
by default.

If a role has one or more driver grants, it sees exactly one `mizu_driver_call`
tool. Its `driver` field is restricted to that role's declared driver names,
and its schema describes each granted driver using the configured
model-visible `description`; contracts for other roles are not included.
`request` is a generic JSON object. There are no per-driver model tools or
kernel-parsed action schemas. For action calls, the host injects project,
role, config and run context in the subprocess envelope and never accepts
command, argv, cwd, environment or host identity from model input.

### Protocol and trust

`invoke(driver, request, cancel=...)` checks a plain JSON object, limits all
request and response values to 32 container levels and the configured
`max_value_nodes` bound (4096 by default), including object keys, canonically
serializes the request, and refuses a request or
combined program output larger than `max_bytes`. It runs the fixed command
once with the configured wall deadline and optional cancellation callback.
The program must return one JSON object. Its keys and values are opaque to the
kernel; responses and bounded failure diagnostics are external-untrusted.
Driver code and its userland caller own operation-specific validation, partial
outcome representation, evidence identity and retries.

For action calls, the host pins cwd to the host-owned run directory, refuses
configured argv paths inside the mutable workspace and removes workspace paths
from `PATH`. The command is not sandboxed; operators audit its imports and
request handling. The kernel records no driver-specific evidence or automatic
replay. The existing tool-result bounds still apply to returned JSON.

An observing response carries an `observations` list of at most 1024 plain
objects. `record_observations` appends each body to the declared queue as
`host` and returns only the count. Queue schemas and body limits validate
observations; appends are sequential, not transactional, so a later refusal
can follow earlier durable appends. Action-only drivers cannot enter the
observation append path.

## Declared persistent directories

A `[persistent.<name>]` declaration names a directory without assigning a
host path. See [command mounts](configuration.md#persistent-command-directories)
for the facts supported by project configuration. Optional `paths` select [staged child directories](configuration.md#staged-persistent-directories). Choose exactly one identity source: a nonempty `identity_from` list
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

For a content fact, `mizu.kernel.directory_digest.directory_digest` takes a
trusted root, relative base and ordered tuple of distinct child directory names.
Hold exclusion throughout capture. Supply `max_entries`, `max_bytes` and
`include_mtime` explicitly. The digest binds absence, names, directory listings,
permissions, file contents and internal hardlink topology. Each alias counts
against both bounds. Timestamps always participate in stability checks, even
when omitted from the digest. Invalid arguments raise `Denied`; unsafe,
changing, unreadable or over-budget inputs return `None`, never an empty-tree
proof. Check input evidence includes mtimes regardless of which facts a
persistent declaration uses for compatibility.

Mount rules are ordered equalities over execution facts: the first rule whose
equalities all match grants its `ro` or `rw` mode. The kernel API is
`with access_persistent(root, declaration, facts, execution_facts) as access:`.
No match yields `None` without evaluating identity facts or touching storage.
A match yields a `PersistentAccess` with `path`, `identity`, `mode`, and
`was_complete`, or fails closed:

- `ro` holds a shared lock for the whole context (`exclusive=True` takes
  the writer lock instead, for callers maintaining an exclusive owner marker). It requires an existing real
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
there is no scan or instance-count cap. Staged check storage uses the
pointer-based sibling `select_staged`: exactly one current identity under a
host-only root, replaced only under a stable writer lock by an owner that has
revalidated the current configuration. Under exclusion with commands stopped,
`discard_staged(root, group, children)` removes only the named direct children
of a digest-named group. `None` selects the entire group. Missing entries are
harmless; links at the group or selected leaf are unlinked, not followed.
Deletion can fail partway; retry with the same selection before reuse.

## Bounds

Bounds are either fixed mechanism limits or configuration with documented
defaults: message and field sizes, page sizes, retention. Reads are bounded
per response, never in total reachability. Current mechanism defaults are a
1 MiB message body and pages of 64 messages capped at 512.
