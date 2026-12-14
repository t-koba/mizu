# Messages

Roles, the operator and host tooling communicate through the queues declared
in `queues.toml`. A unit opening states, for each queue you may read, how many
due messages not yet delivered to you and the oldest of them. The kernel
records delivery when it hands content to a dispatched opening or when you
call `queue_read`, `message_read` or receive a due body through `message_refs`.
A `cursor` passed to `queue_read` pages stored history. Reading says only that
you received a message. It answers, accepts or rejects nothing.

## proposals

A proposal is knowledge about the product: a finding, a measurement, an
outside fact such as a new upstream release, or the operator's view. It is
input to your own plan, not a request to you. Your plan is decided by what
makes the product better; a proposal you do not act on now still informs it.
When you create work because of a proposal, name the message id as the work
item's `origin`. A proposal needs no reply and has no state.

Write a proposal when you learned something about the product that the
worker does not know yet. Say what you observed and why it matters, with
enough detail to act on without asking you.

## questions and answers

Ask a question only when the operator alone can settle it. State the
question, the default you will follow until an answer arrives, and the
context needed to answer. Then act on your default; do not wait.

An answer is the operator's message in `questions` that refers to your
question; it arrives with the question it answers. When one arrives, it
replaces your default for that question from then on.

## notices

A notice is a fact from the operator or host tooling, for example that an
external service is down or that a release was installed. Take it into
account; it needs no reply.

## worker_reminders

For a clock reminder use `queue_write` on your `<holder>_reminders` queue
with `body.text` naming the item and `deliver_at` set to the desired instant.
In the example `role:worker` and `host` may write `worker_reminders`; only
`role:worker` reads and wakes. The queue requires `text` (string, at most
2048 characters), allows generic writes and sets `independent_delivery = true`
so earlier future messages cannot delay a due reminder.

Native work no longer accepts deadline waits. A blocked item without a wait
stays visible. A reminder asks you to re-read it, not to infer resolution.
The deadline handling below belongs only to the non-authoritative queue
rehearsal, including `work_ready.py` and `work_action`.

## work

This is the queue-authoritative work protocol for stage 3. Until cutover, use
`work` only for host-authored conversion evidence; the dedicated store remains
authoritative, and legacy wait objects are preserved without being
reinterpreted. Existing native live rows, if any, remain non-authoritative.
A work item is a message. The declared `rev` range is 1-256, preserving the
current store ceiling; both shipped queue schemas enforce it before replay.
Replay still requires native live threads, even before cutover, to use a
linear reference chain. The seed has no work predecessor; each transition,
wait or completion refers to the immediately preceding work message it
changes. Only evidence-bearing wait resolutions and
[operator open requests](#work_open_requests) add a second ref. Replay verifies these links so
unlinked events and forks are refused rather than creating a view a fact reader
cannot traverse. Replay permits a done-to-open edge only with an audited
challenge and allows a dropped item to be corrected only to done. A same-status
`open` transition must change effective work state; changing only its reason
is insufficient. A same-status `blocked` transition is effective only when its
required same-revision wait overlay follows and validates; the overlay is the
replacement wait state, not an audit-only transition. Transitions use an
explicit delivery-binding
projection: `delivery_schema` (integer version 1) and `delivery` (bounded
canonical JSON string holding the exact
`{snapshot_id, code_digest, scope_digest, binding_rev}` object, or canonical `null` when the source carries the schema but no binding; `scope_digest` is the canonical scope hash (or null) at the binding revision as audit provenance only and never gates edits, binding or closure (`verification_scope` stays separate). Queue format is unchanged by the native scope cutover. Only `transition`
messages may carry these fields. A represented binding change doing-to-doing
with any scope in force is effective, while a represented identical binding with
no other state change is refused. Legacy doing-to-doing histories remain
replayable because their bindings are unrepresented, and doing wait updates stay
separate overlay events. Replay never infers a binding from status alone: old
chains without the new fields stay replayable, and every represented object must
name the binding revision (scope_digest records the scope in force as provenance only), match a trusted retained
snapshot for that exact snapshot id and code digest, and agree with any delivery
data in its completion proof bundle. Both fields must be declared in the work
queue schema, as in the development and example configurations; a deployment
without them rejects such writes rather than inferring or migrating bindings.
This schema declaration does not alter active runtime configuration or enable
cutover.
Origin and creation time are immutable. Explicit `created_at` is allowed only on host
inventory item messages or converted chain seeds; it must be a timezone-aware
ISO timestamp. A native `role:worker` seed takes its creation time from trusted
kernel `at` metadata when present, never its own body. Omit the field in
legacy views without a source time. Host-authored archival chains preserve title
and optional description exactly. An authenticated live `role:worker` transition
may revise them only when both states are active (`open`, `doing`, `blocked`).
Its optional `body` description is cleared when omitted. Terminal transitions,
reopens and
completions preserve the latest content, and any repeated origin must match
the seed. An archival `wait` message's `body` is its wait object, not a new
item description. It is valid only while the current status is `blocked` or
`doing`, at most once per revision. In archival chains, every blocked seed or
transition must be followed by its same-revision `wait` before another event or
the end of the thread; a doing wait is optional. A live blocked transition
instead carries its normalized wait in the same message, so it never needs a
companion `wait`. A live `doing` wait remains an optional same-revision overlay.
Replay refuses missing, duplicate or out-of-state archival wait companions
and malformed live inline waits. In an archival chain, every closing transition
must be followed immediately by a same-revision `completion` receipt. Each
archival wait or completion companion is a separate queue write with its own
stable 32-hex caller id and exact predecessor `refs`. If either write is
uncertain, retry its exact id, body and refs; the queue accepts an exact retry
and refuses changed content or refs under that id. An incomplete archival
blocked or terminal state is not a complete view, so do not append a later
event until its required companion is confirmed. This is idempotent append
recovery, not a multi-message transaction. Live event-specific completion forms are described
below. An archival `done` receipt must carry a canonical digest-bound proof
bundle; no completion receipt can rewrite the transition's status, reason,
scope, holder, title or description. A receipt must repeat every snapshot/checks
field present on the transition unchanged; it may add these fields only when
the transition omitted them. Archival `dropped` receipts need no proof bundle
and must not carry either completion policy or evidence field, even if null.
Outside exhausted archival retirement, a completion receipt cannot create or
change terminal state. Retirement is the sole exception: a dropped completion
with a normalized reason at the exhausted revision bound clears those fields.
Scope is the holder's editable plan, not a grant or restriction. If present,
it is nonblank UTF-8 text of at most 4,000 characters. Changing it does not
require a reason or invalidate prior delivery. The driver accepts scope on
creation and on `doing` and `open` requests. In replay, a transition may
revise scope even at closure. Same-revision overlays, completion reopen and
`continued` must preserve the corresponding scope.

`continued` closes an active item whose work continues elsewhere. Both the
transition and its immediate same-revision `completion` must authenticate as
`role:worker`. The transition releases the holder and cannot introduce, clear,
or revise scope or change the title or description. Neither event carries
`proof`, `proof_bundle`, completion policy or completion evidence. The item
cannot reopen or transition again. Replay requires at least one validated
outgoing [continuation edge](#work_lineage) naming that exact transition, not
its receipt. `continued` is neither `done` nor `dropped` and cannot satisfy
`object_resolved`.

Replay validates the completion format in digest-bound proof bundles on live
`done` transitions and archival `done` receipts. A `done` bundle with no
`completion_policy` uses `verified_snapshot_v1`, including legacy archives
without inline evidence.
This format rejects non-null `completion_evidence`. The only other supported
format, `holder_attestation_v1`, requires a finite JSON evidence object with a
nonblank `statement`, maximum depth 32 and canonical size at most 65,536 bytes
for the evidence object alone. The complete bundle retains its separate
131,593-byte event ceiling. Unknown completion policies fail closed. This
format check does not validate role policy selection, retained completion
snapshot receipts or CI results.

For the shipped development configuration, `role:worker` uses
`verified_snapshot_v1` by default: a `done` transition needs a delivery binding
recorded before closure to a retained snapshot with passing digest-bound
verification. `holder_attestation_v1` is an explicit per-role opt-in; replay
validates bundle format but does not choose the role policy or establish
retained-snapshot and CI facts.

Once `work` is authoritative, preserve these direct links
throughout the thread. A wait is visible work context, not a kernel wait state
or a gate that hides the item.

Before cutover, only host-authored conversion messages go in `work`; the
dedicated store remains authoritative and the queue is a projection, not a live
ledger. At cutover, `role:worker`
becomes the sole live work-message writer in this example. The work queue
grant is limited to `role:worker`, `host` and `operator`, not `role:*`, preserving
the existing host/operator grants; other roles report findings through
`proposals` or `notices`. Native work tools remain the current authority
for work; generic `queue_write` to `work` is refused (`generic_write = false`)
and userland writer wiring and cutover are not established. A cutover live
thread would write an `item` seed at rev 1 with a new `wi_<32hex>` item id,
`status="open"` and no holder, **after** writing its [activation intent and catalog candidate](#work_catalog).
Each work event gets its own caller-supplied 32-hex message id. For each
update, append one `transition` at rev+1 with a ref to the current thread tail.
When the live status becomes `blocked`, include its normalized wait in that same
transition; a separate `wait` companion is archive-only. A `doing` wait is an
optional separate same-revision overlay. A live `done` transition carries its digest-bound completion proof inline and
has no separate `completion` receipt; a live `dropped` transition is itself
the proof-free completion and requires a reason. A `continued` split is distinct: its authenticated worker transition has an
immediate same-revision proof-free completion receipt.
Append its exact outgoing lineage edge only after that transition, receipt and
target state exist. Revision-ceiling retirement remains its distinct final
completion event. The archival companion receipts described above apply only
to archival chain records. On an uncertain write, use the exact retry rules
above. Role policy chooses statuses, wait
criteria and completion procedure; replay establishes authenticated record
evidence and checks its format. The schema stays generic, and replay refuses a
native live event not authored by the worker. Each live transition's holder
follows its source rule:
`doing` assigns `role:worker`, `blocked` keeps an existing holder or assigns
`role:worker`, and ordinary open or closing transitions release the holder. Only an
evidenced `mizu:wait-resolution-v1` transition reopens a blocked item without
releasing its holder. A worker cannot transition an open item held by another
principal. Live wait overlays cannot change the holder, and completion metadata
cannot claim one. These checks apply to authenticated live worker rows;
host-authored deterministic inventory/v1/v2 messages and chain seals remain
archival conversion evidence, never live descendants, with their recorded
holder kept as data.
The deterministic conversion seal is a userland metadata message encoded with
the existing schema: `kind=transition`, the reserved `reason="chain-seal-v1"`,
a canonical JSON `body` containing manifest `version`, `count`, `last` and
`digest`, and a direct `refs` entry naming `last`. Version 2 adds bounded
`reopens` tuples `[event_id, event_rev, challenged_rev, challenger, reason_digest]`
to the digest-bound manifest; version 1 stays valid for histories without
reopen markers. The reader projects a reopened item only when the challenge
marker and its reason digest match the done-to-open event and the prior done
revision carries a proof-bearing completion, and exposes the verified marker
as `reopen`. Archival transitions cannot carry completion
`proof`/`proof_bundle` fields except for
`reason="mizu:wait-resolution-v1"` on a blocked-to-open resolution; live
`done` transitions are the event-specific inline-proof exception. Its canonical
`proof_bundle` contains the current `wait_rev`,
a `wait_digest` computed as SHA-256 over the canonical wait JSON, and a nonempty
evidence object; `proof` is SHA-256 over the canonical bundle bytes. The bundle
binds the claim to the wait; it does not establish the fact. Only the current
holder may resolve a live wait, with the same holder and scope; an ordinary
open transition releases the holder. Replay verifies only these live proofs:

- `code_change`: exact evidence `{snapshot_id, code_digest}`. Both are 64-hex
  identities. The retained snapshot binding must match both and its digest
  must differ from the wait's `digest` baseline. This proves a retained binding
  with different code, not that the snapshot was published or verified.
- `outside_fact`: exact evidence `{queue, message_id}` naming a 32-hex id in
  the queue declared by the wait. The trusted reader must be able to read the
  actual message; it must be authored by `host` or `operator`, and its
  `body.body` text must equal the wait's `observation` verbatim. In addition to
  its work predecessor, the live resolution must put that exact `message_id`
  in its `refs`. The queue validates refs under the shared append lock, so the
  ref proves the message existed before the resolution was appended. The
  message and resolution `at` values must both be valid timezone-aware
  timestamps, but they are sampled before locking and do not establish commit
  order. An immediate message needs no further timing proof. If the message
  has an explicit `deliver_at`, it must be a valid timezone-aware timestamp
  strictly earlier than the resolution's `at`; equal or later does not prove it
  was due before the resolution request. Replay proves what the message says,
  who sent it and when it was available, not independent truth of the outside
  fact. A role-authored proposal may prompt reevaluation, but does not establish
  an outside fact.
- `publication_ci` publisher supersession: exact evidence `{snapshot_id,
  code_digest, publication_id, receipt_digest, source_digest}` (64-hex identities).
  The sole ref is the inline blocked event or the adopted v5 split wait
  (not its blocked transition or seal). `snapshot` and `publication_id`
  repeat the replacement and receipt pins for retention. Replay reads the
  authenticated publisher outcome for the exact wait and compares its record
  digest and replacement, validates the branch receipt and its canonical digest,
  and proves strict ancestry and changed code from both wait and delivery.
  The wait clears; holder, scope, smoke refs and delivery stay unchanged.
  No status check or host-authored queue result substitutes for that proof.
- `ci`, `publication_ci`, `proposal_merged`: exact evidence
  `{result_id, observed_at, detail}` from the [host result](#work_wait_results).
  `detail` is the parsed canonical object, not its JSON string. The compact
  bundle fits the work proof bound even at the 131,072-byte detail limit.
  The transition's refs must be exactly `[wait_event_id, result_id]`. Replay
  reconstructs the result body and its sole ref from the exact preceding wait
  event, holder, outer `wait_rev` and `wait_digest`, and the evidence. It
  re-encodes `detail`, recomputes `source_digest` and the deterministic result
  ID, and reads that ID without delivering or acknowledging it. The live
  message must be host-authored with that exact body and ordered refs. A
  non-null `deliver_at` must be strictly earlier than the resolution work
  event's `at`; equality or later delivery cannot resolve the wait. If the
  message has been removed, `removed.binding` must instead attest `author=host`,
  SHA-256 digests of that same canonical body and ordered refs, and the exact
  `deliver_at` (or `null` for an immediate result). Missing, legacy or
  mismatched bindings do not prove a resolution. Only `ci` resolves
  `ci` or `publication_ci`; only `proposal_merged` resolves `proposal_merged`.
  `publication_recorded` never resolves a wait.
- `object_resolved`: the wait's `subject` is `{type: "work_item", id: ITEM_ID}`.
  Evidence `{event, rev, state, digest}` names the same item in `event`, and
  binds the exact terminal projection's revision, `done` or `dropped`
  state, and SHA-256 of its canonical replayed JSON (including the trailing LF,
  excluding the added `created_at` field so existing terminal proof digests stay stable).
  The target thread must fully replay so that projection is the target's last
  validated state before the resolution sequence and is proven complete before
  that sequence in `work` order, including any required chain seal. A prior
  terminal later reopened before the resolution does not prove it; an immutable
  terminal proof stays valid when the target reopens only after the resolution.
  A valid terminal v2 inventory projection also proves a resolution, as it
  is host-validated. Active, incomplete, unsealed or missing targets do not
  prove a resolution. This is a historical proof, not a check for registration
  cycles: sequential non-overlapping waits are allowed. Validation uses
  bounded per-item summaries (terminal revisions plus a state timeline) and
  never rescans history per claim.

Replay refuses a live resolution if its kind is unsupported, a required source
is absent or unavailable, or the source does not establish the exact proof.
Chain conversion preserves a validated source `wait_resolution` in the same
wait-bound bundle; host-authored archived bundles are checked for binding, not
independently re-evaluated against their original evidence sources. Histories
with these proof-bearing transitions use v3 event ids throughout the chain, so
append-only queues never reuse old ids for changed bodies; earlier v2 chains
remain archival candidates. A completion reopen cannot retain a holder or
snapshot claim; the prior proof remains on its earlier completion event. A live
challenge is attributed to the authenticated worker row;
queue metadata never impersonates the original actor. Author identity is not
an action permission: the work role's policy must authorize a reopen, and replay
does not infer allowlist membership. The seal caller id is derived from the
item, count and digest using the `work-item-chain-seal-v1` identity tag.
Version 1's digest is SHA-256 over canonical JSON bytes for the ordered array
of converted `{id, body, refs}` event records. Version 2 hashes the canonical
object containing that `events` array and its `reopens` tuples. Both use the
canonical trailing LF and treat an absent event `refs` as `[]`. A v2 chain or
proof-bearing v3 chain is complete only when its deterministic seal follows
the last event and its count, digest, final id and predecessor links all
validate. Do not apply a visible converted prefix without that boundary; retain
an earlier complete view or fail closed if none exists.
The reserved seal is metadata, not a lifecycle transition; ignore it when
replaying item state. Live work must not use the reserved reason.
After a sealed converted chain, a live transition, wait or completion uses its
ordinary caller id and a predecessor ref naming the current state-changing tail:
the final converted event for the first live message, then the preceding live
event for each later message. The only additional ref is the fact ref for a
live outside-fact resolution. Never link a live event to the seal. This forms a
single linear descendant chain; a fork, unlinked same-item event, duplicate seed
or event interleaved with a conversion generation makes replay fail closed.
Deterministic inventory/v1 rows remain archival, not live descendants.
An inventory row is already a complete current-state projection, so its `rev`
may be greater than one. Replay loads it as a fallback view rather than a
lifecycle seed at `rev = 1`. When an incomplete v2 generation needs a prior view,
replay chooses the complete candidate with the greatest `rev` among the sealed v2
chain, valid v1 chain and inventory; complete chains win ties over inventory,
and v2 wins ties over v1 to preserve linked history. Replay the full lifecycle
before ranking: invalid sealed/live history refuses even against newer
inventory, while an invalid archival v1 chain is excluded; use another valid
complete candidate or refuse if none remains.

In this example, an outside-fact wait is an immediately delivered `kind=wait`
message whose `body` is a string containing JSON text for an object describing
the fact, its source, the queue expected to carry it, and the `observation`
that triggers reevaluation. Only a matching host/operator-authored message
in the named queue can prove a live resolution; a role-authored proposal can
still prompt reevaluation. The `work` schema
declares this field as a string: encode the object as JSON text when writing
the message, and decode that string before interpreting it. These are userland
fields, not kernel schema. For the bounded outside-fact diagnostic, a
`proposals` or `notices` message may include `outside_fact_digest`: the
lowercase 64-hex SHA-256 of the exact UTF-8 `body` text. The diagnostic
indexes this fixed-size hint, then verifies the verbatim body; a missing or
mismatched digest only yields `unknown` and never proves absence or truth.
Do not set `deliver_at` to guess when an external
fact will become true, and do not change the item to `blocked` merely because
that fact is absent. Both shipped `work` declarations use `retain_days = 0`, so
messages do not expire by age; before cutover, only `host` and `operator` may
explicitly remove conversion messages, and only when no conversion proof or
cutover depends on them. Before retiring a preexisting v2 inventory projection,
inspect a dry-run conversion plan and apply a normal conversion that appends a
new bridge referencing the old row and every older replayable candidate. If no
new id is planned or the refs bound is exceeded, keep the row; removing it
first can expose an older state when its tombstone expires. At cutover, an
unresolved thread stays until policy retires it. Any later worker removal grant
is also policy: do not remove a message while its item is open or its history is
still needed for provenance, review or another retained work proof.

`proposals` and `notices` wake `role:worker`. Once `work` is authoritative, an
outside fact about a specific item should include the seed message's id in
`refs` when known. This delivers that direct message, not its descendant
transitions or waits. Before comparing the fact with a wait, the worker uses
its role-granted, non-consuming `queue_query` on `work` to read the item thread,
including its pending and removed rows. Pass this `query`, replacing `ITEM_ID`
with the item id:

```json
{
  "scope": {"field": "body.item", "value": "ITEM_ID"},
  "select": ["seq", "id", "author", "at", "removed", "message"]
}
```

The declared `item` index selects only candidates for this item, including
scheduled messages. A same-item future row has `removed: false` and
`message: null`; replay refuses it until it is due in a fresh view. Scheduled
messages for other items do not enter the proof, before or after delivery.
An indexed tombstone for this item makes replay unknown unless a later live
v2 inventory projection explicitly references it and supersedes that archived
candidate. A v2 inventory projection references the exact ids of older
host-authored v1/v2 inventory projections and v1/v2 archival chain events or
seals that replay could select. Its removal tombstone stays visible while any
referenced candidate identity survives, so an older complete chain cannot
reappear after the bridge
ages out. If the refs bound cannot cover every candidate, conversion refuses
before appending. Standalone v1 inventory records are archival only; re-run
inventory conversion once on existing projects that rely on them. If a
retained historical removal has no recoverable item key, the query refuses
rather than claiming a complete thread. The `message` projection gives the complete `body`
and `refs` of a visible message, including list-valued fields, and creates no
delivery fact.

Start without a cursor. Keep the exact same query and pass each returned `next`
as the following cursor, even if a page is empty or pending. Require the same
`view_at` throughout and continue until `next` is null and `pending` and `more`
are both false. Pass the `(cursor_used, page_result)` pairs to the pure
`work_view.project_query_pages` replay helper; it validates the cursor chain
and replays the complete body/ref history without CLI or host configuration.
An exhausted query with no view for the item is still unknown, not evidence
that no wait exists. Select the queue's authenticated `author` alongside the
message: the `message` projection itself contains only `body` and `refs`. The
replay helper requires this author fact. It accepts `host` only for
deterministic conversion archive rows and `role:worker` for ordinary live work
messages. A missing or other author makes the thread fail closed.

The pure `project` and `project_query_pages` helpers accept optional
`snapshot_lookup(id)` and `message_lookup(id)` callbacks. Supply trusted facts
from authorized reads: the retained `{id, code_digest}` binding or the
actual queue message envelope, including kernel `at` and optional `deliver_at`.
The message lookup must enforce the declared queue's read ACL; replay verifies
its exact id, queue, author, observation, ref and any explicit delivery time.
A single-item query that may replay live outside-fact resolutions or delayed
operator open requests must select the work row's `at` metadata. Return `None` or raise when a fact cannot be
established; replay won't accept it. Scoped replay cannot prove an object
resolution: use `project` with complete authenticated work histories for both
the waiter and its dependencies. For
continuation evidence, use the [indexed by-ID reader](#work_lineage), or pass an
indexed `queue_query` to `project` along with both endpoints' authenticated work
histories.

The `work_view.py` CLI is an operator-run proof reader, not available to
sandboxed roles. It verifies snapshot bindings and reads wait-source messages
by id without crediting delivery or changing work lifecycle state. A worker uses
only granted reads, never the CLI or host configuration. `message_refs`
exposes reachable edges, not an exhaustive
item listing; traversal and partial queue reads do not establish the current
wait. A missing query grant, a failed or incomplete cursor chain, a removed
row or null `message`, an inconsistent page, or no valid replay leaves history
and wait state unknown. Do not infer absence or satisfaction; keep the item
visible. Queue storage itself does not decide which facts satisfy a wait or
project a ready-work set. The separate `work_ready.py` pre-cutover projection
applies only its documented no-wait, bounded `object_resolved`, exact
`code_change`, bounded exact `outside_fact`, `deadline`, exact receipt-pinned
`ci`, bounded exact `publication_ci` (with separately budgeted strict-descendant
evidence only when explicitly enabled), and bounded exact `proposal_merged`
rules. It is non-atomic, read-only, and not runtime readiness.

### Object-wait registration

Before queue-side registration, the example writer uses
`work_object_waits.check_object_wait_registration(queue_query, waiter_id, wait,
schema, max_hops=..., snapshot_lookup=..., message_lookup=...)` with the declared
`work` schema, an authorized non-consuming reader, and (when earlier resolutions
require them) trusted, authorized, non-consuming snapshot and message lookups.
The proposed wait must be exactly
`{"kind":"object_resolved","subject":{"type":"work_item","id":ITEM_ID}}`.
The helper refuses a self-edge before reading. It replays each target using
exact `work.body.item` queries plus the exact `work_lineage.body.source_event`
index needed to validate continuation proofs, passes the same fact lookups to
each target-thread replay, and follows current `blocked` and held `doing` object
waits because both can suppress readiness. It refuses other lineage indexes and
broad queries. A terminal item, absent wait, or other wait ends the chain;
a malformed active work-item wait
refuses the check. Replay may read exact work history for earlier proofs, but
refuses a target if necessary evidence is unavailable.

Pass `object_wait_chain_limit` from [development policy](../work_policy.toml)
as `max_hops`: a positive integer, default 64 target threads, including the
first. This is not a current `project.toml` setting. Success returns the ordered
target IDs checked. A self-edge, cycle, missing or invalid thread, unavailable
evidence, or need for another hop beyond the bound raises `ConversionError`
without returning a partial path. Retry from the start. The check is
read-only. Its reads alone are not an atomic snapshot or a proof of terminal
resolution. The example writer holds the project lock through append.

### Current object-wait diagnosis

`work_object_liveness.observe_object_wait(queue_query, waiter_id, schema,
snapshot_lookup=..., message_lookup=...)` uses `work_view.project_thread` with
the declared `work` schema, an authorized non-consuming reader, and the same
trusted, authorized, non-consuming fact lookups for the waiter and target. It
validates the current waiter first and requires a `blocked` item with the same
exact `object_resolved` work-item subject as registration. It then validates
the target without following its current wait. Work history reads are limited to
exact `work.body.item` queries and the exact `work_lineage.body.source_event`
index needed for continuation proofs, using replay's existing page bounds; prior
proofs may also require the supplied read-only snapshot/message lookups. If
replay is invalid, incomplete, or needs unavailable evidence (including lineage
or external facts), the helper raises `ConversionError`. Retry from the waiter;
reads are not atomic across threads. A validated `continued` target is pending,
not terminal or resolving.

The result contains only `status` and `reason`:

| `status` | `reason` | Meaning |
| --- | --- | --- |
| `pending` | `target_active` | The validated target state is neither `done` nor `dropped`. |
| `due` | `target_terminal` | The validated target state is `done` or `dropped`. |
| `unknown` | `target_thread_absent` | The exact target query is empty; it cannot prove absence from the authoritative dedicated store. |

This preparation-only observation has no runtime caller. It checks neither
registration cycles nor the historical revision, state and digest needed to
prove a resolution at a particular transition. Even `due` is not a resolution
proof: there are no queue writes, wake or reopen actions, or readiness
changes. Separately, `work_ready.py` includes a blocked or held-doing
object-resolved waiter only when an exact, non-consuming wait-chain replay
within an explicit `replay_budget` (one unit per waiter) and an explicit
caller-supplied `object_wait_chain_limit` (at most that many target hops
including the first; development policy value 64, no default invented)
validates only a direct terminal `done`/`dropped` target as due; a chain
ending at a validated active target with no
further work-item edge, or at a later terminal target after confirming no cycle
is pending when that status is known; cycles (including
back to the waiter), missing/malformed/unavailable evidence, or needing another
hop beyond the bound stays excluded with incomplete coverage. For `done`, this
validates terminal structure and proof-bundle format, not retained snapshot or
CI acceptance. This projection preserves the recorded status and does not
consume this diagnostic or perform a resolution, wake, or reopen. Unknown or
incomplete evidence stays excluded with incomplete coverage; runtime parity
remains false. Separately, `work_ready.py` includes a blocked or held-doing
outside-fact waiter only when `work_outside_fact_liveness.observe_outside_fact_wait`
with the injected trusted, authorized, non-consuming queue query and the
caller-supplied queue declarations proves exactly one due live `host`/`operator`
match on the wait-named queue's declared `body.outside_fact_digest` index with
verbatim body agreement, within an explicit separate `outside_fact_budget` (one
unit per supported-queue observation attempt; unsupported queue declarations
perform no query and spend no budget but still leave coverage incomplete) that
never spends `replay_budget`. Unknown, no match, missing or malformed
index/digest, duplicate/ambiguous, removed/pending, or unavailable evidence stays
excluded with incomplete coverage, never inferring
source-wide absence or turning unknown into pending/due; runtime parity remains
false. Separately, `work_ready.py` includes a blocked or held-doing
deadline waiter only when the stored wait equals its validated form (optional
`smoke_refs` validated) and the explicit timezone-aware `current_time`, parsed
once with the trusted instant parser, satisfies `now >= wait.at`; a valid future
deadline is pending and excluded without coverage loss, while missing, malformed,
or unavailable `current_time` or wait evidence stays excluded with incomplete
coverage, spending no budget or queue queries; runtime parity remains false.

`work_wait_resolutions.build_object_wait_resolution(queue_query, waiter_id,
schema, snapshot_lookup=..., message_lookup=...)` replays the blocked waiter and
terminal target with the same trusted, authorized, non-consuming fact lookups
to build the exact append arguments for a worker resolution: status `open`,
holder and scope preserved, `reason="mizu:wait-resolution-v1"`, the wait
revision and canonical digest, the target's terminal revision, state and
canonical digest as evidence, and the canonical `proof_bundle` with its `proof`
digest. It uses exact `body.item` work reads and the same trusted, authorized,
non-consuming snapshot and message lookups for prior waiter and target
resolutions. Before append it replays the proposed dependency together with the
waiter's history. The target and both histories' transitive resolution dependencies
may span up to 64 distinct additional threads, just as in subsequent indexed
waiter reads and catalog replay. Each thread is fetched only once across both preflight passes.
Dependencies share 577 pages, at most 513 per thread. Each dropped dependency
below the revision ceiling reserves one of those pages for a correction to done.
Audited reopens or new dependencies can require reassessing the proof budget.
Overflow refuses the plan and leaves the wait intact. The separate `project_by_id`
lineage reader instead shares a [page budget](#work_lineage) across dependencies.
It returns `{"body": ..., "refs": [wait_event_id]}` without
appending anything. It refuses
an absent, malformed or unreplayable waiter or target, a nonterminal target, or
a waiter without both a current blocked work-item wait and holder `role:worker`.
A directly sealed archival tail does not make a non-worker holder eligible: the
planned transition must be appendable and replayable by the worker.

The operator-only `work_view.py PROJECT --item WI_ID --object-wait-resolution-plan`
command displays those arguments under `object_wait_resolution_plan` alongside
`project` and the worker’s effective `work_item_wait_resolution` mode. `WI_ID` selects the waiter; `--catalog`, `--status`, `--deliveries`,
`--pages`, `--object-wait-liveness`, `--outside-fact-liveness`,
`--outside-fact-resolution-plan`, and `--code-change-resolution-plan` (with
`--current-snapshot`) cannot be combined with this mode. Under
`manual`, automatic reconciliation leaves the item blocked for explicit holder
action; the CLI still displays the same no-write candidate and does not apply it.
On refusal it exits 1 with no JSON; retry the whole command because the thread
reads are not atomic. This is not a resolution itself or proof of an append,
status change, wake, reopen or readiness change. Replay validates the planned
transition only if it is later appended by an authorized writer.

`work_outside_fact_resolutions.build_outside_fact_resolution(queue_query, waiter_id,
schema, queue_declarations)` replays one validated blocked `outside_fact` waiter and
requires the same currently matching single due live `host`/`operator` candidate used
by the outside-fact liveness diagnostic: the wait's named queue must declare the
`outside_fact_digest` index and that index must hold exactly one due live message
matching both the digest and the verbatim body. The candidate queue's declared `read`
principals must also grant the current holder access; otherwise the plan refuses,
without widening access, because the holder's append would reject that reference. It
builds the exact append arguments
for a worker resolution: status `open`, holder and scope preserved,
`reason="mizu:wait-resolution-v1"`, the wait revision and canonical digest, evidence
`{queue, message_id}`, and the canonical `proof_bundle` with its `proof` digest. It uses
only bounded exact `work` and digest-index reads and returns
`{"body": ..., "refs": [wait_event_id, candidate_id]}` without appending anything. It
refuses an absent, malformed or unreplayable waiter, a waiter without a current blocked
`outside_fact` wait held by `role:worker`, a holder without candidate-queue read access, an
unappendable tail, or any `unknown` liveness (absent, ambiguous, delayed, removed,
unsupported or malformed evidence). The plan is neither
external truth nor proof until appended and queue-replayed.

The operator-only `work_view.py PROJECT --item WI_ID --outside-fact-resolution-plan`
command displays those arguments under `outside_fact_resolution_plan` alongside
`project` and the worker’s effective `work_item_wait_resolution` mode. `WI_ID` selects the waiter; `--catalog`, `--status`, `--deliveries`,
`--pages`, `--object-wait-liveness`, `--object-wait-resolution-plan`,
`--outside-fact-liveness`, and `--code-change-resolution-plan` (with
`--current-snapshot`) cannot be combined with this mode. Under `manual`,
automatic reconciliation leaves the item blocked for explicit holder action; the CLI
still displays the same no-write candidate and does not apply it. It refuses rather
than changing queue grants when the holder cannot read the candidate queue. On refusal
it exits 1 with no JSON; retry the whole command because the reads are not atomic across
queues.
This is not a resolution itself or proof of an append, status change, wake, reopen or
readiness change. Replay validates the planned transition only if it is later appended
by an authorized writer.

`work_code_change_resolutions.build_code_change_resolution(queue_query, waiter_id,
schema, current_snapshot_id, snapshot_lookup=..., message_lookup=...)` replays one
validated blocked `code_change` waiter through the exact `work` item index with the same
trusted, authorized, non-consuming snapshot and message lookups for prior resolutions,
then binds the explicitly selected current snapshot through the injected trusted,
authorized, non-consuming snapshot lookup and requires its `code_digest` to differ from
the wait baseline. It builds the exact append arguments for a worker resolution: status
`open`, holder and scope preserved, `reason="mizu:wait-resolution-v1"`, the wait
revision and canonical digest, evidence `{snapshot_id, code_digest}`, and the canonical
`proof_bundle` with its `proof` digest. It uses only bounded exact `work` reads plus the
single snapshot binding and returns `{"body": ..., "refs": [wait_event_id]}` without
appending anything. It refuses an absent, malformed or unreplayable waiter, a waiter
without a current blocked `code_change` wait held by `role:worker`, an unappendable tail, a
malformed, missing, mismatched or unavailable snapshot binding, or an equal digest
(pending, not due). The plan is neither external truth nor proof until appended and
queue-replayed.

The operator-only `work_view.py PROJECT --item WI_ID --code-change-resolution-plan
--current-snapshot SNAPSHOT_ID` command displays those arguments under
`code_change_resolution_plan` alongside `project` and the worker’s effective
`work_item_wait_resolution` mode. `WI_ID` selects the
waiter and `--current-snapshot` explicitly selects the current snapshot; `--catalog`,
`--status`, `--deliveries`, `--pages`, `--object-wait-liveness`,
`--object-wait-resolution-plan`, `--outside-fact-liveness`,
`--outside-fact-resolution-plan`, and `--wait-results` cannot be combined with this
mode. The selected id must match the current published snapshot. Under `manual`,
automatic reconciliation leaves the item blocked for explicit holder action; the CLI
still displays the same no-write candidate and does not apply it. On refusal it exits 1
with no JSON; retry the whole command because the reads are not atomic. This is not a
resolution itself or proof of an append, status change, wake, reopen or readiness
change. Replay validates the planned transition only if it is later appended by an
authorized writer.

### Wait-resolution policy

The project-level [`work_item_wait_resolution`](../work_policy.toml) setting
selects `reopen` (default), `manual`, or a list of unique assigned roles
(`reopen` for those holders, `manual` for all others). In `reopen` mode, writable projects
bind `wait_resolutions.prepare` only for eligible writers whose holder queue
has a `[queue_consumers.<queue>]` declaration. Only its selected `work_history`
evaluators check subscribed waits before queue sampling. The host
rechecks proof under lock and recovers interrupted notices on restart.
Under `reopen` this covers proven `code_change` (with
`published_content_change.reopen`, omitted defaults to `true`),
opt-in `snapshot_identity`, `object_resolved` and superseded `publication_ci` waits.

The opt-in queue rehearsal reads the same project setting. Under `reopen`,
[work_action](../README.md) accepts explicit `resolve` for proven blocked
`code_change`, `object_resolved`, live `outside_fact` and delivered
`publication_ci` publisher supersessions. It preserves
holder and scope in one evidence-bearing open transition. Under `manual`,
reconciliation is read-only and the driver refuses `resolve`; the holder can
still resume or release without claiming proof. Readiness, signal or result
delivery and acknowledgement alone never change work status.

A delayed self-message, if a deployment chooses to use one, is only a
reminder to re-read; it is never the outside fact or a reason to hide existing
work. This example defines no reminder requirement. Receipt-backed CI, publication
and proposal-merge outcomes have a separate [Stage-3 target queue](#work_wait_results).
The result reader delivers exact current-wait results without resolving them.
A worker resolves one only through a separate proof-bearing work transition;
replay validates its exact host result message without delivering or
acknowledging it.

A transition or completion carries the evidence a reader needs to judge the
result. The item's `origin`, when present, is exactly the canonical JSON
encoding of the stored provenance: a quoted string for a message id or free
text, or an object for a legacy structured reference. Replay validates this
encoding and source bounds. Decode it before using it as a reference; never
treat the encoded field itself as an id. The kernel assigns no state or
meaning to these messages: it stores, delivers and references them; their
meaning is this policy.

## work_open_requests

Stage-3 userland only; this does not replace the operator's dedicated-store
command before cutover. The authenticated `operator` posts `item` (a work id),
`expected_rev` (integer 1–255), and `reason` (1–4,000 characters of nonblank
UTF-8 text). Keep the reason verbatim, including whitespace. The string schema
sets the upper bound; the helper and replay reject blank reasons. The request
wakes `role:worker` and is readable by the worker, operator and host. No one
may replace it. A successful work transition refers to the request,
so keep that live body for replay. Its `item` index lets a worker rediscover
already-delivered requests with a bounded query scoped to `body.item`; do not
rely on the undelivered-only queue read as retry storage. A fresh request for
the same item wakes the worker and provides a recovery trigger if it crashed
before recording an outcome.

A handled refusal can be retired without discarding successful evidence. Give
`plan_request_retirement` the exact live request, its exact live refusal result,
the complete validated `work_view.project_thread` (or `None` only when a
complete query proves the item absent), and every incoming reference row for
the request. Page `mizu queue PROJECT refs REQUEST_ID --direction in` until
`more=false`; the planner refuses incomplete or inconsistent reference scans.
It rejects success results, missing or ambiguous evidence, and any work event
that refers to the request. After handling the refusal, remove the request
first and its result second with `queue_remove`, in the returned order. New
results carry `item` and `expected_rev`, so cleanup resumes from the live result
if interrupted after request removal. Older immutable results lack those
fields: while the request is live, the planner binds the refusal to that exact
request and replayed thread. After interrupted cleanup of a legacy refusal, it
requires the exact worker refusal and a complete incoming-reference scan
showing no work event before returning only the result id. Never remove the
result first: its tombstone omits the outcome and cannot prove safe request
retirement. Successful requests stay live because the planner refuses any
request used by a work transition. The operator removal grant is a policy
capability, not a kernel acknowledgement guard; if evidence is unavailable or
the plan refuses, leave any messages still present in place. Request and result
removal operations are retained for 30 days; unreferenced tombstones and their
index entries can then be reclaimed.

The worker serializes the read, plan and append sequence with **all** writes
for that item. Pass `plan_open_request` the authenticated due request, the
complete `work_view.project_thread` for that item and the exact result-slot
observation. Use authorized exact-id message reads for replay. An incomplete,
unavailable or malformed read is an error, not an absent item or result. The
operator's indexed report accepts a delayed request only when its `deliver_at`
is at or before the query's stable `view_at` and the query exposes the exact
body; a future delayed row remains a refusal until a later read. The same due
condition is checked against the transition timestamp during replay.
The queue's single-reference tail guard cannot guard this two-reference
append; without per-item serialization do not apply a request. The `work_action.py`
`open_request` action takes only `request_id` from the worker. It checks the
result slot and write access before appending work, revalidates inherited smoke
pins at append, and leaves catalog membership unchanged. Before extending a
marked sealed import it requires exactly one active candidate matching the
replayed view and tail, with no stale or incomplete entries for that item.
Without a wait, unheld open and worker-held doing imports accept a first
`doing` claim. For a sealed held `open`, only a native automatic `code_change`
or `object_resolved` reopen retaining `role:worker` admits a write: `doing` at unchanged scope
under capacity. Pin `expected_event` to that reopen even on retry. Claim and
replay verify its proof against the preceding blocked wait. Code changes need
the retained snapshot ID and changed code digest. Objects require the exact
directly sealed v5 terminal target with matching revision, state and native
record digest in a version-3 host seal, plus trusted completion verification
for `done` as below. A rerun legacy seal may sit under that v3 on the same tail
with shared validation and no conflicting seals. Older seals alone and missing
facts cannot authorize adoption.
Worker-held doing also accepts `bind` or, if already bound,
direct verified-snapshot `done` without holder attestation. A worker-held
`doing` wait of any canonical kind or a worker-held `blocked` deadline permits
manual resume with `doing` at unchanged scope. Pin `expected_event` to the split wait
even on retry. Pending or due, the wait clears without resolution evidence; a `doing`
wait never resolves. Resuming a blocked deadline requires a free doing slot.
The queue driver uses `max_doing` from the worker policy part `work_limit.toml`
(default 1 when absent). Native tools leave that decision to the holder.
To release sealed `doing` (with or without a wait) or `blocked` (with a split
wait), use `open` with a nonblank, nonreserved reason. Pin the exact tail
(the wait if present); only its seal may already reference it. Release clears
the holder and wait, preserves scope and delivery, and references only that
tail. It carries no proof and cannot retry `resolve` or `open_request`.
Adopted unheld `open` and worker-held `doing` or `blocked` may also drop
directly with a nonblank, nonreserved reason at unchanged scope. Pin the exact
tail (the split wait if present); only its seal may already reference it. Drop
clears the holder and wait, preserves scope and delivery, inherits pins unless replaced, retires the
catalog, and writes the terminal completion at the same revision at the ceiling.
Exact retries return the committed event.
For worker-held blocked `code_change`, `object_resolved` and delivered
`publication_ci` imports, `resolve` pins the converted wait event. For
`publication_ci`, append and replay bind that host wait to the same-revision
blocked transition carrying delivery and require the publisher supersession
proof above, including the replacement receipt. No CI result is inferred.
Code changes
require a published snapshot with a different code digest. For objects the
planner replays the terminal target; the writer checks evidence shape and
subject. Only this direct target may include a sealed v5 prefix, or its rerun
legacy-plus-v3 pair on the same tail. A nonterminal
seal must lead to a terminal result through the same authenticated transitions
as adopted work. A terminal seal admits no live suffix and must prove `dropped`
or `done` from `doing` or `blocked`. For directly sealed `done`,
the action checks the split completion proof against the transition delivery
and retained snapshot with passing verification on resolution and replay;
holder attestations and drop corrections fail. Replay checks the wait proof
and snapshot binding or terminal digest even after later transitions.
The resulting held `open` accepts an exact resolution retry or a normal
`doing` claim. Other sealed waits cannot use this resolution path.
The direct seal and host
tail come from `work_view.appendable_tail`, the live suffix must still be
empty, and the ordinary tail check keeps its exact predecessor rule for all
other calls. The claim preserves holder, delivery and pins under the same
guarded append, authenticated exact predecessor and sole seal referrer check,
capacity and catalog proof (retiring the candidate on `done`), refusing other
holders, waits, attested closes and malformed imports. A `doing` claim’s deterministic id
makes an exact retry return the committed
event even after successors.
An exact retry can
recover the missing result even after later successors.

An operator request can open only an item `blocked` at `expected_rev`. The request
is written first. The worker then appends an ordinary `transition` to `open`
at the next revision with `[prior_work_tail_id, request_id]`, preserving
scope and content and clearing holder and wait. The operator's reason is
not a proof marker. Replay checks the exact prior work tail and live request
binding. A stale, missing, nonblocked or exhausted item gets a refusal result
and no work transition. An archival view that cannot take live descendants
is not a writable target.

## work_open_results

After confirming the work event (if any), the worker writes a separate result.
New results name `request`, `item`, `expected_rev`, `outcome` (`opened`, or a
refusal: `missing`, `stale`, `nonblocked`, `exhausted`), and `observed_rev` as
it was before apply (omitted for `missing`). Revision 256 reports `exhausted`;
otherwise a revision mismatch reports `stale` before checking status. `opened`
alone also names `transition`. The ordered refs are `[request_id]` for a
refusal and `[request_id, transition_id]` for success. IDs for the work event
and result are the first 32 hex digits of SHA-256 of the canonical JSON array
`[domain, request_id]`, with domains `work-open-transition-v1` and
`work-open-result-v1` respectively. Retry with the same IDs, bodies and refs.
Existing immutable results written before `item` and `expected_rev` were added
remain replayable: the helper checks their legacy body against the live exact
request and reconstructed transition or refusal. It does not rewrite receipts.
After an interruption between writes, replay validates the already committed
transition and the worker emits only the exact missing result. A live exact
result seals the outcome, even if the item's revision or status later changes.
Delivery, handling, acknowledgement and removal never change work state.

The operator and host read results; the worker may read the exact receipt for
retry. Kernel queue wakes target concrete roles only, so the result cannot
wake the `operator` principal: the operator or host reads the result queue
explicitly. The operator may use the read-only mode
`--open-request-result REQUEST_ID` for a bounded, non-consuming view of one
exact request and its deterministic result; `not_present_at_read` does not mean the request is
pending. This view does not submit requests or replace the dedicated-store
`mizu work-items open` command. Results never age out and cannot be replaced.
Only the operator
may explicitly remove a refusal result, after handling it and following the
request retirement order above. Successful requests and results stay live for
replay. This is consumer policy, not a kernel acknowledgement guard. For
refusal cleanup, keep the live result until the request is removed; its item and
expected revision make interrupted cleanup resumable. A tombstone
or an ambiguous missing result (including after tombstone expiry) does not
establish an unprocessed request. Do not re-admit archived requests on the
strength of a missing result alone. There is no automatic operator ack;
request retirement is the explicit, refusal-only path above.

## work_wait_results

This is the Stage-3 target for receipt-backed wait outcomes, **not active
before cutover**. The daemon's live CI wait route (`ci_waits.poll`) and proposal
poll route (`poll_proposals`) still discover or evaluate wait targets through
`Project.work_items`; `schedule_receipt_waits` below has no runtime caller. The
existing store and poll-to-mirror route therefore remain authoritative and are
covered by their integration tests. This separation is intentional: the
advisory catalog does not prove complete candidate coverage, and the fixture
scheduler is not evidence of live VCS polling. Do not switch runtime authority
or retire the dedicated store until cutover validation exercises
queue-authoritative discovery and exact result delivery for each wait kind.
After cutover the temporary CI/VCS producer reads queue-authoritative wait
state and appends results here without reading or mutating the dedicated work
store. Stage 5 replaces only the producer with declared driver operations; the
message and reader contract stays the same.

Only `host` can append; `role:worker` reads for handling and `host` reads to
verify acknowledgements. `operator` has read access for the non-consuming
`work_view.py --wait-results` query; the CLI requires exactly one `--item` and
the diagnostic does not record delivery.
Other `queue_read`/`message_read` calls still record delivery. `host` remains the only
appender; the separate existing `operator` removal grant is unchanged and unused by this
diagnostic. Delivery wakes the worker to reconsider the wait,
but does not mutate work status, resolve a wait, or acknowledge the result.
A worker that will use a result to resolve a wait must append the proof-bearing
work transition while the result is live, then acknowledge it; if host ack
processing wins first, the result is consumed and a later work ref cannot be
appended. The ack itself still does not resolve the wait or change work state.
On processing the exact [acknowledgement](#work_wait_result_acks), the host
retires the result body and its live index entries. `removal_binding = true`
preserves the original author, canonical body and ordered refs digests, and
exact `deliver_at` (null when immediate) on explicit removal. Replay compares
a delayed result's availability with the resolution event time, so a removed
future result cannot become valid when the clock advances. A committed work ref
pins that bound tombstone, not the body, for historical replay. An unreferenced
result for a superseded wait
can be retired without an ack.
`publication_recorded` is a
nonterminal notice for `publication_ci`, not a CI conclusion. `ci` reports a
terminal CI observation for `ci` or `publication_ci`; `proposal_merged`
reports the merge observation for a pinned
`proposal_merged` wait. Use bounded equality queries on `kind`, `work_item`
or `wait_event`. Messages do not age out and cannot be replaced; only the
host or operator may explicitly remove them. Removal does not cancel or
resolve a work wait; an old result cannot apply to a different wait event.

`work_wait_results.py` builds and validates the envelope against the exact
replayed `work` wait event and its holder. The sole `refs` entry is that
`wait_event` message id, not the item id, its predecessor or a source receipt
id. The body records `work_item`, `wait_rev` (1–256), the holder principal,
`wait_digest` (SHA-256 of the canonical wait object), and a timezone-aware
`observed_at`: the source time when present, or the producer's first capture
time for proposal deliveries, which carry none. Retries retain that first
stamp. `detail` preserves the whole source observation as a canonical
JSON object: sorted keys, compact separators, UTF-8 and
a trailing LF, at most 131,072 characters and bytes including that LF.
Keep the existing trust labels, source record/evidence digests, publication
and snapshot pins, CI check details, and exact proposal head/base endpoints
as supplied by the verified source path. The legacy acknowledgement token
is preserved in `detail` as a source identifier, not an acknowledgement of
this result. `source_digest` is SHA-256 of these exact
`detail` bytes, not a replacement for any source receipt digest inside the
object.

The message id is the first 32 lowercase hex digits of SHA-256 over the
canonical JSON array `["work-wait-result-v1", kind, wait_event, source_digest]`.

`admit_receipt_wait(queue_query, schema, store, item_id, facts,
publication_id=..., receipt_lookup=..., source_store=..., observed_at=...)`
is the **unwired, queue-only fixture producer**. It uses the item ID as a
lookup hint and replays one indexed `work` thread with the existing replay
bounds. It derives the current wait event, revision, holder and wait digest
from replay, not from the fixture. It does not read the dedicated work store,
write publication receipts, use CI requests, poll VCS or change work status.

Pass one complete fixture `status` response (explicit `complete: true`, no
pagination or truncation, exact `branch`, `sha` and `checks`) or one complete
`proposals` response (same completeness requirement; exact proposal ID,
merged state, head and base). `facts=None` requests a nonterminal publication
notice for `publication_ci`. The trusted point reader supplies the exact
receipt selected by `publication_id`: CI and proposal waits already pin that
ID, and `publication_ci` requires the receipt's exact snapshot ID, code digest
and branch. This fixture path does not discover receipts or infer ancestry.
VCS facts remain external-untrusted. `observed_at` is a timezone-aware fixture
capture time; a notice uses the recorded receipt time when present.

The producer writes one immutable record per wait event and result kind in
an isolated fixture `SharedRecords` store configured for the `ci.wait` and
`proposal.wait` source kinds. Retry with the same facts and receipt while the
wait is current, even if the capture clock has advanced. Admission verifies the
first record against those facts and rereads it by digest before a guarded
append. The result keeps the first payload's `observed_at`, or the source
envelope's `created_at` for a proposal merge. A retry can finish an interrupted
handoff without replacing the source, or return an existing result without
waking again. Source acknowledgement follows only a verified copy (live row or
bound tombstone) or fresh replay proving the same wait was superseded during
append. Unmatched or incomplete observations produce no result; conflicting
records, invalid replay or bad evidence fail closed. Source acknowledgement is
separate from result delivery, explicit worker acknowledgement and the
proof-bearing `work` transition that resolves the wait.

`schedule_receipt_waits(queue_query, schema, store, read_observation=...,
receipt_lookup=..., source_store=..., observed_at=...)` runs one bounded,
unwired fixture pass. It exhausts `project_catalog` (with its `limit` and
`page_limit` bounds and optional `snapshot_lookup`) before reading any
observations. Invalid or incomplete catalog or thread evidence aborts
discovery; stale candidates and active threads without a current receipt wait
are skipped. It passes the item ID and replayed wait to `read_observation`.
The reader returns `None` to skip or `(publication_id, facts)` for admission;
`facts=None` requests a publication notice. Admission replays each item again
and refuses to retarget the observation if the selected wait event changed.
It still uses the exact receipt reader, immutable source store and guarded
append described above. No live CI or VCS access is involved.

The pass returns only admitted rows (including bound tombstones). It is not a
transaction: if an error stops later admissions, retry with the same fixture
inputs for any still-current wait. Waking, delivery, acknowledgement and
resolution remain separate. Even when the pass exhausts the advisory catalog
without an observed gap, the catalog itself does not prove global coverage.
This is pre-cutover scheduling evidence only. An integration fixture converts
blocked `ci`, `publication_ci` and `proposal_merged` items to sealed chains,
materializes their catalog candidates, and schedules one result per exact wait.
The validated thread exposes its seal ID only when that seal directly commits
the selected event tail. The guarded append pins the wait's exact queue, body
and refs, then atomically requires the complete bounded set of same-queue
referrers to equal the seal ID; unsealed live waits still require an empty
same-queue referrer set. Any additional same-queue referrer appearing under
the append lock refuses admission. Results retain direct refs to the exact wait event; successful
source receipts bind the same immutable record. The fixture also races a
valid advancing work event against admission and proves that no stale result is
appended; a source is receipted without a result only after complete replay
proves supersession. It leaves result delivery/acknowledgement and work-status
resolution separate. The fixture is not global-coverage or runtime-readiness
proof: live `ci_waits.poll` and `poll_proposals` still use `Project.work_items`,
and `schedule_receipt_waits` has no runtime caller. Keep store authority until
queue-authoritative discovery, exact result delivery, status resolution and all
other cutover gates are independently proven; never weaken the append guard.

`append_current_observation(queue_query, schema, store, observation,
holder=..., receipt_lookup=..., source_record_lookup=..., clock=...,
snapshot_lookup=..., message_lookup=...)` is the **unwired, preparation-only**
host producer adapter. It replays the exact indexed thread through
`work_view.project_thread` and only forwards a source delivery when the thread
is active, held by `role:worker`, and still at the observation's exact revision
and wait binding. For a new copy, the queue store compares the live wait's
queue, ID, body and refs with the replayed event under the append lock. Its
bounded incoming-ref index must contain no successor in `work`; referrers
from other queues, including existing results, do not make a wait stale. If
that guard refuses, only complete replay proving the same wait superseded
converts the refusal to `None`. Stale or superseded observations do not append
or wake, and `None` does not prove the wait resolved or that evidence is
absent. Incomplete, malformed or unavailable replay fails closed. This
adapter does not run a poller, acknowledge the source or change work state.

`append_observation(store, wait_event, observation, holder=...,
receipt_lookup=..., source_record_lookup=..., clock=...)` is its lower-level
append adapter: it trusts only the exact blocked/doing wait and holder supplied
by validated replay, and does not establish currency. Both accept legacy CI
deliveries (including publication notices) and proposal merge deliveries. For
the exact `record_id`, the caller must provide the validated immutable
`SharedRecords` envelope. The append path checks the envelope ID, canonical
digest, subject and exact payload, then binds the legacy `worker`
acknowledgement token. CI and publication notices carry the canonical wait
digest; legacy proposal deliveries bind it by carrying the complete wait,
including both endpoints. The queue holder is `role:worker`.

`receipt_lookup(publication_id)` must return the trusted exact
`Publication.read_receipt` mapping, not a branch head or an inferred receipt.
The adapter checks the branch and revision pins, the exact snapshot for a
publication notice or exact CI, and the receipt-bound observed snapshot and
positive distance for descendant CI. The immutable source is responsible for
establishing ancestry. Terminal CI must cover the declared names exactly once
at the receipt SHA, with only success/failure states and a matching conclusion.
Proposal merge also binds the head SHA and short branch to the receipt. The
append helpers do not acknowledge the source, enrich it, or settle a wait.

The adapter reads the deterministic ID before assigning `observed_at`. A new
row uses the source timestamp, or `clock()` (a timezone-aware ISO string) for
a proposal delivery, which has none. An exact live row keeps its stored
stamp. After an uncertain append the adapter reads the same ID and accepts
only a live row with matching canonical detail and wait binding as a live
result. A bound removal tombstone returns `None`; the adapter never recreates
it. Missing or conflicting evidence raises rather than being treated as a
result. Host authorship and these checks establish provenance and exact
bindings, not independent truth of external observations or authority to
resolve waits.

`mirror_current_observation` is the separate, unwired source-drain helper.
Pass the observation and its frozen host `manifest` from `ci_waits.delivery`
or `proposal_waits.delivery`, the corresponding `source_store` (`SharedRecords`),
and the same replay, receipt and clock inputs as above. The host receipts
only the frozen manifest entry matching the legacy `worker` token, record ID
and digest, for one of two reasons:

- **Copied source:** the wait is current, and the exact result is stored.
  The helper returns the verified live row or its verified deterministic
  tombstone, without recreating or waking for an already stored result.
- **Superseded source:** the same complete replay shows a newer revision and
  exactly one historical wait matching the source's item, revision, holder
  and wait binding. The helper verifies the immutable source and exact
  publication receipt against that wait, then receipts the source and returns
  `None` without appending, delivering or removing a result or waking the
  holder.

Both reasons use the same legacy receipt format and expose later sources on
the next legacy page. Neither changes work state or creates an entry in
`work_wait_result_acks`. The worker's separate result token comes only from
an authorized `message_read`.

A new copy uses the same append guard. If a transition wins the queue lock,
the mirror can receipt only the exact superseded source, and only after a
fresh complete replay proves that the already verified source and publication
receipt still bind the exact historical wait. The queue append and the source
receipt are not a cross-store transaction. If the receipt write fails, retry
with complete replay and the frozen delivery. An already written receipt is
idempotent for that exact entry.
A missing thread or unmatched wait returns `None` without a source receipt;
incomplete, corrupt or ambiguous replay and invalid evidence fail closed.

The example reader `read_current_results(queue_query, message_read, wait_event,
holder=...)` expects the exact **current** event and holder from complete
`work_view` replay. It cannot establish that a supplied event is still current.
It queries the `body.wait_event` index with an explicit `removed=false`
predicate. Historical replay looks up the exact result ID from the transition,
never treating an old result as one for a newer event with the same criteria.
The queue's live index excludes tombstones from the page and count bounds, so
acknowledging old results cannot crowd a current result out of the bounded read. It permits up to 16 pages of at most 16 live rows,
with a stable `view_at`, complete cursor chain and exhausted count matching the
rows. If the query is incomplete or hits its bound before exhaustion, the
reader does not use a partial result or scan the queue.

This query is non-consuming. Only after exhaustion does the reader call the
authorized `message_read(id)` for each live candidate; the delivered queue,
ID, author, body and refs must exactly match the query. The return value is a
list of `(delivered_message, decoded_detail)` pairs in descending sequence
order. Each message keeps its original kernel-provided `ack_token`: the
query supplies no ack selection, and only the exact delivered point read
supplies the token for later explicit selection. Duplicate live results of the
same kind, malformed bindings or unavailable deliveries fail the whole read.
A point read already made can still count as delivery; it is not an
acknowledgement. On retry, replay the current wait and restart the query at the
first page. Neither reader interprets source facts or writes a work transition.

`work_wait_result_views.observe_wait_results(queue_query, waiter_id, schema,
snapshot_lookup=..., message_lookup=...)` is the read-only operator inspection
for one current held `blocked`/`doing` receipt wait (`ci`, `publication_ci`, or
`proposal_merged` with holder `role:worker`). It replays the waiter through the
exact `work` item index, requires the tail event to be that current wait, then
queries only `work_wait_results` through the exact `body.wait_event` index for
that wait-event id (16 rows, 16 pages, exhaustive, stable `view_at`, non-consuming).
Each candidate is checked with `work_wait_results.validate_result` against the exact
replayed wait event and holder; duplicate result kinds are refused. The work and result
queue observations are not one atomic snapshot, so a concurrent waiter change can stale
candidates; rerun before any separate action. It never calls
`message_read` (which would record a delivery) and never writes, removes, acknowledges,
wakes, or changes work status, readiness, runtime, store, or authority. It returns
only the current `wait_event`, `wait_kind`, `holder`, and live `candidates` (each
`{id, kind, observed_at, source_digest, detail}`, possibly empty) with `coverage`
`exact_current_wait_event_only` and explicit false `*_proved` labels for source truth,
delivery, acknowledgement, resolution, and historical coverage. The candidates are
diagnostic only: not source truth, delivery, acknowledgement, resolution, or
historical/source coverage. Stale, unsupported, unheld, or non-`blocked`/`doing` waiters
and malformed, mismatched, incomplete, or over-bound pages refuse the whole output.
The operator-only `work_view.py PROJECT --item WI_ID --wait-results` command exposes
this helper with the same exclusivity rules as the other single-waiter modes; it
cannot be combined with `--catalog`, `--status`, `--deliveries`, `--pages`,
`--object-wait-liveness`, `--object-wait-resolution-plan`, `--outside-fact-liveness`,
or `--outside-fact-resolution-plan`.

## work_wait_result_acks

When handling a result by resolving a wait, the worker must write the
resolution transition referencing that exact result before selecting the
result's `ack_handle` or full `ack_token` in `mizu_finish.ack_events`. A result handled
without a resolution (for example, a publication notice) needs no transition.
Seeing or querying a result, hitting a harness bound, or waiting for a
check is not an acknowledgement; a successful `blocked` finish acknowledges its
explicitly selected tokens. Delivery alone is never an acknowledgement. For a
previously delivered result that still needs handling, explicitly read it
again in a later unit. The generic handoff and selection limit is 512 distinct
message bindings/tokens per unit; selection shares the 512-token finish limit
with the other acknowledgement families.

Each acknowledgement is authored by `host` after the validated finish, with
the handling principal in the body. The stable 32-hex ID is the first half of
the [message acknowledgement token](../../../docs/kernel.md#explicit-message-acknowledgements),
with no run ID or timestamp in the retry key. Its only ref is the source
result ID. Required body fields are `source_queue` (exactly
`work_wait_results`), `source_id` (32 hex), `source_digest` (64-hex SHA-256 of
the canonical **entire result body**, not its nested `source_digest`),
`source_refs_digest` (64-hex SHA-256 of the canonical ordered result refs),
`ack_token` (64 hex), and `principal` (the authenticated handling principal,
`role:worker`). `source_id` and `ack_token` are indexed for equality queries.
Retry only the same ID/body/refs; the standard 30-day operation retention
applies independently of body retention.

Only the host may append. Host and operator may read and remove, and nothing
may replace an ack. There is no role wake or age expiry. The receipt records
an authenticated worker handling, not independent proof of a finish.

A single host consumer serializes `process_ack(store, ack_id,
wait_event_lookup=...)` calls with other removals of these messages. The lookup
must return the exact wait event by message ID from fully validated replay,
only if its replayed holder was `role:worker` (even if the event omits
`holder`); return `None` if that evidence is unavailable. The wait need not
still be current. The helper reads only the specified ack and its result via
`QueueStore`, not work-item status. It verifies the exact host ack, including
its deterministic token, ID and ref. For a live result it checks host
authorship and the ack's exact body and ordered refs digests, then validates
the result against the replayed wait and handling principal. It removes the
result first, even if `work` references it, and then removes the ack,
returning `removed`. The queue lock orders removal and append: if removal
wins, a new work ref to the removed result is refused; if the transition
wins, the work ref pins the bound tombstone and replay still succeeds.

After interruption, retry the same ack ID. The ack ref keeps the tombstone
available. The helper requires the tombstone binding to match the original
host author and both digests in the exact ack; it needs neither the result
body nor another replay lookup. It removes only the ack and returns
`recovered`. An absent ack, missing result, or missing, legacy or mismatched
binding fails closed. Worker ack processing, legacy source disposition and
work resolution remain separate. Neither the helper nor the wait-result
producer is wired into runtime before cutover.

## work_catalog

This is an advisory index of potentially active work, not a work ledger or
an admission signal. Before cutover, use it only for cutover preparation and
verification, not for live decisions. A missing pointer never proves the
item or its wait is absent; the exact `work` thread supplies state. The
catalog alone never establishes coverage of converted work.

For per-item cutover preparation, `work_catalog.existing_candidate_write`
replays one exact indexed `work` thread and checks that item's bounded catalog
and retirement evidence. For an already-active thread, it returns one
`queue_write` request naming the revision-1 seed and current activation
generation, including the exact same request when that live candidate already
exists. It refuses missing, closed or inventory-only threads and incomplete or
conflicting evidence. The caller must separately establish source/queue equality
and quiescence; this planner does neither. Planning does not write anything,
prove bulk coverage or change work authority.

For a pre-cutover proof, run `verify_work_conversion.py --project-root DIR
--catalog-coverage` with the indexed work and catalog queues declared and
operator read access. Keep the source, work queue and catalog evidence
quiesced for the entire check; separate reads are not a transaction. The gate
requires a complete audited source inventory and exact conversion and replay
before comparing all active source views with the bounded global catalog
projection. Every active source item must have one live candidate with the
same replayed view. Missing, extra, stale, duplicate or incomplete evidence
fails the check, as do unexhausted reads and unproven tombstones. Retired
candidates do not count as live. This non-consuming check does not write
work or catalog records, run a cutover or change authority. Normal kernel
read housekeeping still applies.

After cutover the worker serializes each item's writes, including abort,
retirement and reopen. Keep one live candidate per item. Its exact body is
`{kind: "active", item: "wi_<32hex>", seed_event: "<32hex>"}` with empty `refs`,
no delay and no replacement. `seed_event` names the revision-1 event of the
selected replayable thread, not a conversion inventory projection. Work
events must not refer to a chunk, candidate or abort receipt.

Every creation and reopen must use the checked planner
`work_catalog.activation_writes(queue_query, event, schema, *, message_lookup, seed_event=None)`
on the exact prepared `work` request and declared schema. Supply the original
seed for a reopen. `message_lookup(id)` is a trusted, authorized point read,
using the `QueueStore.message` shape: a live message with body and refs, or
`{queue, id, seq, removed: {id, by, at}}` for a retained removal. Return `None`
only for confirmed absence of that exact id under the granted read; propagate
other denials and failures. An omitted or unavailable callback or malformed
result stops planning. The planner reads the deterministic abort receipt id
once. It refuses any retry of an attempt with a live or retained abort receipt,
even if the retry changes the digest or part count. Bounded live queries detect
cleanup and changed requests for a live intent. Each expected chunk id missing
from live discovery is point-read once (at most eight per attempt), without
scanning candidate or event history. A chunk tombstone must match the queue and
id, have a positive sequence, and carry an authorized worker removal for that
id with a valid timestamp. Only confirmed absence counts as an unwritten part;
an unavailable lookup or a live chunk missing from the query stops the check.
The planner refuses to rewrite a removed part. The kernel does not enforce
this cross-queue protocol. Under the same per-item serialization, apply the
plan in order:

1. Choose a stable caller id, body and refs for the work event. Write the
   intent chunks to `work_catalog_activations` first. Each body is exactly
   `{kind: "activation", item, seed_event, candidate, event_id, part, count,
   digest, chunk}`, with empty `refs`, no delay and no replacement. `chunk`
   is standard Base64 of the canonical UTF-8 JSON `{queue, id, body, refs}`
   (including its trailing LF), split into pieces of at most 192 KiB
   (196,608 ASCII characters, divisible by 4). `part` is zero-based, `count`
   is 1–8, `digest` is SHA-256 of the canonical request, and `event_id` is
   the work event id. The chunk id is the first 32 hex characters of SHA-256
   over canonical JSON (including the trailing LF) of
   `["work-catalog-activation-chunk-v2", candidate, event_id, part]`.
   Any kernel-writable request fits the chunk scheme, and each exact chunk
   query with `message` fits a 256-KiB page.
2. Only after the exact **live** chunks are confirmed, write the candidate.
   Its id remains the first 32 hex characters of SHA-256 over canonical
   JSON (including the trailing LF) of
   `["work-catalog-active-v1", item, seed_event, activation_rev]`, where
   `activation_rev` is 1 for creation and the transition revision for reopen.
3. Only after the exact **live** candidate is confirmed, append the exact
   work event. A bodyless retry receipt or uncertain write result is not
   live evidence and does not authorize the next write.

After interruption, `work_catalog.recover_activation(queue_query, schema, item, *,
snapshot_lookup=None, message_lookup=None)`
returns `None` after an exhausted lookup finds no live intent or abort receipt.
Otherwise it point-reads the observed attempt's deterministic abort id and any
missing chunk ids, then returns ordered `writes` and `remove` (removal requests
or `None`).
Without an abort, complete chunks reconstruct the exact retry without caller
context. Recovery verifies the framing, digest, schema, authored rows and
identities against the candidate and replayed thread; a pending reopen must
extend the exact proved `done` completion. Retry only the exact requests and
confirm each live response. Call recovery again before removing chunks: it
returns remaining chunk removals only after verifying the exact work event
against `event_id` and `digest`, with a candidate write first if it needs to
restore that candidate. Re-query after an uncertain removal, not replay the
activation writes. A partial intent with unwritten chunks cannot be reconstructed;
only the original exact request can finish writing it through the checked
planner, or the worker can explicitly abort it. Do not start another attempt
or retire a candidate while its intent remains live.

To abandon a partial attempt, use
`work_catalog.abort_activation(queue_query, schema, item, *, snapshot_lookup=None,
message_lookup=None)` under the same per-item serialization. Like recovery,
abort point-reads the deterministic abort id and missing chunk ids. It needs no
request payload. It requires live chunk metadata with unwritten parts and no
previous chunk removals, no live candidate for the item or tombstone for the
attempted generation, and a fully replayed thread with no row at `event_id`.
A new seed may have no thread; an aborted reopen must name the next generation
of a replayable `done` thread.

1. The abort planner first returns only a write to
   `work_catalog_activation_aborts`: exactly
   `{kind: "abort", item, seed_event, candidate, event_id, count, digest}`,
   with empty `refs`, no delay and no replacement. Its id is the first 32
   hex characters of SHA-256 over canonical JSON (including the trailing LF)
   of `["work-catalog-activation-abort-v1", candidate, event_id]`, binding
   all parts of the attempt regardless of their digest or count. Write the
   exact receipt. Stop all saved activation writes for that attempt; never
   send them again, even after tombstone retention ends.
2. Call `recover_activation` (or `abort_activation`) again after writing, even
   if the response was uncertain. Only after a fresh indexed read verifies the
   exact live receipt and the matching metadata does it return the existing
   chunk ids for removal and no writes. If the receipt did not land, the
   abort planner can return the same receipt write again. A bodyless receipt
   is not authorization to remove chunks. If a live receipt is found, never
   reconstruct or write the abandoned request.
3. After removing the returned chunks, call recovery again. Only a fresh,
   exhausted indexed read confirming no matching live chunks returns the
   receipt id for removal. After an uncertain removal, re-query to learn
   which ids still remain. Only after cleanup completes may the worker plan
   a new attempt, using a fresh work event id. For reopen, the new event can
   use the same candidate generation, but its part ids will be different.

Chunks and abort receipts have no live age expiry, replacement or wake, and
only `role:worker` writes or removes them. Catalog readers (`role:*`,
`operator` and `host`) may read them. Explicit removal keeps operation
tombstones for 30 days; chunks and receipt use no refs to pin one another.
After the abort tombstone expires, the queue no longer proves that older
attempt was abandoned: never reuse an abandoned event id or send a saved
write. Base64 is framing, not secrecy. Use only work content appropriate
for all readers. Neither intent nor receipt proves that a work event happened;
these helpers only plan writes or removals.

Keep the candidate through every nonterminal update. For terminal cleanup,
use `work_catalog.retirement_write` to freshly validate the one stale candidate
for the item and plan its stable `work_catalog_retirements` receipt, then write
that receipt exactly before `queue_remove` on the candidate id. On an uncertain
receipt write, retry the exact id, body and refs; the queue accepts an exact
retry and refuses changed content under that id. If a receipt already exists,
`retirement_write` returns that exact receipt again; do not create a second
receipt for the same candidate after a terminal correction. Remove the
candidate only if `queue_write` returns that exact live receipt. A bodyless
retry receipt or uncertain result leaves the candidate in place. Verify the
full thread and its
immediate completion during that fresh read, and for `continued` verify the
exact outgoing edge. Remove only a candidate returned as `stale` by that fresh
read. No active candidate ages out. Before a valid done-to-open challenge,
clean up any old stale candidate with its own receipt, then write the new
intent and catalog candidate **before** the transition. Use the original seed id and a new
activation revision so the old receipt cannot be mistaken for a successful
restore. Do not interleave cleanup with a pending activation.

Retirement receipts live in the separate `work_catalog_retirements` queue
because active candidates need `retain_days = 0`, while receipts need age-based
cleanup that remains coupled to candidate state. The queue declares a minimum
age of 31 days and
`expire_unread = true`, so wildcard readers do not prevent expiry.
`expire_with_ref_targets = ["work_catalog"]` keeps the receipt live past day 31
if its candidate is still live or its tombstone cannot yet retire. In
particular, the candidate's removal operation has its own 30-day retention
window, starting at removal, and any other referrer still holds the tombstone.
When the receipt expires it releases both refs and retires the eligible
candidate tombstone in the same durable cleanup; the `work` completion ref
is not a retention dependency in this direction. Active work never ages out.
Only `role:worker` may write receipts; the queue grants no removal or
replacement. Each receipt body is exactly
`{kind: "retirement", item: "wi_<32hex>", seed_event: "<32hex>",
candidate: "<32hex>", completion: "<32hex>"}` with `refs` exactly
`[candidate, completion]`, no delivery delay and no replacement. The receipt
queue indexes `candidate` for proof lookup. Its id is the first 32 hex
characters of SHA-256 over canonical JSON (including the trailing LF) of
`["work-catalog-retirement-v1", item, seed_event, candidate, completion]`.

`work_catalog.project_catalog(queue_query, schema, *, item=None, limit=64,
page_limit=64, snapshot_lookup=None, message_lookup=None,
include_tail_event=False, live_only=False)` uses granted indexed `queue_query` calls. Global listing scopes by `body.kind` (`active`,
`activation` and `abort`); a per-item lookup uses `body.item`. Chunk queries
select only metadata, never `message` or `chunk`; only single-item normal
recovery can fetch chunk payloads. Bulk chunk and abort discovery use only
live `kind` and `item` rows. Exact abort receipt and missing chunk checks use
trusted `message_lookup` by deterministic id, outside the indexed page budget.
Each indexed lookup is bounded to 64 pages of up to 64 rows by default;
callers may choose smaller positive bounds. Work replay and its trusted fact
lookups use the work reader's own limits. Unexhausted, malformed or conflicting
evidence fails closed, as does an unavailable point read when a live intent or
open work event requires it.

Only global `live_only=True` (the `discover` and `ready` actions) uses
`removed=false` on the candidate `kind` live index. This skips retirement
history, not stale candidates awaiting removal. Pending intents and aborts
whose candidate id is absent from that index require an exact `message_lookup`
to rule out conflicting retained records. This advisory view cannot prove
retirement integrity or coverage of uncatalogued work.

By default, for each surviving candidate tombstone the reader requires exactly one
complete, live, authenticated receipt by indexed `body.candidate`. It replays
the thread and verifies the terminal completion belongs to that candidate
generation, including an older generation receipt after a valid done-to-open
reopen. A `continued` terminal qualifies only when its exact outgoing edge
replays. On the first read across the coupled expiry boundary, the proof lookup
can retire both records after the candidate was read. Only an exhausted empty
receipt lookup allows one fresh bounded recheck of the catalog index filtered
to that exact candidate id; if it remains, proof is missing. Removed,
duplicate, malformed or incomplete evidence is always an error.

The result includes `item_filter`, equal to the requested item or `None` for a
global query; a complete per-item result is not a complete global inventory and
must not be used for global retention. `active` and `stale` contain only verified
candidates and their replayed `view`; `stale` also carries `completion_event`,
which may be the inline terminal transition that completes the item. With `include_tail_event=True`,
both include `tail_event`, the ID of the exact replayed tail. Pending
activations appear in `incomplete` as `missing_work` or `missing_candidate`,
with a `recoverable` metadata hint for exact retry or verified work cleanup. An abandoned attempt
with a live receipt appears only as `abort_cleanup` with `recoverable` true
(cleanup, not retry), even between the last chunk removal and receipt removal.
A completed abort leaves only tombstones and no gap. Independently verified
items remain visible alongside these gaps. `coverage_incomplete` flags an
observed gap; false does not prove coverage. Catalog, receipt and thread reads
are separate, not transactional: re-read on conflicts, never synthesize a
replacement request. Projection is non-consuming and does not write or remove
anything; normal kernel retention housekeeping still applies.

## work_lineage

A continuation edge records a direct relationship between two work states. Use
one message per edge with exactly these body fields: `kind="continuation"`,
`source_item`, `source_event`, `source_rev`, `target_item`, `target_event`, and
`target_rev`. Each endpoint binds the item's id (`wi_` plus 32 lowercase hex
characters) to its **exact work state event id** (32 lowercase hex characters)
and revision (integer 1–256), not to the item's latest state. The edge must
have authenticated `role:worker` authorship. Work replay verifies the exact
source is a worker-authored `continued` transition with a valid completion
receipt. The exact target must be a validated `item`, `transition` or
`completion` state event, never a wait, seal or unsealed conversion prefix.
Missing, removed, mismatched or malformed endpoint evidence refuses the page.
An edge does not set either item's status. Its kernel `refs` must be exactly
`[source_event, target_event]`, in that order. These cross-queue message refs
pin the exact work messages for retention; they are separate from `work.refs`,
which still records the linear lifecycle thread and existing outside-fact
references. The queue validates the referenced IDs before append, and replay
checks that both referenced messages match the edge endpoints. Any other live
queue refs to those endpoints also hold their identities; in a split or merge,
all incident edges therefore keep the shared endpoint discoverable.

The message id is the first 32 hex characters of SHA-256 over canonical JSON
`["work-lineage-edge-v1", source_item, source_event, target_item]` (UTF-8,
compact separators, final LF). Edges cannot be replaced; changing the target
event or either revision under that id is not a new edge. Ensure both exact
work endpoints and the source's immediate continued completion exist before
appending the edge, and append it immediately. Readers may refuse between
appends until both completion and edge are visible. If the edge write's result
is uncertain, retry with the same id and exact body. This example grants only
`role:worker` permission to write edges if the queue
declaration is loaded; no current writer uses it and it changes no existing
work lifecycle authority or wake behavior. It is not a cutover.
`retain_days = 0` prevents age-based edge expiry. Only `host` and `operator`
may explicitly remove an edge; workers cannot delete lineage evidence. A
removed edge's kernel tombstone remains query-visible while either referenced
endpoint message identity exists, even past the operation-retention age, so
indexed readers refuse the removed row rather than presenting an incomplete
lineage page. Once the endpoint messages and their history have themselves
retired and their identities expire, the edge tombstone can be swept; an empty
page then describes no retained endpoint history, not proof that a retained
continuation never existed. Retiring a work event remains a separate host
retention decision: do not remove endpoint history while the item, an inherited
origin, or another retained proof still depends on it. A live row from an older
declaration without these exact refs is unknown and refuses the page; it is not
safe to remove that row under this lifetime rule until a separate migration
proves its endpoints and dependents are also retired.

Use `work_view.project_by_id(queue_query, item, schema, direction="outgoing",
limit=64, cursor=None, dependency_page_limit=64)` with the authorized,
non-consuming `queue_query(args)` call. It returns `{"item": current_view,
"lineage": {"edges": [...], "next": ..., "view_at": ...}}`, or `None` for an
empty thread. `incoming` selects direct predecessors through `target_item`;
`outgoing` selects direct successors through `source_item`. The reader uses
`work_lineage.project_page` for edge rows and replays indexed `work` threads
for the requested item and the page's endpoints. For proof-bearing
`object_resolved` waits, it also loads and replays only the referenced target
histories, recursively following their own such proofs. Those additional
history reads share a 64-page budget per call by default; callers may choose a
smaller budget, and overflow refuses rather than using partial evidence. This
is dependency proof loading, not recursive lineage expansion. To reach
inherited origins, a caller repeats bounded `incoming` reads for each edge's
`source_item`, paging each item independently and retaining a visited-id set
to handle merges or cycles.
Each read exposes that item's canonical `origin`; the adopted origin is reachable
without a global scan or server-side transitive closure. For a continued item
it also verifies an outgoing edge if the returned page did not already prove
one. The optional snapshot and message lookups are the same as for work replay.
The declaration indexes `source_item` and `target_item` for direct pages, plus
`source_event` for exact continuation proofs. When the requested page does not
already prove a continued transition, the reader checks one indexed edge for
that exact source event instead of walking sibling successors. An empty
incomplete source-event page refuses rather than proving absence.

The lineage limit (1–64) is per page, not a cap on an item's edges. Exact
source-event existence checks use one row and do not enumerate sibling edges.
The object-dependency page budget accepts 0–64 and defaults to 64. Pass `next`
unchanged with the same item, direction and limit until it is null; the
kernel authenticates the cursor against the query and reader. Each work
thread and the lineage page come from separate indexed reads, not a shared
transaction. No background traversal or retry is started. Retry a busy read
with the same arguments or restart from the first page if the cursor is stale.
A removed, not-yet-visible, malformed, or out-of-scope candidate refuses the
page; a refusal is not evidence of absent lineage. `work_lineage.project_page`
on its own checks only row shape, identity, and authorship, not work state.
