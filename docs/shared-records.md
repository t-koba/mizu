# Shared records and receipt-backed wait results

Here “worker” means the single role selected by `work_wait_results.wake`,
not a required role name or a workspace grant.

`SharedRecords` is a bounded immutable host-record store with exact per-role
receipts. It keeps validated CI and proposal observations and declared host
publisher outcomes as source evidence. For native work-item waits, it is not the
worker's delivery queue: the host projects a validated source into the declared
`work_wait_results` queue, whose exact acknowledgements are stored in
`work_wait_result_acks`. Other configured SharedRecords routes, including the
writer's CI-status observation, retain their own policy and settlement rules.

## Declared host publisher outcomes

`record_kinds` defaults to empty (no authority). A declaration names an
authenticated host writer and this bounded, data-only schema, with no executable
configuration or callbacks:

```toml
[record_kinds."publisher.outcome"]
writer = "publisher.cli"
route = "publication_wait"
wake = true
retention = "permanent"
acknowledgement = "explicit"
subject = "snapshot"
maximum = 8192
[record_kinds."publisher.outcome".variants.refused.reason]
type = "text"
maximum = 1024
[record_kinds."publisher.outcome".variants.superseded.replacement]
type = "newer_snapshot"
```

The declaration names the kind, authenticated writer, supported route, wake
policy, retention, acknowledgement and exact subject format. The schema requires exact keys and has no optional payload fields. Kind/field/tag names follow SharedRecords name grammar; the resulting
record ID also fits its 256-character bound. For publisher outcomes only the implemented publisher
principal and publication-wait route are supported, with one declared kind for
that route (never a search among competing authorities). Maximum envelope bytes
and nonblank text character bounds are explicit, positive integers at most
`PREVIEW_BYTES` (128 KiB). This source-record ceiling keeps the projected outcome
comfortably within the existing 1 MiB prompt frame. `newer_snapshot` is an exact
`{snapshot_id, code_digest}` reference, like the subject, not a head or prefix.
It proves strict descent from the subject using immutable snapshot ancestry
facts, bounded per response by the configured `limits.history_index`. Short lift
tables can use smaller jumps down to single parent edges within the same
budget. Missing or malformed facts are rejected. An absent or incomplete
reference refuses the record write; it is never proof of supersession. Only the exact
`refused`/`reason` and `superseded`/`replacement` variants shown above are
accepted for this route; unsupported or incomplete variants fail configuration
validation rather than recording an outcome the waiter cannot consume.

The trusted publisher adapter calls the host CLI, for example:

```sh
mizu publisher-record PROJECT --kind publisher.outcome \
  --subject '{"snapshot_id":"<candidate ID>","code_digest":"<candidate digest>"}' \
  --payload '{"outcome":"refused","reason":"Approval refused"}'
```

For supersession the payload is
`{"outcome":"superseded","replacement":{"snapshot_id":"<newer ID>","code_digest":"<newer digest>"}}`.
Host configuration/data access is the authentication boundary, as for the existing
operator CLI. The command fixes `publisher.cli`: no writer/timestamp parameter,
and no model role can use this publisher route. This is an endpoint for the
external publisher's authoritative observation, not a new observer; the adapter
must adopt it. The harness neither infers outcomes nor changes publication,
promotion or CI dispatch.

Records use the ordinary SharedRecords envelope and canonical create-only ID
`host/<declared kind>/<candidate snapshot ID>`. New writes hold publication.lock
and validate each exact retained snapshot and whole-capture digest. The newer
replacement may be a retained unpublished candidate; it must descend from the
subject through exact immutable parent links. Current rolling-history membership
is not rechecked, so an existing blocked wait can still receive an outcome after
its candidate leaves the rolling index. Same-content retries reuse the original
timestamp; a conflicting terminal report is refused, not overwritten. Exact
retries and reads revalidate retained immutable identities.
`SharedRecords.lookup` distinguishes absence from corruption in one validated read.
It can sync the parent directory before handoff or exact replay to repair an
interrupted write; it never creates, replaces or retires a record. Source records and their
candidate/replacement manifests are permanently retained by the existing storage
audit; unknown/corrupt source records prevent reclamation rather than hide roots.
There is no new index, cursor, source store or cancellation/deletion operation.

A `publication_ci` waiter looks up only its exact candidate ID and digest. A
declared host publisher outcome is retained as a source record with
`kind: publication_outcome`, `trust: host-record`, the bounded `outcome` payload
and exact source identity. Conflicting or malformed evidence is rejected; an
outcome conflicting with retained terminal CI evidence cannot be delivered.
The worker queue producer validates the outcome against the exact current
native wait before writing a `publication_outcome` result to
`work_wait_results`. A configured non-worker SharedRecords route has its own
explicit receipt; the worker acknowledges only the exact queue result. There
is no inference from silence, elapsed time, another snapshot or branch head.
When the publication-wait declaration enables wake, the source write updates
the existing `waits` platform-watch hint; admission and the queue mirror recheck
exact eligibility. Only the current holder is eligible for the queue result.
`wake = false` suppresses outcome routing and the platform hint without deleting
the permanent source record.

## Non-terminal publication notices

A `publication_ci` wait is pinned to one retained snapshot ID and exact
whole-capture digest, not a publication ID. When the writer-owned receipt index
resolves that exact `(branch, digest)` key to one validated publication receipt,
`ci_waits.publication_notice` builds a bounded `publication_recorded` notice for
the current wait. It carries the publication ID, branch, published SHA, snapshot
and digest, work-item ID, revision, wait digest and immutable observation time
(the receipt's `recorded_at` when present, otherwise the blocked revision's
`updated_at`). It carries no CI verdict; only terminal CI evidence can report
check success or failure. A declared publisher outcome, a missing, ambiguous or
corrupt receipt, a changed wait/revision/holder or a mismatched key produces no
notice.

The worker's queue producer validates that notice directly against the exact
native `work_history` event and publication receipt, then appends the
`publication_recorded` result to `work_wait_results`. This route does not create
a SharedRecords source record. Worker delivery uses only the deterministic
queue result and exact wait event; SharedRecords manifests are not a fallback.
Worker acknowledgement is the separate `work_wait_result_acks` receipt
described below.

Direct result production uses the current receipt-wait index as a candidate
locator and replays the native event before append. The unified per-tick
production limit counts only newly appended queue results, not existing
unacknowledged results, so an earlier notice cannot starve later waiters. The
fixed `evidence/publications` path remains watched; a new receipt changes the
daemon fingerprint and causes admission to recheck exact eligibility.
Publication alone never closes a wait.

## Descendant CI proofs

The poller shares one in-memory target index per branch and waited snapshot.
It checks the receipt inventory (including receipt bytes) on every scan. If
that generation and the snapshot history pointer are unchanged, ordinary
polling goes directly to the rotating status window. A changed generation
produces one branch delta: only newly eligible candidates need ancestry
proofs per anchor. Proven siblings remain excluded; uncertain proofs retry.
An invalidation page can require the full target set for enrollment. An
anchor leaves the index when no longer visited in a completed scan.

This index selects work only. The poller checks the current waiter, manifests
and publication again before committing evidence. Restarting or changing
configuration discards the index; audit and recovery check retained contents.

For exact snapshot-bearing receipts beyond one lift window, the poll writer
keeps one host-only, checksummed checkpoint per item revision and receipt under
`ci-wait-proofs/`. Its binding covers the item, revision, holder, normalized
wait (including the pin), receipt ID and candidate snapshot ID. It records the
last lift's source and frontier plus the traversed and remaining edge counts.
These are local host records, not facts accepted from role input or adapter
output. The writer advances only after checking the actual immutable lift and
its target; a missing or damaged record either restarts from the candidate or
leaves the proof pending. Reads are no-follow and bounded to 1 KiB per
checkpoint. Only a due poll advances it; delivery and acknowledgement are
read-only with respect to ancestry state.

The create-only CI result preserves a completed proof's checkpoint in its
private `ancestry_prefix` field. Replay verifies the last lift and bounded
suffix to the exact pin; the event exposes the exact observed snapshot,
receipt and distance, not the checkpoint. The event digest still binds the
complete source record. The poll writer removes temporary checkpoints after
writing terminal evidence and sweeps those no longer referenced by a live
revision or eligible receipt on a subsequent scan. No change to legacy
receipt formats or the declared host publisher outcome route is required.

## Scope and invariants

Use SharedRecords as one small, append-only mechanism for its configured source records, direct delivery routes, wake hints, and per-recipient acknowledgements. The separate worker wait-result queue does not replace any source's lifecycle or authority:

- `QueueWorkStore` (in `mizu_development`) owns task seeds, CAS transitions, holder, waits and completion, appending to the history that `mizu_development.work_history` replays. A task marked `done` still requires passing verification bound to the exact published snapshot; `code_digest` remains the whole-capture digest.
- CI adapters, check jobs, review inputs, and publication receipts keep their existing evidence rules. Generic delivery cannot approve a publication, prove external-actor provenance, assign work, transition a task, or turn a diagnostic into a task/dependency.
- A delivered record is immutable and has a stable identity namespaced by project and source event identity, not its prose or a timestamp. A source retry with the same identity and same content is idempotent; a conflicting reuse fails closed. Record payloads are bounded and kind-validated.
- A record is routed only by current trusted kind policy over authenticated writer and structured subject/source fields, evaluated separately at delivery and wake time. The writer cannot choose arbitrary recipients; free text is never parsed to infer work or an assignment.
- For a direct SharedRecords recipient route, each recipient acknowledges exact record IDs and digests explicitly. The host freezes an exact `{role, record_id, record_digest}` delivery manifest for the current unit and accepts only explicit selections from it. A successful unit with no explicit selection acknowledges nothing; a partial selection acknowledges only those records. Receipts are role/record/payload-bound, create-only and replay-safe. No timestamp watermark or completion-as-ack. Native worker wait-result acknowledgements instead bind queue message body and refs in `work_wait_result_acks`.
- Delivery order is oldest-first by the source event's immutable timestamp normalized to UTC, then stable record ID. This is deterministic event-time order, not arrival FIFO: late backfill or clock rollback can insert an older event ahead of retained pending events. Acknowledged rows are filtered before page selection, so a hole or partial acknowledgement cannot hide older pending records. Count and aggregate serialized-byte limits (including envelope, preview/reference, pagination and overflow metadata) apply across all configured kinds, with explicit truncation/overflow; independent per-kind page sizes must not add up to an unbounded prompt.
- Wake is a separate, declarative policy field. Record existence, reading, diagnostic content, and task readiness do not imply admission. Only explicitly configured, typed event kinds may signal a wake; that signal does not itself create work or mutate source state. No records means no new route or wake authority.

A minimal proposed record is:

```json
{
  "schema": 1,
  "id": "project/source/event namespace",
  "kind": "namespaced.kind",
  "created_at": "aware source-event time",
  "writer": "authenticated product principal",
  "subject": {"type": "kind-specific exact source binding", "id": "source id", "rev": 1},
  "payload": {"...": "kind-specific bounded immutable data"}
}
```

The record digest is `sha256(canonical(record))`; it is recomputed, not self-asserted. A separate receipt is `{role, record_id, record_digest, acknowledged_at}`. The authenticated `writer` is the host principal authorized to project the source event, not a payload-claimed author. The subject above is illustrative, not a universal three-field schema: each kind binds its exact work-item wait/revision/holder and wait digest, snapshot/whole-capture digest, or publication receipt/branch/SHA/check set as applicable. Project/source namespaces prevent cross-project or cross-source identity collisions.

Kind policy declares a closed payload validator/size bound, authorized writer, structured route, role subscription/filter, whether a wake is permitted, the source-current eligibility predicate, and retention. These are declarations, not executable expressions. Resolved recipient sets are not immutable record fields (typed addressee/source fields may be): current trusted policy resolves delivery and wake independently. New subscribers see retained events that are still source-eligible; removed recipients receive no new deliveries or wakes. Remove/re-add does not erase a role's exact prior receipts. Policy changes cannot rewrite an already-frozen delivery manifest or let one role acknowledge another's delivery.

Source-current eligibility is distinct from retention and acknowledgement. A
retained obsolete CI result whose wait revision/holder moved must not be newly
delivered or woken. Revalidate eligibility and current routing at each new
delivery/wake; neither retention nor absence of a receipt proves eligibility.
Once a record has been delivered through a frozen manifest, the current
repository `finish` path acknowledges that exact event using the unit's
role/token/record-digest binding and retained envelope; it does not recheck the
mutable waiter or source. A waiter change after delivery therefore does not
invalidate acknowledgement, which never mutates or revives the source or
authorizes another delivery. Retention keeps evidence, not delivery authority.
This is repository behavior, not an installed-host guarantee. Until deployed-host
behavior is independently established, preserve the safe order: acknowledge the
handled token in a successful finish before changing the waiter, then perform
any transition in a resumed unit (see [exact-SHA waits](scheduling.md#exact-sha-work-item-ci-waits)).

Keep each kind's existing event-time meaning, including the blocked revision's `updated_at` for a CI waiter, rather than replacing it with projection/arrival time. Filter source-ineligible and exactly acknowledged rows before bounded oldest-first selection. If the oldest eligible payload exceeds a page, deliver a bounded digest-pinned preview/reference with paged retrieval of the exact immutable content; the delivery manifest still binds the full record digest. Retrieval must validate that identity across pages. Do not silently skip the row or stall forever behind it. The byte budget must accommodate the bounded reference and metadata; otherwise report an explicit configuration/budget failure, not an empty successful page.

## Current source inventory

| Family | Authority and authenticated writer | Delivery and acknowledgement | Bounds and retention |
|---|---|---|---|
| Receipt- and snapshot-pinned CI wait evidence | `ci_waits` validates terminal evidence and exact receipts; configured non-worker routes may write `ci.wait` SharedRecords, while the worker producer reads validated evidence directly. | Non-worker SharedRecords recipients use explicit source receipts; worker handling uses the separate native result queue. | Wait evidence is capped at 128 KiB; source pages and the existing 1 MiB frame remain bounded. Supersession retires delivery copies, not the source evidence. |
| Native worker wait results | `QueueWorkStore` and `work_history` own the exact wait revision; the host producer validates CI, publisher and proposal source evidence at append. | The host writes `work_wait_results`, the worker explicitly acknowledges exact message tokens through `finish.ack_events`, and host settlement removes the result and bound ack receipt. | Results are `until_ack` with no age expiry; candidate pages and result appends are bounded per tick, and a history-head-bound cursor resumes work without repeating unchanged scans. |
| Proposal merge source evidence | `proposal_waits.observe` writes one exact host-authored `proposal.wait` envelope for a complete endpoint-matching observation and current wait. | Configured non-worker holders use SharedRecords delivery; the worker producer reads the retained envelope internally and delivers only a `work_wait_results` message. | The source is released when its exact result is durable in the worker queue or its wait is superseded. All frozen deliveries must also close before deletion. |
| Declared host publisher outcomes | `mizu_development.publisher` validates declared `record_kinds` variants; `publisher.cli` is the only authorized writer. | Envelope identity binds the exact snapshot and outcome; no model grant or role route is involved. | Declarations require permanent retention; records are create-only and bounded by the kind declaration. |
| SharedRecords source acknowledgement receipts | The host store holds `{role, record_id, record_digest, acknowledged_at}` receipts. | Acknowledgement is explicit, role-bound and replay-safe; reading a record never acknowledges it. | Receipt files are bounded to 2 KiB and retained with the records they acknowledge. |

### Runtime delivery settlement

Actual scheduled executions receiving direct SharedRecords-backed deliveries register a
host-only `delivery-settlements/RUN_ID.json` before model dispatch. Native worker wait-result
messages use the separate queue settlement described below. The record
binds the actual 32-hex run ID, role, and per-source wait manifests. Each binding retains the role,
record ID, whole-record digest and acknowledgement token. Empty deliveries,
readiness checks, previews and non-dispatched selector waits create no pins.
Under the records lock, `delivery_page` fits the ordered prefix of eligible
records within the prompt frame, counting escaped JSON and display handles.
Without a writer it only previews; with an authenticated writer it stores or
validates each fitted record and returns the exact in-memory manifest. This
neither registers pins nor consumes receipts. A failed write leaves earlier
immutable records replayable.

The canonical envelope is exactly `{record, digest}`, where `digest` is SHA-256
of the canonical `record`. Record schema 1 has exactly `schema`, `run`, `role`,
`manifests`, `selected`, `effects`, `closed` and `finalized`. Direct receipt families
`ci` and `proposal` are independently optional. At dispatch `selected` is initially
null (no receipt-finalization selection boundary), then lists the exact selected
tokens per family. The family keys of `effects` and any non-null `selected`
must exactly match `manifests`; even an extra completed effect family prevents
cleanup. Each delivered token initially has an `unresolved` effect.
Live finalization explicitly records `not-selected` for unselected tokens, and
`check-join` or `bounded` for selected CI and proposal tokens when the
unit joins a check or reaches a bound. These are skipped effects, not acknowledgements.
A required effect becomes `succeeded` only after its existing source-specific
receipt operation returns normally. A partial batch or suppressed exception
leaves unresolved effects; recovery never bypasses current-source validation or
infers success by finding a receipt from another execution.

`finalized` records completion of the host finalization path. Separately,
`closed` records Context authority revocation under its mutex, idle joined/tool
operations and successful exec cleanup. Both must be durable and every effect
resolved before removing a pin. A result status, finish-intent, publication,
acknowledgement omission, timeout or absent active pointer/process proves neither
boundary. A fault before selection leaves all manifest effects unresolved; run
and finish evidence remain available without manufacturing a selection from them.
Interrupted SharedRecords receipt effects intentionally remain pinned without
expiry or automatic repair, even when a later run handles the same delivery.

[Explicit message acknowledgements](kernel.md#explicit-message-acknowledgements)
reuse the same record. The host persists only the selected sources to the
optional `messages` family at `begin`, before any effect (source queue and ID,
body and refs digests, and acknowledgement queue); no parallel ledger is
created. A run with only message selections creates a `messages`-only record at `begin`,
not at dispatch or finalization. Unselected messages use no durable
settlement space. Delivery is not ack, and a successfully handled `blocked`
finish acknowledges its explicitly selected tokens; check-join, bounded and
bound-hit finishes never ack. Only a closed, finalized record with unresolved
message appends pins its run until normal cleanup or storage maintenance
retries the exact host-authored queue operations with the same deterministic
ID, body and refs. A proven missing or changed source drops a fresh append as
`source-unavailable`, not `succeeded`; a matching retained append receipt can
still complete a retry. Storage or declaration errors do not prove either
outcome. If the selection never commits, no append is authorized; the role
can explicitly read and select the retained source in a later successful unit.

Each canonical envelope uses the existing 1 MiB frame bound; each family retains
the existing 512-entry manifest bound. SharedRecords registration fails before dispatch
rather than truncating. Maintenance shares its existing aggregate run-reference scan
budgets with this inventory. Corrupt, unsafe, unknown or over-budget registry data
blocks pruning globally, including committed quarantine deletion. Unresolved
records protect the run component and its run-local input/log evidence from
storage pruning; normal read-only workspace materializations remain reproducible
from the run's retained snapshot. Backup and restore retain registry bytes,
including corrupt evidence, alongside runs and SharedRecords. Backup refuses
unsafe protected roots, unsafe/unknown or over-budget settlement registries, missing
settlement run targets, missing/digest-mismatched SharedRecords sources or receipts for
`succeeded` effects, and unsafe members in included run, SharedRecords, receipt and
maintenance evidence, rather than silently omitting them through its general archive
filter. Generated `index.html` and
reproducible run `input`/`controller` trees remain excluded. No role-facing
read/write tool or grant is added.

Registration, updates and Context closure use existing execution exclusions.
Before dispatch, registration also uses `records.lock` to verify each CI
manifest digest and pin it against retirement. Maintenance uses its quiescent
exclusions. Atomic file publication uses `fs.atomic_write`'s existing platform
durability guarantees (no stronger Windows power-loss claim). Storage-prune
apply retries terminal registration cleanup before pruning run evidence and
removes recognized uncommitted staging files after a complete bounded scan.
Backup still validates each persisted registration's exact record and success
receipt bindings; unresolved receipt effects are never replayed.

### Wait delivery retirement

After a work-item revision or exhaustion sidecar commits, the writer retires
superseded `ci.wait` and `proposal.wait` deliveries. For proposal merges the
host checks the complete envelope against the exact historical wait; only a
current wait needs that observation for readiness. A durable native queue
result can also release the source. Changing the configured recipient cannot
release a registered manifest.

For `ci` and `publication_ci` waits, retirement covers exact and descendant
snapshot results, publication notices and publisher outcome copies.
Each notice and terminal result is checked separately against its original
source. A later publisher outcome can suppress new publication notices without
invalidating the exact receipt binding needed to retire an old notice. Missing
or ambiguous proof retains the affected copy. If interrupted,
a later transition or stale CAS retries cleanup of older waiters using only
that item's validated history. The stale CAS still appends no revision. An exact
exhaustion-retirement retry also retries cleanup of the waiter superseded by
the sidecar, without rewriting it. The writer validates each exact projection
against its old wait evidence. When no registered manifest pins it,
the writer removes its sole holder acknowledgement receipt, if any, before
removing the envelope. Acknowledgement alone cannot authorize removal, and stale
acknowledgement tokens remain invalid even while a manifest pins the envelope.
Work-item history, exact CI evidence and publication receipts are not removed.
Neither the permanent publisher record nor any snapshot hold is released.
There is no general SharedRecords deletion API.

`mizu_development.wait_delivery` manages host-only reverse references under
`shared-record-receipts/wait-references/<SHA-256 of record ID>/`. A run-ID
subdirectory pins one manifest binding; `retired`, if present, stores the exact
hex acknowledgement token as a source release witness, not as authority to ack.
Registration writes pins before the forward record; terminal closure releases
pins before unlinking that durable forward record. The forward record is the
recovery key for an interrupted manifest close, so it is removed only after
per-pin and retirement directory syncs complete. The last pin release completes
a deferred retirement. Supersession checks only run IDs in
that delivery's reference group: an absent forward row proves a pre-dispatch
orphan because registration cannot dispatch before the row commits; a present,
corrupt or mismatched row keeps its pin. A failed registration without a forward
record also undoes only its own attempted pins, including a partially synced pin (completing a now-unblocked deferred
retirement where safe) and never touches live manifests; an ambiguous write that
did commit keeps its pins for the normal close path. The fixed `indexed` marker
certifies the reverse index. If absent, it is rebuilt from current forward
registrations under the maintenance scan bounds. Subsequent work is keyed by the changed waiter or
closing manifest; no historical shared-record sweep occurs. Uncertain, unsafe or
interrupted updates may retain copies rather than release evidence with an
unproven lifetime. Archive deletion is operator-owned; restore may reintroduce
the files captured in an older archive.

For an existing project or restore with a CI-only reverse index, stop all
writers first. Under `shared-record-receipts`, rename `ci-wait-references`
to `wait-references` without overwriting an existing directory, then remove
only its `indexed` marker. Preserve all run pins and pending retirement
markers. The first source retirement rebuilds coverage for both families.

## Resolved CI policy

Current red `ci_branch` writer wake is intentional. The default CI-status kind
therefore has an explicit waking route to the writer, preserving branch
selection and due/deduplication policy. The cache is a producer of host
observations, not special authority outside kind policy. A structured terminal
CI-wait result remains evidence from the exact receipt and wait binding; for a
native worker wait, the host projects it through `work_wait_results` rather
than exposing a SharedRecords holder delivery. Neither payload content nor
cache existence implicitly wakes, assigns work or mutates task state. Wake is
the configured typed route; work results never transition an item.

### CI-wait source records and worker queue route

The configured queue recipient receives only `work_wait_results` messages.
Other holders use SharedRecords. Standalone services subscribing to waits
with transition authority watch `waits/` for direct delivery, not for the
queue recipient, which uses the ordinary queue wake. A new exact merge
observation updates this same best-effort hint as terminal CI evidence;
replaying an unchanged merge does not. Admission rechecks the source.

The producer validates the merge envelope retained by `proposal_waits.observe`
from a complete host enumeration. It retires a queue-only envelope after
verifying the durable result or when a transition supersedes that exact wait.
Later polls check the deterministic live result or retained acknowledgement
tombstone before recreating a source. Direct deliveries keep their source
and receipt. A retained source cannot reawaken the queue recipient after
acknowledgement. For a partial cancellation the first
exact host observation is retained for the wait revision, preventing later
cancellations from creating another notice. Its queue projection is
nonterminal and independent of the final result.

`mizu_development.vcs_poll.poll_project_vcs` derives a non-authorizing input generation
from the current work-history head and metadata for the durable evidence paths.
On change, it scans at most `wait_events_limit` indexed waiters per tick and
persists a cursor bound to that exact history head; catch-up, full result batches
and failures resume safely. Once a pass completes, unchanged ticks skip wait
production. The history-backed current-wait index locates candidates but is not
authority: each page resolves its bounded candidates against current history,
source observations are screened before taking the item record lock, and before
a result append the producer replays the exact `work_history` message, checks
the wait revision, holder and digest against the current item, then validates
the source evidence and exact publication receipt. CI evidence includes exact
checks, completed-run inventory for a missing check and any validated snapshot
ancestry; publisher outcomes are re-read from their exact host record; proposal
results require a retained complete host observation whose endpoints still
match the pinned wait. Invalid, incomplete or ambiguous evidence produces no
result. A wait that is no longer current is not retargeted.

For each current observation, the host appends a deterministic
`work_wait_results` message with `kind` (`ci`, `ci_cancelled`, `publication_recorded`,
`publication_outcome`, or `proposal_merged`), `work_item`, exact `wait_event`
reference, `wait_rev`, `holder`, `wait_digest`, `source_digest`, `observed_at`
and bounded serialized `detail`. The message ID and ref bind the exact source
and wait. Existing queue results are verified and do not consume the per-tick
production limit, so an unacknowledged message cannot starve a later waiter.
The bounded `wait_result_mirror` event reports appended and failed counts
without exposing source payloads. The result path does not acknowledge source
records; after a worker proposal result is durably appended it retires only that
exact worker source envelope.
It neither assigns work nor changes item state.

The declared result queue is host-write/host-remove, worker-read/wake,
`until_ack = true`, and has no age expiry. The queue refs bind the exact native
history wait event; the holder must validate the result against that retained
revision and re-read the current item before acting. The result is evidence to
consider, not a work transition, completion or assignment. A moved wait does
not erase its historical event or evidence, but it cannot authorize a new
current-wait action.

Reading does not acknowledge. A handled result's exact token must be selected
in a successful `finish.ack_events`; the host freezes the queue message ID,
body digest and refs digest for the unit. After successful finalization,
`delivery_settlement` validates that frozen binding and exact historical wait,
writes the host-authored ack receipt in `work_wait_result_acks`, then removes
the result and ack messages. Removal is retry-safe: interruption replays the
exact remaining body or its bound tombstone. An unselected or unsuccessfully
handled result remains pending and redelivers. Acknowledgement only retires the
queue result; it never changes work status or proves that a wait was resolved.
Other roles' SharedRecords source receipts remain separate from this worker
queue settlement.

[Explicit message acknowledgements](kernel.md#explicit-message-acknowledgements)
cover queue result tokens; SharedRecords direct-delivery manifests continue to
use their own source-specific settlement. The exact-SHA wait contract remains
in [scheduling](scheduling.md#exact-sha-work-item-ci-waits).
