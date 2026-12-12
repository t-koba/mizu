# Shared records: CI waits and host publisher outcomes

`SharedRecords` is a bounded immutable record store with exact per-role receipts.
Its live uses are receipt-pinned CI-wait delivery (terminal CI results and
non-terminal publication notices) and declared host publisher outcomes. Role
questions (with answers in the same threads), notices, proposals and work are
declared queues
([kernel.md](kernel.md)); decisions, work items and waits are role policy and
work-item records. There is no delivery-activation marker, fallback delivery route,
dual-write path or runtime cutover for those families.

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
policy, retention, acknowledgement and exact subject format. Schema-v1 allows at
most 16 kind/variant/field entries per mapping, exact keys and no optional payload
fields. Kind/field/tag names follow SharedRecords name grammar; the resulting
record ID also fits its 256-character bound. For publisher outcomes only the implemented publisher
principal and publication-wait route are supported, with one declared kind for
that route (never a search among competing authorities). Maximum envelope bytes
and nonblank text character bounds are explicit, positive integers at most
`PREVIEW_BYTES` (128 KiB). This source-record ceiling keeps the projected outcome
comfortably within the existing 1 MiB prompt frame. `newer_snapshot` is an exact
`{snapshot_id, code_digest}` reference, like the subject, not a head or prefix.
It proves strict descent from the subject using immutable snapshot ancestry
facts, bounded per response by the configured `limits.history_index`. A new
child of a legacy snapshot without an ancestry fact anchors its new proof segment
to that exact parent ID; it does not rewrite the legacy record. Missing or
malformed facts otherwise use only a bounded parent walk. An absent or incomplete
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
Directory-sync failures can be repaired by exact replay. Source records and their
candidate/replacement manifests are permanently retained by the existing storage
audit; unknown/corrupt source records prevent reclamation rather than hide roots.
There is no new index, cursor, source store or cancellation/deletion operation.

A `publication_ci` waiter looks up only its exact candidate ID and digest. The
existing wait delivery binds the source record ID/digest to the current item,
revision, holder and wait digest in its existing `ci.wait` envelope. Delivery is
`kind: publication_outcome`, `trust: host-record`, with the bounded `outcome`
payload and source identity; positive receipt-bound CI delivery is unchanged.
Source evidence and current waiter routing are revalidated before each new
delivery. Acknowledgement validates the exact token against the unit's frozen
role/record/digest manifest and the retained envelope at that digest; it does not
re-derive eligibility from the mutable waiter or source. Missing, unknown,
malformed, mismatched, oversized or conflicting evidence remains pending for
delivery, including a source outcome conflicting with retained terminal CI
evidence. There is no inference from silence, elapsed time, another snapshot or
branch head. When the declaration enables wake, writes touch the existing
`waits` platform-watch hint; admission rechecks exact eligibility. Only the
current holder wakes. Unselected receipts replay; `finish.ack_events` acknowledges
only the exact delivered token (or its unique per-unit prefix of at least 4 lowercase-hex characters), never a work-item transition or completion.
`wake = false` suppresses outcome delivery and the platform hint without deleting
the permanent source record.

## Non-terminal publication notices

A `publication_ci` waiter is pinned to one retained snapshot ID and exact whole-capture
digest, not to a publication ID. When the writer-owned receipt index resolves that exact
(branch, digest) key to one validated publication receipt, `ci_waits.publication_notice`
projects a bounded, immutable `kind: publication_recorded`, `trust: publication-record`
event for the current holder. It carries the publication ID, branch, published SHA, pinned
snapshot and digest, work-item ID, revision, wait digest and an immutable observation
time (the receipt's `recorded_at` when present, otherwise the blocked
revision's `updated_at`). It carries no verdict: the terminal CI route remains
the only source that can declare success or failure.
A declared host publisher outcome (refused/superseded), a missing, ambiguous or corrupt
receipt, a changed wait/revision/holder or a mismatched key produces no notice.

The notice uses the same SharedRecords `ci.wait` kind, writer and generic record bound as
terminal evidence, but a separate identity
`ci-wait:{item}:{rev}:publication-delivered-v1`, never the terminal `ci.wait`
identity or the terminal snapshot-relation alias. Legacy alias
handling stays limited to terminal events. The exact envelope/digest is frozen into the
unit's delivery manifest and acknowledged only through the holder's explicit `ack_events`
token. Acknowledgement validates that frozen role/token/digest binding and the exact
retained envelope, not the current item or receipt; every new delivery still revalidates
the current item and exact receipt. A later terminal CI result or a changed receipt,
revision, holder or wait does not invalidate acknowledgement of an already-delivered
notice while its exact envelope remains retained, but it prevents a new delivery.
Reading, acknowledging or replaying a notice never changes work-item status, rev, wait,
wait liveness or CI settlement.

Readiness probes and holder pages consider both the notice and the terminal/outcome route
for each eligible waiter, with the notice first for the same waiter. Selection is oldest-first
by the blocked item's `updated_at`, then item ID, with a notice ahead of that waiter's
terminal event and envelope identity breaking any remaining tie, before the existing
per-page count and serialized-frame bounds and after exact acknowledgement filtering.
No readiness probe writes records, calls an adapter or creates a wake hint. The authoritative
`evidence/publications` directory is a fixed watched path, so a new receipt changes the settled
daemon's fingerprint and wakes admission; admission independently rechecks exact eligibility.
Request-only and push-triggered hosts use the same notice route: no CI request or absence
witness is needed to learn that the pinned snapshot was published, and publication alone
still cannot close the wait.

## Resumed descendant CI proofs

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

Use one small, append-only record mechanism for delivery, wake hints, and per-recipient acknowledgements. It does **not** replace any source's lifecycle or authority:

- `WorkItems` owns task seeds, CAS transitions, holder, waits, history and completion. A task marked `done` still requires passing verification bound to the exact published snapshot; `code_digest` remains the whole-capture digest.
- CI adapters, check jobs, review inputs, and publication receipts keep their existing evidence rules. Generic delivery cannot approve a publication, prove external-actor provenance, assign work, transition a task, or turn a diagnostic into a task/dependency.
- A delivered record is immutable and has a stable identity namespaced by project and source event identity, not its prose or a timestamp. A source retry with the same identity and same content is idempotent; a conflicting reuse fails closed. Record payloads are bounded and kind-validated.
- A record is routed only by current trusted kind policy over authenticated writer and structured subject/source fields, evaluated separately at delivery and wake time. The writer cannot choose arbitrary recipients; free text is never parsed to infer work or an assignment.
- Each recipient acknowledges exact record IDs and digests explicitly. The host freezes an exact `{role, record_id, record_digest}` delivery manifest for the current unit and accepts only explicit selections from it. A successful unit with no explicit selection acknowledges nothing; a partial selection acknowledges only those records. Receipts are role/record/payload-bound, create-only and replay-safe. No timestamp watermark or completion-as-ack.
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
| Receipt-pinned CI waits | `ci_waits` owns the current blocked work item, immutable wait evidence and receipt validation; `host.ci` writes `ci.wait` records. | Only the matching current holder receives a due terminal result or exact publication notice. The host freezes a role/record/digest manifest; `finish.ack_events` selects exact tokens (or unique per-unit prefixes of at least 4 lowercase-hex characters) after a durable successful result. Waking never transitions the item or closes a wait. | Wait evidence is create-only and capped at 128 KiB; pages are bounded to ten rows (API maximum 100) or the 1 MiB frame. Work-item history and source evidence remain; retired receipt-pinned delivery envelopes and their holder receipts are removed. |
| Declared host publisher outcomes | `host_records` validates declared `record_kinds` variants; `publisher.cli` is the only authorized writer. | Envelope identity binds the exact snapshot and outcome; no model grant or role route is involved. | Declarations require permanent retention; records are create-only and bounded by the kind declaration. |
| Exact acknowledgement receipts | The host store holds `{role, record_id, record_digest, acknowledged_at}` receipts. | Acknowledgement is explicit, role-bound and replay-safe; reading a record never acknowledges it. | Receipt files are bounded to 2 KiB and retained with the records they acknowledge. |

### Runtime delivery settlement

Actual scheduled executions receiving SharedRecords-backed deliveries register a
host-only `delivery-settlements/RUN_ID.json` before model dispatch. The record
binds the actual 32-hex run ID, role, and CI-wait manifests. Each binding retains the role,
record ID, whole-record digest and acknowledgement token. Empty deliveries,
readiness checks, previews and non-dispatched selector waits create no pins.
The generic `freeze()` operation itself remains an in-memory operation, not a
registration API for arbitrary host consumers.

The canonical envelope is exactly `{record, digest}`, where `digest` is SHA-256
of the canonical `record`. Record schema 1 has exactly `schema`, `run`, `role`,
`manifests`, `selected`, `effects`, `closed` and `finalized`. Receipt families are
`ci` and, when present, `proposal`. For these families `selected` is initially
null (no receipt-finalization selection boundary), then lists the exact selected
tokens per family. Each delivered token initially has an `unresolved` effect.
Live finalization explicitly records `not-selected` for unselected tokens, and
`check-join` or `bounded` for selected CI tokens whose existing completion
semantics require no receipt. These are skipped effects, not acknowledgements.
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
created. A run with only message selections creates this record at `begin`,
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

### Receipt-pinned delivery retirement

After a work-item revision or exhaustion sidecar commits, the writer retires
the superseded receipt-pinned `ci.wait` delivery (`kind: ci` wait). If interrupted,
a later transition or stale CAS retries cleanup of older waiters using only
that item's validated history. The stale CAS still appends no revision. An exact
exhaustion-retirement retry also retries cleanup of the waiter superseded by
the sidecar, without rewriting it. The writer validates each exact projection
against its old wait evidence. When no registered manifest pins it,
the writer removes its sole holder acknowledgement receipt, if any, before
removing the envelope. Acknowledgement alone cannot authorize removal, and stale
acknowledgement tokens remain invalid even while a manifest pins the envelope.
Work-item history, exact CI evidence and publication receipts are not removed.
Snapshot-bound delivery, proposal delivery and declared host outcomes are not
eligible for this release path. There is no general SharedRecords deletion API.

The host-only reverse references live under
`shared-record-receipts/ci-wait-references/<SHA-256 of record ID>/`. A run-ID
subdirectory pins one manifest binding; `retired`, if present, stores the exact
hex acknowledgement token as a supersession witness, not as authority to ack.
Registration writes pins before the forward record; terminal closure releases
pins before unlinking that durable forward record. The forward record is the
recovery key for an interrupted manifest close, so it is removed only after
per-pin and retirement directory syncs complete. The last pin release completes
a deferred retirement. Supersession checks only run IDs in
that delivery's reference group: an absent forward row proves a pre-dispatch
orphan because registration cannot dispatch before the row commits; a present,
corrupt or mismatched row keeps its pin. A failed registration without a forward
record also undoes only its own run pins (completing a now-unblocked deferred
retirement where safe) and never touches live manifests; an ambiguous write that
did commit keeps its pins for the normal close path. The fixed `indexed` marker
certifies enrollment of older registrations using one pass under the existing
maintenance scan bounds. Subsequent work is keyed by the changed waiter or
closing manifest; no historical shared-record sweep occurs. Uncertain, unsafe or
interrupted updates may retain copies rather than release evidence with an
unproven lifetime. Archive deletion is operator-owned; restore may reintroduce
the files captured in an older archive.

## Resolved CI policy

An operator decision resolved the earlier question: current red `ci_branch` writer wake is intentional. The default CI-status kind therefore has an explicit waking route to the writer, preserving current branch-selection and due/deduplication policy. The cache is a producer of host observations, not a special source of authority outside kind policy. A structured terminal CI-wait result separately routes only to the matching current blocked holder with its exact receipt/wait binding. Neither payload content nor cache existence implicitly wakes, assigns work or mutates task state; waking is the configured typed route. This design records the resolved policy without changing runtime behavior.

### CI-wait delivery route

Every CI-wait delivery uses the `ci.wait` kind in SharedRecords. This is a
host-owned source-specific route, not a general model-writable SharedRecords
interface. The obsolete `ci_wait_shared_records` configuration key is rejected
and must be removed from older host configurations.

The route uses immutable `ci-wait:<item>:<blocked-rev>` identities in the
existing shared store for receipt-pinned CI results. Snapshot-bound results
with a host-verified `snapshot_relation` use the versioned identity
`ci-wait:<item>:<blocked-rev>:snapshot-relation-v1`; strict-descendant results
also carrying a durable verified `ancestry_distance` use
`ci-wait:<item>:<blocked-rev>:snapshot-proof-v2`. Prior receipted identities
are checked so an already acknowledged event is not delivered again under a
new identity. Both use writer `host.ci`, subject `{work_item, rev, holder}` and blocked-revision
`updated_at` event time. The payload is exactly the validated external-untrusted
terminal source event including its evidence digest and, for snapshot-bound
results, the exact/strict-descendant relation and any ancestry-distance proof.
Only
current eligible sources without an exact explicit generic receipt enter the
oldest-first bounded page (ten rows or the existing generic 1 MiB frame measured
against the actual serialized `wait_events` prompt contribution). Full payloads
are delivered; the per-source 128 KiB evidence limit is preserved and each shared
envelope uses the existing generic record bound, so a single valid row fits an
empty page. If the next oldest row exceeds remaining page space, the page ends
there; after the delivered prefix is receipted, replay starts at that row rather
than skipping ahead.

A host-frozen manifest grants only exact current-holder token selections (exact tokens or unique per-unit prefixes of at least 4 lowercase-hex characters) from
`finish.ack_events`. Selection is checked before intent and again after
successful completion under the WorkItems lifecycle lock. Current full history,
blocked revision/holder, exact Publication receipt/wait digest, declared unique
check set and terminal evidence remain domain authority, unlike the shared
store's source-independent generic receipt operation. Stale selected sources
write no CI receipt. Omitted/empty/partial selections never handle other rows;
bounded/bound-hit units and finishes waiting for another check write no CI receipt.
Legacy auto-ack files are not read or mapped; a still-current result without
a SharedRecords receipt is replayed. The shared store owns the only active CI-wait
receipts, and existing backup/restore includes both generic directories. See
[the full source contract](scheduling.md#exact-sha-work-item-ci-waits) for
failure/retry, diagnostics and unchanged polling/admission semantics.


