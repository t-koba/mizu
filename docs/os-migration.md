# Migration to the kernel

This document records the plan for moving Mizu from a harness with a built-in
development workflow to the kernel specified in [kernel.md](kernel.md). Stage 2
is complete: the proposal, decision, question, answer, notice and receipt
machinery was deleted from `src/mizu`, and those flows are declared queues and
policy text. A stage is complete only when its dedicated code is deleted.

Stage 3 is **not complete**. Verified pre-cutover slices include queue-backed
conversion and replay, selected operator views, bounded readiness and
per-consumer store-retirement proofs; these do not establish operator-read
parity. The bounded corruption audit is page-local and advisory, and does not
replace the full-history store audit, complete source-wide
delivery/acknowledgement summaries, or audit/repair. The store-backed runtime
projections and `mizu status` diagnostics, the authoritative writer and the
cutover remain. `Project.work_items` and the `src/mizu/work_items.py`,
`work_item_*`, and completion modules still own the authoritative lifecycle;
runtime readiness and prompt projections still consume that store. The
queue-backed `examples/development/work_ready.py` remains a conservative
pre-cutover projection: it covers role-visible no-wait items and blocked or
held-doing waiters with a bounded `object_resolved` slice, exact `code_change`
slice, bounded exact `outside_fact` slice, `deadline` slice, bounded exact
`ci` slice, bounded exact/strict-descendant `publication_ci` slice, or bounded exact
`proposal_merged` slice.
That object slice requires an explicit replay budget and exact non-consuming
waiter/target replay; a terminal `done`/`dropped` target is due, an active
target is pending, and absent, malformed or unavailable evidence is excluded
with incomplete coverage. The `code_change` slice takes an explicit
`current_snapshot_id` and uses only the injected trusted `snapshot_lookup` to
fetch that exact snapshot. The stored wait must match the validated
`code_change` shape (including optional validated `smoke_refs`); extra or
malformed fields exclude with incomplete coverage. An equal `code_digest`
proves pending and excludes without coverage loss; a different digest proves
changed code and includes as due preserving the recorded `blocked`/`doing`
status and wait. Missing, malformed, unavailable, mismatched or untrusted
binding evidence excludes with incomplete coverage without spending replay
budget or touching the queue. The `outside_fact` slice takes explicit queue
declarations and a separate explicit `outside_fact_budget` (one unit per
supported-queue observation attempt; unsupported or unconfigured declarations
perform no query and spend no budget but still leave coverage incomplete, and
require no budget/query when a supplied mapping shows no supported waiter; a
missing mapping remains invalid configuration for a syntactically valid wait.
Missing required budget/query for a supported waiter rejects the call) and uses only
`work_outside_fact_liveness.observe_outside_fact_wait` with the injected
trusted, authorized, non-consuming queue query to read the wait-named queue's
declared `body.outside_fact_digest` index for the SHA-256 of the exact UTF-8
observation; the message's stored `outside_fact_digest` and verbatim `body.body`
must both match, and the author must be `host` or `operator`. Only exactly one due live match is due and
included preserving the recorded `blocked`/`doing` status and wait; unknown, no
match, missing or malformed index/digest, duplicate/ambiguous, removed/pending,
or unavailable evidence excludes with incomplete coverage, never inferring
source-wide absence or turning unknown into pending/due, and spending no `replay_budget`.
The `deadline` slice takes an explicit timezone-aware `current_time` parsed once
with the existing trusted instant parser (never wall-clock, time, or environment)
and spends no budget or queue queries. The stored wait must equal its validated
`deadline` shape (including optional validated `smoke_refs`); extra or malformed
fields exclude with incomplete coverage. When `now >= wait.at` the candidate is due
and included preserving the recorded `blocked`/`doing` status and wait, while a valid
future deadline is pending and excluded without coverage loss. Missing, malformed, or
unavailable `current_time` or wait evidence excludes with incomplete coverage while
known no-wait results are kept. The `ci` slice takes a separate explicit
`ci_budget` (one unit per visible valid candidate; missing required budget or
lookup rejects the call) and uses only the injected trusted, authorized,
non-consuming exact status lookup for the wait's publication ID; it never
calls VCS or dispatches CI. The stored wait must contain the core `kind`,
`publication_id`, `branch`, `sha` and sorted `checks`, with optional validated
`smoke_refs` preserved by the outer `WorkItems._stored_wait` wrapper around
`ci_waits.normalize(..., stored=True)`. Any other extra field or malformed refs
is unsupported before lookup or budget use. The normalized lookup envelope
must contain the matching immutable `publication` receipt (`publication_id`,
`branch`, `published_sha`, valid `code_digest`), exact status `branch`/`sha`,
and explicit complete-view markers (`complete=true`, `truncated=false`,
`scan_stopped=false`, `cursor=null`). Exact check rows are parsed and assessed with the existing
`ci_waits` semantics: one row per requested check at the pinned SHA, all
`success`/`failure` means due, and a complete exact set with other observed
states is pending. Missing, duplicated, wrong-SHA, malformed, incomplete,
mismatched or unavailable evidence is unsupported with incomplete coverage.
The CI slice spends neither `replay_budget` nor `outside_fact_budget`; those
budgets likewise do not pay for CI lookups. The separate `publication_ci`
slice uses an injected trusted, authorized, non-consuming exact snapshot and
publication observer, never direct VCS/network calls, CI dispatch, queue reads,
or status changes. It requires a valid configured `publication_ci_branch`, a
callable lookup, an explicit positive `publication_ci_budget` (one unit per
visible valid candidate, ordered with returned rows and independent of every
other wait budget), and an explicit strict-boolean `ci_wait_descendants` policy
(never a silent exact-only default). The stored wait accepts only `kind`, `snapshot_id`,
`code_digest`, `branch`, sorted `checks`, and optional validated `smoke_refs`.
The lookup request binds the snapshot/digest, branch, work-item id/revision/holder,
canonical wait digest, and `ci_wait_descendants`. Its response has exactly `snapshot`,
`publication_state`, `receipt_matches`, `publication`, `status`,
`publication_outcome`, `complete`, `truncated`, `scan_stopped` and `cursor` when
`ci_wait_descendants` is false, with no descendant section accepted; when true it
carries exactly those exact fields plus a separate bounded `descendants` observation.
Receipt-pinned `ci` semantics never change;
`snapshot` is exactly `{id, code_digest}`. `receipt_matches` is the exhaustive
count of immutable receipts matching the exact snapshot/digest/branch tuple; a
count of one returns that unique receipt. Complete views require `complete=true`,
`truncated=false`, `scan_stopped=false`, `cursor=null`. Only
explicit `awaiting_review` or
`approved_queued` with zero receipts and null receipt/status/outcome is pending;
missing receipt or unknown state is unsupported. A published result requires exactly one receipt matching
the configured branch, snapshot and digest (receipt has `publication_id`,
`branch`, `published_sha`, `code_digest`, and optional `snapshot_id`), plus
a status object with exactly `branch`, `sha`, complete-view fields and `checks`
at the receipt SHA; terminal `success`/`failure` is due and a complete exact set
of nonterminal rows is pending. A refusal/supersession is due only with a
host-recorded outcome under a null `publication_state`, with zero receipts and
null receipt/status, bound to the current item
revision, holder, wait digest, snapshot and code digest. The outcome carries the
exact `publication_result` fields, including
its source-record id/digest and observation time; its payload is a refusal reason
or an exact superseding snapshot/digest. The trusted observer authenticates and
validates the host record and replacement ancestry. When `ci_wait_descendants`
is false the exact-only contract above is preserved and any descendant section is
rejected. When true the `descendants` section is a bounded strict-descendant
observation from the same trusted observer (no VCS/network call, dispatch, status
mutation, acknowledgement, or cutover) bound to the current item id/revision/holder,
original snapshot id/digest/branch, canonical wait digest, and
`ci_wait_descendants=true`, with its own `complete=true`, `truncated=false`,
`scan_stopped=false`, `cursor=null` coverage and a strictly increasing snapshot id
ordered `candidates` list (history order is never ancestry). Each
candidate carries exactly `snapshot` strictly different from the original, a strictly
positive `ancestry_distance`, an `ancestry_proof` digest from the observer's proof of
the exact original-to-descendant relation (history order is never ancestry),
`receipt_matches=1` with that descendant snapshot/digest and the configured branch
(the receipt carries mandatory `snapshot_id` equal to the candidate snapshot id),
and a complete `status` object at the receipt SHA validated with the same
`mizu.ci_waits` terminal semantics. Every binding and check row is validated;
duplicates, out-of-order ids, wrong-SHA rows, or any missing, ambiguous, malformed,
incomplete, mismatched, or unavailable descendant evidence is unsupported. A verified
exact terminal result is independently sufficient due even when descendant coverage is
absent or invalid, and a fully verified strict-descendant terminal candidate is due
even when the exact pin's state/status is unknown, provided the descendant section's
own bindings, proof, receipt, and checks validate; exact pending alone is never pending
when descendants are enabled, which additionally requires the complete descendant view
to prove no terminal candidate (a complete empty view or all complete nonterminal
views); missing or incomplete descendant data never justifies pending.
An exact `approved_queued` pin with missing descendant coverage is unsupported, not
pending. All ambiguity, incompleteness,
mismatch, malformed or unavailable
evidence stays unsupported with incomplete coverage. Other unimplemented wait
kinds remain unsupported. The observer bounds its own
receipt/status scans; `publication_ci_budget` bounds calls, one per valid visible
candidate whose branch matches policy, with candidate ordering, pagination, and
capacity preserved. Branch mismatches are unsupported without
lookup; each candidate is observed at most once per invocation. Reads are
synchronous and non-consuming with no durable request or cancellation state; a
retry starts a fresh exact observation and can see newer evidence. Exceptions or
incomplete responses are unsupported. The separate `proposal_merged` slice
uses only an injected trusted, authorized, non-consuming exact proposal
observer; it performs no VCS call, proposal mutation, queue delivery, status
change or acknowledgement. Its stored wait is exactly `kind`, `publication_id`,
`proposal_id`, pinned `head`/`base`, and optional validated `smoke_refs`. The
lookup request carries item id/revision/holder, canonical wait digest,
publication/proposal IDs and endpoint pins. Its exact response binds those
fields plus a 32-hex `observation_id` and carries a complete exact proposal
view `{id, state, head, base}` with `complete=true`, `truncated=false`,
`scan_stopped=false`, `cursor=null`. The lookup revalidates the current item
and immutable receipt, then reads the complete proposal inventory and exact
observation without delivery. `merge_record=null` is valid only when
`proposal_waits.evidence` reports clean absence; corruption or unavailable
evidence is unsupported, not absence. Explicit `open`/`closed` state with that
clean absence is pending. `merged` is due only with the current
`proposal_waits.evidence` envelope (`schema=1`, id `proposal-wait:<item>:<rev>`,
kind `proposal.wait`, writer `host.vcs`) whose subject and payload bind the
current item id/revision/holder and exact wait, with `state=merged` and a
matching canonical `record_digest`. Its `trust=external-untrusted` remains
visible; host-record integrity does not upgrade the VCS fact. Acknowledgements
settle delivery only and do not erase the current merge fact. Missing,
ambiguous, malformed, incomplete, mismatched or unavailable evidence is
unsupported, never inferred pending or due. A separate positive
`proposal_merged_budget` charges one call per visible valid waiter in the same
candidate order and is independent of all other budgets. Other unsupported
wait kinds remain unsupported. `coverage_complete` describes only handling of the supplied validated catalog
candidates; `source_coverage_proved` is always false because the advisory
catalog does not prove a complete source inventory. For
`done` targets, replay validates the recorded terminal structure and bundle
format, not retained snapshot acceptance or CI; the dedicated store remains
authoritative. The `outside_fact` slice never reuses or spends `replay_budget`, and
`replay_budget` never pays for outside-fact queries. The `deadline` slice never
consumes budget or queue queries; a later call with a valid `current_time`
re-evaluates it without extra budget. The projection does not use
standalone liveness/plan outputs as readiness authority, apply `reopen`/`manual`, append,
change status, deliver, acknowledge, wake, or alter runtime readiness; it
remains `runtime_parity=false` and is not a runtime switch or cutover. The
catalog and exact replays are not one atomic snapshot; concurrent changes can
stale the projection, so rerun before any separate action. The operator-only
`work_view.py --catalog` mode exposes bounded, indexed active/stale/incomplete candidate evidence without
scanning the global `work` queue. Its optional `--item WI_ID` form scopes every
catalog query to the exact item index for targeted diagnostics; neither form
proves source-wide catalog coverage or source presence for an item with no
candidate. Each indexed query is consistently paged/bounded, but separate
catalog, activation, and exact work-thread observations are not one atomic
snapshot; concurrent changes can stale counts or omit a newly completed
candidate, so rerun before acting. The `--catalog-summary` mode reuses the same
bounded indexed evidence and validation and has the same non-atomic observation
limit. The separate `verify_work_conversion.py --catalog-coverage` gate
binds completeness to a quiesced source inventory. For candidates with
`created_at`, it orders by status,
normalized UTC-microsecond creation time, then item ID, matching the store's
ready-page order. Legacy candidates without timestamps remain included after
timestamped peers of the same status in item-ID order; `ordering_fallback_count`,
`ordering_complete`, and per-row `ordering_fallback` make that limitation
visible. Candidate coverage remains separate from ordering completeness, and
`runtime_parity=false` because this bounded-slice projection is not full runtime
readiness. The development queue converter,
replay view, bounded-slice readiness projection, and verification gate are
preparation, not a runtime switch or dual-write path. Completion requires an explicit,
verified cutover to the declared work queue and deletion of the dedicated
lifecycle implementation. The product's own `vcs_publish` and `vcs_dispose`
merge paths require an accepted human `GO <branch>` approval bound to the
exact code digest; this work does not use those tools. Within the product,
reviewer approval alone publishes nothing. This host's external publisher
moves reviewer-approved snapshots to `ci_branch` under its own rules; CI plus
the verified cutover are the evidence. The operator promotes a green
`ci_branch` and installs or applies shipped conversions after the work is done.

Stage 3 must also preserve the documented operator CLI capabilities.
`mizu work-items PROJECT` provides paged open/closed inventories, change scans,
event-delivery summaries and full-history audit; each closed row also carries
exact per-role terminal-event receipt states in `event_acknowledgements` (see
the [work-item view operator guide](operations.md#work-item-view-read-only)).
The operator-authorized `mizu work-items open` command reopens a blocked item
using its expected revision and a reason. `mizu status PROJECT` also displays
store-backed `blocked_work` and `work_order` freshness from `Project.status()`;
preserve those status diagnostics too. On frozen roots see the
[operator guide](operations.md#work-item-view-read-only) for the distinction
between unavailable native status and retained inventory. The preparation-only `work_ready`
`wait_outcomes` summary covers only role-visible wait-bearing candidates in the
supplied catalog and keeps `source_coverage_proved=false`;
`capacity_wait_outcomes` separately counts pending and unsupported waits among
role-held doing waiters in that catalog, not the store-backed
`held_pending_waits` result. Neither replaces the store-backed `blocked_work`
view (see the [projection
contract](../examples/development/README.md#work-ready-projection-contract)).
Queue-backed `work_view.py` delivery facts record queue reads, not terminal-event
acknowledgements. Delivery can show whether a role read one specific terminal
event; it cannot show whether the read led to a completed unit, which roles
subscribe to that status or source route, or the role's pending and acknowledged
event counts. A queue-backed `event_delivery` therefore requires a separate
host-recorded terminal receipt fact; reinterpreting delivery or the `work`
thread cannot produce the store's summary. An exact queue receipt would be
one host-authored message per role and terminal event, carrying the role, the
exact `work_item:<id>:<rev>` identity, the digest of the canonical replayed
terminal payload and the acknowledgement time. The host writes it only after a
successful finish, for a role whose configured subscription and source route
match that event; queue read access is not that route. A reader matches
receipts to replayed terminal events by exact identity and digest and applies
the role's current configured subscription and source when selecting events,
so a receipt that persists through a later unsubscribe or source change does
not keep an unmatched event in that role's count. A missing receipt is pending,
never acknowledged. Malformed or ambiguous receipts—a matching identity with a
wrong or stale binding, duplicate receipts, or an event the replay cannot
establish—refuse the report as unsupported with incomplete coverage, never as
pending; queue
delivery stays a separate read fact. The schema and reader are defined in userland
(`examples/development/work_receipts.py`); the reader digests the exact
compact UTF-8 JSON terminal body, labels its result
`replayed_terminal_events_only` with `source_coverage_proved=false`, and
writes nothing. Its read-only CLI takes bounded terminal, receipt and role
JSON/JSONL inputs and exits nonzero when the report is unsupported. Its `--plan
--acknowledged-at TIME` mode (and `plan()`) emits only the exact missing receipts for
current lanes, labels the result `missing_receipts_for_current_lanes` with source coverage
false, and writes nothing; the host still owns writing them. The same replay exposes
`work_view.terminal_rows` and the read-only `work_view.py PROJECT
--terminal-rows [--pages N]` mode, which prints one JSONL row `{payload, creator}` per
exact terminal chain for the receipt CLI; continued transitions are proven through the
queue query before any row is emitted, and an inventory-only closed projection has no
exact terminal event and yields no row. The host write point
belongs to the finish path and is not part of this evidence slice. The
queue-backed
`examples/development/work_view.py` is a read-only proof reader, not a
replacement for the complete interface. Its `--item` mode replays one exact
indexed thread without scanning the queue, and `--catalog` exposes advisory
indexed candidate evidence without proving source-wide coverage. `--deliveries`
in `--item WI_ID` mode reports only the operator's per-event delivery booleans
for that thread. `--deliveries-for PRINCIPAL` requires both `--deliveries` and
`--item WI_ID`; it reports the same exact thread's target-principal delivery
booleans only when the configured `work` queue `delivery_audit` policy
authorizes the operator-target pair and both principals have queue `read`.
`--delivery-audit` reports the operator's own facts plus each configured
authorized target for that one exact thread, refusing the full report if any
target is unavailable. Its coverage is limited to the selected thread and
configured targets; it does not claim source-wide delivery or acknowledgement
coverage. `--global-delivery-audit` is the bounded global counterpart over the
complete `read_global_messages`/validated replay already bounded by `--pages`:
it keeps the replayed `items` and reports exact per-event delivery facts for
the operator plus all configured authorized `delivery_audit` targets for that
same replayed history, with `coverage: replayed_history_events_only`,
`replay_page_budget`/`replay_event_count` and `source_coverage_proved: false`,
never claiming acknowledgements. The opt-in `--summary-only` flag is valid
only with `--global-delivery-audit`, whose `--pages` budget remains 1-64: it
reuses the same bounded replay and
delivery validation, omits `items` and all per-event arrays, and returns only
`global_delivery_summary` with the same coverage labels plus actor
`delivered_count`/`not_delivered_count` and a configured-order `targets` list
containing each target name and matching counts, still claiming no
acknowledgement. `replay_page_budget` is the requested
`--pages` bound, not pages consumed.

`--global-delivery-audit --audit-limit N [--audit-cursor TOKEN]` instead reads
one descending `work` page (N = 1–64 raw rows; no `--pages` or `--summary-only`).
Each distinct item on the page gets one bounded indexed thread replay through
the same fence. `global_delivery_window` reports only page rows selected by
that replay, **not** seals or superseded candidates. It includes `actor`,
`authorization`, `coverage: validated_window_history_events_only`,
`source_coverage_proved: false`, `replay_event_count`, operator `events`
(`item`, `id`, `delivered`, ascending sequence within the page) and matching
`targets` in configured order. After read preflight, each selected event costs
one non-consuming `delivered` point read per principal, without the one-shot
report's full delivery-relation cross-check.

Resume with `next_cursor` and the same `--audit-limit` while `has_more`, even
if `events` is empty. As in `--changes`, the advisory outer cursor binds
`after`, `fence` (`high_water`), work content `generation`, `view_at`, position,
native continuation and `limit`, plus a digest of the exact ordered audit targets.
Reuse it verbatim. Invalid or stale cursors, changed targets, unavailable reads
or invalid replay refuse the page without JSON. Retry from the last successful
cursor or restart without one to resync. `window_complete` marks only exhaustion
of this queue window; its checkpoint picks up later appends. Work rows stay
pinned during a scan, but delivery has no exposed generation: facts are live,
not atomic, and can change on retry. Restart from scratch to refresh old rows;
new deliveries alone do not advance the work sequence. No source coverage,
acknowledgement, parity or cutover is established.

The separate opt-in `--inventory-summary` flag is valid
only without any other view flag (`--pages` alone may accompany it): its
explicit positive `--pages` budget may exceed 64 while `--pages` × 512 remains within the
cursor-loop integer range. It reuses the same complete full-history replay and
validation as the default full-history view,
then omits `items` and all per-event arrays and returns only `inventory_summary`
with `coverage: replayed_work_items_only`, `source_coverage_proved: false`, the
requested `replay_page_budget`, `item_count`, and `status_counts` holding
one entry for every declared status (including zero counts), still claiming no
acknowledgement or delivery. Counts agree exactly with the detailed view. In
particular `--status` cannot be combined with it: filtering stays a detailed-view
concern. Delivery facts run one complete bounded non-consuming `deliveries`-relation scan per `exists`/`not_exists` partition
and principal with no per-chunk `seq` filter; each scan's page bound is
`ceil(2*history_rows/64)` from the exact history row count and the 64-row
metadata page bound (one outer plus at most one delivery lookup row per history
row against the 64-examined-row bound; metadata-only responses stay below the
byte cap). Every scan row is checked against the same complete raw
`read_global_messages` history (including validated seal rows) and facts are
projected only for the replayed selected events, with the same read-only
point-lookup cross-check shared with the selected thread; every target is
preflighted and any incomplete,
ambiguous, mismatched or unavailable evidence refuses the whole report. Reads
stay non-consuming. The opt-in `--thread-audit` mode reports a body-free summary for one
exact indexed thread: current revision/status, event ids/sequences/refs/kind/revision/status,
and the direct seal id when present. Its `coverage` is `selected_thread_only`,
`source_coverage_proved` is false, and an empty exact index result does not
prove source-wide absence. It does not record delivery, report acknowledgement,
repair history, or change state. When predecessor refs do not extend a native
thread or live sealed chain, the refusal identifies the offending queue
sequence and message id without exposing its body; this is a narrow diagnostic,
not the full store-backed audit/repair interface. The global full-history and
`--status` views use the same bounded, non-consuming `query_queue` pagination (512 work
rows per `--pages` budget page, with at most 512 query pages of up to 64 rows
and subject to the 256 KiB response limit, plus stable-view and cursor-chain
checks) and likewise record no delivery. The
selected-thread audits use metadata-only lookups; the global view selects
message bodies for replay. Neither kind of view proves source-wide delivery or
acknowledgement coverage. Consequently,
`work_view.py` still does not provide the full store-backed CLI inventory,
source-wide event-delivery and complete acknowledgement summaries, or audit/repair
interface. `work_view.py --status` returns status-filtered rows from its
bounded full-history replay labeled `coverage: replayed_work_items_only`,
`source_coverage_proved=false`, and `replay_page_budget` (the requested
`--pages` bound, not pages consumed); it is not
a status-indexed page of closed items, and its scan cost follows retained
history. The fast `--item` mode replays one exact known thread; the `work`
queue exposes only its `item` query index, while `work_catalog` is an advisory
active-candidate index. The separate `--inventory-summary` is aggregate-only
(`replayed_work_items_only`, `source_coverage_proved=false`): it reports
counts, not closed-item rows. These modes do not provide the store-backed
paged closed inventory: the full-history path must replay history, while
the fast item and catalog lookups cannot discover unknown closed IDs. The store-backed `mizu work-items PROJECT --changes` scan remains authoritative;
no queue-backed view replaces it and parity/cutover are not established. The
advisory `work_view.py --changes [--change-cursor TOKEN] [--limit N]` mode is a
pre-cutover page-local incremental current-item view built on the published
bounded `seq` window/`high_water`/`generation`. Each response scans one bounded
global page (`seq > after`, `seq <= INTEGER_LIMIT`, `limit` rows) under a fixed
fence; in-progress pages resume via the native continuation. The versioned
outer cursor carries the prior watermark, fence, content generation, pinned
view time, last sequence, continuation and limit. Completed checkpoints retain
the generation, so retroactive changes between polls fail closed; resync cannot
recover expired queue gaps. Coverage is checked incrementally per page, and
each event is probed through the exact `body.item` index to emit only the
latest event in the window. Selected threads and work-queue dependencies replay
through the same fence and original visibility time; rows that become due
later fail closed. Other queue facts used in replay are not one atomic
cross-queue snapshot. Items contain only the validated current projection,
including terminal items, in descending event sequence. `has_more` follows the
native continuation even when a page coalesces to no items; `window_complete`
marks exhaustion; this view never computes or reports a total. Appends above the
fence belong to the next poll; identical in-progress cursors return identical
pages, and resuming requires the same `--limit`. The outer cursor is advisory
and unauthenticated; malformed or generation-stale cursors fail closed, but a
manually altered completed checkpoint may select a different watermark. Reuse
emitted tokens verbatim and never treat them as proof of source coverage.
Coverage is page-local with `source_coverage_proved=false`; the store-backed scan remains
authoritative, and this view claims no parity or cutover. Queue-level work-message
replacements are not yet projected: any selected `replaces` or `replaced_by`
fact refuses the whole page, including a fresh window, rather than returning a
superseded item as current. The explicit read-only
`work_view.py --changes --integrity-audit [--change-cursor TOKEN] [--limit N]`
mode reuses that same fixed-fence cursor and bounded page scan but, instead of
emitting current projections, validates each latest item thread in the page
independently: a per-item full-replay failure or an individual replay-query
denial without continuation/fence evidence is collected as a thread validation
failure (never labeled proven corruption) while the scan continues with the
other latest items in the page. A denied continuation, malformed or incomplete
global page, cursor or generation/fence/view change, and other page-level
evidence failures still refuse the whole report. The report carries only
page-local `checked`/`validated`/`failed`
item ids with bounded error diagnostics, `source_coverage_proved=false`, no
consistency claim, and the same `next_cursor`/`window_complete` for resumption
with the same `--limit`. It records no delivery facts and changes no queue state.

A bounded query using the shipped `work` declaration represents a removed row
only as a tombstone with `seq`, `id`, `removed_by` and `removed_at`, without
`body.item` or message; a not-yet-due row exposes `deliver_at` while the body
and message are null. The queue sets `retain_days=0` but leaves
`operation_retain_days` at its 30-day default, after which removal facts may
expire once live dependencies end. The queue also permits removal by `host`
and `operator`, so a resync after such loss cannot prove missing work. No
kernel extension or cutover is implied.

The operator-only `--open-requests` mode requires one exact `--item`
and uses only the declared `work_open_requests.body.item` index, with an exhaustive
stable-view non-consuming query bounded by `--pages` (default 64, maximum 64).
It validates every live operator request against that exact item and the
query's stable `view_at`: `deliver_at` may be absent or at/before that time. A
scheduled request whose deadline has passed is valid and listed; if a request
is not yet due, the view refuses the entire report. Wait until its `deliver_at`
time and rerun; do not remove or resubmit it. The view reports request ids,
sequence/time, expected revision and reason, plus the
request's deterministic result id and any live result bound to that request.
It also returns `thread_found` and the current revision/status from that exact
replayed thread when present; false/null means no thread was observed in that
read, not source absence. Current state does not establish that a separate
result was written. When a thread is present, refusal results carrying
`observed_rev` must name a revision in its history; `nonblocked` must match a
nonblocked status at that historical revision. Valid historical refusals remain
visible after later thread advances. Without a thread, `result_state: live`
means a live request-bound result was observed; its refusal outcome and
`observed_rev` are not verified against history. The
`missing` refusal outcome and an exact-index miss do not prove historical or
source absence. A missing result is
reported only as `result_state: not_present_at_read`, never inferred to be
pending or absent from the source. The report uses
`coverage: exact_item_request_index_only` and `source_coverage_proved: false`;
removed, delayed, malformed, mismatched or
unexhausted evidence refuses the whole output. Request-index, result and work
thread observations are non-consuming but not atomic; rerun before acting. The
mode does not submit, acknowledge or remove messages, or change work state or
runtime authority. The separate operator-only `--open-request-result REQUEST_ID`
mode reads one exact live open request and its deterministic result id,
replaying the request's exact work thread. It validates the exact request/result
binding. When the replayed
thread is present, a refusal carrying `observed_rev` must name a revision in
that history, and `nonblocked` must match a nonblocked status there. A later
thread advance does not invalidate a valid historical refusal. If no thread
is found, `result_state: live` means a live request-bound result was observed;
its refusal outcome and `observed_rev` are not verified against history. The
`missing` refusal outcome, `thread_found: false`, and
an exact-index miss do not prove historical or source-wide absence. It reports
the request item/revision, current thread revision/status
when present, and either a live request-bound result summary or
`result_state: not_present_at_read`; the latter is not an inference of pending
work or source absence. Coverage is limited to those exact ids and the selected
thread, with `source_coverage_proved: false`. The bounded work/request/result
reads are non-consuming but not atomic; missing or removed requests and
removed/malformed results fail closed without JSON. It does not submit requests,
acknowledge/remove results, or change work state or runtime authority.
Before removing these store-backed CLI projections, provide queue-backed or
other userland equivalents for operator capabilities and define integrity
auditing over replay (the queue path
has no current-state index to repair); do not silently drop the documented
inventory, diagnostics or authorized reopen capability. The queue work grant
includes `operator`, but live replay still refuses native rows not authored by
`role:worker`. The example implements a separate authenticated blocked-to-open
[request and result](../examples/development/policies/messages.md#work_open_requests)
that the worker applies at the exact expected revision. The separate userland
`examples/development/submit_work_open_request.py` submits one request to the
configured `work_open_requests` queue as `operator`, with an explicit 32-hex
request id for byte-identical retries. It reuses the shared
`work_open_requests.request_body`/`check_request_id` validation, appends to
only that queue through the configured project store, and reports submission
without claiming the item reopened; it does not write `work`,
`work_open_results` or the dedicated store. The existing operator command
still writes to the dedicated store, and queue authority is unchanged. Queue
wakes cannot target the operator principal; the example result can be read
explicitly.

Stage 3 must also preserve the project-level `work_item_wait_resolution`
choice (`reopen`, default, or `manual`), currently consumed by the generic
kernel's `work_item_resolution.reconcile`. The development example carries this
choice in `examples/development/work_policy.toml`; after cutover, the
userland work-wait reconciliation policy owns it, not the generic kernel. The
parity gate uses the same eligible holder and exact proven wait in both modes:
`reopen` appends the evidence-bearing transition while preserving holder and
scope; `manual` leaves the item blocked for explicit holder action. Read-only
projections and signal/result delivery or acknowledgement must not change
status. A migration that drops either mode or changes the default is incomplete.

Stage 5 is **not complete**. Three slices have been delivered: the
`[vcs] default_branch` policy removed the hardcoded `"main"` literals from
kernel behaviour, the `ci_head_state` prompt facts moved to an observation
driver, and the opt-in `ci_summary` aggregates moved to their own driver. Those
deliveries are verified on their own scope, but they do not delete the
dedicated VCS/CI code. Stage 3 owns the complete work-wait contract. The
development policy and `work_view.py` encode holder proofs for `code_change`,
`object_resolved` and `outside_fact`; receipt-backed `ci`, `publication_ci`
and `proposal_merged` waits use exact result messages. These helpers remain
preparation only: `work_wait_results.py` has no runtime caller, `daemon_runtime`
still invokes the store-backed CI and proposal poll paths, and
`work_item_resolution.reconcile` still reads `Project.work_items` to reopen
blocked `code_change`, `object_resolved` and superseded `publication_ci` waits.
The dedicated store's `object_waits` checks new `object_resolved` edges for
cycles and refuses unavailable traversal; it proves a target missing only
with a complete item index and no history. Separately, resolution evidence
binds the target's selected terminal revision, state and canonical digest
(including exhausted retirement). Replaying that historical proof is not a
registration check.

The queue-side `examples/development/work_object_waits.py` registration helper
is used by the example writer. It replays targets through
`work_view.project_thread` using exact `work.body.item` queries plus the exact
`work_lineage.body.source_event` index needed for continuation proofs, and
follows current blocked and held doing waits with exact work-item subjects. Continued
items remain active and cannot make an object wait due. Callers supply the
`object_wait_chain_limit` development policy (default 64 target hops) as
`max_hops`. Self-edges, cycles, malformed active work-item waits, missing or
unreplayable targets, and exhausted bounds refuse the whole check. The reads
are non-consuming, not atomic across threads, and do not append a wait or
change status.

The operator-only `work_view.py PROJECT --item WI_ID --object-wait-liveness`
mode calls `work_object_liveness.py` to observe a blocked work-item waiter
and its target through bounded, exact work-item and continuation-proof index
replay. A validated `continued` target remains pending. It returns just the
project and an `object_wait_liveness` status and reason: a validated `done` or
`dropped` target is `due`, another validated state is `pending`, and an empty
exact target index is `unknown`, not proof of source absence. Invalid or
unavailable evidence refuses the observation. This read-only, non-atomic
diagnostic is neither a registration cycle check nor a historical resolution
proof. It has no runtime caller, does not reopen or wake work, and does not
extend the no-wait
readiness projection. The dedicated store still owns live registration and
resolution. The operator-only `work_view.py PROJECT --item WI_ID
--outside-fact-liveness` mode calls `work_outside_fact_liveness.py` to observe
one validated blocked `outside_fact` waiter against its named queue. It replays
that waiter through the exact `work` item index, then queries only the named
queue through its exact `body.outside_fact_digest` index for the SHA-256
digest of the exact UTF-8 `observation`. A queue is supported only when the
project declaration has a string `body` field and indexes the digest field;
the shipped `proposals` and `notices` declarations opt in. Other queues are
`unknown` (`unsupported_queue`) without scanning. Writers make
a message discoverable by storing `outside_fact_digest` alongside `body` as
the 64-hex SHA-256 of the exact UTF-8 `body` text (for example
`python3 -c "import hashlib,sys; print(hashlib.sha256(sys.argv[1].encode('utf-8')).hexdigest())" "text"`);
the digest keeps the index fixed-size and is optional: indexing raw `body`
would cost 733,184 extra bytes for 20 repeated 16-KiB bodies, so `body` itself
is never indexed. The diagnostic verifies the verbatim `body.body` text after
the digest lookup; a missing or mismatched digest, or a body mismatch, yields
`unknown` without proving source-wide absence. It returns just the project and
`outside_fact_liveness`: `due` (`single_due_match`) with the exact message id
only when exactly one due live `host`/`operator` message matches both digest
and verbatim body, otherwise `unknown` (`no_live_match` for no match,
delayed/pending, removed, missing or mismatched digest, body mismatch,
role-authored only, or empty index; `ambiguous_match`; `unsupported_queue`).
`unknown` never proves the source lacks the fact, including when the digest is
absent. Both reads are bounded (64 pages of up to 64 rows), non-consuming, and
not atomic across queues; the candidate is diagnostic only, not truth or a
resolution proof, and implies no status, wake, readiness, or runtime-authority
change. Invalid or unavailable evidence (including an unreadable observation
query) refuses the output. The separate `examples/development/work_wait_resolutions.py`
planner turns a validated terminal target into the exact worker resolution
transition (`open`, preserved holder and scope, `mizu:wait-resolution-v1`,
wait digest, terminal revision/state/digest evidence and canonical proof
bundle) without appending it. It uses the same exact index reads and refuses
absent, nonterminal or malformed threads. It also requires an appendable
selected tail: worker-authored tails and directly sealed converted tails pass
this guard, while an unsealed host-authored archival tail is refused. This
check is separate from liveness, which may report a terminal target without
implying that the waiter can be extended. A later append still relies on replay
to validate it; the planner has no runtime caller and changes no status.
The separate `examples/development/work_outside_fact_resolutions.py` planner
turns a validated blocked `outside_fact` waiter with a currently matching single
due live `host`/`operator` candidate into the exact worker resolution transition
(`open`, preserved holder and scope, `mizu:wait-resolution-v1`, wait revision and
canonical digest, `{queue, message_id}` evidence and canonical proof bundle with
refs `[current wait-event id, candidate id]`) without appending it. It reuses the
same bounded exact-index waiter replay and digest-index liveness, requires a
declaration-backed `body.outside_fact_digest` index, and refuses `unknown` liveness
(absent, ambiguous, delayed, removed, unsupported or malformed evidence), a
non-blocked or holderless waiter, or an unappendable tail. The operator-only
`work_view.py PROJECT --item WI_ID --outside-fact-resolution-plan` mode displays
that candidate with the validated `work_item_wait_resolution` setting (`reopen` or
`manual`); under `manual` it still prints the no-write candidate without applying it.
The plan is neither external truth nor proof until appended and queue-replayed; the
planner has no runtime caller and changes no status, wake, readiness, or authority.
The operator-only `work_view.py PROJECT --item WI_ID --wait-results` mode calls
`examples/development/work_wait_result_views.py` to report current live result
candidates for one held `blocked`/`doing` receipt wait (`ci`, `publication_ci`, or
`proposal_merged` with holder `role:worker`). It replays that waiter through the exact
`work` item index, then queries only `work_wait_results` through its exact
`body.wait_event` index for the current wait-event id (16 rows, 16 pages, exhaustive,
stable-view, non-consuming). Each candidate is checked with
`work_wait_results.validate_result` against the exact replayed wait event and holder;
duplicate result kinds are refused. For each candidate it also queries only
`work_wait_result_acks` through its exact `body.source_id` index (at most 16 rows in
16 pages, exhaustive, stable-view, non-consuming, including removed rows). A live
receipt must be host-authored with the exact acknowledgement schema, `source_queue`
`work_wait_results`, `source_id` equal to the candidate id, refs `[candidate id]`,
source and refs digests matching that candidate, the exact worker ack token and its
`token[:32]` row id, a valid timestamp, no delayed delivery, and principal
`role:worker`. Removed, malformed, duplicate, unexhausted or inconsistent acknowledgement
evidence refuses the whole output.

The view returns the current `wait_event`, `wait_kind`, `holder`, and live `candidates`
(each `{id, kind, observed_at, source_digest, detail, acknowledgement}`, possibly empty)
with `coverage: exact_current_wait_event_only`. Each candidate's `acknowledgement` is
`{status: live_receipt, receipt, principal}` when its exact live receipt is verified,
or `{status: no_live_receipt_observed}` otherwise. Aggregate
`acknowledgement_proved` is true only when at least one candidate exists and every
current candidate has a verified live receipt; false and `no_live_receipt_observed`
never prove historical non-acknowledgement. `source_truth_proved`, `delivery_proved`,
`resolution_proved`, and `historical_coverage_proved` remain false; the view covers
only current live candidates for this exact wait, not removed or prior results. It never
calls `message_read` (which would record delivery) and never writes, removes,
acknowledges, wakes, or changes status, readiness, runtime, store, or authority. The
work, result and acknowledgement observations are not one atomic snapshot; concurrent
waiter changes can stale candidates, so rerun before any separate action. The
`operator` read grants on `work_wait_results` and `work_wait_result_acks` support this
inspection; it uses non-consuming `queue_query`, while other queue/message reads still
record delivery. `host` remains the sole appender; the existing separate `operator`
removal grants are unchanged and unused. No Stage 4/5/7 cutover or `src/mizu` change
follows from it.

Previously stored waits the current policy no longer evaluates remain bounded
inert history (4096 bytes) and diagnose as `unknown`; new registrations are
strict. Queue policy must not infer resolution or accept results for an
unsupported wait kind.
Result delivery and acknowledgement remain store-coupled too: `engine_dispatch`
invokes `ci_waits.delivery` and `proposal_waits.delivery`, `unit_finish` validates
selected wait tokens, and `engine_run` commits those acknowledgements through
the result modules after successful completion. A queue-backed producer alone
does not migrate this consumer path. `Project` constructs `WorkItems` and runs
`work_item_events.index_roles` at startup and on role changes so newly
subscribed roles can discover earlier terminal events; queue retention and
references must preserve that history without the store side index. The same
sidecar implements per-role terminal subscriptions: `work_item_events` is
empty by default and selects `done`/`dropped`, `work_item_sources` selects
`own`/`any` (default `own`), and `work_item_events_limit` bounds delivery
(default 10; configurable from 1 to 100). `role_admission` checks for pending
events, `engine_dispatch` adds role/payload-bound tokens, `unit_finish` validates
selected tokens, and `engine_run` writes acknowledgements only after a durable
successful result. Queue message delivery is not that acknowledgement; preserve
the filters, bounds and separate post-success receipt without coupling it to
item status.
Other store-backed wait surfaces remain: `context_vcs_request_tools` registers
request-covered CI waits; `context_vcs_read_tools` derives wait diagnostics;
`role_admission` probes due receipt waits; and `storage.py` plus
`publication_retention.py` preserve snapshots and publication receipts
referenced by work-item histories. Queue equivalents must retain the exact
wait-event and receipt bindings; this inventory is not proof of global
coverage.
Before cutover, verify exact queue/snapshot evidence for each active wait kind
and complete full-source catalog coverage. This gate includes non-poller paths:
`work_order` still reads `Project.work_items` for the open-order and ready
projections used in prompts, while readiness, admission, CLI/finish and
retention paths also remain store-backed. The role-facing `work_items_*`
handlers (`work_item_operations` through `ContextWorkToolsMixin`) and operator
`mizu work-items` command still read or mutate the store. Role reads include
closed and by-ID history; role reopening requires the `work_items_reopen`
capability and `completion_evidence.reopen_roles`. The CLI exposes
inventory/change pages, event-delivery summaries, audit/repair and authorized
operator reopening. The shared-store audit also invokes
`check_job_index.audit` when the `check_jobs` domain exists, and `--repair` can
rebuild that index; keep check-job auditing with its own owner if the work-item
CLI is split. Conversion and proof-view examples do not by themselves replace
those capabilities; the cutover needs bounded queue history/replay
audit, operator management and policy-granted equivalents for role reads and
transitions. Imports also keep the store module coupled: `protocol` and
`unit_finish` use item schema/page limits; `work_order`, `object_waits` and
`work_item_resolution` use lifecycle tokens or history/revision helpers;
`ci_waits` and `proposal_waits` import timestamp, path or revision helpers.
`check_job_index`, `ci_ancestry` and `host_records` borrow a page cap or
directory validator. Move item-specific rules with queue/userland ownership
and generic helpers to their owner; leave no dependency on `work_items.py` after
cutover.
`services.event_watches` also watches legacy `work-items` and `waits` paths as
coarse wake hints; those hints do not establish a due event. `daemon_runtime` also reads
`work_item_waits.next_deadline(Project.work_items)` to wake at the next future,
role-visible deadline. `work_order` captures per-role deadline delivery
tokens keyed by item ID and revision for the opening page; `engine_run` commits
them to finish progress as delivery acknowledgements. The `ready_work_read`
tool in `context_grant_read_tools` calls `WorkItems.page_ready`; this
non-consuming observation is not opening-page delivery and does not retain
signatures, consume wait-resolution tokens or advance prompt high-water. Its
queue equivalent must also be non-consuming. Separately, queue delivery must
preserve deadline identity and recheck the due time and current item revision;
neither a wake nor its receipt resolves work status. Cutover must replace the
store-path hints with declared queue wakes while preserving exact admission
checks. These live consumer paths must use declared queue views and wakes, or
be replaced with userland equivalents before the Stage-3 authority switch.
The Stage-6 `work_order` deletion entry is only final removal of its kernel
special case; it does not permit a runtime reader to retain a work-item store
dependency after Stage 3. Likewise,
`smoke_retention.collect_refs` replays work-item chains and retirement sidecars
to pin item `smoke_refs` and `wait.smoke_refs` for nonterminal items.
`engine_run` invokes `maintain_automatic_smoke_retention` as best-effort run
maintenance, so this is a live retention path, not only an operator conversion
utility. Its live pin calculation must use the declared queue or a userland
equivalent before Stage 3 cutover; Stage 7's removal entry is final cleanup,
not a deferral of this store dependency. The development example now includes
`work_smoke_refs.collect_refs`, a pure projection over an exhausted validated
global (`item=None`) work catalog; the result carries an explicit `item_filter`
marker, and filtered per-item views are refused before applying the same
active-item, item/wait occurrence, pair, and budget rules. It is not connected
to runtime retention and does not replace the
store-backed live path or authorize cutover. After cutover, existing CI/VCS pollers
may remain only as queue-backed producers of receipt-bound messages referring
to the exact wait event; they must not read or mutate the dedicated work-item
store. This producer boundary has a named end in Stage 5, when declared driver
operations replace it. The `ci_*` modules, publication-state
projection through reviews in `unit_prompts.py`, `GO <branch>` title parsing
and the pull-request model in `vcs` still make Stage 5 incomplete. Green CI on
a narrow slice establishes that slice only, never the whole stage. The
head-state CPU receipt is a generic wake-path control; stage 5 additionally
needs a matched changed-case measurement with a configured CI branch, a role
that receives the fixed key, witnessed rows on both paths and driver-child CPU
accounting (see the stage-5 row below and the retained evidence).

## Why

An inventory of `src/mizu` at 1322c64f (127 modules, 57,460 lines) found that
about 47% of the code exists to implement one development workflow:
proposals and decisions, work items and their waits, completion acceptance,
publication and review, CI handling, delegation and consultation, and
self-hosting. Nine shared modules (runtime, config, protocol, unit_finish,
unit_prompts, project, cli, storage, snapshot; about 13.5k lines) branch on
the same concepts. Every new need of a deployment therefore becomes a product
change, and the product drifts toward one deployment's process.

## Userland

Today's behaviour does not disappear: it becomes configuration and policy
text. The project ships it as `examples/development/`, an example userland
(queue declarations, roles, wakes, outcomes and policy files) that reproduces
the current workflow on the kernel. A deployment uses it by including it in its
own configuration and changes it freely. The kernel never reads it specially.

What a message means, and what a role does on reading it, is written in the
role policy files. For example, "a proposal is decided by the writer, who
writes a decision message referring to it" is a sentence in the writer's
policy and a `decisions` queue in the configuration, not code.

Existing stored records are converted by operator-run procedures that append
equivalent messages to the declared queues; they are not part of the kernel or
of a running role. The example userland declares the `proposals`, `questions`
(threads: questions and the answers that refer to them) and `notices` queues
with their schemas, roles and wakes. There is no
authority marker, dual-write path, or adapter left in the runtime: decisions are
plain-English judgements made by roles under policy, and delivery is a kernel
fact recorded when content is handed to a reader. Old record files appear only as stored data for those conversions
and as historical manifests; see [operations](operations.md) for the procedures.

The operator-run example `examples/development/convert_work.py` pages through
the current work-item inventory using the public CLI and appends declared `item` messages to
the `work` queue with caller ids chosen for idempotent retries; it is userland
and changes no runtime authority. The dedicated work-item store stays
authoritative until the stage's cutover slice: there is no runtime dual-write,
and the example only prepares messages for policies that read the queue. The
shipped `work` declaration uses `retain_days = 0`, so age does not expire an
unresolved latest wait or transition; only host/operator explicit removal is
granted before cutover, and only when no conversion proof or cutover depends
on those messages.
The public inventory exposes bounded previews and copies the source
`created_at` when present (the closed CLI inventory omits it), so these
messages are projections, not a lossless conversion. Chain mode is a separate
operator-run mode that reads one item's creation record, whole revision chain
and optional retirement sidecar directly from the store and emits full-text
item, transition, wait and completion messages within the declared schema.
All new chains use v5 ids and preserve the source `created_at` only on the seed;
the seed also carries the direct creation role as `creator`, while an imported
seed has no creation role and stays without one.
Earlier v1–v4 chains remain replayable without it. A native worker seed derives
creation time from authenticated kernel `at` metadata when present; neither
worker bodies nor later events can supply it. Replay rejects malformed or
unaware timestamps and does not invent a time for legacy data. Each event after
the seed refers to its predecessor, so linked history is discoverable without
changing retry fingerprints for already-emitted rows. The converter appends a deterministic
`chain-seal` metadata message, using existing `kind=transition` and the
reserved `reason="chain-seal-v1"` fields, only after every event. Its canonical
manifest commits to the ordered event ids, bodies and refs, their count, and the
final id. Version-2 manifests additionally bind archived completion-reopen
markers (event id, challenged revision, challenger and reason digest) as seal
metadata without adding event messages. The proof reader validates these
markers before selecting the converted chain. An interrupted
prefix therefore leaves the previous complete converted or inventory/v1 view
in use, or fails closed if no earlier view exists; a seal is conversion metadata, never a
lifecycle event. Live transitions, waits and completions after a sealed chain
use ordinary ids and link to the exact current event tail (the final converted
event first, then each preceding live event); they never ref the seal. A
proof-bearing wait resolution may add one exact evidence-message ref after that
tail, as defined by its wait kind. For receipt-backed results, the example's
commit-order test requires the holder's proof-bearing resolution event before
the host consumes the separate result acknowledgement and removes the result;
`process_ack` validates bindings but does not resolve or gate work status, and
removing the result first makes the later evidence ref invalid. Once committed,
the work-event ref pins the removed result tombstone for replay, not its body.
Forks, malformed links or live events
interleaved with an incomplete conversion
fail closed, while deterministic inventory/v1 projections remain archival.
After cutover, new facts use the selected converted chain identity; old fact
references are not rewritten. Neither mode changes runtime authority before
cutover.
A separate operator-run proof reader,
`examples/development/work_view.py`, pages the declared `work` messages through
the non-consuming public `query_queue` interface and replays them into a
current item view. Each `--pages` budget page covers at most 512 work rows as
at most 512 query pages of up to 64 rows, subject to the 256 KiB response limit,
with one stable `view_at` and a coherent cursor chain; the global full-history
and `--status` views never call
`queue read`, record no delivery facts, write no dedicated store and change
neither work state nor which store is authoritative. Bounded pages,
schema-checked bodies, authenticated author checks (host for deterministic
conversion rows, worker for live rows) and fail-closed replay keep a partial
or unauthorized view from being presented as current. Role-scoped queries
select the author separately from the message projection.
A separate read-only pre-cutover gate,
`examples/development/verify_work_conversion.py`, checks that the declared
queue reproduces that store view before the stage-3 authority cutover. It
reads work history and optional catalog coverage through bounded,
non-consuming queries that record no delivery facts; it does not append work
messages or mutate the source store. The source and queue reads are not one
transactional snapshot, so keep them quiesced. Before audit or replay, it
verifies that DIR resolves to the same managed root selected
by the CLI configuration. Chain conversion enforces the same binding before
reading a source chain or writing queue messages. It exhausts the open and
closed inventories of a quiesced source in pages of
at most 100 rows each. It converts each stored chain with the same userland
procedure, requires every deterministic event and final seal with matching
ids, bodies and refs in the queue, and compares both current views as exact
canonical JSON.
An incomplete page, duplicate id, missing chain or seal, malformed row, extra
queue item or any mismatch is a bounded refusal; it prints
`{"project": ..., "checked": N, "matched": true}` only on an exact match. The
gate adds no runtime migration command and does not switch authority.
The chain conversion carries a canonical `proof` digest of the verified
completion evidence in each non-retirement completion message, and the gate
compares it, so `matched: true` also confirms that the queue completion proof
equals the store's. The dedicated store stays authoritative until the cutover
slice; the gate does not itself perform a cutover. This match is data parity,
not completion authorization: `work_view.py` validates proof format and digest
but does not select the role's completion policy or verify retained snapshot
acceptance/CI. The [development work policy](../examples/development/policies/messages.md#work)
defines that contract; a queue-backed writer must enforce the same evidence
bindings before cutover. The userland `work_writer.py` appends immutable seeds
with the store's actor-scoped identity and converter validation, including
string-only origins and retained-pair checks when smoke refs and a project root
are supplied; an exact retry returns the committed queue timestamp. It appends
one nonterminal doing/open transition from an exact replayed predecessor with
an explicit event reference that preserves any carried delivery binding (a
blocked predecessor may reopen or resume, clearing its wait without proof), one
doing-to-doing retained-snapshot delivery binding built from a trusted snapshot
projection and a caller-supplied trusted exact snapshot lookup that confirms its
id and code digest. A current-scope binding may be explicitly rebound to a
different retained snapshot without changing scope; repeating the same snapshot
is refused, and the new exact snapshot remains the completion target. This
verifies identity and code digest, not snapshot ancestry or CI acceptance. The
writer also allows a stale carried binding to be replaced after a scope
correction. It then appends one same-revision deadline,
code-change, object-resolution, outside-fact, CI or proposal wait overlay on a
doing item, one doing-to-blocked transition carrying any of those waits in the same
message, one transition resolving an inline blocked code-change, object,
outside-fact or receipt-routed wait with its exact proof bundle, and one
dropped transition that is its own completion. Object resolution evidence is
the replayed terminal digest of the queue's target projection; the store's
record digest does not transfer to the queue. Outside-fact resolution evidence
names the exact host/operator message in the waited queue; the reader verifies
its author, body and availability. CI waits carry trusted receipt/snapshot
projections and normalized check sets; proposal waits carry a trusted
publication and exact head/base endpoints. Receipt-routed resolution evidence
is {result_id, observed_at, detail}; the result id is appended as the second
reference and replay verifies the exact host result row, wait binding and
delivery time.
Exact retries return the committed queue timestamp;
transition or blocked reasons use the store's nonblank 4000-character rule;
result production/source truth and retained acceptance/publication remain
store-backed; snapshot existence, code digest and embedded verification are
checked through the caller-supplied lookup. The writer validates cross-item
target history and cycles through a caller-supplied trusted exact work-history
query; without it
object waits fail closed. It emits a revision-ceiling retirement as one terminal
completion without adding a revision; it follows a doing wait overlay when one
is present, since that overlay is the last event. The store sidecar keeps chain-hash and
CI-cleanup authority until cutover. An object wait cannot target its own item.
The reader already accepts a terminal transition carrying its proof bundle in
that same event and replays it as the archive transition plus completion pair;
it also accepts a worker-authored dropped transition as its own completion,
while an archived host chain still requires the separate completion message.
The live writer now emits inline proof for done: holder attestation validates
its evidence, and verified snapshot requires a prior live delivery binding, a
trusted snapshot projection carrying the id, code digest and verification, and a
caller-supplied trusted exact snapshot lookup confirming that id and code digest;
an embedded verification must equal the retained one exactly. When the verification
uses `source="retained_acceptance"` the writer additionally requires a
caller-supplied trusted exact-acceptance lookup returning the exact immutable receipt
for the requested receipt id, validates the complete retained receipt schema with the
store's receipt validator, checks the delivered code digest against the bound snapshot,
computes the canonical acceptance-scope digest as `verification_scope` in the
completion proof bundle while keeping that acceptance scope distinct from the item's
delivery `scope_digest`, and for schema-2 CI receipts enforces that the receipt
scope's snapshot id names the bound snapshot; any failure closes before any append.
The writer validates shape, delivery, snapshot existence/code digest, embedded
verification equality and the complete retained-acceptance receipt schema/scope/binding,
not the store's
completion-policy selection or publication authorization;
the converter still emits the separate archive completion message. The queue
catalog and its retirement
receipt accept that inline terminal event as the completion, in addition to the
archive completion message, only when replay admits it: a done transition
carries proof, a dropped transition is the live worker's own drop (or carries
proof), and a marked wait resolution is not a completion.

Store-retirement tests separately run the queue-backed consumers with the
dedicated `work-items` directory moved aside:
- terminal rows and the receipt plan/report pipeline, including
  `work_view.py --terminal-rows` and `work_receipts.py --plan`;
- the default, `--item`, advisory `--changes`, `--catalog` and
  `--catalog-summary` views;
- exact open-request result and item request views;
- wait-results, inventory-summary, global-delivery-audit, per-item delivery
  and audited-target views;
- object-wait liveness and resolution planning, and code-change resolution
  planning;
- attested completion projection; and
- ready selection for `deadline`, `object_resolved` and `code_change` waits.
Each returns the same supported result from the captured queue messages and
snapshots. This is consumer independence from the
store's current state, not source parity, completion authorization or a
runtime write path; the dedicated store stays authoritative and the host-write
dependency is unchanged. The authoritative `mizu work-items --changes` feed
remains store-backed and outside this set. The outside-fact liveness and
resolution diagnostics are already queue-only and need no store retirement
step.

## Stages

Each stage: implement the kernel part, express the affected workflow in the
example userland, switch the code paths to queues, delete the dedicated code,
keep CI green. There is no shadow or dual-write period in product code: a stage
switches authority at once together with the one-time conversion, then deletes
the dedicated code. Measure host CPU of an idle deployment and of one change
before and after the stages that touch the daemon (4 onward). The repeatable local harness is
`python3 scripts/daemon-cpu.py --report private-validation/daemon-cpu.json`; it
runs real daemon subprocesses (Unix-only), waits for an observed steady-state CPU
window, and records measurement validity in the receipt. It also records the
deployment shape and the exact source the daemons loaded (git revision, a content
digest of the daemon source, and a digest of the harness script that computed the
window), so a before/after pair is bound to the code it exercised and to one
measurement method, and only the relative comparison on one machine is
meaningful; a non-zero exit means that window was not steady state. The revision
is read from git only when the measured tree is its own worktree root; otherwise
the explicit label is used, so a git-less exported tree cannot inherit an
enclosing checkout's HEAD. To measure an earlier revision with the same harness,
set `MIZU_CPU_SOURCE_ROOT` to that tree and `MIZU_CPU_SOURCE_REVISION` to its git
label. The stage-4 before/after receipts are retained path-free in
`docs/evidence/stage4-cpu-evidence.json`. Each receipt names the git commit it
measured; a reader with a full clone recomputes that source-tree digest with the
harness recipe (`scripts/verify-stage4-cpu-evidence.py --repo <checkout>`), which is
non-circular because the commit tree is outside the record. Tracked-only mode
verifies record integrity, harness digest, shape and validity and explicitly skips
the tree checks rather than asserting them from fields in the same file; the record's
witness block carries the captured outputs and reader recipes, without worker-private IDs.

The resident daemon no longer stats its fixed watched set on a one-second cadence: it blocks on
the platform change notification (inotify, kqueue or FindFirstChangeNotification) for the same
paths and on the exact next deadline, and does nothing in between. The project root is watched
only for entry events, with event names filtered to the fingerprint set where the platform
reports them, so writes to unwatched root children cannot wake the daemon. A stop bridge is
owned once per daemon lifetime and released when the stop event is collected. This wake
coverage is established for local filesystems: a successful registration on a network mount
does not show that changes originating on another host are delivered, and no filesystem-name
blacklist can prove support. Every arming therefore emits a `native_wake_coverage` fact
naming the watched paths whose watch was accepted: local-origin changes are covered, while
remote-origin delivery is reported as unverified rather than assumed. A path whose
registration fails is reported separately as a `native_wake_unwatchable` fact;
the daemon then polls the same fixed fingerprint at its configured
`event_poll_seconds` recovery cadence. Unsupported or failed native backends use
the same degraded fallback, so an un-deadlined daemon does not remain blocked on
stop alone. Healthy native waits still do no periodic work. The matched
before/after CPU receipts for this change are retained path-free in
`docs/evidence/native-wake-cpu-evidence.json`; verify them with
`scripts/verify-stage4-cpu-evidence.py --record docs/evidence/native-wake-cpu-evidence.json --repo <checkout>`.

The stage-5 cutover that moves fixed `ci_head_state` prompt facts to an
operator observation driver was measured on the same settled shape and
harness digest before and after; both receipts report `proc-per-pid`
`steady_state_observed=true` idle medians of 0.0 s and one-change medians of
0.08 s and 0.07 s. They are retained path-free in
`docs/evidence/ci-head-state-cpu-evidence.json`; verify them with
`scripts/verify-stage4-cpu-evidence.py --record docs/evidence/ci-head-state-cpu-evidence.json --repo <checkout>`.

The same stage-5 slice also moves the opt-in prompt `ci_summary` aggregates to
a declared observation driver: the host reads one coherent poll cache and sends
only bounded failure subject/revision pairs, validated check summaries and an incompleteness
flag, the driver owns the aggregation policy, and the kernel validates the
returned facts before they reach the prompt. Wake and admission logic keeps its
own kernel-side projection; an undeclared, refusing or invalid driver leaves the
aggregate prompt key empty without inventing facts. Like the head-state driver, this
runs only while building a unit prompt and appends to a queue of readable prompt
facts that does not wake the role (kernel-side `ci_due` remains the CI
admission) and retains only the newest observation owned by the driver, so it
adds no daemon periodic work; the daemon code
and wake paths are untouched and no new CPU receipt is required for this slice.

The three stage-5 behaviour-code branch literals are removed: the CI live-ref
fallback, the empty-workspace poll target and the sync receipt's `upstream` SHA
come from `[vcs] default_branch` (empty in the kernel, `"main"` in the shipped
example config). With no default configured the kernel adds no branch, polls no
branch and reports a null `upstream`; none of these three paths hardcodes a
forge branch name. The separate legacy schema-1 lineage validator still pins
`refs/heads/main` as a declared wire-format constant; schema 2 binds to the
configured `[vcs.lineage_target]`, and that legacy format is outside this
cutover.

| Stage | Kernel work | Moves to userland | Deleted when done |
|---|---|---|---|
| 1. Queues | `mizu.kernel`: queue declarations, authenticated append, per-reader delivery facts, delayed delivery, reference lookup, retention, wake files; `queue_*` and `message_*` tools; `[queues]` configuration | — | The object store with states, transitions and requirements (`kernel/kinds.py`, `kernel/objects.py`, `kernel/events.py` as they are), `kernel_shadow.py`, `kernel_shadow_audit.py`, the `kernel-shadow` commands, `[kinds]` and role `subscribe` configuration, `objects_*` and `events_*` tools |
| 2. Proposals, decisions, questions, answers, notices | Nothing new | Queues for each, and the policy text for who writes and reads them and what a reader does | insights, insight_index, insight_tools, decision_delivery, decision_reconciliation, decision_idle, record_migration, operator_records, operator_record_index, host_records and the insight branches in shared modules |
| 3. Work items, waits, completion | Nothing new | Work as queue messages; retention preserves unresolved threads until policy retires them; a wait is either a delayed message or is reconsidered from a message referring to the awaited thing; receipt-backed CI, publication-CI and proposal-merge outcomes refer to the exact wait event and source receipt; outside-fact waits remain visible and are reconsidered when a message arrives on a declared fact queue; delayed self-messages are reminders only; completion is policy (holder judgement and an independent check) | work_items and work_item_* modules, completion_evidence and completion_* modules, ready-work projection |
| 4. Wake and scheduling | Daemon sleeps on wakes and the earliest `deliver_at`; outcome effects from configuration | Outcome names and effects per role; which queues wake each role | idle_seconds re-evaluation loop, readiness recheck cadence, event-recovery polls, CI re-wake cadence, fixed wake order in runtime/scheduling, progress outcome lists |
| 5. Drivers | Driver observations appended to configured queues; generic driver operations | Version control, CI, pull requests, publication and review as driver operations plus queues and policy; the default branch as `[vcs] default_branch`; replace the Stage-3 queue-backed CI/VCS wait-message producer without changing the wait contract | ci_* modules, the pull-request model in vcs, reviews, publication-state projection, `GO <branch>` title parsing |
| 6. Child units and the writer | Child units started asynchronously, their result appended to a queue; workspace write is a resource with one holder | Delegation and consultation as role configuration; work order, continuation and parking rules as policy | delegation/consult special cases, work_order, continuations, `workspace == "write"` behavioural branches |
| 7. Text and periphery | Unit openings and tool descriptions state facts only | Behavioural guidance in role policy files | instructional prompt text, installer source testing, smoke retention and `smoke_refs` in record schemas |

## Invariants and cutover boundary

Authentication of authors, append-only history, fail-closed validation,
bounded reads, sandbox isolation, grants, budgets and the single-holder
property of a writable workspace are kernel integrity and stay. The stage-3
target is to express lifecycle state, waits and completion as userland policy
over declared queue messages, with the kernel enforcing only integrity and
bounds. Receipt-backed CI/publication/proposal waits are part of that target,
not an exception deferred past cutover; each terminal outcome must arrive as a
message whose ref names the exact wait event and whose digest-bound payload
preserves the exact source receipt identity. The Stage-3
poller producer is temporary, reads only the queue-authoritative wait state
after cutover, and ends when Stage 5 replaces it with declared drivers. That
target is not yet the current authority: the dedicated
`Project.work_items` ledger and its lifecycle code remain in use until the
verified, approved cutover lands.

## End-state acceptance criteria

These are migration goals, not claims that all stages have landed. In particular,
stage 3 remains incomplete while the dedicated work-item ledger is authoritative,
and stage 5 remains incomplete as described above.

- An idle deployment's daemons use near-zero CPU regardless of how many
  messages are retained; they wake only on messages in queues that wake them
  and on due delayed messages (plus one bounded driver observation where the
  external system cannot notify the host).
- Stage 3 preserves `ci`, `publication_ci` and `proposal_merged` waits end to
  end: exact receipt-bound outcome messages refer to the current wait event and
  wake its holder; replacing the temporary producer in Stage 5 does not change
  this userland contract.
- Adding a queue or a role, or removing review or audit, needs configuration
  and policy text only.
- `src/mizu` contains no role type, record state or lifecycle, decision or
  answer vocabulary, forge or CI concept, or behavioural prompt text.
- A deployment using `examples/development/` behaves as today.
