# Migration to the kernel

This document records the plan for moving Mizu from a harness with a built-in
development workflow to the kernel specified in [kernel.md](kernel.md). Stage 2
is complete: the proposal, decision, question, answer, notice and receipt
machinery was deleted from `src/mizu`, and those flows are declared queues and
policy text. A stage is complete only when its dedicated code is deleted.

## Stage 3 status

Scope edits no longer constrain delivery or completion. Follow the
[stopped upgrade](operations.md#native-delivery-upgrade) before migrating
reminders. Only the development queue retains the binding-time scope digest
as audit provenance.

Native work-item deadline waits are retired. Stored deadlines are inert
history, not timers. The [offline migration](../examples/development/README.md)
replaces current deadlines with delayed messages on `<holder>_reminders`,
preserving `at` as `deliver_at` and merging wait smoke pins into the item.
A blocked item without a wait remains visible. A reminder wakes its reader
through the queue, not a work token, and never resolves the item.

Work-in-progress limits now belong to [role policy](operations.md#active-work-holds-and-review-age).
Native claims and ready reads no longer enforce a slot count. The development
queue writer applies the same holder policy to its own claims and ready view.

The dedicated ledger still owns work, other waits, completion and readiness.
Conversion, replay and the isolated `work_action` driver do not transfer that
authority. The queue examples below retain a `deadline` slice for rehearsal
only; neither `work_ready.py` nor the example writer controls native timers.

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
bindings before cutover. The rehearsal writer `work_writer.py` appends immutable seeds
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
correction. In rehearsal it can append one same-revision deadline,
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
The rehearsal writer emits inline proof for done: holder attestation validates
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
- rehearsal ready selection for `deadline`, `object_resolved` and `code_change` waits.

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
| 3. Work items, waits, completion | Nothing new | Work as queue messages; retention preserves unresolved threads until policy retires them; reconsider waits from messages referring to the awaited thing; receipt-backed CI, publication-CI and proposal-merge outcomes refer to the exact wait event and source receipt; outside-fact waits remain visible and are reconsidered when a message arrives on a declared fact queue; delayed self-messages are reminders only; completion is policy (holder judgement and an independent check) | work_items and work_item_* modules, completion_evidence and completion_* modules, ready-work projection |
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

Before removing the ledger, verify full source coverage and exact queue and
snapshot evidence for every active wait. Unsupported history remains unknown,
never proof. Cutover must preserve:

- [Operator controls](operations.md#work-item-view-read-only): paged open and
  closed inventories, changes, delivery and terminal receipt diagnostics,
  `blocked_work`, `work_order` freshness, bounded full-history integrity audit
  and repair of derived state. Keep check-job audit and repair with its owner.
  Operator reopening requires the expected revision and reason; submitting a
  [request](../examples/development/policies/messages.md#work_open_requests)
  is not success. Preserve role history access and separate reopen grants.
- `work_item_wait_resolution`: for the same eligible holder and proven wait,
  `reopen` (default) records evidence and preserves holder and scope; `manual`
  leaves the item blocked for holder action. Reads, wakes, delivery and
  acknowledgement alone never transition work.
- CI and proposal registration, dispatch coverage, observation, exact holder
  admission and result delivery, including publication supersession and
  configured strict-descendant proofs. Preserve terminal subscription filters,
  bounds, history for new subscribers and separate post-success receipts for
  selected events. Queue delivery is not acknowledgement.
- Prompt, finish, scheduling and retention consumers, including snapshot and
  publication references and live smoke pins. Later stages cannot defer a
  ledger dependency. The operator owns conversion and promotion; product
  publication and merge still require exact-digest human `GO <branch>` approval.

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
