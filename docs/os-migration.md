# Migration to the kernel

This document records the plan for moving Mizu from a harness with a built-in
development workflow to the kernel specified in [kernel.md](kernel.md). Stage 2
is complete: the proposal, decision, question, answer, notice and receipt
machinery was deleted from `src/mizu`, and those flows are declared queues and
policy text. A stage is complete only when its dedicated code is deleted.

## Stage 3 status

Stage 3 moves one concern at a time. A concern moves authority in one step:
replace the dedicated mechanism with queue facts or role policy and delete
its old paths. Operations stops writers, rewrites stored state externally
and verifies it before restart. Require exact evidence and
end-to-end checks for that concern, not parallel parity for unrelated work.
There are no dual formats or converted/adopted runtime variants.

Transferred (shipped runtime, authoritative):

- Scope: edits no longer constrain delivery or completion. Follow the
  [stopped upgrade](operations.md#work-history-queue-current-only) including reminders. Only the development queue retains the binding-time scope
  digest as audit provenance.
- Deadlines: native deadline waits are retired and current readers refuse a
  stored deadline rather than keeping it inert. Before installation, externally
  replace active deadlines with delayed messages on `<holder>_reminders`,
  preserving `at` as `deliver_at`, and clear the wait in the translated
  history. A blocked item without a wait remains visible. A reminder wakes its
  reader through the queue, not a work token, and never resolves the item.
- Work-in-progress limits: now belong to
  [role policy](operations.md#active-work-holds-and-review-age). Native
  claims and ready reads no longer enforce a slot count.
- Terminal queue notices: each native terminal (`done`/`dropped`) head fans
  out to every opt-in queue declaration (see
  [terminal work notices](configuration.md#terminal-work-notices),
  `src/mizu_development/notices.py` and the `examples/development/work_notices.toml`
  fragment). Terminal notices arrive as ordinary queue `message` input, not
  as routed work-item events; the dedicated ledger no longer owns terminal
  delivery. `work_receipts.py` builds live notices from current heads; it never imports acknowledgements.

- Doing-age review: the runtime exposes `doing_since` and `doing_age_seconds`.
  [Role policy](operations.md#active-work-holds-and-review-age) replaces the
  native stale label without changing holder authority or scheduling.

- Wait-resolution delivery: [holder queues](configuration.md#work-item-wait-resolution)
  replace progress receipts and the separate proof wake. Admission and dispatch
  ask the project to prepare queues before sampling. Project refresh binds
  `[queue_consumers.<holder queue>]` declarations to installed `work_history`
  evaluators. Grants and project subscriptions only narrow this selection;
  a delivery queue alone does not enable production. The host
  retains indexed reads, limits, validation, append and restart catch-up.

- Observer ready-set subscription: named observer roles subscribe to the
  installed `ready_set` evaluator on the declared host `work_history` queue
  (see [configuration](configuration.md#observer-ready-set-subscription)).
  Admission and dispatch evaluate only through project composition; without a
  declaration there is no ready wake. Writers never admit via ready.

- Revision persistence: the host appends seeds, transitions and retirement
  records to `work_history`. The ledger is a derived index.
  Transition validation is split by ownership:
  `lifecycle.replay_transition` checks only self-describing record facts and
  retained references (field set, immutable chain, delivery binding, waits and
  completion proof), and `lifecycle.validate_policy` applies the
  deployment-owned status machine, holder rules and reason requirements.
- Reopen: `mizu_development.work_tools.reopen` owns the challenge policy
  (capability, the `completion_evidence.reopen_roles` allowlist, reason
  validation and record construction), and the host keeps only the atomic
  write point: `QueueWorkStore.append_successor` runs the same locked CAS,
  recorded-contract replay, liveness checks and immutable
  append as every other transition. The shipped policy writes the record and
  the host appends it at that point, so no role needs driver access.

- Writer plan persistence is shipped policy as well
  (`mizu_development.work_order`): it owns the bounded `work_order` queue
  record, its CAS, run receipt and review-gated display; the kernel owns the
  queue store and keeps the shared record lock and the call sites that read
  the plan.

Wait grammar, registration, validation and readiness (transferred):

- Packaging and installation include
  `src/mizu_development` alongside `src/mizu`. The deployment loads its `waits`
  policy from the release, not a project workspace.
  `waits.KINDS` is the single kind list for the tool schema, fresh
  registration and stored validation; `waits.TOOL_HELP` describes the
  subscribed snapshot kinds. `published_waits.TABLE` remains only the
  subscription format table (`code_change` and opt-in `snapshot_identity`);
  `waits` delegates snapshot registration and witnesses to `published_waits`, with
  proof and replay using the recorded binding independently of current flags.
  The `ci`, `publication_ci` and `proposal_merged` wait implementations
  (`mizu_development.ci_waits`, `mizu_development.proposal_waits`) moved
  with the rest of the wait grammar; the kernel keeps adapter observation
  and the host mechanism they query (ancestry, author notices, delivery
  settlement, lineage) plus the work-item store.
  Object waits on work items are owned by the same shipped policy
  (`mizu_development.object_waits`): it normalizes the exact subject, checks
  dependency cycles and replays terminal proofs against the recorded revision;
  the kernel keeps only the work-item store it queries.
  Fresh waits are registered by one `waits.register` call (
  VCS polling gates, receipt/snapshot pinning, subscription check and
  object cycle check); stored waits by one `waits.stored` call (receipt,
  snapshot and history replay; retired or unsupported stored waits fail
  closed). The publication lock follows
  `waits.needs_publication_lock`, and readiness follows `waits.liveness`
  with lazy snapshots, receipt evidence, stale-identity hints and host locks.
  For each role sampled by the host, development policy checks grants, the
  manual veto, holder route and subscribed kinds. It selects candidates,
  checks advisory proof and calls the same host CAS as manual transitions.
  Under the publication and record locks, `wait_resolutions` rechecks the
  holder, subscription and proof and produces a compact result referring to the
  self-contained `wait_request`. Its reducer derives blocked and held-open revisions on
  write and replay, with the recorded timestamp and unchanged proof checks. The host still recognizes the
  proof field and applies its size bound. It supplies history, snapshots
  and ledger append. `WorkItems` delegates wait
  normalization to development policy. `waits.liveness` computes runtime readiness.

- `mizu_development.driver_config` declares the VCS, publication and evidence
  sections, their grants and workspace requirements. The host composes those
  fields into the frozen configuration and isolates unit queues from the
  observation routes returned by policy. `mizu_development.project_config`
  validates project-local VCS, CI acceptance and wait policy and binds queue
  consumers. Drivers derive the lineage target from those project settings
  rather than a separately mutable attribute on the host project.

- VCS response boundary: CI status-run/check and proposal response parsing
  (including embedded proposal check rows), exact-SHA/wait metadata filtering,
  proposal observation facts and the single status/proposal read boundary moved
  to `mizu_development.vcs_responses` over `mizu_development.vcs.invoke`
  and the kernel’s bounded JSON exchange. `mizu_development.vcs_reads` routes adapter reads and validates the remaining read operations.
  The CI/proposal polling policies and persisted poll-state merge moved with
  them (`mizu_development.ci_polling`, `vcs_proposal_poll`, `vcs_poll_state`)
  and composition imports follow those owners.

- `mizu_development.vcs_branches` owns publication adapter requests and
  acknowledgements, branch ownership and guarded retirement.
  `mizu_development.publication` owns receipts and their indexes.
- Proposal acquisition and disposition: `mizu_development.vcs_proposals`
  checks proposal identities, exact revision pins and adapter receipts.
  The host retains adapter execution and one-shot mutation evidence.

- Typed verdicts and publication readiness: `mizu_development.reviews`
  supplies the granted finish fields, binds verdicts to host identity and
  input, validates receipts and counts only selected, currently trusted
  holders. Role grants and the publication quorum are independent.

- Human publication and merge approvals: `mizu_development.vcs_approval`
  interprets the operator's `GO <branch>` message, exact tree digest and
  merge endpoints. The queue provides a bounded, non-consuming lookup of
  current messages. The action handlers still require approval before dispatch.

- CI request policy: durable workflow-attempt markers, validated outcomes,
  per-publication seek proofs, reservations, active indexes, the activity
  token, bounded scans and exact receipt lookup moved to
  `mizu_development.ci_requests`; the kernel keeps only generic locks and
  evidence reads. Exact dispatch and reconciliation use a host-only generic
  `ci_dispatch` driver, and normalized per-workflow outcomes are appended to
  its declared read-only queue as an idempotent projection. The queue never
  authorizes retries or settles waits; the development ledger remains the sole
  correctness authority. Receipt, marker, seek, activity and
  publication/workflow/attempt bindings are unchanged. One-shot delivery of
  conclusions for runs a role requested — its bounded pending identities,
  branch-moved projection and prompt schema — lives with that policy in
  `mizu_development.ci_conclusions`; the pending record path, version and
  consume-once semantics are unchanged. Cached-CI observation normalization
  remains in `mizu_development.ci_observation`; compact event publication and
  the unchanged-red re-wake interval live in `mizu_development.ci_wake`. The
  declared queue owns recipient delivery and admission, and digest-bound prompt
  facts fail closed across cache races. Poll-state filename and cache limits
  are unchanged; the per-role wake record and kernel admission path are removed.
  Restartable exact-receipt ancestry proof checkpoints and their retention walks
  likewise live in `mizu_development.ci_ancestry`; stored proof schemas and
  bindings are unchanged, while the kernel retains generic snapshot storage.
  `mizu_development.publication_retention` owns reference discovery and
  receipt retirement under the publication writer's lock. Publication and CI
  scans use one `EvidenceBounds` contract with independently configured limits.
  The configured CI acceptance-equivalence contract, provider-proof validation,
  exact publication binding and operator ingestion/reuse policy live in
  `mizu_development.ci_acceptance`. The host validates each receipt against
  its storage partition, not a producer selected by the receipt itself.
  It hashes and writes the same bounded canonical bytes and checks imported
  publication bindings under the acceptance lock before installation.

- `mizu_development.installed_tools` pairs each operation with its protocol
  and handler. The host uses the loaded deployment for historical
  reads, delegation fences, tool listings and grant-checked handlers.
  Importing the runtime does not load development policy. Configuration
  loading, CLI bootstrap and unconfigured listings select the deployment
  through `config.shipped_deployment()`: the module named by
  `MIZU_DEPLOYMENT` when set, otherwise the shipped development deployment.
  Selection fails closed on an unloadable module or one lacking the
  interface configuration loading requires. No host module imports the
  development package statically.
  Both packages use `mizu.tool_schema` constructors and host validation.
  Direct dispatch checks the same grants as transport dispatch, including
  inherited reads and the claim inside creation. The [work tool contracts](configuration.md#work-tool-contracts)
  narrow the wire shapes without changing the history queue declaration.
  The development policy classifies reads and exact creation retries as non-progress.
  Reopening also checks the role's
  capability and allowlist; ready reads check work authority and leave the
  opening signature untouched. CI request diagnostics decorate transition
  responses only. No handler is loaded from a project workspace.

- `mizu_development.work_rows` builds bounded by-ID projections and open
  and closed rows from supplied records and hold starts. It owns ordering
  keys, hold age and preview clipping. Terminal notices reuse the closed
  row. These builders read no storage. A separate decoration step in the
  same module reads exact local CI request evidence for transition replies
  and holder-matching opening rows, never calling an adapter or writing
  diagnostics. Opening and work-order review use the same bounded rows,
  shortening previews before omitting request IDs.
  `mizu_development.open_pages` owns the bounded open-page scan (top-k heap,
  cursor format, row and byte limits from `mizu_development.work_bounds`),
  assembles the blocked-work status projection and
  projects ready rows and blocked diagnostics,
  evaluating each relevant wait once and accumulating full-scan counts and
  the ready fingerprint. The blocked diagnostic reads the store's
  incrementally maintained projection, so its cost follows open work rather
  than the durable queue's history.
  Opening capture, work-order review and tool reads
  use the same display projection, validating coverage and held-pending
  counts and sampling one clock per page for idle ages. Only opening capture
  records the delivered signature. The host gathers CI hints before locking, checks
  page bounds and retains only O(limit) rows in one
  scan. Blocked diagnostics do not carry open-page cursors. `mizu_development.open_pages`
  probes one role-filtered row for presence and validates progress before
  reading the signature and total for change detection. Parked-writer
  liveness combines owned checks and blocked diagnostics. The latter may
  query reachability of pinned CI revisions; incomplete inventories can
  prove liveness but not absence.

- `mizu_development.closed_pages` owns the bounded closed-item page: its cursor
  format, status/origin/time filters, terminal ordering, overflow counts and byte
  bounds. Selection and record reads share one proved current view. If a
  selected entry cannot be read, the entire page (including totals) comes
  from one validating replay, not a mixture of revisions.

- `mizu_development.work_review` captures the same bounded open and ready
  pages for opening and fresh review. The v8 generation binds age-free rows,
  full inventory fingerprints, goal, queues, wait events and configured CI
  aggregates. Opening uses dispatch pins and caches the display even on hash
  failure; fresh review reads live equivalents without marking delivery.
  Roles without `work_order` skip the order fingerprint and hash. The host
  retains record persistence and revision checks. Under the record lock,
  `work_review.plan_eligible` checks holder visibility and local wait evidence.

- `mizu_development.finish_protocol` describes the configured effects,
  parking and handoff rules and checks the declared handoff and review before
  sealing. The host validates the wire schema, check ownership, acknowledgements
  and writer verification, then pins the effective outcome even under a bound.
  `mizu_development.finish` records the pending author notice count and bounded
  writer inventory through `mizu_development.progress`. Only a writer without
  a seal observation falls back to a one-row probe; an unknown inventory is
  not retried. Observers keep the opening ready-set signature, while a
  complete empty writer page resets it. The policy validates the handoff parent between
  the author queue and inventory reads. The host computes generic progress signals;
  the codec validates stored records (schemas 1–9). `Project.status()` uses
  the policy’s snapshot-only idle diagnostic.

The deployment can subscribe holders independently without removing their
receipt routes. The consumer implementation is still release-linked, not
replaceable by configuration.

Work creation, successors and completion evidence (transferred):

- `mizu_development.creation` derives actor-scoped IDs, builds direct seeds
  and validates direct and imported creation records. Exact retries use the
  original timestamp and return the stored record after host history replay.
  Seed origins are opaque strings or null; stored JSON-object origins are
  refused until converted offline. Imported blocked seeds remain readable.

- `mizu_development.lifecycle` owns the status vocabulary (kernel wait,
  retention, admission and request code reads its holding and terminal sets
  instead of repeating status literals), manual holder rules, successor format
  and transition replay. Manual changes, automatic
  wait resolutions and audited completion challenges share one record builder.
  Exhaustion retirement binds the normalized drop request to the full chain;
  replay supplies one bounded terminal projection without advancing the revision.
  The blocked-work guard matches pre-lock CI hints against the locked wait;
  replay checks the recorded transition, not current liveness.

- `mizu_development.driver_config` composes per-role wait policy, work tools
  and completion settings. Tool configuration checks the exact history schema
  and derives result queue requirements from parsed grants and declared routes.
  `mizu_development.completion` parses the rules and applies the actor's
  contract only to new requests. Restore and live reads share the same
  history replay settings. Native `done` history requires a bounded `completion_policy` ID
  plus `completion_evidence` and `completion_rule` (each object or explicit null;
  a null rule denotes unknown history). Replay checks attached proofs
  against immutable snapshots and receipts independently of the label,
  without requiring or inventing a prior binding. Before installing, follow the
  [work-history rewrite contract](operations.md#work-history-queue-current-only).
- `mizu_development.notices` selects eligible terminal and held resolution
  heads, validates routes and builds bodies for live changes. The host
  binds queue identities, validates bodies and enforces exact source references
  and acknowledgements. `mizu_development.work_notices` owns live intent recovery,
  publication and withdrawal. Unrelated transitions skip notice planning.
- `mizu_development.work_history.WorkItems` retains history replay and reads; `QueueWorkStore` owns the
  write point, retaining locking, CAS, pre-lock CI queries, and CI
  cleanup. The host supplies snapshot and receipt reads, retention and
  effective verification callbacks.
  The shipped policy is release-linked, not loaded from a managed workspace.

### Write-path cutover: from store CAS to queue facts

A transition is already one immutable message on the `work_history` queue, and
the item index is a derived domain of that source (`Ledger.rebuild("items")`
discards it and rebuilds from the records under the record lock).
`QueueWorkStore._transition_cas` is the shared host write point - manual
transitions, wait resolutions and exhaustion retirement all reach it: the
shipped development policy builds the record, and the host re-reads the head,
enforces the exact revision CAS, replays the recorded contract, checks
liveness, and appends. So what the store still owns is serialization
and lost-race reporting, not durability.

Mapping each store step onto queue facts:

1. Head read: `_current_hold` reads the derived head under the record lock.
   With the queue authoritative it is a read of each item's latest message;
   the index stays as a cache.
2. Revision fence: the append already carries `_expected_ref` (queue, body
   digest, refs digest) and `_expected_tail` (queue, predecessor id), and the
   kernel enforces both under the append lock
   ([conditional append guards](kernel.md#internal-conditional-append-guards)).
   History IDs are item-and-ordinal derived, so the predecessor tail is the
   observed head revision. `ExpectedReferenceUnavailable` is already a
   `Denied`, so a lost race surfaces as the current stale-CAS denial.
3. Lost race: the loser appends nothing and keeps returning the current
   denial, including CI delivery retirement replay on a stale CAS.
4. Validation: `lifecycle` replay and policy checks run in the userland before
   the append; the host keeps only integrity, chain, reference and size checks.
5. Publication and receipts: terminal notices and work receipts stay in the
   same committing block as the append so they remain end to end.

Cutover order and verification: head and history reads already come from the
queue (history through `_history_get`, the index from `history_inventory`), so
the audit comparing indexed rows with a queue replay is
`QueueWorkStore.audit(repair=True)`. The record lock is kept: `Ledger.write`
documents that the caller holds it and replays pending intents from the records
under locked use, so dropping it from the transition path would weaken the
index's crash-consistency rather than remove redundant code. The
one-winner/no-partial-append contract is already pinned by
`test_concurrent_same_revision_has_one_winner`. The shipped development
policy produces every record - creation, reopening and every non-retirement
transition, blocked, completion and wait registration included - and the host
applies the shipped wait and completion policy at the single write point, so
no role needs driver access. Retirement at the revision ceiling stays native.
The write point
has moved to the queue-backed adapter
(`mizu_development.work_queue_store.QueueWorkStore`), the native writer is
deleted, and the history reader moved with it to
`mizu_development.work_history`; `src/mizu/work_items.py` is deleted.
Completion rules (`mizu_development.completion`), every wait
implementation and the readiness projections have moved the same way;
no dedicated work-item policy remains in `src/mizu` beyond generic
mechanism, configuration parsing, and the host calls that sample the
development policy.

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

`work_current_view` is derived state for the store adapter: it holds the
replayed current rows at one exact `work_history` position, serves them only
while the queue head equals that position, advances by folding the messages
appended since, and otherwise defers to the validating replay. The derived
`work-view.json` cache (schema 7) advances closed membership only from a
verified prior set plus committed transitions. An incompatible cache or
membership mismatch requires replay, not conversion.
There is no native work import or runtime dual-write. `Project.work_items`
remains authoritative.

## Stages

Each stage: implement the kernel part, express the affected workflow in the
example userland, switch the code paths to queues, delete the dedicated code,
keep CI green. Measure host CPU of an idle deployment and of one change
before and after the stages that touch the daemon (4 onward). The repeatable local harness is
`python3 scripts/daemon-cpu.py --report private-validation/daemon-cpu.json`; it
runs real daemon subprocesses (Unix-only), waits for an observed steady-state CPU
window, and records measurement validity in the receipt. It also records the
deployment shape and the exact source the daemons loaded (git revision, a content
digest of all Python files under `src` (including development policy), and a digest of the harness script that computed the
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
checks both receipts against the pinned measurement script digest, verifies
record integrity, shape and validity and explicitly skips
the tree checks rather than asserting them from fields in the same file; the record's
witness block carries the captured outputs and reader recipes, without worker-private IDs.

The three archived comparisons used the script at each pair's after revision,
verified from Git with `--repo`. Their source digests cover only `src/mizu`,
not the separate development package. New measurements hash sorted POSIX paths
relative to `src`, each followed by NUL, file bytes and NUL (SHA-256).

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

### Stage 5: driver boundary

The host composes the shipped development drivers. It owns the bounded
exchange, locks, durable writes, receipt identity and replay. The drivers
interpret external evidence, select the observation queues and decide which
acknowledgements need additional settlement. In particular, the host replays
frozen message selections without naming the result queue. The development
driver retires exact wait results and uses the ordinary acknowledgement
append for other queues. Review verdicts and receipt metadata also belong to
the driver; the snapshot store seals the resulting record without interpreting
it. A reviewer must match the receipt author, and author notification follows
successful settlement and cursor installation.

The cutover that moves fixed `ci_head_state` prompt facts to an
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
returned facts before they reach the prompt. An undeclared, refusing or invalid
driver leaves the aggregate prompt key empty without inventing facts. Like the
head-state driver, this
runs only while building a unit prompt and appends to a queue of readable prompt
facts that does not wake the role. Separately, cached CI wake events now use an
explicit host-written `ci_wake_queue`: the poller persists the cache first,
then appends a bounded digest/snapshot event that replaces the previous
projection. Generic queue facts alone admit the role; receipt-pinned CI waits
remain on their existing route. The new queue adds no polling cadence or idle
work, and existing private configs need an explicit declaration because
`mizu configure` does not overwrite them.

Receipt-backed CI status and proposal polling now use an explicit `[vcs].wait_driver`
host-only action driver. It receives the validated status/proposal request
shape, and `mizu_development.vcs_responses` remains the sole response parser;
there is no fallback to the direct VCS transport for those wait reads. The host
validates source evidence against exact native `work_history` waits and mirrors
current results into the declared `work_wait_results` queue; `engine_dispatch`
does not expose legacy SharedRecords CI/proposal manifests as a worker route.
Source acknowledgements follow verified result insertion or a validated proof
that the wait was superseded. The queue's exact wait/result and acknowledgement
contract is active and must remain unchanged across later driver work.

The three stage-5 behaviour-code branch literals are removed: the CI live-ref
fallback, the empty-workspace poll target and the sync receipt's `upstream` SHA
come from `[vcs] default_branch` (empty in the kernel, `"main"` in the shipped
example config). With no default configured the kernel adds no branch, polls no
branch and reports a null `upstream`; none of these three paths hardcodes a
forge branch name. Schema-1 lineage remains an external adapter protocol
whose unconfigured observation is restricted to the declared `origin` /
`refs/heads/main` values; it is validated only transiently. Durable lineage
facts accept schema 2 bound to the configured `[vcs.lineage_target]`, and
schema-1 data is not accepted as stored evidence.

The whole-source comparison used archived trees `30e1cbaf` and `0f77df2e`
(the driver checkpoint before the acknowledgement routing cleanup), both
with the latter's `scripts/daemon-cpu.py --settled --projects 2 --messages 50
--window 2 --repeats 3`. Linux per-PID sampling observed steady state in
all windows. Idle CPU was below sampling resolution throughout. One-change
CPU samples were 0.09, 0.06, 0.06 seconds before and 0.07, 0.03, 0.01 after.
The ranges overlap; these short synthetic runs do not establish a speedup
or measure remote polling latency.

### Stage 6: child execution and writer policy

The [development example](../examples/development/README.md) uses one
`mizu_child` request. The caller grants and the target's `child_modes`
select isolated snapshot reads or a live workspace loan. The optional
asynchronous loan requires `delegate_join` and restricts the target to
observation and explicit file editing, without command execution. The
[reservation](child-authority.md) fences parent workspace access until
handback. Only the owner can join by job ID. The caller's optional
[child queue](kernel.md#unit-observations) receives a best-effort result,
not authority to resume writing. A missed message cannot strand the loan.
Before upgrading, [convert retained child references](operations.md#offline-child-evidence-conversion).

`mizu_development` interprets work orders, handoffs and parking. Work
transition authority, not workspace access, identifies work managers.
Publisher-specific policy still checks the author's ready inventory and
handoff on the published snapshot. The host keeps pending-unit identity
and start evidence: a required successor is committed with its source
publication, not by a separate queue append that could be lost after a crash.

Archived trees `30b73872` and `1bdd7296` ran with the latter's
`scripts/daemon-cpu.py --settled --projects 2 --messages 50 --window 2 --repeats 3`.
Linux per-PID sampling reached steady state in every window. Idle CPU was
below resolution throughout. One-change samples in CPU seconds were
0.07, 0.02, 0.05 before and 0.10, 0.04, 0.05 after (both medians 0.05).
This measures daemon wake cost, not child execution or time parked with work due.

### Stage 7: text and periphery

The host reports the effective grant, recorded activity and seal state on
recovery. Role policy supplies the response strategy. The deployment supplies
compaction guidance and the fixed prompts for recovery and live smoke probes
in `mizu_development.prompt_text`; probe grants and evidence checks stay in
the host. Installation checks the
staged adapter contract without running the source suite. Live probes return
results to the operator; neither role execution nor work records manage probe
storage. [Transfer retained evidence](operations.md#live-smoke-evidence)
before upgrading, including the inventory of live pins.

We ran the Stage 6 daemon command above on archived trees `e13a3b7d` and
`3c0dd7fe` using the latter's script, then repeated in reverse order because
the first pair's one-change median rose. Linux per-PID samples reached steady
state in all windows; idle CPU was below resolution throughout.

| One notice, CPU seconds | Before | After |
|---|---|---|
| Before first | 0.10, 0.03, 0.02 | 0.09, 0.07, 0.07 |
| After first | 0.10, 0.04, 0.06 | 0.05, 0.05, 0.02 |

The pooled median rose from 0.05 to 0.06 seconds, but the direction reversed
between runs. This small comparison does not establish a consistent change
in wake cost or measure provider requests or probe cleanup.

The same settled command on the current tree (`de9068d1`, Linux per-PID,
2 projects, 50 retained messages, 2 s windows, 3 repeats) observed steady
state in every scenario: idle samples were 0.00 CPU seconds in all repeats
and one-change samples were 0.06, 0.04, 0.04 (median 0.04). Idle daemon cost
remains below timer resolution at this scale.

### Stage boundaries

| Stage | Kernel work | Moves to userland | Deleted when done |
|---|---|---|---|
| 1. Queues | `mizu.kernel`: queue declarations, authenticated append, per-reader delivery facts, delayed delivery, reference lookup, retention, wake files; `queue_*` and `message_*` tools; `[queues]` configuration | — | The object store with states, transitions and requirements (`kernel/kinds.py`, `kernel/objects.py`, `kernel/events.py` as they are), `kernel_shadow.py`, `kernel_shadow_audit.py`, the `kernel-shadow` commands, `[kinds]` and role `subscribe` configuration, `objects_*` and `events_*` tools |
| 2. Proposals, decisions, questions, answers, notices | Nothing new | Queues for each, and the policy text for who writes and reads them and what a reader does | insights, insight_index, insight_tools, decision_delivery, decision_reconciliation, decision_idle, record_migration, operator_records, operator_record_index, host_records and the insight branches in shared modules |
| 3. Work items, waits, completion | Nothing new | Work as queue messages; retention preserves unresolved threads until policy retires them; reconsider waits from messages referring to the awaited thing; receipt-backed CI, publication-CI and proposal-merge outcomes refer to the exact wait event and source receipt; retired stored waits are converted offline; delayed self-messages are reminders only; completion is policy (holder judgement and an independent check) | work_items and work_item_* modules, native completion integration, ready-work projection |
| 4. Wake and scheduling | Daemon sleeps on wakes and the earliest `deliver_at`; bounded additive wake rules evaluate recorded queue thresholds/ages, elapsed time and event kinds | Rule conditions and outcome effects per role; which queues and event kinds wake each role | `idle_seconds` re-evaluation, readiness cadence, fixed wake order and progress outcome lists. The cached-CI re-wake interval remains declared producer policy; native daemon, interval/calendar, event-batch and event-poll settings remain explicit service scheduling/recovery policy. |
| 5. Drivers | Driver observations appended to configured queues; generic queue messages supply admission | Version control, CI, pull requests, publication and review as driver operations plus queues and policy; cached-CI change/re-wake events through a declared `ci_wake_queue`; the default branch as `[vcs] default_branch`; preserve the active exact `work_wait_results` route across remaining driver cutovers | ci_* modules, the pull-request model in vcs, reviews, publication-state projection, fixed CI admission facts |
| 6. Child units and the writer | Child units started asynchronously, their result appended to a queue; workspace write is a resource with one holder | Delegation and consultation as role configuration; work order, continuation and parking rules as policy | delegation/consult special cases, continuations, `workspace == "write"` behavioural branches |
| 7. Text and periphery | Unit openings and tool descriptions state facts only | Behavioural guidance in role policy files | instructional prompt text, installer source testing, smoke retention and `smoke_refs` in record schemas |

## Invariants and cutover boundary

Authentication of authors, append-only history, fail-closed validation,
bounded reads, sandbox isolation, grants, budgets and the single-holder
property of a writable workspace are kernel integrity and stay. Stage 3 is
complete: work-item lifecycle, waits, completion and readiness are expressed
through native `work_history` and development-userland policy, with no
work-item policy modules left in `src/mizu`. Receipt-backed
CI/publication/proposal waits keep their exact contract: each result refers to
one exact native wait event and preserves its source evidence; the host mirror
writes the declared until-ack result queue and the worker acknowledges through
`finish.ack_events`. CI/proposal source evidence and polling remain in
development-userland modules, so later driver cutovers must preserve the exact
queue handoff. Stage 4's
`wake_rules` are additive fact gates. Native daemon, interval/calendar,
event-batch and event-poll settings remain separate service scheduling and
recovery policy, preserving their current cross-platform timing.

Unsupported history remains unknown, never proof. Each cutover must preserve:

- [Operator controls](operations.md#work-item-view-read-only): paged open and
  closed inventories, changes, delivery and terminal receipt diagnostics,
  `blocked_work`, `work_order` freshness, bounded full-history integrity audit
  and repair of derived state. Keep check-job audit and repair with its owner.
  `mizu work-items open` requires the expected revision and reason.
  Preserve role history access and separate reopen grants.
- `work_item_wait_resolution`: for an eligible holder and selected, proven wait,
  `reopen` (default) records evidence and preserves holder and scope; `manual`
  leaves the item blocked for holder action. A TOML list of unique assigned
  roles selects `reopen` holders independently (`[]` is all `manual`); others
  stay `manual` without losing their receipt routes. Reads, wakes, delivery and
  acknowledgement alone never transition work. The project’s
  `published_content_change` subscription (omitted defaults to all true) and
  the opt-in `published_snapshot_identity_change` subscription (omitted
  defaults to all false) control registration, automatic reopening and
  sole-writer actionability, never the meaning of a stored wait or proof.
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

These are migration goals, not claims that all stages have landed. The driver
cutover does not cover child units, writer policy or prompt text. Stage 4 provides
additive rules over recorded facts while retaining native schedule and recovery
settings as a distinct service concern, rather than adding a second recurring
calendar/timer grammar.

- An idle deployment's daemons use near-zero CPU regardless of how many
  messages are retained; they wake only on messages in queues that wake them
  and on due delayed messages (plus one bounded driver observation where the
  external system cannot notify the host).
- Stage 3 preserves `ci`, `publication_ci` and `proposal_merged` waits end to
  end: the host validates source evidence against an exact native wait, writes
  the result to `work_wait_results`, and wakes its holder. The worker validates
  the current wait and explicitly acknowledges handled results; later driver
  cutovers do not change this userland contract.
- Adding a queue or a role, or removing review or audit, needs configuration
  and policy text only.
- `src/mizu` contains no role type, record state or lifecycle, decision or
  answer vocabulary, forge or CI concept, or behavioural prompt text.
- A deployment using `examples/development/` behaves as today.

The kernel does not import development policy. Host configuration defines
only host grants and settings; loading a project composes the development
schema, including its child grant classifications. Unclassified grants do
not pass to children.

The deployment can declare fixed project-relative `DAEMON_WATCHED_FILES`
accumulated alongside host inputs and `DAEMON_WATCHED_DIRS` for directory
hints. Both default to empty. Native watches follow missing parents as they
appear; the fingerprint checks only the declared targets, not their contents.

The vocabulary part of these criteria is met in the host: `src/mizu` names
no development role, queue or record lifecycle, and workflow concepts (work
orders, CI waits, proposals, publication review) live in `mizu_development`
behind deployment hooks. Host hook names such as publication matching and
parking resolution are extension points, not workflow implementations.
Deployment selection remains operator configuration (`MIZU_DEPLOYMENT`,
defaulting to the shipped development deployment). What remains open on the
umbrella item is assembling the acceptance evidence listed above, not
further vocabulary removal.
