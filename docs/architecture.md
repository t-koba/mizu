# Architecture

## Boundary first

Mizu separates the control plane, the model process, the execution sandbox and
published evidence.

Mechanism provides capability without prescribing behavior; policy defines
intent and decisions. Keep mechanism minimal (KISS) and avoid embedding
behavioral constraints, heuristics, or assumptions into code. Ask whether a
change provides a capability or enforces a behavior; behavioral rules belong in
operator policy, not mechanism.

A read-only baseline of the static bytes each role unit carries before task
content is in [harness-overhead.md](harness-overhead.md).

Mizu is an operating system for model roles. The kernel ([kernel.md](kernel.md))
provides units, scheduling, declared message queues, accounting, drivers and
tools; it names no role, queue, message kind, state or workflow and keeps no
record state. Roles, what each queue carries and what a reader does with it,
what completion or publication requires, and what models are told are
deployment configuration and policy. [os-migration.md](os-migration.md) records
completed and pending migration stages. The proposal, decision, question,
answer, notice and receipt flows now use declared queues and policy text. The dedicated work-item ledger (reader
`mizu_development/work_history.py`, writes owned by
`mizu_development/work_queue_store.py`), the wait implementations (`waits`,
`published_waits`, `object_waits`, `proposal_waits`, `ci_waits`), the durable
CI request ledger (`mizu_development/ci_requests.py`), the VCS status/proposal
response boundary and CI/proposal polling, completion rules and readiness
projection all live in `src/mizu_development`; `src/mizu`
keeps generic mechanism (queues, locks, snapshots, shared records, acceptance
receipts) and configuration parsing. A
Markdown policy explains which work to choose; it cannot grant capabilities or
change limits. For queue openings, the host passes bounded message rows to the
optional deployment `message_opening_projection` hook; the development deployment
adds reply and exact-origin work facts there, while deployments without the hook
receive unmodified queue rows.

The trusted computing base consists of the host OS kernel, the operator account,
Python, the Mizu release, Node/Pi/CLIs and their installed dependencies, the
container runtime (Podman/Docker), and selected container images. Provider
responses, repositories, search results, experiments, and proposals are untrusted
inputs. The trusted host adapter never executes model-provided host commands.

## Components

| Module | Responsibility | Does not decide |
|---|---|---|
| `config.py` | Strict typed TOML, grants, limits, profile resolution | Project priorities |
| `drivers.py` | Engine routing by profile, shared logical admission | Model/provider selection |
| `runtime.py` | Slot/admission primitives, `Context` and `Engine` composition, delegation/deadline/seal/checkpoint gates, capability validation, tool accounting and dispatch; runtime re-exports extracted helpers | Which algorithm is best |
| `context_protocol.py` | Host-owned `Context` bridge operations (request/usage/steer handshakes, engine-tool identities and request admission), their narrow state inputs, and deferred-fault classification; runtime composes the inputs and re-exports the fault helpers | Which operation is a model capability, or which faults count toward the brake |
| `daemon_runtime.py` | Resident daemon loop and wake scheduling | Driver-specific deadlines and event policy |
| `mizu_development/vcs_poll.py` | Per-project poll lock, shared cache, result mirroring and deadlines. Clock rollback makes polls due; unreadable state retries at the configured interval. | Role admission |
| `unit_finish.py` | Generic unit finish validation, acknowledgement selection and writer handoff; work facts compose through the installed policy | Which work is ready, which events were delivered, or which finish outcome is desirable |
| `mizu_development/finish.py` | Work-specific finish observations and idle diagnostic built on the progress codec: ready existence, ready-set signature, bounded finish inventory, pending author notice count | Generic snapshot integrity or progress validation |
| `mizu_development/progress.py` | Work progress codec: schemas 8 and 12 validation, ready-inventory fact, projection, next-step handoff and no-progress admission/recovery | Generic snapshot integrity, live readiness, or finish observation |
| `engine_admission.py` | Fresh Engine authority, budget and disk guards plus FIFO dispatch lock admission | Which role should run, request priority, or configured limit values |
| `engine_delegation.py` | Caller-authoritative child-role and delegation-request resolution and reservation using the same child grant checks as configuration loading | Which role to delegate to, request authority details, or retry/scheduling policy |
| `engine_collaboration.py` | Consultation and one-shot delegation child execution: caller-fenced snapshots, ephemeral child runs and result records, mixed back into `Engine` | Which roles answer, which task is delegated, or retry/scheduling policy |
| `delegation_async.py` | Opt-in single-child in-process delegation start/join over the durable job ledger, with live teardown proof and no external runner | Fan-out, external runner or restart relaunch |
| `context_driver.py` | Context exec-session, driver-checkpoint seal lifecycle, and cancellation/wake state, mixed back into `Context` | Whether work is ready, which events arrived, or any dispatch/scheduling policy |
| `context_lifecycle.py` | Context wall/request deadlines, wrap-up bounds, drain refusal and activity/CI accounting, mixed back into `Context`; runtime re-exports `WRAP_UP_OPS` | When a bound is reached, which wrap-up outcome is desirable, or activity/scheduling policy |
| `engine_execution.py` | Driver resolution, one-turn dispatch, safe-point checkpoint sealing and bounded execution, mixed back into `Engine` | Which profile or model runs, when to yield, or dispatch scheduling policy |
| `engine_run.py` | Whole-run `Engine` orchestration: maintenance and probe service, slot admission, prompt projection, the sealed model turn and durable result/health records, mixed back into `Engine`; runtime re-exports its helpers | Which role runs, request priority, or configured limit values |
| `mizu_development/work_rows.py` | Open and closed fields, ordering keys, hold age, bounded projections and previews shared with prompts and terminal notices | Storage reads or notice routing |
| `mizu_development/open_pages.py` | The bounded open-page scan and cursor, ready and blocked selections, ready display and ages shared by opening, work-order review and tool reads; `work_bounds` owns the shared page limits | Recording delivery or choosing work |
| `unit_prompts.py` | Host unit-prompt envelope, resumed-session delta and bounded host-owned display projections; passes queue rows to an optional deployment message projection | Session selection/rotation/recovery, admission, scheduling, or lifecycle policy |
| `workspace_reads.py` | Role-scoped workspace file listing, paged reads, and snapshot diff projections, including the configured virtual namespace | Role grants, workspace write policy, or publication semantics |
| `evidence_records.py` | Exact role-bound retained-evidence reads and durable per-invocation/mutation evidence records | Adapter retries, reconciliation, or evidence truth |
| `run_health.py` | Role-health failure/streak bookkeeping and capture-cause persistence; runtime re-exports its helpers | Terminal outcome classification, recovery/rotation, or successful-run lifecycle decisions |
| `mizu_development/ci_observation.py` | Read-only cached-CI failure and aggregate projection plus wake-branch normalization (bounded, never raises) | Polling, queue admission, session lifecycle |
| `mizu_development/ci_wake.py` | Compact host-authored queue event publication, digest-bound prompt projection, and unchanged-red interval policy | CI cache authority, generic recipient delivery/admission, session lifecycle |
| `mizu_development/ci_acceptance.py` | Configured CI equivalence, exact provider evidence validation, retained acceptance selection and operator ingestion | Generic acceptance storage and check execution |
| `mizu_development/ci_ancestry.py` | Restartable bounded ancestry proofs, exact receipt-pinned CI wait verification, and proof-retention walks | Snapshot storage and generic ancestry evidence |
| `mizu_development/ci_conclusions.py` | Per-role bounded record of requested CI runs, one-shot conclusion delivery facts and their prompt schema (never raises) | Request identity, polling, wake policy, admission, dispatch |
| `mizu_development/publication.py`, `publication_cli.py` | Publication intents, dispatch markers, receipts, branch evidence and operator commands including CI acceptance | Remote dispatch, approval policy or snapshot creation |
| `mizu_development/vcs_settings.py` | VCS driver and queue bindings, branch selection, artifact and cache bounds shared by configuration and runtime | Adapter calls and poll state |
| `mizu_development/vcs_poll_policy.py` | Pure generic VCS timeout caps, cadence, settings capping, and due calculations | Poll orchestration, adapter calls, cache/wake state, admission, dispatch, session lifecycle |
| `mizu_development/vcs_proposal_poll.py` | One-page opted-in VCS proposal polling, cursor validation, and proposal recording over `vcs_responses` | Shared poll-state persistence, coordinator error conversion, admission, dispatch, session lifecycle |
| `mizu_development/vcs_upstream_poll.py` | Upstream ref fetch/injection and due periodic fetch events, with capped adapter settings | Sync grant checks, shared poll-state persistence, daemon orchestration, admission, dispatch, session lifecycle |
| `mizu_development/vcs_poll_state.py` | Bounded fail-safe merge of persisted VCS poll timestamps, cursors and CI caches | Adapter calls, evidence writes, admission, dispatch, session lifecycle |
| `mizu_development/lineage.py` | Project promotion target, adapter lineage validation, receipt binding and readiness; malformed target settings prevent collection | Publication authority and receipt storage |
| `mizu_development/vcs.py` | Adapter invocation over kernel JSON exchange, shared branch and ref validation, virtual upstream store | Workspace grants, process isolation |
| `mizu_development/vcs_responses.py` | Development-owned CI status-run/check and proposal response schemas, exact-SHA/wait metadata filtering, lineage observation, proposal facts and the single status/proposal read boundary over `mizu_development.vcs.invoke` | Generic VCS transport, non-status/proposal reads, publication authority |
| `mizu_development/ci_polling.py` | CI branch polling, its configured branch budget, and CI notification-cache merge/prune helpers over `vcs_responses` | Poll coordination, shared poll-state persistence, daemon orchestration, cache projections, queue-event publication, admission, dispatch, session lifecycle |
| `mizu_development/ci_requests.py` | Durable CI workflow-attempt markers, validated outcomes, seek proofs/reservations/activity token and bounded local scans at exact publications | Which workflows to request, provider transport or CI wait/acceptance policy |
| `pi.py`, `adapters/pi/` | Version-specific RPC and session transport | Model selection policy |
| `codex.py`, `claude.py` | Trusted CLI argv, isolated per-run config, event parsing | Research quality, host-tool absence |
| `mcp_loop.py` | Shared LF-framed JSON-RPC stdio loop for MCP servers | Tool semantics or protocol extensions |
| `mcp_proxy.py` | stdio MCP-to-bridge proxy with no authority of its own | Tool semantics |
| `protocol.py`, `tool_schema.py` | Shared schema constructors, ordered tool composition and strict parameter validation; `mizu_development.work_protocol` supplies work schemas, manuals, grant mappings and configured narrowings | Tool implementation semantics |
| `sandbox.py`, `process.py` | Bounded execution, termination, cleanup | Experiment usefulness |
| `snapshot.py` | Content objects, immutable manifests, published pointer | Semantic correctness |
| `shared_records.py` | Bounded canonical host source records, exact role/record/digest receipts and manifest-scoped paged reads | Source eligibility, route policy or lifecycle |
| `mizu_development/publisher.py` | Declared publisher-outcome validation and host-only exact-snapshot record route | Publisher observation, generic record storage, work-item lifecycle or completion |
| `mizu_development/work_cli.py` | Operator inventory, change pages, wait-result inspection, maintenance and explicit reopen; commands own and close their project handles | Ledger mutation policy or scheduling |
| `mizu_development/work_history.py` | Durable `queues/work_history` replay and reader validation, ledger-indexed reads and bounded by-ID history (writes owned by `mizu_development/work_queue_store.py`) | Work-item scheduling and policy |
| `mizu_development/ci_waits.py` | Snapshot- and receipt-pinned `ci`/`publication_ci` evidence, direct publication notices and bounded terminal-CI source observations | CI polling or publication itself (status observation uses `vcs_responses`) |
| `mizu_development/proposal_waits.py` | Exact `proposal_merged` wait evidence and bounded host source observations from complete merge inventories | Proposal polling (host) or deciding what a merge means |
| `mizu_development/work_wait_results.py` | Validates direct receipt-backed publication notices and SharedRecords-backed CI, publisher-outcome and proposal observations against exact native work history, writes the until-ack result queue, and validates holder acknowledgements | Polling provider status, assigning work, or changing item state |
| `mizu_development/work_changes.py` | Bounded coalesced change-feed page over the item index, with cursor, envelope and byte limits | Which records changed, or when a consumer should poll |
| `mizu_development/work_review.py` | Bounded opening capture and work-order generation shared with fresh review | Plan persistence or locked writes |
| `mizu_development/work_order.py` | Writer's bounded CAS plan on the declared queue, run receipt, and review-gated display only | Item status/scope/evidence, scheduling, admission, or priority |
| `web.py` | Allowed retrieval, policy-bounded protocol observation, and external source receipts | Scientific truth |
| `materialize.py` | Generic offline-input adapter (spec in, digest-bound content out) plus retained-receipt apply validation (spec/result output equality, digest, path safety) | Ecosystem resolution, cache policy |
| `editor.py` | Snapshot export and read/propose MCP | Code editing |
| `report.py` | Escaped static artifact (Markdown + evidence) with atomic latest pointer | Presentation, retention policy |
| `services.py` | Render OS service definitions (systemd / launchd / Task Scheduler) | Implicitly start or arm |
| `mizu_development/publication_retention.py` | Receipt retirement and snapshot roots from work history, live publication waits and resolved ancestry proofs | Snapshot deletion and backup |
| `storage.py` | Paused backup, bounded restore, conservative pruning | Evidence retention policy |
| `budget.py` | Shared day request budget (configured timezone) and retention reaping | Monetary spending caps |
| `usage.py` | Aggregated token usage facts from completed run records | Billing rates or currency pricing |
| `doctor.py` | Platform, runtime, isolation, and budget health checks | Autonomous repair or bypasses |

There is no long-lived daemon listening for work. Each run opens a short-lived
private bridge channel — a Unix socket where the platform serves one,
otherwise a loopback TCP socket carrying the same per-run token — connecting
each extension to its work unit. Files are the inter-process handoff.
JSON is the machine format; Markdown is the human policy/report format.

[Shared records](shared-records.md) retain validated host source evidence for CI,
proposal and publisher observations. The development runtime mirrors eligible
receipt-backed wait results into the declared `work_wait_results` queue,
including direct publication notices; the
configured recipient acknowledges those queue messages through the exact `finish.ack_events`
settlement path. Questions (with answers in the same threads), notices, proposals,
work and receipt-backed wait results are declared queues; their routing, wake
rules and meaning are configuration and role policy, not a runtime authority
marker or adapter.

## Work-unit transaction

1. Check arm/pause state, shared request budget, free disk, and role eligibility.
2. Acquire role lock; writers also acquire the workspace lock. Acquire a bounded
   global execution slot. Import any Editor proposals into private storage.
3. Capture the published snapshot, goal digest, current wake generation, and
   inbox generation. Observers get a materialized immutable code view.
4. For command-capable real runs, check container runtime prerequisites and clean
   up leftover labelled containers. Record the run and active marker.
5. Launch the managed Pi SDK, Codex app-server or official Claude SDK adapter.
   Native options and hash-verified local resources come from the selected
   profile. Host command tools cannot bypass the OCI bridge.
6. Require the bridge handshake/MCP connection before sending input. Pi and
   Codex verify the configured model/provider during startup. Grants apply to
   every Mizu operation; extra native tools require `engine_tools`.
7. `finish` seals the work unit. Pi additionally requires `agent_settled`,
   Codex requires successful `turn/completed`, and Claude checks terminal_reason.
   A writable role's finish first checks that the workspace can be captured:
   a file above the byte limit, a total above the snapshot bound or a file
   count above the bound refuses the finish and names the offending path and
   size, so the writer can remove or ignore it and finish again in the same
   unit instead of losing the unit to an unnamed publication failure.
8. A writer captures actual files again. Verification is retained as passing
   only when it applies to exactly the captured code. Write a prepared result,
   publish the immutable snapshot pointer, then finalize the run record.
9. Remove active state and reproducible observer input; dispose processes and
   containers. Evidence and model sessions are retained.

Every capture bound names what tripped it: the offending path with its size
against the per-file limit, the running total against the snapshot byte bound,
or the file count against the count bound. The refusal reaches the run record,
the health record and the pause reason, and the next unit of that role reads
the cause from its context, so one stray file no longer costs repeated units
and a silent pause. The recorded cause is the one that still applies: it is
set when a capture fails, kept while it applies, and cleared when a capture
succeeds, so a later unit never reads a resolved cause as the current
blocker.

`current.json` is the publication commit point. Its optional, bounded
`continuations` member carries internal scheduler-intent commit evidence in
that same replacement; see [the continuation registry](scheduling.md#internal-writer-continuation-registry)
for schema, retention roots and single-use Engine acceptance/recovery. A crash
may leave a prepared result with or without publication; inspect the pointer
rather than treating a prepared record as completed. The last published state
remains readable while a writer is active. No rollback of uncommitted files happens automatically.

Atomic replace, staged-data fsync and locks provide local filesystem durability
on POSIX, where the containing directory is also fsynced. A snapshot capture
stages every object durably and syncs their directory once at the end, so its
cost follows the capture and not the file count. Windows gets atomic
replacement and staged-data fsync but no containing-directory fsync or
power-loss guarantee. On POSIX, if the directory sync fails after rename,
`PublicationUncertain` means the destination may already be visible; inspect
it before retrying. Use a local filesystem, not NFS/object-store/FUSE mounts
with weaker locking/rename guarantees. Disk/host failure recovery is not a
substitute for independent backups. Snapshots have hashes, not digital signatures.

### Driver quiescence checkpoints and safe-point handoff

`Context.driver_checkpoint` is an optional, host-local `DriverCheckpoint`
(engine, declared unit, execution attempt, cumulative admitted-unit count).
It is not model input, a public tool, a persisted scheduling decision, or a
finish seal. Only managed writer runs where `Context.ephemeral` is false,
returning from successful Claude **query** and Codex **turn** units with no
`engine_tools` grants, can issue one. These units are not physical provider
request counts and are not equivalent across engines.

The driver must first observe its existing successful terminal event, close
its channel (including joined-child cleanup), and exit its authenticated
Bridge (which stops admission and joins host-tool handler threads). Bounded
channel teardown alone is insufficient: the process must be observed exited
and all channel readers stopped. Context also verifies no request timer,
host tool, or joined child remains active. Exceptions, incomplete teardown,
already sealed units and unproven engine-tool paths issue no checkpoint.

Pi and Pi-durable remain **unsupported** at their declared `model_request`
unit. Current whole-agent/submission settlement cannot substitute for an
individual request boundary. Their request-done and engine-tool admission
messages do not establish an idle tool batch or prevent the agent from
starting another request; engine-tool completion is not acknowledged. This
needs a separate proven adapter/upstream boundary, not a coarser counter.

A host caller may consume a token with `Engine._seal_driver_checkpoint` at
this driver-return boundary, before normal continuation. It rechecks
stop/authority/deadline, existing bounds, token identity, attempt/count and
idle state under the Context mutex. A successful one-shot claim latches
**finish-only**. The helper arms exactly one execution of the configured
Claude/Codex driver and one query/turn admission, not the normal `_execute`
missing-finish/deadline retry loop. The admission consumes existing daily, per-run and wrap-up allowances. It
does not extend an existing request, idle or wall timer; the one seal unit
receives only its ordinary per-unit request timer.
All further driver launches and admissions are refused, including after failure.

The real authenticated Bridge advertises only `finish`; host dispatch also
refuses ordinary operations, engine tools and request-admission messages.
The one startup handshake is internal, as are bounded usage/completion
bookkeeping (which cannot admit requests or tools). After finish only that
bookkeeping remains. Role authority and session identity are unchanged, so
existing finish validation, check waits/releases, writable verification and
capture bounds still apply; a claim alone cannot bypass model admission with
a direct finish call. The helper returns the driver evidence only after an
existing durable finish and proven quiescent teardown. It neither chooses
`continue` nor publishes a continuation. Existing spend-bound finish
normalization remains unchanged. Stop/cancellation, failed or missing seals,
and failed settlement propagate without retry; they never reopen ordinary work
or authorize handoff. The latch is not undone. Tokens are host-local and
one-shot; another dispatch, admission or accepted operation invalidates an
unclaimed token, and restart loses it entirely. The caller retains ownership
of its workspace/slot and responsibility for integrity/publication; this
helper releases neither and publishes nothing.

Cooperative handoff is controlled by `[limits].safe_point_yield_quantum`
(default `0`, range 0–1000); zero leaves preemption unavailable. A nonzero
quantum counts completed supported units, each in its adapter's declared unit
(`query` for Claude, `turn` for Codex), not physical requests and not a
cross-provider equivalent. At a quantum boundary the host takes a bounded,
nonblocking observation of the global admission queue under `queue.lock`; it
requires a live pending-owner lock and an attributable resource row. A busy,
malformed, or ambiguous queue means no demand. The observation never edits a
ticket, takes a slot, reorders the queue, or selects a role; any resumed unit
uses normal FIFO admission. Drain, deadline, stop, authority, and unsupported
driver/tool paths remain outside this trigger.

When demand is observed, the host consumes the checkpoint through exactly one
finish-only seal. The model's chosen outcome is authoritative. For an unbounded continuation
outcome (default `continue`), the atomic snapshot pointer publication also
commits the successor. Before that commit, the workspace fence protects the
unpublished seal; there is no successor to reconcile. Final and wait outcomes are published normally with
no continuation, and ordinary model-selected `continue` remains unchanged.
The default keeps the mechanism inert; enabling it remains an explicit
operator configuration choice, not a role-name or cache-affinity preference.

## Activity evidence

Each runtime context records a schema-1 `activity` aggregate in durable run
records: `result.json` for normally sealed or wall-bounded main runs,
`error.json` for interrupted main runs, and `child.json` (or child `error.json`) for child runs. All child modes
use one execution path after admission. A sealed answer records `completed`
or `bounded` with the host limit (`deadline`, `requests`, `tools` or `drain`).
Both are terminal for retention when bound to the started child and input;
neither releases a workspace reservation. If recording the delegation reference
at the caller fails, the caller receives an interruption, not the answer. The
child's terminal record stands. Usage counts one model record per run.
The activity aggregate contains
`elapsed_seconds`, `exclusive_seconds`, aggregate `counts`, and
`max_concurrent_model_requests`, `open_model_requests`, and
`reaped_model_requests`. Exclusive buckets are `model_request`,
`local_exec:exec`, `local_exec:experiment`, `local_exec:verify`, `tool:<operation>`,
`join:consult`, `join:delegate`, `join:draft`, `join:draft_join`, and `other`.
Synchronous child calls and blocking draft joins include admission and delivery
overhead in their join spans. Async starts and live delegation status/result
lookups do not wait for child execution and remain `tool:child` and
`tool:delegate_join` respectively. The applicable bucket precedence is
join, tool, active logical-request span, then other. Thus spans within one
context are not double-counted. Counts are totals by fixed operation kind,
not an event log, and request concurrency is maximum overlap within that
context only. `open_model_requests` identifies active requests at capture;
`reaped_model_requests` counts active spans discarded when retrying after a
transport failure. Count keys are `model_request`, `tool_call:<operation>`,
and `join:<kind>`; they count starts/attempts. Child and parent wall spans can
overlap and are not a global sum.

This is host-observed wall time from context creation through evidence capture,
not CPU time. A `model_request` is the logical interval from Mizu request admission through
completion bookkeeping (or deadline reaping/evidence capture if an
interrupted request remains unclosed); it does not measure or attribute
provider-side wait. Tool spans cover Mizu bridge operations; the three
`local_exec:*` spans cover Mizu exec, experiment, and verification handlers.
Opaque provider work and native tools are not timed. The aggregate is persisted
at run boundaries and does not report global concurrency. A live gauge of the
same buckets is published alongside: whenever the current bucket changes, the
runtime best-effort replaces `runs/<run>/activity.json` with `activity` (the
current bucket), `activity_since`, `activity_seconds` and `activity_total_seconds`.
Admission alone owns `active/<role>.json` (`run`, `role`, `started_at`) under
role exclusion. A child or superseded run writes only its own gauge. Status
and explain join the pointer to a matching top-level gauge at read time;
missing or unreadable gauges leave just the admission fields. Each read is
bounded to 64 KiB. The view is not atomic and `yieldability` remains `unknown`:
activity is an observation, not a scheduler verdict.

## State and history

A snapshot ties together goal, compact state, code digest, verification evidence,
summary, outcome, run ID and wake conditions. Code objects are content-addressed
and deduplicated. Files are byte-preserving; executable status participates in
the code digest. Symlinks, hardlinks and special files are not materialized as
ordinary source. Plain-directory import refuses unsupported skipped entries;
verification cannot pass if the captured tree contains them.

Read-only `Project.status()` separates immutable snapshot `verification` from
`retained_verification`: one validated acceptance receipt for that code digest,
with `applicability: "unassessed"`. For acceptance it reads existing per-code scope
indexes (lexical selection, not a latest verdict) and the selected receipt; it
neither fingerprints configured mounts/cache inputs nor takes `cache_guard`.
No new selector, migration or acceptance write is required for existing late
proofs. Status leaves `effective_verification` null with an explicit
`unassessed`/`read_only_status` diagnostic. `acceptance.effective_projection`
remains the fresh scope/fingerprint path for execution/reuse, unit prompts,
selector evidence and completion; retained status evidence cannot authorize
those decisions. Index/receipt code and scope bindings and safe paths fail
closed, while whole-store audit and existing crash recovery remain authoritative.
See [check jobs](check-jobs.md) for the status and effective-proof schemas.

Snapshot retention is storage-owned policy, not a publication side effect.
At the existing per-project automatic-prune boundary, `snapshot_retention_days`
(default 31; 0 disables) permits removal of old superseded history generations
and unreferenced manifests; no timer or pause is added. Current history,
continuations/fences, runs, artifacts, pending
editor submissions/claims, and every historical work-item delivery/done citation
remain roots. Pending publication-CI wait anchors follow the current work-item
record, so a closed item's cleared wait no longer pins receipt ancestry while
historical bindings remain roots.
Recent superseded histories also pin their IDs until expiry.
Generation age uses immutable file mtime; manifest age uses validated
`created_at`, strictly older than cutoff. Every reference root and recent manifest
also retains up to `history_index` parent edges for merge, using a cycle-safe,
nonrecursive traversal. Dependency-only ancestors do not restart the bound;
missing/invalid required parents refuse deletion, never count as protected.
Within one GC pass, publication proofs reuse validated single-entry lift runs.
Each anchor still determines where to try the indexed suffix, so only manifests
needed by the original proof paths are marked.
Observed/session delta cursors are not retention roots. Objects survive while any retained
manifest uses them. Manual storage accounting/reclaim keeps its preview schema,
all-history roots and pause requirement.

The existing collector validates all generations, including expired ones, before
allowing deletion; incomplete scans fail closed. Automatic GC takes the existing
workspace/role/editor/record quiescence exclusions nonblocking, plus publication,
all check-slot exclusions and the editor outbox submission lock. Check runners
capture content outside role units, so even never-used configured slots must be
excluded. CLI submit/revise/report/export take publication before observing a
snapshot and hold it through storing its citation/export. Capsule writers have
only the outbox mount and serialize submissions on `.submit.lock`; no project
access is added. These writers acquire nonblocking and refuse as Busy on
contention before observing/storing a reference; callers can retry later (CLI
exit 75, editor tool error), rather than waiting for a maintenance scan. Publication precedes record writes. The
acceptance audit also opts into nonblocking locking for this sweep. There is no
new snapshot-write locking layer or changed publication authorization. Unlink
histories before manifests before unused objects; interruption leaves extra data
for a later rescan, not deleted retained dependencies. A bounded result joins
`maintenance/automatic-prune.json`; GC failures never fail requested work. Run
retention is independent. See
[configuration](configuration.md#automatic-snapshot-retention) for the exact
root/age/result contract and outbox lock permissions.

Work orders are messages on the deployment-declared `work_order` queue: the newest message's `plan` field holds one bounded canonical record (`rev`, `generation`, ordered `items`, `rationale`, `actor`, `updated_at` and the runtime-supplied `run`), appended by the host under `records.lock` with exact revision/generation CAS. The queue declaration owns storage, atomic append and count retention, so plan history stays bounded while the kernel keeps only the shared record lock and the call sites that read the plan. Projections read `absent` for an empty queue and `unavailable` for an undeclared queue or an unsafe or malformed message, never empty/current. Each committed revision receives a distinct immutable `work-order-<sha256>.json` receipt under the authoring run and existing run retention; the tool result names its exact receipt. There is no recovery scan, cleanup or automatic retry. See the writer work-order contract in `configuration.md` for the record, bounds and failure behavior.

The history index retains published IDs up to the configured limit (default
128, tunable 8–1000000 via `limits.history_index`). The active generation/window
is always retained; older storage follows reference-aware retention below. Prompts carry a bounded, capability-gated projection: up to
`limits.prompt_snapshots` recent anchored summaries with exact IDs and code
digests, plus only the actionable context the role is granted to use.
`work_order` freshness (`absent`/`current`/`review_due`/`unavailable`) is offered only to roles with `work_order`, sharing the unit-frozen full pending-inventory generation across full and delta even when a delta omits already-offered bodies;
`acceptance_commands` only to roles with `verify`. Exact snapshot references
(`id`, `code_digest`, `state`, `verification`) are always pinned, never
summarized. `diff` compares the anchored
snapshot with the role's last observed snapshot when that cursor is still
retained and ancestral (naming it as `base_snapshot`, empty when the cursor
already names the anchor), otherwise with the preceding distinct code digest. Large and binary files are
listed rather than inserted into a huge diff. This is bounded context, not a
vector database or an automatically complete history search. Usage day buckets
and the usage window edge use the configured `timezone` day boundary so
`mizu usage` groups agree with `mizu budget` for the same day.

`continue` starts another meaningful unit. `bounded` is a `continue` that hit a per-run spend bound or entered finite-wall wrap-up before sealing: it saved what it could under the wrap-up allowance and runs again without counting toward `consecutive_failures`. A host-sealed bounded yield may retain role-eligible ready work; it is not a writer-selected parking request. Unchanged readiness alone does not bypass the no-progress self-admission policy. At every writer finish, the host records the bounded role-scoped ready rows and their inventory signature in progress; unavailable or incomplete evidence is recorded as unknown. It also records the count of pending queue notices for the author, or unknown when that bounded state cannot be read. These facts are available in snapshot progress and project status. Ready work and unchanged progress never refuse a finish. A configured `continue`/`bounded` handoff requires a structurally valid `next_step`; progress signals do not gate it and the same step may be repeated. Automatic self-continuations are paced by the declared role daemon-spacing bound. Read-only no-progress admission and session recovery remain separate from writer handoffs. A whole-unit wall exhausted or deadline wrap-up ended without a seal instead
records a bounded run result, without creating or publishing a snapshot or
counting toward `consecutive_failures`. Unrelated pre-seal faults still fail even if the
wall also expires.
`wait` sleeps until its deadline,
new information, a changed goal, a human wake, or a pending message on the
configured CI wake queue. The poller publishes a generic queue event after
persisting cache changes; unchanged red re-wakes use `ci_rewake_seconds` after
all configured readers deliver the preceding event. Failures remain visible
independently of role judgements until green or superseded.
`blocked` needs a wake or new information. `done` is not reopened by news
alone; an explicit wake or changed goal can reopen it. Other scheduled roles
are independent until the project is paused/disarmed. Projected red CI checks
may carry `nondeterministic: true` and one validated `passed_on` branch when
bounded success evidence matches the same SHA/check. This is informational: the failure
stays red and affects no gates or retries; missing annotation is not proof of
determinism because evidence is bounded.

Writable `continue` and `bounded` snapshots also carry a compact, digest-bound
progress record. The effective per-role `progress_signals` list (`roles.<name>.progress_signals`
when set, else `[limits] progress_signals`) selects which observed signals
qualify; any selected true signal is progress. The default selects successful
non-finish Mizu operations except pure reads of existing workspace, proposal,
research, VCS or retained command/experiment evidence and exact web-receipt
replays; changed code, successful queue writes and work-item transitions, and
fresh/due one-shot input also qualify. Engine-native tool calls are admitted
without an effect report, so they never set the tool signal themselves: a
read-only native call cannot keep a unit productive. A native tool that changes
the workspace shows up as the code signal when that unit's workspace is captured.
The free-text `state` signal remains opt-in; a paraphrase alone is not progress
under the default. Input means a changed operator wake generation or failure/wait events.
The message signal requires a first delivery fact for the role from a handed
opening body or consuming read, including a due reference. Pending counts,
trimmed stubs, replay and uncertain delivery never qualify. Queue writes and
removals are tool operations, not incoming messages. A
role's own expired wait deadline re-admits it but is not new input, because
without an observation the unit learned nothing. Cached CI state without a new
queue delivery and finish alone are not progress. The default
`no_progress_continuations = 0` parks a read-only `on_change` role after its
first `continue`/`bounded` unit without a selected progress signal. All outcomes
advance the streak for the same role, signal selection and ready-work observation
unless a selected signal qualifies as progress. Alternating between changing and
repeating a note cannot renew the allowance unless `state` is selected. A
missing-finish continuation may still use the full work grant when no tool was
called; otherwise it remains finish-only. Operators may allow 0–100
consecutive no-progress continuations for read-only on-change roles. Writer
handoffs instead require a valid configured `next_step`, ignore progress
signals, and allow repeated step text. Automatic writer self-continuations
observe the declared daemon spacing (`daemon_spacing_seconds` when set,
otherwise effective `cooldown_seconds` for `signals` or `idle_seconds` for
`periodic`). For read-only roles, `no_progress_backoff_seconds = 0` disables
the timer wake; a positive value permits a parked on-change cursor to wake after
that delay measured from its recorded progress timestamp. Holder-only waits
surface as ready without losing blocked status; `no_progress_recovery_after = 2`
rotates a persistent conversation on the next independently admitted dispatch
when the role’s own streak reaches two and its last finish pins `no_progress`.
The source is the same publication or observer cursor used for admission.
Rotation does not schedule a run. `mizu status` exposes the publication’s
recovery threshold and count, so parked empty work is visible while awaiting its next
trigger; these fields are evidence, not a scheduler verdict.
Writer-daemon readiness checks goal and operator generations, role-eligible
ready work, and retained work-item CI wait evidence (including
snapshot-bound waits resolved to an exact receipt/SHA) for the current blocked
holder before the saved outcome; inbox generations, routed
decision/terminal work-item events, queue messages (including CI wake
observations), due waits, and wait expiry then precede progress self-admission.
Ready work is role-scoped: a named role needs
`work_items_transition` and may claim an unheld `open` item or continue its own
held `doing`/due `blocked` item. Other roles’ held work does not wake it. This
ledger authority is independent of workspace mode and does not grant source
write or publication authority. Eligible work overrides a prior `done`, `wait`
or no-progress park and appears in the bounded `ready_work` prompt projection
with its ledger age. The no-progress park applies only when no eligible ready
item exists, and configured daemon spacing still applies. Read-only on-change
roles use per-role completion cursors for progress and one-shot operator wakes;
they do not inherit publisher inbox/goal/run-wait generations or its progress
record. Event-triggered dispatch admits subscribed queue messages (including
cached-CI wake observations), due waits, eligible observer ready changes, a
role-cursored read-only operator wake or a subscribed code change.
Wait-resolution notices use ordinary queue
delivery, not a writer ready-set wake. Generic snapshot wakes and
progress-only continuation remain outside the event probe. See
[scheduling](scheduling.md) for the complete ordering.

Readiness reads current work-item state from the derived work view (below),
so a poll compares one fold position with the history head, then reads
in-memory rows plus the route-owned CI and proposal evidence; it replays no
item chain and reopens no manifest.
Snapshots may omit progress. When present, the snapshot digest binds a writer
seal (schema 8); read-only completion cursors instead carry schema 12. Neither
can stand in for the other. Invalid progress makes a snapshot unavailable.
`mizu status` and `mizu explain` project the validated snapshot progress
except `obligations_digest`. The [progress disposition](scheduling.md) describes
the publication in status and the selected role’s wake baseline in explain;
neither predicts dispatch.

## Current state

The work history queue is the durable, append-only authority for work items:
every record is immutable, and a chain is replayed and validated against the
rules in force when it is read. Current state is derived from it, never
stored as a second authority.

The derived work view `work-view.json` in the project root holds the folded
current entry of every open item and the exact history position it covers.
A read compares that position with the queue head: when they agree it serves
the stored entries, when the head is later it folds only the appended
messages, and anything it cannot fold exactly falls back to the validating
replay, which replaces it. The view pins the root digest of `work-closed.sqlite3`.
This derived archive indexes terminal IDs, latest sequence and page order
(status, descending time, ID) both globally and by exact origin. Counted
ranges with checksum-linked children let a cursor skip whole subtrees and
still report exact totals. Only selected record bodies are read. Changes
replace affected paths and remove superseded blocks in one transaction;
a root mismatch (including interruption before the JSON view is written)
or a missing or corrupt requested block forces validating replay.
All connections share a stable `locks/work-closed.lock` guard. Rebuild takes
it exclusively and replaces an incompatible or corrupt database only after
closing it. Contention or I/O failure leaves the cache in place and the
reader uses history instead. Delivery validation depends on current
snapshots rather than the log, so it runs again on every serve: an unchanged
position never serves a snapshot-stale answer. The current projection also
retains the latest blocked revision through `doing`, clearing it only on
`open`, so writer liveness can evaluate a resumed wait without replaying the
item. It tracks exact superseded waiter revisions while their delivery
evidence remains, allowing ordinary transitions to retry interrupted cleanup
without replaying the item. A missing, malformed or mismatched view costs a
validating replay and rebuild.

The separate derived receipt-wait index `work-receipt-waits.sqlite3` enumerates
only current active `ci`, `publication_ci` and `proposal_merged` waits from
`work_history`, binding each row to the exact history event ID and sequence,
item revision, holder and canonical wait digest. The CI poller and complete
proposal-merge observer use it through `Project.work_items`; it selects current
candidates but never supplies outcome authority. It catches up sequentially in
bounded SQLite transactions touching only changed items and the checkpoint.
Each page seeks by item primary key, revalidates returned rows against their
source events and checks for superseding revisions. Direct and queued delivery
filter by that validated holder before replaying full item histories. The stored
holder, not the role’s current grants, determines whose waits are selected.
Ordinary discovery pages bind to
`(head_seq, head_id)` and return no candidates until they reach that exact
head; during bounded catch-up the CI and proposal pollers use the authoritative
current-item view instead. The result mirror can carry its item-key cursor
across a newer retained head, then starts a fresh first-page pass after its
input generation changes. Pruning, gaps or malformed source or index state
fail closed. Producers, result queues, readers, delivery, acknowledgement,
retention and wait semantics remain unchanged.

The check-job index `ledger.sqlite3` in the project root (stdlib SQLite, WAL
journal, `synchronous=FULL`, the durable writer connection retained by the
Ledger owner, and the configured lock timeout as busy timeout) remains the
current-state index of check jobs, described in [check jobs](check-jobs.md).
Unlocked readers use independent short-lived connections. Closing the Ledger
owner releases its writer handle; intent commits remain FULL and durable. A
locked rebuild replaces all derived tables and the completion cursor generation
in one transaction. A failed rebuild leaves the previous generation intact.
Unlocked readers replay pending intents in a private copy, or rebuild directly
from job and wait files in memory when the index is missing or outdated.

The CLI's change feed takes each item's latest sequence from the exact
current view, orders by increasing position under a per-request fence, and
returns coalesced records from that view after it catches up to the current
history head. This is current state, not an immutable snapshot across requests
or a promise to deliver every intermediate revision. See the CLI response/retry
contract in [operations](operations.md).

The produce surface is the host's own tool dispatch:
`mizu_development.work_tools` handlers are registered in the Context operation
table and receive the loaded configuration with each call, so a deployment
never needs to give a role a driver capability to let it create or change a
work record. Development policy defines lifecycle and completion rules.
Writes are owned by
`mizu_development.work_queue_store.QueueWorkStore`, which appends validated
records to `queues/work_history`; the native writer is deleted.

Full-chain validation runs when a record is written and when a chain is
replayed. `QueueWorkStore.audit` (`mizu work-items PROJECT --audit`) replays every
chain in the strictest mode (every delivery manifest, retained receipt and
stored wait evidence). It reports corrupt chains without changing anything;
`--repair` discards the derived view so the next read rebuilds it from history,
and audits the check-job index. Reads serve only what the fold validated.

Direct creation calls a lock-held `QueueWorkStore.create` preflight: title,
optional description and scope, opaque origin validation, safe empty item slot
and exact ID binding. Preflight writes no seed. Direct creation appends
ordinal 1 to `queues/work_history`; a pre-existing queue record for the ID is
refused. Committed
retries use a shared storage/chain validator.

Mutations share `locks/records.lock` with seed creation. Under that lock,
the current item comes from the exact derived view and is checked against its
history slot; the positive non-bool expected revision must match before the
successor is validated and appended at the next ordinal.
A blocked wait is a self-contained request. The current view retains the last
blocked revision through `doing` and clears it on `open`, so liveness checks
can use the exact old wait without replaying the chain. Automatic results
refer to a wait by logical revision digest. A standalone history read needs
at most the preceding slot; the same policy reducer reconstructs full
revisions for validation, notice recovery, conversion and revision digest
pins. CI reachability peeks include retained blocked waits and the locked
transition checks the hint's exact revision/wait identity.
The writer takes `queues.lock` exclusively after `records.lock` and keeps it
through the append. This prevents readers replaying the history under shared
locks from starving the append.
Reconstruction requires consecutive positive revisions and bounded seed/event
records; there is no lifecycle count ceiling. Omitted scope inherits its prior
value. A scope edit needs no reason and may stand alone, accompany a delivery
binding or be recorded at closure. Compact page rows carry the scope in force
as a bounded preview. Current reads use the derived view; by-ID history pages
read only the requested slots. Explicit audit and view rebuild replay the full
chain. Unsafe links, unknown IDs, malformed/oversized records and gaps fail
closed; a stale CAS writes nothing and must be re-read, not blindly retried.
Writes recover interrupted queue appends through the queue intent; no temporary
file is promoted and no alias is recovered. Unknown queue gaps and unsafe
links still fail closed. Delivery is an explicit same-status `doing` revision carrying `snapshot_id` with normal revision CAS; it accepts any scope in force, and a scope change needs no separate reason. The binding event stores
`snapshot_id` as null and persists the delivery object; `snapshot_id` is otherwise accepted only for a required done proof.
It validates the exact immutable manifest and retained published membership
under the snapshot store's `locks/publication.lock`
then `records.lock`, holding both through append. Published waits pin the current
code digest (`code_change`) or snapshot id (`snapshot_identity`) the same way;
a malformed baseline fails closed. `Snapshots.publish` takes only
the publication lock, never the records lock. Thus eviction either precedes the
binding and refuses it, or follows a committed binding, and a publish cannot slip
between a published wait baseline read and its history append.

All transition records carry `delivery_schema: 1`, `delivery` (null before a
binding), and `verification_scope` (null except for retained acceptance).
A delivery holds exactly `snapshot_id`, `code_digest` and `binding_rev`. Every subsequent revision inherits it, unless an explicit later doing-to-doing revision binds a new snapshot. A scope change keeps the old binding as history; scope never gates binding or completion. The schema cannot disappear; removing a binding's fields
cannot turn that same-status event into a legacy no-op. Unmarked transitions are refused.

Under the example deployment’s `verified_snapshot_v1` contract, new completion requires a binding with exactly its `snapshot_id` (scope is never compared for gating); a done call from `doing` or `blocked` with no binding yet plans the claim/binding intermediates and the done revision together, validates every record against the locked head before appending any (the caller becomes holder at the synthetic claim/binding revisions, exactly as with the explicit calls; a contract requiring the holder refuses a caller who is not the original holder before anything is planned), and appends them in the same call, while an existing different binding still refuses,
and revalidates its immutable manifest. It does not capture or compare the live
workspace, nor require that an already-bound snapshot remain in the moving
history. `delivered_tree` is the bound snapshot code digest. Ordinary
completion copies valid embedded passing digest-bound verification, or uses
`Project.effective_verification(snapshot)` to select late retained acceptance.
The latter stores exactly `{source: "retained_acceptance", receipt_id, passed,
code_digest}` and separately pins the receipt's canonical acceptance-scope
digest in `verification_scope`. Replay calls `acceptance.get` on that exact
immutable receipt ID and validates code and scope, without reselecting through
current indexes or configuration. Snapshots are never mutated. Storage audit
and reclamation retain all historical delivery manifests, including bindings
on still-doing or dropped items and superseded bindings needed for replay.

Ordinary transitions permit only a forward `dropped` -> `done` terminal correction. Under
`verified_snapshot_v1` it requires a previously recorded valid delivery and
independently retained acceptance,
even if the snapshot already embeds passing verification. It appends a new
revision and leaves the dropped event intact. Done-to-open instead requires
the separately authorized audited reopening operation described below. The
binding is an attributed writer declaration of delivery for the scope in force, not a semantic proof of arbitrary source changes. Missing,
unsafe, corrupt or mismatched evidence refuses; lock/I/O errors propagate.
Cancellation/process death releases kernel locks; stale CAS writes nothing and
requires a fresh read, never an automatic retry.

Work-item completion is a versioned policy, separate from the writer
`mizu_finish(outcome="done")` verification gate. Without [completion declarations](configuration.md#work-item-completion-evidence),
native `done` is disabled. Delivery alone checks the immutable binding; snapshot
proof alone checks published membership under the same locks as binding.
The example selects `verified_snapshot_v1`, with overrides resolved only by the
runtime-authenticated closing actor's role. The caller cannot select a policy.
The opt-in `holder_attestation_v1` instead requires a bounded inline `evidence`
object with a nonblank string `statement`; other finite JSON fields are kept
verbatim. Ordinary done requires the current holder. Dropped-to-done requires
a nonempty reason and attributes responsibility to the correcting actor.
Attestation does not invent a snapshot or verification: `snapshot_id`,
`verification`, `delivered_tree`, and `verification_scope` are null. Inherited
`delivery` stays as history, not proof; completion skips snapshot verification
callbacks. The strict contract rejects non-null inline evidence.

Native `done` revisions alone require `completion_policy`, `completion_evidence`
and [the selected declaration](configuration.md#work-item-completion-evidence)
(`completion_rule`, null only for unknown historical facts). Replay checks a deployment ID (`[a-z0-9][a-z0-9_.-]{0,63}`)
and null or a finite JSON object (string keys, depth 32, 65536 canonical
bytes). It does not reapply the allowlist, attachment budget, statement,
holder or correction rules. These govern new requests only.

A snapshot proof is either entirely absent or checked independently of
policy and delivery. A retired policy can have recorded proof before binding
existed. Replay matches the snapshot ID, delivered tree and verification
code digest against the immutable manifest. Embedded results must match
exactly, including a boolean `passed` that can be false; retained acceptance
is always positive and requires the receipt and scope described above.
History pages check all completion proofs, even off-page, and only current
and selected delivery manifests. Warm view reads do not replay history;
audit checks all references. Storage retains proof snapshots even without a
binding. Closed rows carry policy and snapshot/tree IDs when present;
notices also summarize the actual verification result.

`work_items_reopen` is a separate default-disabled capability/tool. The runtime
requires both that explicit role capability and the authenticated actor in
`completion_evidence.reopen_roles` (default empty); actor/policy cannot be
supplied by the caller. The shipped development policy in
`mizu_development.work_tools.reopen` owns the challenge: it checks the
capability and allowlist, validates the nonblank 1–4000-character reason and
builds the successor record with `mizu_development.lifecycle.reopen`, accepting
only the exact current done revision; revision history has no count ceiling.
Reopen, subsequent claim, delivery binding and closure append ordinary
consecutive revisions without reserving fixed headroom. The host keeps only the
atomic append point, `QueueWorkStore.append_successor`. It reads the exact
current record from the derived view, checks that record against its history
slot, applies the exact revision CAS and validates the planned successor under
the recorded contract before appending. Ordinary transitions fold only new
history; full-chain replay remains the authority for audits and view rebuilds.
The host never interprets the reason or challenge policy.

The immutable full-state open revision preserves identity/title/origin/
description/creation time/scope and delivery schema, but clears holder, wait,
blocked start, active delivery and all snapshot/completion proof fields.
Its bounded `reopen` marker binds `challenged_rev`, `challenger`, and the digest
of the canonical event reason. Replay permits only done-to-open with this exact
marker and cleared state, never consults mutable policy, and rejects markers
on other transitions. Later transitions do not inherit the marker. Historical
strict and attested closures retain their recorded contracts and delivery
manifests remain auditable; old evidence is historical only, not new proof.
Open/role-ready projections carry the challenge reason. Unresolved object
waits follow the new pending head; recorded resolution proofs continue to
validate against the historical revision. Terminal receipts bind item/revision,
so the old acknowledgement cannot cover a later completion, which is delivered
anew. No verification is synthesized and attestation is not marked verified.
This is not same-ID generation rollover: revision/history are never reset.
Writer finish(done) verification, seals, acknowledgements, admission and parking
are unchanged.

The separately granted `work_items_create` operation calls
`Project.work_items.create(*, idempotency_key, title, actor, origin=None, take=False, …)` for
self-directed work and splits. The runtime binds `actor` to the role, never a
model argument. The example grants it only to `worker`; consultation and
delegation children explicitly forbid it. An explicit `take` records the creator as holder in the direct seed with transition authority. Creation never publishes; the independent writer readiness gate may
admit a run for role-eligible ready work, as described in
[scheduling](scheduling.md); a read-only role needs the separate
`work_items_transition` capability and still cannot edit source through its
workspace. The
work-item ledger is the single record of accepted and planned work, including
blocked conditions; the finish outcome and structured wake source record why a
unit stopped, while prose `summary` and `state` describe the unit and typed
`next_step` proposes an immediate handoff, not a second backlog.

The fixed `published_snapshot` prompt pin carries snapshot identity and
verification facts, never finish prose. The fixed `continuation_step` carries
the dispatch-validated pending typed `next_step`, even when a higher-priority
event supplies the admission cause; without a validated handoff it is null. An
event-admitted writer either performs that step or renews unfinished work
through the existing `next_step` finish field. The prior summary and
note are delivered together as the optional `previous_state` section only while
a persistent session resumes the conversation that published them: the session
cursor records the producing snapshot and its generation separately from the
snapshot the unit observed, so a read-only observer's seal clears the prose
binding. A resume reads the cursor and checks its generation once for the
note, prior grant and row hints. If delta rendering fails, the full view reuses
the same captured facts (including review, proof and check projections) without
delta-only hints. A capture failure does not retry against newer inputs.
An unpublished review receipt identifies the verdict in the run result,
not a new session baseline: the session still observed the reviewed input.
A rotation, a removed session directory or a fresh/ephemeral opening
also drops all prior prose while the structured snapshot pins and bounded
history identities remain. Recent snapshot entries contain no free text. The
prose is untrusted data, never an instruction. `mizu_snapshot_note_read` reads
the current published `state` note for every role regardless of prompt sections,
failing closed to empty strings on malformed stored state.

Required arguments are `idempotency_key` (1–128 characters) and `title` (1–200).
Optional `origin` is an opaque nonblank string of at most 512 characters, or
null. Stored seeds with an older JSON-object origin are refused until converted
externally to a string ([migration](operations.md#work-history-queue-current-only)).
A local I/O error propagates; the origin is provenance only and grants no
routing, lifecycle or dependency semantics.

The actor-scoped ID is `wi_` plus the first 32 hex characters of SHA-256 over
canonical JSON `["direct-work-item", actor, idempotency_key]`. The immutable ordinal-1 queue body
for the item contains exactly `kind: "direct"`, `actor`,
`idempotency_key`, and `work_item` (the revision-1 seed). Direct creation uses the shared seed constructor and shape validator.
A seed without `description` retains the exact v1 field set;
a supplied `description` adds only that field (v2), with no version marker.
Descriptions must be strings of 1–4000 characters containing non-whitespace;
whitespace is preserved, and explicit null is invalid. Both seed shapes are
accepted on reads/replay. New transitions preserve their seed's field set: v1 never gains a description,
and v2 must retain exactly its immutable text, rejecting change or removal.
No migration or rewrite occurs.

First writes return `{record, created: true}`. Exact retries return the original
creation `{record, created: false}`, not the current transitioned item; a changed
title, origin, description text or description presence with the same actor/key is denied. Retry comparison precedes further validation so the immutable seed stays stable.
Callers must retain the key and exact request across cancellation or uncertain
responses; there is no automatic retry. Atomic exclusive writes commit the seed
before returning; a pre-commit temporary is never promoted. Replays validate
the committed chain and do not count as tool progress. Direct items use the
same open/closed pages, full/delta prompt inventory, by-ID reads, CAS/history,
record/page byte bounds, done-verification gates, event receipts
and backup/restore tree as imported items.

By-ID reads and history retain the full description. Compact open/closed rows,
full/delta prompt inventories, and terminal event payloads include only
`description_preview` (at most 1024 UTF-8 bytes) and `description_truncated`
when the seed carries a description; both are absent for v1 seeds. Open-work
text previews may be shortened further when the new hold-age fields would
otherwise exceed the fixed row bound; each shortened preview remains explicitly
marked truncated. Descriptions are untrusted recorded content, not instructions
or authority. Preview clipping never raises the 8192-canonical-byte row/event
or 1-MiB response bounds; escaped JSON and all other fields still count, and
excess remaining after permitted preview clipping fails closed.

Terminal routing by origin is unknown: origins are opaque, and routing never
falls back to the creator, holder or transition actor. Exact receipts identify
each terminal item/revision and are routed by the configured role subscription.
The operator configures which role subscribes and on what schedule; a terminal
event admits focused work to that subscriber, and the submitting role takes its
topic back at its next scheduled run when nothing resolved it.
Keeping scheduled resolution opt-in avoids routine polling when an explicit wake can admit the same work.

Statuses are `open`, `doing`, `blocked`, `done`, `dropped`. Same-status changes
require a scope change or an explicit doing-to-doing delivery binding. Done
reopens only through the separate opt-in audited operation; dropped permits only the forward done correction
described above. Other statuses can move to any different status, subject to
completion evidence and the ordinary constraints. Title/origin/description/creation time stay fixed; every event
records its revision, update time, caller-supplied actor, from/to transition,
and explicit reason/wait/snapshot/verification fields (null when absent).
Actor is trusted internal attribution, not a new authorization grant. `doing`
assigns the actor as holder, `blocked` preserves the holder or assigns the
actor, and other statuses clear it. A `blocked` item may have no wait and remains visible for
replanning in that case. For a clock reminder use a delayed queue message,
not a work-item wait. Structured waits are optional and validated by kind.
These waits never assign work. Under configured wait-resolution policy,
proven object/code-change waits may reopen only their holder with immutable
proof; read-only liveness itself never changes status or the target object. The CI wait wakes only
its current holder on retained terminal evidence, without changing item status.
Dropping requires a nonempty reason. Completion validates and records its
resolved contract as described above; the default snapshot contract keeps its
exact delivery and digest-bound verification requirements.
Backup/restore includes these histories; storage audit/reclaim protects every
historical delivery and completion snapshot manifest and every validated host
publisher-outcome snapshot citation. Work-item expiration and finite host-record
retention are not implemented, so these citations remain durable.

Terminal `done`/`dropped` heads are fanned out as native queue messages to every opt-in work-notice queue declaration (`src/mizu_development/notices.py`); `QueueWorkStore` stays authoritative and there is no role subscription setting. The producer reuses the same seed and full-chain validators at commit time and stages exactly one bounded `work-notices-intent.json` before the terminal record commit, publishing (and removing the superseded predecessor notice via host removal) after the commit; recovery replays the committed item. Reads never replay terminal chains. Notices are never minted before commit and all failures close. A queue opts in with the five required fields (`item`, `rev`, `work_terminal`, `creator`, `detail`), host-only `write`/`remove`, `retain_days = 0` with no `retain_last`, no `replace`, `until_ack` with a durable host `ack_queue`, and a non-empty role `read`/`wake` set; `work_terminal` values select `done`/`dropped` and `creator` values filter by seed creator (`:unknown` for imported, absent allows any). Message identity is deterministic by queue, item and revision, so a stopped build and live commits build the identical body. Inbox/archive origin submitter routing never substitutes the transition actor. Terminal commits touch the work-items parent metadata as a best-effort non-recursive platform wake hint; this is not event storage, assignment, or an admission decision. See [configuration](configuration.md#terminal-work-notices) for declaration bounds, deterministic routing, and the [upgrade](configuration.md#terminal-notice-upgrade) stopped preview/apply/verification (no receipt import; retired `work-item-receipts` forms are refused).

The store provides internal `get(item_id)` plus the locked readers
`page_open(cursor=None, limit=25)`, `projection(item_id)` and
`explain(item_id, *, after_rev=0, limit=25)`, and CAS transitions; the shipped
development policy provides the unlocked, non-recovering read-only
`closed_pages.page(store, cursor=None, limit=25, status=None, origin=None,
closed_after=None, closed_before=None)`; the runtime exposes the three
page modes through the single `work_items_read` grant and exposes transitions only through their
separately granted operations described below. `get()` stays internal-only. Origins are opaque;
no reader falls back to a creator, holder or transition actor on routing.

`page_open(cursor=None, limit=25)` is the bounded page reader used by the
explicitly granted `work_items_read` operation and by the project-wide
`open_work_items` prompt projection. Full and delta prompts use the same
bounded page, capped by `limits.work_items_prompt` (default 20, range 1–100).
Roles holding a work-item capability receive it by default;
`roles.<name>.context_sections` can include or exclude it. The runtime calls
the fail-closed reader directly,
so store errors are not converted into empty inventory. The explicitly granted
read-only tool defaults to 25 rows and accepts an optional opaque cursor (at
most 128 characters) and limit (1–100). Local recorded content may be
untrusted. Repeat reads are fresh live views, not frozen snapshots; a
continuation uses `next_cursor`, and concurrent changes can affect membership.
The operation is recorded in normal per-run tool evidence. It delegates to the
shared-lock page reader: its only store writes are the recognized local
atomic-write recovery cleanup described below, not work-item transitions.
Failure and cancellation retain the existing store lock/read behavior; the tool
adds no retry or cancellation handling.

The full and delta prompt projections decorate the same `open_work_items` page
with `ci_request_state` only on the current role's receipt-pinned `kind=ci` rows:
`not_requested`, `not_dispatched`, `unresolved`, `resolved`, or fail-closed
`unknown`, with at most eight newest-first `request_ids`. Ordering, pagination,
and the ready-work signature are preserved; the visible fact is captured before
the work-order generation is computed, so request-state changes are semantic
input changes. Row-size enforcement preserves the `state` field: existing
textual previews are shortened first, then request identities are omitted with
`truncated=true` if needed. The shared helper derives the fact read-only from
validated local `CiRequests` records using the configured `EvidenceBounds`
policy, with no `daily()` scan, adapter call, dispatch, lock, write, index work,
or remote inference. A pending or invalid reservation journal, invalid
seek-retirement journal, or retirement naming this receipt never reports
`not_requested`; corrupt or incomplete evidence reports `unknown` even
alongside `resolved`, and `unresolved` takes precedence over `resolved`.

The same explicitly granted `work_items_read` operation also accepts an exact
seeded `id` to read an item in any current status, including terminal `done` and
`dropped`. This mode cannot be combined with open-page `cursor`; `after_rev`
is exclusive and requires `id` (a nonnegative integer with no lifetime ceiling,
default 0), while `limit` is 1–100 (default 25). It returns the live immutable
current item plus the same current-origin staleness projection described above,
and an ascending page of full revisions, starting with seed revision 1. Thus
each record retains its actual reason, structured wait, or completion snapshot
and verification evidence; the reader does not synthesize a narrative.
`history_total` is the current revision, `cursor` echoes `after_rev`, and
`next_cursor` is the last returned revision only when more records remain.
History is append-only, but the page reads and validates only its requested
window and the predecessor needed to validate it; the current item comes from
the exact derived view. The complete response is at most 1 MiB and the page is
bounded by 100 rows (each full row uses the existing 128 KiB bounded record
reader). On reaching the byte bound the reader stops retaining contiguous page
rows. Full-chain replay remains the authority for audits and view rebuilds.
This read uses recognized temporary recovery under `records.lock`, preserves
fail-closed seed/chain validation, and remains observational: it does not
account progress or affect scheduling/wakeup.

The same `work_items_read` grant selects a third mode with `closed=true`:
`closed_pages.page(store, cursor=None, limit=25, status=None, origin=None,
closed_after=None, closed_before=None)` pages seeded terminal items (`done` and
`dropped`) ordered by status, then newest `updated_at` first, then ascending ID.
The exclusive `cursor` carries the last row's status, update-order key and ID
so a caller reaches the whole set. `status` (done or dropped), `origin` (exact opaque text), and the timezone-aware `closed_after` / `closed_before` timestamps
narrow matches but never cap `total`, which counts all rows after filters.
Rows and pages are byte-bounded; malformed cursors, filters or committed rows
fail closed. Unlike the open-page and by-ID readers this mode reads through an
unlocked, non-recovering store view of the derived work view without
taking `records.lock`. It may
refresh the derived cache but never changes the authoritative history. It cannot combine with by-ID `id` or
`after_rev`, and closed filters require `closed=true`. The response is a fresh
live view, not a frozen snapshot, and remains observational.

The separately granted `work_items_transition` operation exposes only
`Project.work_items.transition`: required `id`, positive `expected_rev`, and
status (`open`, `doing`, `blocked`, `done`, `dropped`), with optional nonempty
reason (1–4000 characters), structured wait, scope, and 64-character lowercase digest `snapshot_id` (status-dependent: delivery binding on `doing`,
exact binding on `done` under the default contract (appended in the same call from `doing` when none exists)), and optional inline
`evidence` for configured holder attestation. The configured worker
example role alone holds this grant; `work_items_read` does not imply it, and
consultation/delegation roles are explicitly forbidden from holding it. The
runtime binds `actor` to the role name and accepts no model-supplied actor. It
returns a receipt (`id`, `rev`, `status`, `actor`, `holder`, `updated_at`,
`wait`, `delivery`, `snapshot_id`, `delivered_tree` and, when recorded,
`completion_policy`). Use a separately authorized by-ID history read for the
full revision, including scope, pins and verification. The receipt adds
`ci_request_state` on receipt-pinned
`kind=ci` waits. The fact is derived read-only in tool orchestration with the
configured `EvidenceBounds` policy for each response, never persisted; the
direct store record is unchanged. A pending or invalid reservation journal,
invalid seek-retirement journal, or retirement naming this receipt never
reports `not_requested`; any uncertainty reports `unknown` even alongside
`resolved`, and `unresolved` takes precedence over `resolved`. A stale CAS
refuses without writing: re-read the fresh work-item projection and use its
revision before retrying. Record delivery with `snapshot_id` on a doing-to-doing transition with any
scope in force (the binding event stores `snapshot_id` as null), or let a
`done` call from `doing`/`blocked` carrying that `snapshot_id` write the
binding and closure revisions together in one call; then close with
`snapshot_id` exactly equal to that binding and valid embedded or retained
acceptance proof. The live workspace may have advanced independently.
`dropped` requires a reason. A `blocked` transition may omit the wait.
Supported waits include published `code_change` or subscribed
`snapshot_identity` waits, an object wait (`{kind:"object_resolved", subject}`
with `{type:"work_item",id}`), a work-item-only CI wait
(`{kind:"ci", publication_id, checks}` or
`{kind:"publication_ci", snapshot_id, checks}`), a `proposal_merged` wait, or
a blocked-only queue-reply wait
(`{kind:"queue_reply", queue, message_id, responder, reply_target_v1}`).
A queue-reply wait needs holder equal to actor with queues capability, queues
prompt and queue wake, a declared queue readable by `role:*` and the holder,
another concrete responder allowed to read and write it, and an exact live due
holder-authored target whose sequence and canonical digest are bound against ID
reuse. It is due only on a live due same-queue direct referrer by the exact
responder; delayed or removed replies stay pending, a retired target is
impossible (`target_gone`), corrupt state is unknown. Replies already wake the
author; the wait never transitions status, records delivery, or discloses bodies. Historical blocked
records without waits remain readable; stored waits with retired kinds or
non-work-item object subjects are refused and must be converted externally
([work-history conversion](operations.md#work-history-queue-current-only)).
New object waits require validated
`done`/`dropped` target history. They reject self/cyclic work-item edges and
fail closed on uncertain traversal; missing is impossible only when established. CI wait results use
the host event path only to wake the holder; they never change item status.
Receipt-ID CI waits
validate a completed immutable publication receipt at registration and on stored reads,
binding the recorded branch and published SHA; absent receipts and missing
product prerequisites (intent or dispatch) remain distinct unresolved states.
Historical work-item replay tolerates only these absent-proof states so old
work remains readable and repairable. If a product receipt remains, replay still
checks its recorded digest and wait/snapshot binding before tolerating a missing
intent or dispatch; mismatches remain refused. Missing or matching incomplete
proof never authorizes a new resolution, and new wait registration and resolution
require a complete receipt. The
snapshot-bound form instead derives the immutable digest and
pins `vcs.ci_branch` before a receipt exists; the host requires a unique validated
matching receipt before querying its exact SHA. Unknown or ambiguous evidence
remains pending, never a refusal/supersession inference. See [exact-SHA CI waits](scheduling.md#exact-sha-work-item-ci-waits)
for terminal evidence, holder wake and acknowledgement semantics. This mutating operation is not observational
and receives no exception to the existing per-run or wrap-up spend bounds.

### Requesting CI at an exact published commit

CI usually starts from a push, which spends a run per publication whether the
work needs one or not. `vcs_request` lets an authorized role request one run per
workflow at one exact published commit. The target is a completed publication
receipt, never a bare branch head, and every returned run must name that exact
SHA. Mizu records a durable per-workflow dispatch marker immediately before
calling the operator-declared host-only generic driver `[drivers.ci_dispatch]`.
The driver receives the exact publication, SHA, durable request ID, workflow
and attempt, and must echo those bindings in each outcome. The operator's
provider adapter is external-untrusted: it may return `not_dispatched` only
with positive evidence that no run could have been created. An empty status
observation cannot settle an uncertain dispatch or prove no late run can
appear, so unknown outcomes stay non-retriable and reconcile by exact request
identity.

Normalized outcomes are appended to the driver's declared queue with stable
message IDs. The queue is a bounded, readable projection only; the durable
`mizu_development.ci_requests` ledger remains the sole authority for retries
and wait settlement. A request may cover work items: each covered item names
the revision and checks whose result settle it, and Mizu registers a
receipt-pinned CI wait while the item holder keeps the completion decision.
Both the role capability and the host-only driver declaration are required;
no model-facing driver grant exposes provider dispatch.

### Capability-based publication review

Review authority comes from the fixed `review_verdict` role capability, not a
role-name convention. Holders are read-only roles with `finish`, without
`delegate` or `vcs_publish`; consultants and delegates cannot seal verdicts.
Development finish policy prepares the observer cursor and any typed receipt
for the input digest and host-bound role/run together. The result names the
receipt, but the cursor still observes the input. The engine commits that cursor
only after delivery settlement, then notifies the author. A check hold commits
neither a cursor nor a verdict.
`publication.reviewers` selects explicitly granted holders in order.
`mizu_development.reviews` checks their current cursors for exact-digest
approvals, never scanning unselected holders or falling back to older receipts.
Publication requires the configured `required_approvals` quorum and an
independent human `GO <branch>` bound to the code digest. Defaults grant and
select nobody; findings and prose never authorize publication.

### Externally recorded publication receipts

The product's own publish path records a schema-3 receipt in
`evidence/publications/` as `<publication_id>.intent.json`,
`<publication_id>.dispatch.json` and `<publication_id>.receipt.json`. An
operator-run publisher that pushes approved commits to the development branch
outside the product leaves no such record, so its publications had no durable
source-to-published identity.

A publication by such a publisher may be recorded afterwards as a schema-3
external receipt: one create-only file
`evidence/publications/<publication_id>.external.json` holding exactly the
operation `external`, the branch, the published SHA, the whole-capture code
digest, the versioned public-source projection (schema/algorithm/digest), the
approval reference, the optional source commit and run reference, the
recording time, and, when asserted, `branch_parent`: the earlier publication on
the branch this one contains, or null when it starts a new line after a
rewrite. Its identity is the digest of the operation, branch, code
digest, published SHA and projection identity, so one publication keeps one ID
across recordings. Projection-less writes and schema-1/2 external receipts are
refused; no in-place conversion exists (ADR-049 describes the original
introduction). External receipt schemas 3, 4 and 5 all bind the projection;
schema 4 adds lineage, and schema 5 binds an exact snapshot with optional
lineage. An external
migration must establish the genuine projection identity, write a current
receipt, and update dependent publication IDs; never fabricate a projection
digest or rewrite provider correlations.
A line is what a run on a branch covers: readers follow `branch_parent` from the
head and stop at a line start or at a receipt that asserts nothing, so a
rewrite never inherits older results and the earlier form is unknown, not
assumed. For historical receipts that lack the assertion, `complete-lines`
can establish it from repository ancestry and create an atomic sidecar bound
to the exact receipt digest. Each receipt has its own create-only assertion,
so an interrupted multi-branch backfill can be rerun without changing receipt,
archive or index generations. Re-exposing a retired ID keeps its old assertion
until the replacement archive and index commit; if the replacement is byte-
identical, the assertion remains valid. A checksummed pending proof binds the
old and intended new archive generations, so replay repairs exactly that
transition and rejects unrelated changes. `complete-lines --apply` can
finish the pending replay before backfilling. Receipt writes are also create-only and
idempotent: an identical request replays the stored receipt unchanged, a
request that disagrees about the approval, source commit or run reference is
refused by naming the conflicting publication ID, and nothing is ever
overwritten.

Trust boundary: the receipt is operator-asserted evidence. The product never
infers a published SHA from a branch head, and a recorded receipt does not by
itself prove that CI passed; CI evidence must still confirm the exact SHA the
receipt names. A role reads recorded receipts from the project's own durable
evidence through the `vcs_read` op `publications`, which contacts no provider
and returns one bounded page of at most 100 summaries, newest first by recorded
time (then publication ID), filtered by exact code digest, branch or published
SHA, with the match count across all pages, a `truncated` flag, a `next_cursor`
to continue after the last row and a `scan_stopped` flag so a caller can tell an
absent receipt from one the scan never reached. An unreadable,
oversized or invalid record is skipped, never returned unvalidated, and it
never denies the valid records beside it. A narrow page reads the writer-owned
key index as a complete inventory instead: its schema-6 entries carry the
ordering instant and exact filter fields of validated receipts, one bounded
fixed-path read supplies the page order, filters and match count, and only that
page's receipts are revalidated from bytes and checked against the metadata,
so continuations and exact filters reach receipts beyond a stopped scan. A
wider request is capped by both budgets and returns a shorter page with a real
cursor. Strict listings and stale, incomplete or mismatched schema-6
inventories use the bounded scan. An unsupported index or receipts without
an index require [offline preparation](operations.md#publication-key-index).
The same validation path lets an exact-SHA CI wait pin a `publication_id` to
either receipt shape.

A product receipt may carry an optional lineage observation returned by the
VCS adapter and bound by Mizu to the project-specific `project.toml`
`[vcs.lineage_target]` (schema 2); the publication identity does not include
it. An external receipt may carry the same bound observation as schema 4,
supplied at record time with `--lineage` and bound to the configured
descriptor. Schema-1 observations remain an external adapter protocol, not a
stored format; the writer binds them to the configured descriptor and stores
schema 2. A stored lineage object with another integer schema is refused with
the found and expected versions. Exact-publication `vcs_read status` retains
the immutable receipt fact and a fresh optional adapter observation in run
evidence, projecting only `ready`, `stale` or `unknown`. This is
external-untrusted evidence, not a promotion gate; malformed, unavailable,
unconfigured or descriptor-mismatched lineage never upgrades readiness.

Source-identity boundary (ADR-049): `code_digest` always names the whole
immutable capture, never a filtered tree. Current publication records bind
the versioned public-source projection
(`projection_schema`/`projection_algorithm`/`projection_digest`,
`mizu-public-source-v1`) derived from captured file metadata with the same
curated inventory and private-name policy as the distribution packager; the
Editor export writes it to `public_source.json` and the publish request
carries it explicitly, with the receipt ID binding it. The host adapter
recomputes that manifest from the Git publication tree and rejects mismatch,
and never filters Git ignored state while claiming an exact whole-snapshot
match. External receipt schemas 1 and 2 are refused and never converted;
schemas 3, 4 and 5 are the current projection, lineage and snapshot-bound
variants.

Under one `records.lock` section, the reader replays the durable `queues/work_history` queue (exact `[queues.work_history]` declaration, host-only, `retain_days = 0`), validates every immutable seed and CAS chain
(including closed states), and returns only
`open`/`doing`/`blocked` rows ordered by status (`doing`, `blocked`, `open`),
oldest creation timestamp, then ID. Its bounded opaque cursor carries that full
exclusive sort key; `total` counts all currently open seeded items,
independent of the cursor. `overflow_count` counts matching open rows remaining
after the input cursor and beyond this page; `truncated` is exactly whether that
count is positive. Rows include a structured wait for blocked items and an optional reason preview
of at most 1024 UTF-8 bytes. Limits are 1–100 rows,
8192 canonical bytes per row, and 1 MiB for the complete response; selection
uses O(limit) row memory over the `queues/work_history` inventory; there is no
temporary-file scan and no `limits.history_temporaries`. Interrupted queue
appends are recovered through the queue intent before validation. Unsafe or
malformed committed queue history, seeds, or state fail closed. No orphan file
is promoted and no alias is recovered. No list index is maintained.
Paging is a live view across calls, not a
transaction snapshot. The exclusive last-key cursor avoids offset shifts when
an earlier row closes, but new IDs that sort at or before the cursor may be
absent from that continuation; an
empty page after a cursor does not mean the collection is empty. `total` and
`coverage_complete` describe only each call's locked scan. A fresh traversal
starts with a null cursor and checks `total`, `truncated` and
`coverage_complete` on each page, but still receives no transaction-consistent
multi-page snapshot. The prompt and tool are observations only: they add no
transition, scheduling, reconciliation, or Tasks-retirement behavior. The page
reader preserves existing store error classifications and fails closed on
malformed/unsafe records.

Legacy data from before the kernel migration is not converted by any command.
Work items are immutable records with opaque origins; an operator can carry a
previously tracked item forward by writing an `imported` seed directly (see
[operations](operations.md#re-seed-work-items-that-were-seeded-from-decisions))
and any blocked item whose stored wait is no longer current must be converted
offline before it can be read (see
[operations](operations.md#work-history-queue-current-only)).
Role-to-role information lives in declared [queues](kernel.md#queues). No reader
performs migration, reconciliation, or Tasks retirement, and no current tool
advertises those operations.

Editor messages are first atomically claimed into a private ingest directory;
they are not parsed while still mutable in the Editor outbox. Malformed records
and non-regular objects are quarantined. A crash after claim can be recovered.
The outbox claim generation belongs to the beginning of a unit, so messages
arriving during that unit are delivered on the next ingest, not lost behind an
advanced cursor.

## Multiple models and recovery

Profiles explicitly select engine/provider/model/session and native options. Persistent sessions are
keyed by role, model, goal and policy/grants; live keys
(`thinkingLevel` on pi/pi-durable, `model_reasoning_effort` on Codex, `effort`
on Claude, plus `durable_compaction_*` thresholds on pi-durable) apply live to
the resumed conversation instead of forking it.
A changed key opens fresh context;
old sessions are kept for audit. No silent provider fallback or automatic replay
is implemented. Operators can change profiles at a boundary, and Worker can
request independent consultations against the same snapshot.
Each consultation or delegation child has its own role wall (unset inherits the
project value, `0` removes only that wall) and positive logical-request timer.
The parent's wall does not shorten an admitted child, cancel its synchronous
join, or trigger transport cleanup that releases the workspace early. Cleanup
drains joins; explicit stop/pause/unarm still cancels the shared scope, and a
child's local timeout cancels only the child. Parent deadlines keep ticking:
after joining an expired finite parent cannot infer again. Claude/Codex request
bounds enclose the entire query/turn, including tools; they do not claim to time
every opaque provider HTTP subcall.
The waiting caller lends its execution slot to synchronous calls, even with
`parallel_runs = 1`. For isolated drafts every additional editor occupies a
separate execution slot. With `async_mode=true` every editor holds its own
slot while the writer continues. The writer joins by job id before normal
finish. At a run bound, join is unavailable. Bounded finish or parent failure
cancels and drains unjoined editors and discards even completed results. All editors share the writer’s spend, but only the
writer can integrate their returned edits into its workspace. An asynchronous
delegate runs concurrently
with its caller and therefore holds a separate slot and its own role lock
through child execution. It uses fail-fast FIFO admission before reservation.

Caller admission uses a bounded FIFO list in `data/slots/queue.json`, protected
by a short, nonblocking `queue.lock` transaction.
`limits.admission_queue_capacity` bounds pending FIFO tickets (default 16,
integer range 1–1073741824), independently of `limits.parallel_runs`, which
exclusively caps active execution slots via `N.lock` file locks. Waiting callers
enqueue when blocked; ordinary fail-fast callers do not. The daemon uses the
explicit `enqueue_busy` option to retain a reusable process-local ticket across
fail-fast attempts, under the same capacity and FIFO rules. Overflow and
fail-fast contention remain `Busy` infrastructure deferrals. All callers may
skip older tickets whose role/workspace locks are unavailable, but never a
ready one. Skipped tickets retain their original FIFO position.

Waiting holds only a pending-liveness lock, never role, workspace or slot
locks. Before attempting admission and after acquiring dispatch locks, normal
control, stop, budget and disk guards are checked afresh; snapshots, triggers
and selectors are still evaluated after admission, not serialized in tickets.
The queue transaction performs no model calls or policy selection. Pending
lock files use fixed indices and are never unlinked; the kernel releases them
on process death. Successful dispatch removes the ticket and releases its
pending lock within the same queue transaction, so the pending place is
immediately reusable. Timeout, stop and errors invalidate the ticket by
releasing that lock; removal is immediate if the queue guard is available,
otherwise the next transaction reaps the inactive record before ordering or
capacity checks. No PID-reuse test or provider-cache TTL is needed.

Queue state is local coordination data, not authority: version 1 contains only
`version` and FIFO `tickets`; each ticket contains a unique 32-character lowercase
hex `id`, a unique integer pending-slot `owner` (not an execution-slot index),
zero to two `resources`, and required `enqueued_at` (bounded, aware ISO-8601
display metadata, never a lease or ordering input). New owners are in
`[0, admission_queue_capacity)`. Tickets without a valid `enqueued_at` are
malformed: admission read and dequeue fail closed with `Busy` without reaping or
reordering them, while valid tickets stay inspectable and cancellable. Optional
`evidence = {binding}` remains lawful without deciding validity. Drain stale
tickets before installing a build that requires `enqueued_at`.
Version-1 queues previously bounded owners and ticket count by `parallel_runs`;
reads accept owners in `[0, max(admission_queue_capacity, parallel_runs))` and
at most that many tickets so existing valid tickets can drain. New enqueues
still require a ticket count below `admission_queue_capacity` and a free owner
within its range, never raising that limit to accommodate old tickets. Resources are canonical
`project/locks/run-role.lock` or `project/locks/workspace.lock` names relative to
`data/projects`, with project and role using the normal identifier schema
(at most 63 characters). Absolute paths, traversal, aliases and other lock names
are invalid. The file read/parser
byte bound derives from the accepted owner/count bound and the largest canonical
ticket. Queue state is opened nonblocking and without following the final
symlink where the OS supports those flags; `fstat` must identify a regular file
before any read. FIFOs and other special files fail closed with generic
`Busy`, as do open/read errors (a missing state file alone means an empty queue).
On systems without `O_NOFOLLOW` (notably Windows), a pre-open `lstat` rejects
existing links and special files, but cannot prevent a concurrent replacement
with a symlink; there is no portable atomic no-follow/nonblocking open there.
The local data directory and its parent paths must remain operator-controlled.
The opened file's size is checked against the byte bound
before reading; individual reads request at most 65,536 bytes rather than
allocating for the potentially enormous configured theoretical bound. Reading
stops at EOF or after at most the byte bound plus one overflow-detection byte,
also rejecting growth after the size check before parsing. This adds no separate
total-state-byte policy; memory usage still scales with actual
state bytes. Oversized, unreadable or malformed state fails closed with `Busy`
before liveness or resource probes or queue rewrites. This is local filesystem
coordination, not a remote or network-filesystem scheduler. It does not rank
cache affinity, preempt a running driver, or change caller slot lending or writer
workspace ownership.
Only the live `Engine.run` caller owns that lease; unadmitted calls fail with
`Busy` before child inference, and children cannot lend onward. Consultation
fan-out stays bounded by `parallel_consults` and shares the daily budget;
answers fail independently and cannot edit code. Synchronous children execute
inline unless there are multiple parallel answers. Isolated calls use a fresh
context with the configured runtime policy, never caller-local lock reuse. Delegation retains the caller's
workspace lock throughout the join, preserving one writer. The caller and
its delegates share a spend ledger. Each request checks the current aggregate
and delegated wrap-up allowances under the same lock as daily admission and
debit, not against a balance sampled when the bridge call arrived.
Delegation results and retained child records report `status = "bounded"` for a
bounded child seal or typed local exhaustion, with the host-known `bound`
(`requests`, `tools`, `deadline`, `drain`, or `authority`) when present. Other
child faults, infrastructure refusals, cancellation, and result-storage failures
retain the interrupted path. Shared spend counters and non-deadline spend bounds
still constrain the caller's seal, with its final request/tool reserve intact;
pending child admission/tool refusals stay invocation-local. The returned child
result is the evidence, not grounds to reclassify a later caller provider fault.
The caller's own subsequent admissions retain their own host refusal evidence.
A resumed persistent session receives only an append-only delta (goal pin,
current snapshot pin and the ready-work/queue facts not yet offered), never the
full history again; a new or rotated session receives the full prompt with the
same current facts. The durable adapter exposes
no internal compaction event; the harness does not infer one.

`limits.session_delta_details` selects `full` or the default `elide` for both
full and resumed prompts. Before session differencing, each work/check row is explicit,
including identity, title/status/revision/wait/liveness, result and discovery
metadata, page totals, truncation and coverage. Elision replaces only
`description_preview`, `scope_preview`, `reason_preview`, and role-owned
`check_jobs` `command_preview`/`error` text with `details_reference` requests:
`mizu_work_items_read` by ID or own `mizu_check_job` result by ID. Only roles
already holding that exact read capability receive references; other roles
retain their previews. Reads are bounded live views, not frozen detail copies;
check result may acknowledge completion/import matching acceptance.
Shared-check candidates retain previews: discovery precedes validation and
`join` revalidates/subscribes, so it is not a guaranteed details read.
Only validated same-session fingerprints add `details_unchanged: true`;
new/changed rows never claim unchanged. In an intact history, a fitted
reference is compared together with the fingerprint of its underlying row.
A change to the marker alone does not resend the row. Ready-work, captured work-order inputs
and hashes, dispatch/liveness/authority and check execution are unchanged.
This display-only byte reduction makes no cross-run or provider-cache claim.

The existing atomic `prompt_state.json` cursor replaces bounded per-row SHA-256
fingerprints under `row_details` only for rows with detail references. These hash
the complete current bounded row except `age_seconds`, `doing_age_seconds` and
`blocked_age_seconds`; liveness transitions are not ignored. Cursor groups
are limited to the configured work-item page and the 32 owned checks.
Shared candidates and inline previews need no detail fingerprints. Reuse of the
fitted opening requires the validated grant and intact driver history, not the
presence of row fingerprints.
A 64 KiB managed cursor envelope accommodates their ID/digest pairs and
the protocol-bounded grant. Missing, malformed, oversized, key/session-ID/
creation-time/generation-mismatched cursors never mark details unchanged.
Grant transitions and row reuse require the same validated prior grant: the
cursor generation must match the live session, and a wrap-up requires a bound.
Fingerprints are
written only after a settled dispatch whose observed selection proves the
persistent session/generation, alongside (without replacing) grant evidence.
The session's `prompt_state.json` cursor is exact schema 1: required
`schema`, `snapshot`, `generation`, `created_at`, and `note_snapshot`, with only
`broker_grant`, `row_details`, `sections` and `opening` optional. It is replaced after
settled publication, not appended. Unversioned, unsupported or malformed
cursors are treated as absent rather than migrated: the continuing session
makes no prior-note, grant-transition or row-compaction claim, and rows retain
full details until a current cursor is written. A present `broker_grant` is a
tail-only record (`session` fingerprint, protocol-bounded tool names, exact
`bound`, `wrap_up` boolean). The fingerprint binds the observed driver's
session key, persistent ID, creation time and generation without exposing the ID in
prompts.
Unobserved/mismatched driver selection supplies no grant evidence. On the same
resumed session only, a validated prior settled-session cursor is compared
with the current broker tool surface. A changed surface
produces a compact `grant_transition` beside `unit_tool_surface`, with exact
previous, added and removed tool names. `previous_bound` and `previous_wrap_up`
record the prior physical dispatch's per-run restriction and wrap-up status,
not current restrictions or an inferred cause. Missing/stale/corrupt evidence, unchanged tools,
fresh/rotated sessions or a still-active bound produce no claim. This is
explanatory context only, never authority, and does not advance the
inbox/snapshot cursor.
Both modes carry only `goal_digest` for the charter. Every engine dispatch,
including resume, places the ordered role policy and exact pinned charter in
stable system instructions, independently of compactable unit history.
Writers pin the live operator goal, observers pin the snapshot goal, and
children inherit the parent's goal. Codex/Claude session fingerprints include that
goal's digest. Ordinary Pi applies authority sections live as described below;
pi-durable preserves its separate live-configured store identity,
with both resume-authority and turn grants binding the composed system text
through `policy_text` to refuse stale crash recovery.
Ordinary Pi (version pinned in [upstream contract](upstream.md)) uses a fixed base prompt plus host-resolved
`mizu_authority_policy_0`, `mizu_authority_policy_1`, … in source order and
`mizu_authority_charter` for the exact pinned goal. Sources are independently
read as UTF-8 with the same 64 KiB per-file and 256 KiB aggregate policy bounds
and fail-closed errors as composed policy; the configuration allows 1–16 files.
Unlike the composed-text interface, section values preserve original whitespace.
Names are synthetic, never policy source paths, and cannot collide with Pi's
managed sections. `pi-effective.json` carries `systemPrompt` (the fixed base)
and `authority_sections` (an ordered array of `[name, text]` pairs, so canonical
JSON key sorting cannot reorder sources). `system.md` is the auditable
host-owned base/section projection; it excludes Pi-generated sections such as cwd
and any unrelated extension sections, and never adds source-path labels.

The existing inline `register()` extension replaces only the `mizu_authority_`
namespace in `before_agent_start.systemPromptOptions.sections`, leaving other
extensions' current sections intact. Pi persists section diffs as positional
SystemMessages, including removals when the source list shrinks. Do not append
manual authority messages before `createAgentSession`: that API rebuilds initial
system state. Pi replay and compaction checkpoints retain current sections;
provider adapters either transmit positional updates or resolve them into the
current leading prompt according to the provider's transcript support. This is
not a promise of a provider cache hit. No extra inference or retry is introduced;
reads fail before launch, and normal dispatch cancellation/errors apply.

Only ordinary-Pi identity excludes policy text, goal digest, capabilities and
`settings.engine_tools`, as well as its already-live thinking/cache options.
Provider/model, session mode, workspace, command, resources, MCP, local model
settings, all other effective settings and **adapter digest** still bind the
conversation. Current SDK tool registration/loadout reconciles additions and
removals; historical declarations are not executable grants. Current Bridge and
host admission remain authoritative, including for finish-only continuations.
This change deliberately causes a **one-time rekey** of existing ordinary-Pi
sessions. Old directories are untouched: no scan or ambiguous adoption is
attempted. Opt-in families likewise use the new `families-v2` reference namespace,
leaving old `families` pointers untouched. Subsequent adapter changes remain
identity-bound; this is not a general family migration facility. Non-Pi and
pi-durable identity, prompts and execution paths are unchanged.

Rotation is operator policy via `[limits] session_max_tokens`,
`session_max_cost_usd`, and `session_max_age_seconds` (0 disables each).
Mizu validates `session.json` (`id`, `usage`, `created_at`, `generation`;
256 KiB) against `generation.json` (128 bytes; absent means zero). Neither
accepts links or duplicate keys. Session age starts at `created_at`, not file
modification time. Rotation commits the next generation before removing the
saved ID. Even after an interrupted removal, an older record supplies neither
resume ID nor usage; a record ahead of the marker refuses dispatch. The next
unit starts fresh with the same published snapshot and policy. `rotation.json`
records the reason and `prompt_projection.json` the mode/key (ADR-028).
A pi-durable persistent
session keeps one conversation store per generation, so rotation starts a
fresh conversation and retires the abandoned generation stores, while an
undisturbed retry reuses its generation and resumes the active run.
Ephemeral and one-shot pi-durable runs never share a store: each run gets
a distinct key that is stable across retries of the same run.

Rotation alone does not prove that an opening remains in context. Pi-durable
reports `opening_identity` on a sealed first submission only when the settled
conversation is idle, has no pending compaction, has no request-transforming
hooks and its context head predates that input (or there is no head). This
fingerprint binds the store generation, request ID, prompt digest and head ID.
It is recorded with that turn, never copied into a separate history. The
driver reads only the completed turn at the store's autoincrement watermark
and its completed run. An interruption, continuation, compaction or retirement
therefore cannot cause a search backwards to an earlier successful opening.

Repeated failures pause a project. A restarting worker inspects actual files and
previous failure evidence before further action. It does not resend the last
command blindly, run `git reset --hard`, or manufacture a successful observation.

The unit opening carries protocol framing, role-selected projections, run ID
and clock. For drivers that prove history continuity (pi-durable), the settled
cursor's `opening` binds the driver identity to section and row hashes. A match
on the next dispatch omits unchanged sections. Lists with stable IDs can send
only changed entries: `changed_rows_only` names those sections and lists IDs
no longer on the bounded page, **not** necessarily deleted. Other lists are
replaced as a whole. Open and ready work compare timestamps and wait states,
not ticking age counters (including nested blocked age). Ages are samples at
last display; changed rows carry fresh samples. Nonempty delivery obligations (including acknowledgments,
queue bodies, check results and requester conclusions) remain explicit.
Opening drivers identify sections to keep intact from the fitted JSON and
supply their handoff callbacks at the same time. Only crossing into dispatch
runs these callbacks; merely rendering a prompt cannot consume a conclusion.

The index describes the complete current projection after queue budget fitting,
not just the transmitted differences. It is omitted if it would exceed the
cursor bound. Missing evidence, compaction, rotation or a failed dispatch
before retry means sending the ordinary unsuppressed projection. Reductions
never displace deliveries to fit a larger change description. The first
handoff's `prompt_projection.json` reports `prompt_bytes` and `section_bytes`:
UTF-8 JSON value bytes before reduction, `repeated_bytes` evidenced by matching
sections or rows, and `sent_bytes` after reduction (no keys or separators
between sections). Divide summed repeated bytes by summed original bytes for
the known repeated share; zero without proof is not a provider cache claim.
The `open_work_items` counters reflect rows sent, not inherited rows.
All work judgment lives in the role policies under `policies/`. Likewise the `report`
fallback document (used by `mizu report` with no LLM) and the smoke probe goal
are labeled mechanism/test vectors, not policy.

## Performance model

Idle polling is ordinary Python and filesystem reads. Observer change detection
avoids no-change reviews. Content-addressed storage reduces repeated file bytes;
prompts and wire records have bounds; consultations have bounded concurrency;
experimental output is capped. There is no latency/throughput benchmark claim.

Each execution command starts a fresh container. This intentionally trades some
startup latency for isolation and simple cleanup. Each work unit starts a Pi
process but can reuse its durable session. Large monorepositories pay for a
bounded tree scan per capture; tune exclusions and limits or split projects.
Before adding caches, workers or a distributed queue, measure this cost on the
actual repository and preserve the publication/security contracts.

The updated publication/history, run, pagination and retention contracts are documented in [completion-contracts.md](completion-contracts.md).

## Declarative model selection

`selection.py` evaluates bounded predicates and persists observed availability;
`classification.py` supplies attributes through rules and optional existing-driver
inference. Runtime resolves a profile once per work unit. Ranking, error matching,
recovery and classification meaning are operator TOML/Markdown, with no provider
heuristics. See [the selection contract](model-selection.md) for trust, evidence,
unknown values, cancellation, limits and explicit activation.
