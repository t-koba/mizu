# Architecture decisions

One short entry per lasting decision: context, decision, consequence.
Entries are historical records: they name the mechanism in force when written,
which later stages may have deleted in favour of queues and policy text.
Interface schema, bounds, trust, retry/cancel, evidence, and failure
stay in the module docstrings and docs/.

## ADR-001 — Local files and operating-system supervision
JSON/Markdown files, atomic publication, flock, and systemd user units
instead of a database, queue, and scheduler. Records stay inspectable and
recovery explicit; multi-host coordination is not supported.

## ADR-002 — Isolated commands, not host tool wrappers
Model commands run in a rootless container with fixed mounts and limits;
the editor is a separate capsule. No host shell fallback and no
permissions that are policy text only.

## ADR-003 — One integrating writer, many independent observers
Models and review processes submit evidence or proposals through declared
queues; one worker owns integration and records each disposition. Read snapshots anchor to one
published state, avoiding cross-agent edit races.

## ADR-004 — Explicit update promotion
The operator stages checked source and flips a symlink only while
projects are paused and services stopped. No model self-deploys or
changes safety policy; private configuration is preserved.

## ADR-005 — Accountable limits, not invented monetary guarantees
Enforce provider admission counts, runtime, output, and container
resources outside the model, and retain reported usage. Request counts
are never presented as currency limits; billing caps stay explicit.

## ADR-006 — Mechanism/policy separation line
The mechanism owns safety, resource, and evidence invariants plus the fixed commit
vocabularies; policy owns who, when, in what words, and what counts as good. A knob is
added only when an operator would plausibly turn it; otherwise the constant stays in code, named here.
Fixed in code (not knobs): smoke probe 4 requests / 5 tools / 120 s (`smoke.py`); framing
`PREVIEW_BYTES` 128 KiB / `READ_PAGE_CHARS` 8,192 / `MAX_FRAME` 1 MiB / `SCRIPT_MAX` 64 KiB (`fs.py`); include
8 deep / 32 files / 1 MiB total / 32 entries per file (`config.py`); role policy 16 parts /
64 KiB each / 256 KiB total; sandbox verify-command fan-out 32 (`project.py`) and
`--userns=keep-id` floor (`sandbox.py`); lock liveness 30 s (`fs.py`); usage
record reads capped at 1 MiB; usage-summary defaults of 5000 runs / 200 recent
entries can only be lowered in `[usage]`; fault taxonomy
`INFRA_WAIT=(Busy, InfraExceeded)` (`runtime.py`/`errors.py`). Tunables live in
`[limits]`/`[vcs]`/`[usage]` with defaults in
`docs/configuration.md`.

## ADR-007 — Current native engine adapters
Profiles select engine, provider, model, session mode, and native options explicitly,
forwarding native thinking/effort values without a common list. Role capabilities authorize
Mizu operations and `engine_tools` authorizes extra native tools; approvals never expand grants.

## ADR-008 — Upstream sync via trusted argv adapter and `sync` capability
The operator-configured `[vcs]` command speaks bounded JSON over stdin/stdout with a
timeout and no shell; the host fetches upstream refs and injects them read-only. The
`sync` capability lets the writer merge or rebase, resolve conflicts, then verify and publish.

## ADR-009 — VCS publish behind recorded human approval, read/publish split
`vcs_read` cannot publish; `vcs_publish` needs an accepted `GO <branch>` insight carrying
the exact `code_digest`, with the accept decision bound to that same insight revision.
Stale digests and revisions are refused. CI status uses the dedicated bounded cache and
SHA/check/run-aware wake path; receipt-pinned CI waits deliver success or failure.
CI results do not create duplicate insight decisions.

## ADR-010 — Config `include` of shared TOML fragments
A root-only `include` array merges shared fragments before validation, giving one reviewed
base across configs. Tables deep-merge, arrays never concatenate, and duplicate leaves name
both files; paths stay relative to the includer with symlink, depth, and size bounds.
Bounds (fixed, `config.py` `MAX_INCLUDE_*`): depth 8, files 32, total 1 MiB, 32 entries per
file, entry 4096 chars, `.toml` only. Full schema/bounds/trust/retry/evidence/failure in
`docs/configuration.md` "Shared fragments" and `config.py` docstrings.

## ADR-011 — Non-blocking work via park-and-continue worker policy
No new mechanism: while runnable work remains, the worker parks the stalled item in state
and finishes `continue`; `blocked` is reserved for when every item waits on the operator.
`needs_operator_input` keeps meaning "nothing further without the operator".

## ADR-012 — AGENTS.md holds contributor rules only
`AGENTS.md` keeps contributor rules and points at the operator docs for
deployment, credentials, scheduling, and promotion. Procedure lives in one
place, so contributors cannot mistake it for something to encode in code.

## ADR-013 — Unambiguous smoke probe with a bounded 4-request margin
The paid, read-only live probe names the exact file to read and caps spend
at 4 requests, 5 tools, and 120 s, clamped below operator limits. Paid
spend stays bounded while one benign extra step fits. The probe system
prompt is fixed probe policy, independent of operator consult text, so
smoke tests the engine/provider path only.

## ADR-014 — Stable CI dedup body excludes the volatile log URL
CI failure insight bodies cover branch, sha, check, and the trust label
only; the per-run log URL varies, so persisting it broke dedup and aborted
the poll tick. The latest URL stays available through `vcs_read`.

## ADR-015 — Rootless Podman keeps the host uid via `--userns=keep-id`
Rootless Podman runs pass `--userns=keep-id` alongside `--user`, keeping
the host uid inside the container so the workspace stays readable with an
empty user `containers.conf`. Docker and single-id modes are unchanged.

## ADR-016 — Resume rebase plus infrastructure-wait deferral
`mizu resume` resets per-role `consecutive_failures` to 0; `Busy`/`InfraExceeded` waits
defer instead of counting toward the auto-pause brake. Errors are still recorded and raised,
so real faults stay visible while budget, disk-reserve, and lock contention wait.
Gate is `INFRA_WAIT=(Busy, InfraExceeded)` on exception type via `is_deferred(exc, context)`
(`runtime.py`); only daily-budget and disk-reserve guards raise `InfraExceeded`
(a `LimitExceeded` subclass), never by message text.

## ADR-017 — Narrow infra-wait deferral to budget/disk guards
The deferral gate narrows from `(Busy, LimitExceeded)` to `(Busy, InfraExceeded)`: only
daily-budget and disk-reserve guards defer. A host-side budget refusal on the Pi transport
defers by recorded type, never by message parsing. Every other `LimitExceeded` site
(engine deadlines, RPC/tool/request bounds, file-count and snapshot bounds) still counts
toward the brake; see `runtime.py`/`errors.py`.

## ADR-018 — Operator-channel publication approval
`GO <branch>` approvals count only from the operator channel with an
operator-run accept decision on the exact current insight revision; revising
the GO content requires a fresh decision. Model submits and decides are
refused as forged. Configs combining publish with insight submit/decide fail to load.

## ADR-019 — Digest-bound publication adapter
As refined by ADR-049, `vcs_publish` sends the approved whole-capture
`code_digest` as `digest` and a separately versioned public-source projection.
Before mutation the adapter must establish the capture identity from approved
capture/export material, then independently compare the Git tree's curated
source manifest to the projection digest. The filtered tree is never hashed
as if it were the whole capture. The schema-3 publication ID binds both
identities. Missing or mismatched echoes are refused; echoes are identity
acknowledgements, not independent proof of adapter verification. An adapter
unable to validate the whole-capture target must refuse, not claim it did.
External receipt schemas 3, 4 and 5 are the current projection, lineage and
snapshot-bound variants. Schemas 1 and 2 are refused on read and require an
external migration; the product does not convert them.

## ADR-020 — Reserved role names keep the operator channel unforgeable
Config load refuses the role names `operator`, `vcs`, and `editor`, so a
model role cannot author insight bodies that a later human accept would
record as operator-authored.

## ADR-021 — Bounded opt-in daemon VCS polling
Daemon upstream and CI polling require `vcs.poll_enabled` plus a command, at the configured
cadence. One project polls once per tick under a lock with shared poll state; over-long branch
lists and timeouts become poll events rather than daemon failures. Cadence and caps are policy:
`poll_interval_seconds` 300, `poll_status_timeout_seconds` 15, `poll_fetch_timeout_seconds` 30,
`poll_max_branches` 4 plus `poll_max_ci_wait_targets` 16 for distinct receipt-resolved branch/SHA pairs (see `[vcs]` in `docs/configuration.md`). Calls are bounded but the serial worst case can exceed the 300 s default cadence.

## ADR-022 — Per-project request budget with an optional shared total
Day-files keep a shared aggregate plus a per-project map, so `daily_requests` caps each project
and `shared_daily_requests` (0 disables) caps the shared total. Budget reports show both scopes,
so one project's usage no longer stops another under a smaller limit.

## ADR-023 — Change-gated observers
`on_change` observers, including every `review_verdict` capability holder,
compare `code_digest`, so state-only republications do not reschedule them and a
no-action wake cannot loop model calls. A review holder's observed cursor keeps
the reviewed input snapshot as evidence beside the immutable receipt, but its
approval transfers to a same-code successor; a changed digest re-arms review.

## ADR-024 — Bounded run-evidence retention for bulky engine logs
Operator-set `[limits]` day counts gzip raw run event logs at N days and drop them at M days
(0 disables a stage); `mizu prune` reports and applies both stages. These log clocks do not
expire lifecycle records, snapshots or decisions. Whole-run retention now uses the separate
`run_retention_days` policy described in configuration; expired run output is no longer
available to usage, while permanent ledgers remain. Defaults
`event_log_compress_days` 7 / `event_log_retention_days` 31; age is file mtime, the `.gz`
keeps the raw mtime so the drop clock does not restart, and only top-level
`runs/*/` `*-events.jsonl` and `diagnostics.txt` (plus `.gz`) are candidates.
See `docs/configuration.md` "Limits" and `mizu prune` help.

## ADR-025 — Policy audit moves daemon poll bounds to config
The audit moved only the daemon poll bounds into `[vcs]`; the proposed dashboard
projection remains unshipped. The usage-summary scan and output caps now live in
`[usage]`, preserving their defaults and allowing only downward adjustments. Spend
caps, the fault taxonomy, framing/memory bounds and sandbox floors remain fixed;
blocking lock deadlines were later moved to `[limits].lock_timeout_seconds` by ADR-026.

| Bound / setting | Value | Disposition | Why |
|---|---|---|---|
| `SMOKE_REQUESTS/TOOLS/SECONDS` (`smoke.py`) | 4 / 5 / 120 s | Stays fixed | Paid spend cap with one benign-listing margin; opening it opens spend |
| Infra-wait classes (`Busy`/`InfraExceeded` defer, `LimitExceeded` counts) | type-based | Stays fixed | Fault taxonomy prevents hiding real faults; operator controls brake via `max_failures` plus budget/disk thresholds |
| `POLL_CALL/FETCH_TIMEOUT_CAP`, `MAX_CI_BRANCHES`, `MAX_CI_WAIT_TARGETS` (`mizu_development`: `vcs_poll_policy`, `ci_polling`, `ci_waits`) | 15 s / 30 s / 4 / 16 | Configured policy | Bounded per-call and per-tick work; `[vcs] poll_status_timeout_seconds`, `poll_fetch_timeout_seconds`, `poll_max_branches`, and `poll_max_ci_wait_targets`. Distinct branch/SHA wait reads are shared across waiters; the serial all-timeout case can exceed the 300 s cadence. |
| `poll_interval_seconds`, `pending_insights`, `prompt_snapshots`, `history_index`, `retention_days`, event-log days | configured | Already policy | Existing `[limits]`/`[vcs]` knobs with documented defaults |
| `PREVIEW_BYTES`, `READ_PAGE_CHARS`, `MAX_FRAME`, `SCRIPT_MAX`, insight/report/finish/consult/search sizes | 128 KiB / 8,192 chars / 1 MiB / 64 KiB / 60 KiB / 48 KiB / 12+32 KiB / 8 KiB+8 / 1k+4k | Stays fixed | Framing and memory safety: unbounded reads or messages risk OOM and protocol desync |
| `MAX_WEB_WORKER_INPUT_BYTES` (`web_worker.py`) | 3 MiB | Stays fixed | Covers 2x canonical expansion of the 1 MiB TOML budget plus escaped valid probe input; parent and child reject overflow before parsing |
| Sandbox termination, `MAX_VERIFY_COMMANDS`, include depth/files/bytes, web redirect/media | 1 s+5 s / 32 / 8+32+1 MiB / 3 | Stays fixed | Termination, fan-out, recursion, and transport safety floors |
| Restore `--max-bytes` / `--max-members` defaults | 1 GiB / 100,000 members | Explicit per-restore policy override | Separate finite archive-byte and archive-work budgets; defaults preserve the safe refusal behavior, while an operator may raise a reviewed restore invocation explicitly |
| Usage summary bounds (`[usage]`) | 5000 runs / 200 recent entries / 200 affinity runs / 200 rows / 20 unknown keys | Moves to policy | Defaults preserve existing scan/sample behavior; settings only reduce work or displayed rows/keys |
| Usage record JSON read cap | 1 MiB | Stays fixed | Records stay bounded and complete on disk |

## ADR-026 — In-process lock guard with configured acquisition deadlines
`fs.lock` acquires an exclusive advisory lock; `fs.shared_lock` acquires a read-only
shared lock on the same stable lock file. Readers can overlap, but writers exclude both
modes. Both use a per-canonical-path guard for threads and `flock` (POSIX) or byte-zero
`LockFileEx` (Windows) across processes. All participants must cooperate and must not
unlink or replace the lock file. `create=False` leaves a missing lock absent and raises
`FileNotFoundError`. `held(path)` reports successful exclusive ownership in this process;
`held(path, exclusive=False)` includes shared holders. Only exclusive ownership by the
current thread is eligible for scoped reuse. Both modes use the same diagnostic stages.

`[limits].lock_timeout_seconds` owns the host/load-dependent blocking deadline:
integer 0–86,400, default 30 seconds, applied separately to the in-process guard and
cross-process kernel retry loop on POSIX and Windows. Zero permits one immediate
attempt per half, never an unlocked success; contention still fails as `Busy` and
nonblocking acquires never wait. The finite ceiling reuses `MAX_WAIT_SECONDS` as policy,
not as an OS restriction.

Configuration loading and project construction never mutate a global timeout. Execution
boundaries bind a configuration-local context, explicitly including tool/consultation
threads and daemon reloads, and restore the previous context on exit. A lock captures
one value for both halves; standalone primitives retain the 30-second default.
Embedding lower-level operations requires `with config.runtime_policy(): ...`.

## ADR-027 — Composed role policies from ordered Markdown parts
A role's `policy` accepts one path or an ordered array of paths, composed in order as the
policy portion of system instructions and the policy digest. Operators share principles across
roles without an external concatenation step; any part change re-keys normal engine sessions
(pi-durable uses live configure and grant checks), and missing or oversize parts fail closed.
Bounds (fixed): at most 16 parts, each at most 64 KiB, 256 KiB total; see "Roles" in
`docs/configuration.md`.

## ADR-028 — Persistent-session delta prompt and rotation as policy
A resumed persistent session receives only what changed since its last unit; new, compacted,
or rotated sessions get the full unit prompt with the exact published state.
Both unit prompt modes carry `goal_digest`; the composed policy and pinned charter
are stable system instructions on every dispatch, including resume.
Rotation past token, cost, or age `[limits]` keys records the new session key and reason.
Rotation only freshens context: the generation bump lands before the old
session record is removed, so a failed transition never silently resumes
the prior conversation, and an abandoned generation store is retired only
after it verifies as terminal (every run settled, no started/unknown
turn) — active, unknown-completion, corrupt, or uninspectable stores are
retained for the operator. Time-based reaping stays per-store and likewise
requires known terminal run/turn states and a recorded, valid result; otherwise
the store remains available as recovery evidence.

## ADR-029 — Budget day follows the configured timezone
Day-files name the date in `timezone` (UTC default unchanged when unset) via
`config.resolve_timezone`, so the reset that fired at 09:00 JST now fires at
midnight Tokyo time; each record carries the `zone` that wrote it alongside the
ISO date. Projects sharing one `data_dir` should share one `timezone`: different
zones name different days for the same instant, splitting the shared total across
day-files. Reaping (`retention_days`) uses each caller's zone window and stays best-effort.

## ADR-030 — Immutable publication receipts anchor exact-SHA waits
Publication identity is a per-publication receipt, not a mutable branch head: it
binds the source Git commit and approved `code_digest` to the exact destination
branch and published commit SHA, plus the approval/run reference. The trusted
adapter must return that published SHA under a stable publication ID; Mizu does
not infer it from a later branch observation or CI result. Store the receipt as
durable project evidence and let waits address it directly rather than scanning
run history. Record intent before the external side effect; retry/recovery must
use the same publication ID, and an uncertain outcome without adapter
reconciliation stays unresolved rather than creating a second publication.
`code_digest` remains the exact-content approval binding, distinct from Git
commit identity.

The first structured CI wait targets the receipt's published SHA, never merely
the branch. Its declared check predicate is satisfied only by terminal evidence
for that exact SHA (green or red); missing or pending check evidence leaves it
unresolved, and failure wakes the item but does not mark the work done. Branch
movement cannot satisfy or erase an older wait; if exact-SHA evidence is
unavailable, the wait remains visibly unresolved rather than inferring a result
from the new head. Review, promotion, and installation waits remain later
slices.

## ADR-031 — An operator-run publisher may record its publication post hoc
The operator's own harvest publishes approved commits to the development branch
outside the product, so those publications leave no durable source-to-published
identity and no wait can be pinned to their published SHA. A publication by an
operator-run publisher may therefore be recorded post hoc as a durable receipt
anchored by code digest, branch, published SHA and approval reference. The
record is create-only and idempotent: an identical request replays the stored
receipt, a conflicting one is refused, and the write never overwrites. It is
readable through the same validation path as the product's own receipt, so an
exact-SHA CI wait can be pinned to it.

Consequence: the product never infers a published SHA from a branch head. A
recorded receipt is operator-asserted evidence; CI evidence must still confirm
the exact SHA it names, and the product's own publish path keeps its
intent/dispatch/receipt trio unchanged.

## ADR-032 — JSON nesting depth is a product bound, not an interpreter limit
`loads_finite` bounded a JSON document by size and by the runtime's recursion
limit, so the accepted nesting depth depended on the Python version: a deeply
nested frame was refused on 3.11-3.13 and parsed on 3.14, where it reached a
tool handler. The product supports all four versions, so the same hostile input
must be refused everywhere. `MAX_JSON_DEPTH` (64) is therefore a fixed
mechanism bound beside `MAX_FRAME`, and a document deeper than it is refused
before it is parsed, so a hostile frame costs no allocation and no version
sees a different outcome. It is not a knob: no legitimate frame, tool
argument or recorded document in the product nests that deep. The bridge, the
MCP loop and the MCP proxy keep their existing invalid-frame refusals, so the
depth refusal is reported the same way as any other unparseable frame, and the
`RecursionError` mapping stays as a backstop.

## ADR-033 — A capture limit names its cause and reaches the writer
The snapshot capture failed closed on a workspace file above the per-file byte
limit, but the error carried no path: the run ended interrupted, its finish
was never published, health counted a failure, and three such runs paused the
project without telling the writer that owned the workspace what to remove.
Every capture bound now names what tripped it, the path with its size against
the per-file limit, the running total against the snapshot byte bound, or the
file count against the count bound. A writable role's `finish` checks the same
bounds before it seals, so an unrepresentable workspace is refused with the
offending path while the writer can still remove or ignore the file and finish
again in the same unit. The capture stays authoritative at publication time;
the finish check only reads file sizes, and a failure there names its cause in
the error itself, so the publication path reaches health as well. The recorded
cause is the one that still applies: it is set when a capture fails, kept
while it applies, and cleared when a capture succeeds. It is recorded in the
run record, the health record and the pause reason, and the next unit of that
role reads it from its context, so the same stray file is not rediscovered
from scratch and a resolved cause is never read as a live blocker. Nothing is skipped or truncated: a file the snapshot cannot hold stays
a visible refusal, and the limits keep their current defaults.

## ADR-034 — Both Pi engines resolve the pinned model from the same source
The two Pi engines resolved a profile's exact `provider/model` differently: the
`pi` engine built its model runtime from the engine directory's `models.json`
plus Pi's bundled catalog, while `pi-durable` resolved built-in providers only
and refused an operator-defined model with "Configured exact model is
unavailable on pi-durable". The persistent worker therefore could not run a
model that every other role could, and Pi's bundled catalog trails provider
releases by days. Both engines now resolve the pinned model through Pi's own
`ModelRuntime` over the same two sources, so one `models.json` defines a model
for every role. The durable adapter reads the shared login store through Pi's
own file-backed auth store, which removes the in-adapter credential store and
its lock handling. Everything that held before still holds: the exact pin
fails closed for an unknown model, a provider without configured auth never
reaches a model (the durable engine refuses before the submission, while the
pi engine's session fails at the provider), per-request admission and usage are
unchanged, and credentials stay out of evidence.

## ADR-035 — CI runs are requested at an exact published commit
CI starts from a push, so every publication spends a run whether or not the
work needs one, and a writer cannot ask for evidence about the exact commit it
published. `vcs_request` asks the provider for one run per workflow at one exact published
commit: the target is a completed publication receipt, never a branch head,
and the product verifies every returned run's workflow and SHA. Each workflow
attempt binds the receipt, SHA, workflow name and attempt number, independently
of the adapter batch. Markers precede dispatch; validated outcomes settle
independently, and only the exact workflow's typed `not_dispatched` permits its
next attempt. Unknown or omitted results stay unresolved and are reconciled only
by observation. The role capability and a host-only configured CI driver are
both required; its outcome queue is readable policy data, while the durable
request ledger remains authoritative for retries and waits. Ref handling stays
provider policy: the product never creates or deletes a ref to target a commit.

## ADR-036 — A drain is recorded as a drain, and a drained unit keeps its finish
A drain that reached a running `pi` unit was recorded as if the unit had run out
of requests: the run ended interrupted, its finish was never published, and the
record said "Per-run provider request budget exhausted", which points an
operator at the wrong bound. The shared admission handshake now carries the
bound kind, so a drain is named a drain wherever it surfaces (run record,
health, events), the durable launcher reports the kind it was given instead of
always the request budget, and a drained unit on the `pi` engine takes the
same wrap-up as on `pi-durable`: it records its finish state and yields instead
of being interrupted as an admission failure. The request budget keeps its own
cause, and the per-request budget bound is unchanged.

## ADR-037 — A CI minute is runner wall time, and the per-day view is a local sum
The cost of a CI run is not a bill. A provider charges for minutes only where
it charges at all, and what it charges applies per-job rounding and per-OS
multipliers the product never sees, so the product derives its own measure: the
sum of the `job_seconds` it recomputes from each check's reported instants.
That measure is runner wall time, and it is labelled as such, never as a
saving. The adapter contract this product drives exposes
no provider usage endpoint, so nothing about a provider's billing enters the
measure.

The read-only `vcs_read ci_costs` projection derives observed subtotals from
validated `CiRequests` dispatches and exact publication-ID status reads, not
another mutable cost store. The host resolves the receipts and passes the page
and their results to an operator-owned `ci_costs` observation driver through
the generic host seam; the kernel no longer contains the join, and an
unconfigured driver fails closed. Its page is 1–8 requests (default 8), offset
0–999 (default 0); the shared local scan remains bounded to 10000 directory
entries and 1000 candidate records. `ci_requests` itself remains provider-free
and unchanged. Each distinct receipt in a cost page causes at most one status
read, using the existing receipt/branch/SHA validation and retained evidence;
no head lookup or rerun. Status failure is explicit unavailable evidence, not
an absent dispatch or a retry.

The identity contract adds an optional complete status bundle: existing opaque
`run` (1–128 characters), opaque `group` (1–128) and `namespace` (1–256), and
`attempt` (integer 1–1073741824, not a boolean). Text is nonempty and rejects
terminal controls; no provider syntax or equality between group and run is
required. Supplying group, namespace or attempt requires all fields including
run. Malformed/partial bundles deny the entire status response; legacy rows,
including run-only rows, remain valid but unattributed. The adapter attests a
fixed namespace; conflicting namespace attestations within a page refuse
attribution (`namespace_conflict`). This namespace is external-untrusted adapter
evidence, not independently proved provenance. No identity is inferred from
URLs, check names, timestamps, run-only fields or optional receipt lineage.
Provider-specific status identity fields are not accepted; retained evidence
is not rewritten. Ordinary status settlement and run-based wake are unchanged.

The join checks validated request/publication identity and SHA, then exact
execution run IDs explicitly recorded in the outcome's `runs[].run_id` (not
group). Deduplicate exact namespace/run/group/attempt tuples within the page;
real attempts and distinct runs/groups count separately. Attribute to the UTC
dispatch day even across midnight; conflicting durations, SHAs or dispatch days
for one execution are excluded and reported. Per-request coverage preserves
unresolved dispatches, unavailable or missing checks, identityless/unmatched
rows, running and durationless rows, and unobserved run IDs, with successful
status evidence references.
`observed_wall_seconds` is null without timed attributed executions, not zero.
The protocol documents all fields and bound/failure behavior.

There is no complete-enumeration proof in this adapter contract: every result
is `coverage: partial`, including an untruncated page. `total`, `next_offset`,
`truncated` and `scan_stopped` describe the bounded request page, not execution
completeness. Pagination is positional, and deduplication and sums are
page-local: pages and repeated polls must not be added as daily totals.
Runner wall seconds never claim billing, credits, CPU time or savings. No new
configuration, policy, CI request, private-state scrape, external adapter
change or persistent second authority is needed for the cost projection; the
CI request outcome contract is specified separately in ADR-035.

The local listing shows attempts per day, including terminal no-spend and
unresolved outcomes; only recorded runs participate in the cost projection. A
run's own record names the requests it attempted, their identity, UTC dispatch
day, covered work items and state. A later answer never moves an attempt to
another day. An unknown or unreadable outcome leaves
the attempt named as unresolved rather than hiding it; an exact terminal
no-spend outcome remains visible but has no run timing. These count views and
the existing status timestamps remain independent of the derived numeric
projection.

The seven-day bound on a reported job is a bound on an untrusted duration:
the product refuses a value it cannot sanity-check, and the refusal covers
the whole status response rather than silently dropping one row. A provider
can report a longer span (a self-hosted agent whose job timeout is
unlimited), so the bound refuses values a provider may produce; it is a
product rule, not a claim about every platform.

## ADR-038 — A closure names the tree that carries its delivery
Historical design; the live-workspace closure guard is superseded by ADR-050.

A work item was closed against any retained published snapshot with a passing
verification, so the evidence could speak for a tree the delivery never
reached: the closure named one tree and the reason named another. The ledger
now derives the tree the workspace presents and binds the closure to the
published snapshot that carries it, so the record states the delivery tree
instead of asserting it in prose. The caller supplies nothing new: the
delivery tree is derived, the writer's operation keeps its parameters, and a
closure whose tree cannot be derived fails closed.

An older published snapshot that carries the same tree is still a valid
binding. An ancestor with a different tree is not, and the reason is what the
ledger can establish rather than what the tree happens to be: the delivery
happened at an unknown point in the workspace's history, so the only tree the
ledger can show contains the delivery is the one the workspace presents.
Binding an older tree would be a guess about where the delivery happened, so
the closure names the tree it can prove and the evidence is that tree's own
verification.

The consequence is a closure window, and it belongs to the rule rather than to
an operator's convenience: the tree a closure names is the tree the workspace
presents when the closure is made, so that tree must be published and verified
first. A delivery made in an earlier unit is therefore closed against the
current tree, which contains it, and a verification that has not passed blocks
the closure until it has. The writer waits a unit for the publication rather
than binding a tree that does not carry the delivery.

The claim is the binding, not a copy of it: the record's copied verification
carries the bound snapshot's code digest, and that digest is the tree the
closure names. The record repeats it in `delivered_tree`, which also marks the
closure as one made under this guard. The recorded `completion_rule` decides
whether that proof is required: a done record whose rule required a snapshot
but states no tree is refused, never read as history. A rule that did not
require a snapshot (holder attestation) is bare by design, and only a record
whose provenance is unknown stays readable without the claim. The product's
own write and restore paths never rewrite a record's fields, so the claim
cannot be lost by them; an operator's repair that rewrites records must
preserve the field.

The guard is a property of the ledger that accepts the closure, not of the
published tree: the mechanism ships in the product, and the managed histories
state the tree on every done record, so the claim is present wherever a
closure can be read.

## ADR-039 — The container sweep runs under the role's admission exclusion
A role invocation holds its role's exclusion for its whole run, so the
kernel releases that lock exactly when the invocation ends, whether it
finished, failed or was killed. The service cleanup that removes leftover
labelled containers took no such lock, so a sibling service's stop cleanup
could remove the containers of an invocation that was still running. The
sweep now runs under that exclusion: the invocation that owns the role
sweeps its own leftovers, and any other sweep is refused while the role is
live and reports the refusal instead of removing anything. Once the owner
exits, the next sweep removes the orphans. A delegated child is an
invocation of its own role and takes that role's exclusion for its whole
life, so a role runs once at a time in a project, delegated children
included, and a delegation to a role that is active is refused. A host-side
workaround that holds the same lock around the cleanup command must be
removed when this ships: two holders of one inode would keep the sweep from
ever removing an orphan.

The exclusion has one definition, in the module that admits invocations, and
every caller takes that path: the invocation, the sweep, the delegated
child, the storage maintenance and the recovery probe. A sweep that
protected a different file than the invocation holds would leave the defect
in place with a green suite, so the paths are shared rather than written
out, and a regression runs a live invocation and shows that the sweep finds
its exclusion.

A project-wide sweep excludes every configured role together with every
exclusion that exists in the project, and both are needed. The existence
of a lock file is not a liveness fact: the file appears when a role takes
its exclusion and is never unlinked, so a role that has not run yet has
none. The configured set is what closes the window: the set is read before
the container listing, so a role that starts inside that window would
otherwise be unprotected — but a delegation only names a configured role,
so holding every configured role's exclusion keeps any role from starting
inside the sweep's own window, including a delegated child whose role the
project does not enable. The storage maintenance takes the same set, so a
delegated child is excluded from maintenance as well.

## ADR-040 — A delegated child stops when the project drains
A drain stops new runs and moves a persistent session to a reduced-grant
wrap-up, but an ephemeral delegated child had no such move: it kept running
until its own deadline while its parent waited for it, so the draining
parent could not finish either. A delegated child now stops at the same
safe boundary the drain wrap-up uses. No request is admitted after the
drain, no in-flight work is discarded, the work the child already did
stays in the caller's workspace, and the child reports the interruption
to its caller, which then seals under the drain bound. The outcome is
truthful rather than silent, and a draining parent is no longer held by a
child that cannot finish.

One rule holds for every engine. The admission paths differ — the Pi
handshake, the shared admission the Claude and Codex adapters use, and the
durable launcher's reported bound — so the refusal the drain bound requires
at an admission boundary lives in one place, and each path asks for it. A
delegated child is stopped by all of them; a unit with a session to preserve
wraps up under the reduced grant as before.

The Pi engine crosses the drain boundary from two places, not one: its
request admission and the transport poll it makes between provider
requests. A child that meets the drain between two requests is stopped at
that poll too, by the same refusal, so the child's outcome does not depend
on which crossing noticed the drain.

The child's refusal is the shared handshake's own text, the one the durable
launcher classifies as the drain bound. A refusal it does not recognise is a
provider failure, so a child's stop would be recorded as a launcher failure
instead of the bound the drain is; the host therefore classifies the child's
stop itself, before the adapter's error mapping can turn it into a wrap-up.
One vocabulary, one rule, every engine.

## ADR-041 — A long check runs as a job, and the unit does other work while it runs
A verification, an experiment or a read-only command blocked the worker for
its whole duration, so the unit could not read the ledger, look at
evidence or research while the check ran, and a check that outlived the
unit's budget was lost with it. With the `check_job` capability, those
calls return a job instead of a result: the job runs against a frozen copy
of the source in a bounded runner that takes compute slots independently of
model admission, and the unit continues with work that does not depend on
the check. A result is imported only while it still matches the current
source digest, the configured commands and the environment, so a source
change cannot inherit a passing result. The unit ends with `outcome=wait`
and `wait_for_check`, and the job's completion resumes it.

The boundary is explicit. Writable execution stays synchronous, because it
writes the live tree its caller owns. A check job's asynchronous execution
and per-role `check_job` capability are separate from the project-local
sharing decision recorded in ADR-052. A preserved build artifact is not
validation evidence. The capability is opt-in per role, so a role without it
keeps the synchronous behaviour.

## ADR-042 — Adapter startup is bounded by host-relative evidence

A single fixed timeout can refuse a managed adapter that is still loading its
SDK. Use a per-engine host record and derive the bound as twelve times the
largest recorded interval, with a 60 s floor and 150 s ceiling. If no probe
measurement completes, the floor remains the fallback. Completed refusals are
measurements too; a timeout with no answer is not.

The measurement endpoints are deliberately distinct. `doctor` and
`check-cli` run a one-shot probe and measure from process spawn through process
exit, then run the probe under the derived bound. Managed runtime startup
records the interval from child spawn to its first protocol response: Pi's
first `get_state` response, Claude's first `ready` event, and Codex's matching
`initialize` response. A refusal response is recorded before it is classified;
a child that never responds contributes no runtime sample. The shared record
keeps the largest interval for that engine together with the endpoint that
measured it, and the published evidence names that endpoint, so the two
measurements are never published as one unlabeled number.

The published pair always satisfies the rule the product publishes: the
published cost is the one the bound was derived from, so the bound is twelve
times that cost, at least 60 s and at most 150 s. A record this host cannot
read or write holds no measurement the surfaces can share, so the product
publishes no cost and the floor bound rather than a cost beside a bound that
did not come from it. A record file that cannot be parsed holds no
measurement either, so the next measurement replaces it instead of leaving
the host at the floor for ever.

The runtime bound applies only to the initial startup/initialize exchange.
Codex app-server RPCs after `initialize` keep their existing 30 s response cap.
`pi-durable` runtime startup remains governed by its existing transport deadline
and does not consume this managed-handshake record. Its one-shot doctor/check
probe is still bounded as a probe, not as a runtime handshake.

A timed-out probe names the applied bound and is not reported as a missing
capability. An external signal kill is identified as such; if the product
selected a stop reason before terminating its child, that reason stays primary
and the signal is secondary detail. `doctor` and `check-cli` share the same
probe outcome classification, engine label and answered-failure text. A child
that answered and reported a failure keeps its own answer, and the capability
message names that answer -- its exit code and the text it produced -- so a
message never ends with an empty detail and the operator sees what the child
said. A child that answered with a failure never declared which exports it
holds, so the contract receipt reports none of them missing and says that
the child did not report.

## ADR-043 — A check job's container is protected by the runner's slot exclusion
A check job's container carries the project's label like any other container,
so a project-wide sweep enumerated it and removed it while the job was still
running: the command was killed under the job, the work was lost, and the
sweep reported a removal. A role's containers are protected because the
invocation holds that role's exclusion while it runs, and a check job had no
such exclusion: it belongs to the runner, not to a role.

The runner now holds the exclusion of the compute slot it occupies while a job
runs in it, and the sweep holds every compute slot exclusion. The sweep
therefore refuses while a check job runs, exactly as it refuses while a live
role runs, and a runner cannot start a job inside the sweep's own window
because the slot it would occupy is already held. The exclusion set is
bounded by the number of compute slots, so it never grows with the number of
jobs a project has run: a project that kept one file per job would make the
sweep and the storage maintenance open an unbounded number of locks and fail
outright.

The exclusion has one definition, in the module that admits invocations, and
the sweep takes the same paths the runner holds. The runner's own cleanup of
a job's container takes that same exclusion, which it already holds, so it
contends with nothing and leaves no exclusion of the job's own behind: the
file per job that every sweep would otherwise have to open stays absent.

A cleanup that fails keeps the compute slot reserved for operator recovery
instead of reporting a job as interrupted with its container still running: the
job is recorded as `cleanup_failed` and the slot's fault file is left for the
operator's recovery. A cleanup that is refused -- a live invocation holds the
slot's exclusion -- is read as a refusal rather than a removal, and the
operator's recovery reports the jobs it could not clean in `refused` and leaves
their reservation in place. The runner holds the exclusion of the slot it
occupies, so its own cleanup is never refused: it either removes the container
or fails, and a failure is the reservation.

## ADR-044 — A check wait holds a role only until its bound, and the operator sees it
A unit that sealed `outcome=wait, wait_for_check=<id>` deferred its role
until the job finished, and nothing else ended that deferral: the job's
completion, a new publication, an inbox generation, an operator wake. A
check that never ran, because the runner was not installed or the job sat
queued behind a paused project, held the role out of every later unit
indefinitely, and nothing named the hold. The unit's own wait bound was
recorded and ignored, so the operator read a `wake_at` that the product
never honoured.

The wait is now a bounded deferral. The unit's own wait bound — the
`wait_seconds` it sealed with, itself the configured default wait capped by
the configured maximum — ends the deferral, so a check that never finishes
delays a role instead of stopping it, and the recorded `wake_at` is the
truth. The bound is the unit's own, not a new knob: the wait a role already
declares is the wait a check wait may hold it for.

The deferral is named rather than silent. The deferral itself is recorded
once, in the check-jobs wait store, which is the store the engine consults
before it admits a role; the waiting unit's record carries `waiting_for_check`
with the job and the second the hold ends, the refusal that keeps the role
out names the job and that second, and `mizu status` lists every role the
queue holds under `check_waits` with its job, its status and its bound. The
last two are views of that one record, not records of their own. A wait
record that carries no bound holds nothing, so unreadable state never stops a
role, and a hold ends as soon as its job reaches a terminal status.

## ADR-045 — A check request names its own purpose, and a later request replaces it
The check queue held demand records with immutable inputs and per-role
ownership, but no relation between a check's purpose, its current target and a
successor request. Replacing an acceptance target therefore relied on each
owning role returning to discover and cancel its own old requests: an
ephemeral consumer leaves demand behind, and one role cannot retire another
role's subscription. The queue grew with the number of requests rather than
with the number of demands.

A check request may now carry an optional `purpose`: a bounded opaque label
(1-64 printable characters, no path separators, no whitespace-only value) that
names what the demand is for. When a request carrying a purpose is accepted,
whether it queues a new physical job or subscribes to an existing compatible
one, the mechanism retires the calling role's own earlier unfinished physical
jobs that carry the same purpose. The retirement reuses the explicit cancel
semantics: the superseded record is marked so it no longer demands execution,
the physical runner is asked to cancel it only when no other consumer is
interested in it, and the record keeps its directory, its frozen input and its
command output. The superseded record names the job that replaced it, and the
surviving record carries the purpose.

Nothing is inferred. Obsolescence is never read from age, from source-digest
inequality or from "newest snapshot wins"; there is no global queue-clearing
daemon and no blanket latest-only rule. A purpose states an intention the
caller already has.

The pending cap is not weakened by the replacement. Only demand the queue
still counts is credited: a job that was already replaced holds no capacity,
so a second replacement cannot credit it again and let the queue grow past
its cap while an earlier cancellation is still outstanding. An acceptance at a
full queue is still refused.

Everything else is preserved. A different purpose, or no purpose at all, keeps
the earlier job. A shared execution keeps running for the consumers that
remain, and only the last of them stops it. Another role's job and another
role's subscription are never retired, and a purpose never claims another
role's evidence: a role that does not own a job cannot retire it. The
acceptance binding to the current code digest and environment, the role
capability checks, the verify grant, the free-disk reserve, the retention
bound and the pending cap are unchanged; a replaced job simply leaves the
pending queue and the runner's time, which is what the replacement needs.

The consequence is that a role can replace its own demand without waiting to
rediscover it, and the capacity the obsolete demand held is available to the
replacement that supersedes it.

## ADR-046 — A forced remeasurement still shares its result with later requests
`check_job action=start fresh=true` asked for a new measurement and, as a side
effect, made that measurement invisible to later automatic matching: a second
request with the same source, commands, execution and dependency fingerprint
ran the whole gate again (one observed pair cost 750 s of repeated
verification). Asking for a remeasurement and sharing the result are separate
decisions, and the sharing policy (`sandbox.check_reuse` with the full input
checks) already decides whether a result may be shared.

A fresh request now carries the same shared key as any other result of its
inputs. It still runs its own execution and never joins an existing one, so
the independent measurement the caller asked for is the one it gets. A later
request with the same inputs subscribes to that result instead of repeating
it, exactly as it would have subscribed to any other matching result.

Nothing else changes. A failed, interrupted or changed-input result is still
not shareable, the explicit way to ask for an independent rerun is preserved,
and every input identity and evidence gate is unchanged.

## ADR-047 — The capture leaves the reserved private evidence tree out
The product writes regenerable receipts into `private-validation/`: the tree is
ignored, never committed, and regenerated on demand. The distribution packager
already left that tree out, but the snapshot capture did not, so a capture of
this repository carried five private evidence files (a 122 KB child log and four
receipts) and the tree's `code_digest` moved whenever a receipt was regenerated.
A published snapshot could therefore carry the product's own private evidence,
and the tree's identity depended on regenerable files.

Two simpler routes were measured and rejected. Adding the name to the operator's
`exclude` list makes every snapshot that already holds such a path unreadable
(the path validator refuses an excluded path), so the fix would invalidate
stored snapshots. Reporting the tree as a reserved path refuses a plain-directory
import of any tree that contains it, which is an ordinary operator directory
here, not a collision with a virtual ref.

The capture therefore leaves the reserved tree out itself. One product-side
constant names the reserved trees; the capture and the distribution packager
share it, so the two cannot drift apart. The rule is not the operator's
exclusion list, so it holds whatever the operator configured, and a snapshot
that already holds such a path stays readable: the rule governs new captures.

## ADR-048 — The operator sees the roles waiting for an execution slot
A worker that is waiting for an execution slot looked the same as a worker
that was running and like one that was never admitted: the queue's tickets
were coordination state with no operator-facing view, so a project whose
workers all sat in the queue showed nothing that distinguished capacity
waiting from a run in progress.

`mizu status` now reports the waiting roles under `admission`, beside the
existing `active` (running) and `health` (completion) views. Each entry
names the project, the roles the ticket waits for, the pending slot it
holds and the instant it was enqueued, so a waiter is distinguishable from
a running role and from one that was never admitted.

The queue file's format has one owner: the reader that orders admissions
and the operator's view both read it through the same bounded parser, so
the view cannot report a shape the queue would refuse. A ticket is
reported only while its pending-slot lock is still held, so a ticket whose
owner died names no waiter, and unreadable or malformed state names no
waiter either. The view reads; it never writes, and it never changes the
admission order.

## ADR-049 — The whole capture keeps its digest; the published tree carries a projection
A snapshot's `code_digest` covers the whole captured workspace (private names
already excluded), while the Git publication carries a filtered public tree
(curated distribution inventory, Git ignored state aside). The publication
request sent only the whole-capture digest and the adapter docstring claimed
exact pushed-tree verification, so a filtered tree could be recorded as an
exact whole-snapshot match and no receipt distinguished the two identities.

The capture digest keeps its exact meaning and no historical digest is
reinterpreted. New schema-3 publication records (product intent/receipt trio
and external receipt alike) additionally bind a separately versioned
deterministic public-source projection derived from captured file metadata
with the same curated inventory and private-name policy as the distribution
packager (`mizu-public-source-v1`, schema 1). The Editor export writes that
identity to `public_source.json` and serves it on `get_status`; the VCS
publish request carries it explicitly and the publication ID binds both
identities. Before mutation the adapter establishes the whole-capture target
against approved capture/export material (never by hashing the filtered Git
tree as the capture), then independently recomputes the same manifest from
the Git publication tree and compares its digest to the projection, refusing
unavailable capture material or a mismatch. Its echoes acknowledge identities;
Mizu does not independently prove the adapter's verification, and an integration
unable to validate the capture must not claim it did. Every new intent or
external receipt requires the projection. External receipt schemas 3, 4 and
5 are current variants; schemas 1 and 2 are refused and never converted. The
projection digest is never stored or compared as a `code_digest`, and
derivation never inspects ignored private state. A later lineage extension
keeps this identity unchanged:
product receipts may carry a schema-1 observation, and external receipts with
one use schema 4; see the publication-lineage operations contract. Lineage is
not inferred from equal code digests and does not gate an external promotion.


## ADR-050 — Delivery is an immutable item revision, acceptance a late projection
The live-workspace guard in ADR-038 made a delivered item wait for a quiescent
publication window: late passing checks could not close it after independent
work changed the current tree. Delivery and verification are separate facts.
A doing-to-doing delivery revision names an exact retained published snapshot.
Its identifier, code digest and binding revision are inherited independently
of edits to the holder's plan. Completion requires that prior binding, not current
workspace equality. There is no inference from arbitrary older green snapshots.

Publication membership validation and the delivery append share the publication
lock before records.lock; publication never acquires records.lock. New chains
carry a durable delivery schema and cannot downgrade to unmarked legacy shape.
Snapshots stay immutable. Ordinary closure uses valid embedded proof or a compact
exact retained acceptance receipt reference; the acceptance scope digest is
pinned separately. Replay resolves the immutable receipt by ID, not today's
configuration or first-writer index. Corruption or mismatches refuse. Existing
unmarked histories keep their original interpretation and are not migrated.
All historical delivery manifests are storage references, including bindings
before closure and superseded bindings, because replay validates them.

A dropped item may be corrected only forward to done, with an already-existing
delivery and the stronger independently retained acceptance proof; embedded
verification alone cannot correct it. The dropped revision remains unchanged.
Done cannot reopen through an ordinary work-item transition, and dropped cannot
return to open/doing/blocked. A later opt-in audited `work_items_reopen`
capability may append a done-to-open challenge revision when explicitly enabled;
this remains an append-only correction mechanism, not a reset or rewriting of
terminal history.

## ADR-051 — Shared smoke retention has one data-dir owner and typed pins

`smoke.live` writes its JSON report and moved project beneath the shared
`data_dir/validation`; each managed project's Insight and WorkItem records live
under a separate `data_dir/projects/<name>`. The current producer has no typed
smoke-artifact reference protocol, and a report path or identifier in prose
cannot establish whether an artifact is still needed. A per-project setting
cannot safely govern this shared root, and neither free-text parsing nor
confusing smoke IDs with Mizu/VCS run IDs is not permitted. Legacy flat smoke
outputs remain unchanged and are never retention candidates; new complete
bundles implement the shared reference contract below. The probe's disposable
project is isolated under `data_dir/validation/smoke-runs/` and never created in
the managed `data_dir/projects/` tree; publication validates that layout and
moves the captured directory into the bundle without an in-tree lock handle.

The policy owner is the shared `data_dir`, not any project: a single
`validation/retention-policy.json` controls the shared smoke lifecycle across
all projects and all configurations that use that data directory. Its absent
value defaults to 31 days; `0` keeps smoke evidence indefinitely. A project-free `mizu smoke-retention` operator command is the only way to
change this data-dir policy; project settings and per-project overrides cannot
compete with it.

New smoke bundles use a full 128-bit ID and one directory under
`validation/pairs/<id>/`, with a versioned manifest, report and (when the
producer reached that stage) project evidence. The manifest binds the ID,
terminal result, completion time and member identities; the producer stages a
complete bundle and publishes it by same-filesystem directory rename. CLI
results expose the pair ID and its member paths. The legacy flat
`smoke-<16 hex>.json` / `.project` outputs have no typed reference provenance:
they are preserved and never automatically migrated or deleted. This avoids
claiming that no historical text citation exists when none can be discovered
without parsing prose.

Supported live references are explicit typed `smoke_refs` on current Insight
evidence and active WorkItem/wait records, each carrying the exact smoke ID
and its project/owner identity (an Insight reference also binds its revision).
An open or deferred current Insight, or a nonterminal WorkItem, keeps its pair;
a terminal owner leaves its audit ID in permanent history but no longer pins
the full bundle, like an expired run ID. A blocked wait that needs the same
smoke evidence must carry its own typed reference. All supported APIs that add
or change these fields participate in retention coordination. Free-text
citations, external copies, and provider run IDs are not pins; users attach a
typed reference when they require durable access.

The bounded collector validates every complete pair and scans every safe
project root under a per-name lifecycle lock followed by that project's record
lock. One occurrence counter, shared across all per-root scans, enforces the
reference budget. Any unsafe link, malformed or unreadable store, missing
referenced project/pair, unknown schema, busy record lock, or bound exhaustion
refuses expiry. Only complete terminal bundles with valid timezone-aware times
strictly older than the configured window are candidates. Future, missing,
intermediate, unknown or contradictory evidence is preserved. With `0`, no new
expiry scan runs, but recognized quarantine recovery remains available.

Reference-bearing writes validate the pair and commit under only the owning
project record lock. Retention serializes sweeps on
`data_dir/locks/smoke-retention-apply.lock`, then uses
`data_dir/locks/smoke-retention.lock` only for short policy/pair snapshots,
pending admission or rollback, restore publication, and irreversible commit.
It moves candidates to `.pending` before scanning. A writer already holding the
record lock makes the scan return `Busy` and candidates are restored; after
admission a new reference cannot validate a pair that is pending. Restore holds
the shared gate through restored-reference validation and root publication.
Pair publication and policy updates also use that gate. Retention never acquires
workspace or role-execution locks, but scans project record state nonblocking.
The legacy `pending_insight_events` full scan remains project-local and fails
closed on unknown entries without an active writer.

Delivery binding nests `publication.lock` before the project record lock;
snapshot and smoke-bundle publishers take only their own lock. The live provider
call never holds these locks. Preview is bounded and read-only; apply recomputes
the full plan rather than trusting it. Each whole pair directory is moved to
same-filesystem quarantine, with pending rollback and committed-deletion
recovery plus a bounded audit. Pair retirement is atomic; the whole batch is
not, so partial I/O failure is reported and later candidates are restored or
recovered without treating the apply as complete.

Synthetic regressions cover cross-project pins, current versus terminal
owners, exact Insight revisions and waits, malformed/missing/oversized/link
records, project/pair/reference overflows, age boundaries and zero, lock
contention, default dry-run immutability, pair identity, and both quarantine
recovery states. This lifecycle applies only to new manifest-bound smoke bundles; it does not alter
per-project run, snapshot, object, scheduling or receipt policy.

## ADR-052 — Project-local check reuse is explicit and input-bound

Project-local sharing is off by default and enabled only by
`sandbox.check_reuse`. With it enabled, equivalent jobs share or coalesce only
when their frozen source, commands and execution kind, sandbox/execution
configuration, observed dependency environment, and configured verification
cache inputs match. Only completed passing results with those inputs bound are
reusable; failures and partial work are not reusable. Unbound dependencies
prevent sharing, and verification requested with reuse enabled cannot fall back
to accepting unbound evidence.

Cross-role access uses role-owned subscriptions to the shared execution or
result. It does not grant `verify` or work-item completion authority; each role
keeps its own `check_job` capability and subscription lifecycle. This reuse
policy is separate from ADR-041's asynchronous-job mechanism. See
`docs/check-jobs.md` for the input-binding, subscription and evidence rules.

## ADR-053 — Delegated resource operations are mediated by a fenced user unit

A ledger claim returns before an external create/start finishes, so fencing the
ledger alone cannot settle an in-flight caller. A `/proc` argv scan is neither
an exact creator identity nor safe cleanup authority, and a missing unit from
`systemctl show` does not establish that its start job is gone. Handback remains
refused until the launch owner closes both gaps.

The supported-backend design is one transient systemd **user service** per
stable delegation `run_id`, with a fixed private Mizu helper as `ExecStart`,
a clean allowlisted environment, and no automatic restart; writer code never
invokes Podman create/start directly. Mizu persists the unit intent before
submission; the request sender holds the same `DelegationJobs` `store.lock` through
submission and recording the exact job/result. An ambiguous submission is never
blindly retried or treated as absence. The helper loads the protected ledger,
validates job/authority and the current monotonic status under that lock, then
performs each bounded Podman side effect and persists its exact result before
releasing the lock. Every create and start repeats that check. Recovery cannot
commit its fence while a request sender holds the lock. A previously submitted
but delayed systemd start can launch only a helper that observes the fence and
exits before touching Podman. Use `Delegate=yes`,
`KillMode=control-group`, and `ExitType=cgroup` when supported; require a live
rootless-Podman test of `--cgroup-parent` before treating the unit cgroup as the
container's scope. Otherwise container termination and absence remain a separate
exact-ID proof in the pinned Podman store.

Recovery first atomically persists `cancel-requested` (and the prepared-path
recovery fence) under that same lock, then addresses only the recorded user
manager and exact unit. An unacknowledged submission without a complete exact
job/unit reconciliation remains held; an absent unit alone is never proof.
The binding includes the manager endpoint identity (uid, boot id, user-bus
socket identity and systemd version), exact unit name, and unit
invocation/cgroup identity once observed. Recovery enumerates the manager's
current jobs, filters and validates the exact unit, cancels every pending
start job by its exact ID, requests stop even if the unit reports not-found, then
re-reads jobs and unit state until no matching job remains and the unit is
inactive. It proves the saved cgroup empty before inventory reconciliation. A
changed manager endpoint on the same boot is ambiguous and retains the
reservation; a changed boot ID proves old host processes/jobs cannot survive,
but cleanup still requires the pinned store to be available and exact. It
then revalidates that local store, inspects/removes only the saved container
ID after matching its run label, name, image digest, uid, and persisted config,
and proves absence in that same store. Zero or multiple candidates, or any
mismatch, retain the reservation. Unknown jobs, manager identity, cgroup
state, store identity, or command completion retain the reservation. Transient
units are collected after teardown; manager/job identities and container
bindings are cleared with the existing terminal handback, not retained as a
second history.

Every Podman call uses the configured runtime argv/environment with
`--remote=false`. The active intent pins the resolved runtime/helper identity,
uid and relevant sanitized environment, plus canonical `podman info` fields:
rootless/local-service flags, graph/run roots and config file, driver/options,
uid/gid mappings, and cgroup manager/version; paths are rechecked without
following links. Missing or changed identity refuses cleanup rather than
falling back to another store. The necessary ledger format change is versioned;
old records are never reset or given inferred manager/store identities.

Implemented non-releasing slice: ledger v5 adds `intent.attempts`, with one
`{state, result}` entry for each of `submit`, `create`, and `start`. State is
`not-issued`, `issued` (ambiguous), or `completed`; results are only the exact
run-derived unit for submission or a full 64-hex container ID. Ordering is
durable: submit first while queued/unclaimed/unbound, create only after
completed submit while queued/unclaimed/unbound, start only after completed
submit/create with `runner_bind` holding exactly the create-result ID for the
intended name/UID and `runner_started` having claimed the job (running,
claimed). Stored attempts enforce the same ordering, and a stored start also
requires the claimed/bound linkage. Attempts, intent and binding share the
existing 8 KiB active inventory allowance; no new history allowance is added.
Older ledgers, including v4, are refused without migration; v5 bindings with the legacy system-slice path are rejected rather than reinterpreted.

The internal `DelegationJobs.runner_effect` admission primitive reloads and
validates the current job/token, resolved authority, status, execution outcome,
recovery fence, exact intent, directory and lifecycle ordering under the
existing `store.lock`. Submit/create require queued/unclaimed/unbound with the
exact prior completion; start requires running/claimed plus a binding whose
single container ID equals the completed create result for the intended
name/UID. It commits `issued` before calling a trusted bounded effect and holds
that same lock through exact result validation and commit. No completed attempt
is repeated; any ambiguous issued attempt denies every further effect, as do
cancel-requested, execution outcome, recovery, stale authority/intent/directory
or out-of-order/unclaimed/mismatched admission. Exceptions, process death, or
an invalid/uncommitted result leave the durable issued marker. The callable is
external work, not a cleanup callback, settlement assertion or release proof.
This primitive is not a concrete runtime launcher. There is no production
external helper caller or trusted external launch-request builder. The private
`_reserve_delegation` handoff supplies a queued job to the in-process launcher. The
persisted `container.config` is bounded JSON, not a typed launch authority;
`CreateCommand` and similar fields must not be executed as supplied. Adding a
helper around them would turn fixture-shaped state into arbitrary execution.

If a fixed helper is implemented later, its identity inputs are limited to
the configured project, job ID and run ID; it receives no secret token,
command argv, unit name or caller-controlled environment. It derives the
exact run-specific unit, validates the current reservation and intent identity
from the protected store, and rechecks current authority and request identity.
A trusted Mizu-owned request builder must convert that intent into a typed
create/start specification. The helper issues one bounded operation through
`runner_effect`, persists the exact result, and leaves ambiguous issued work
non-retryable. The helper must remain in its exact user unit/cgroup, with no
background submitter outliving it. None of this helper contract is implemented
or exposed to models or Engine runners; until the trusted request builder and
supported-host lifecycle proof exist, no effectful helper is permitted. The
in-process prepared settlement below is not that helper and takes no part of
this contract.

`cancel-requested` is the existing durable fence: owner cancellation and
prepared recovery serialize with admission on `store.lock`.
`runner_cancel_effects` refuses terminal/tombstone jobs and fences only an
active nonterminal reservation. It commits that fence under `store.lock`, then
releases the lock so a delayed helper can read the fence and exit while bounded
systemd work proceeds. It observes the exact run-derived unit, requests a
synchronous `systemctl --user --job-mode=replace stop` for only that unit, and
re-observes once. It deliberately does not mutate manager-local job IDs:
even a matching diagnostic pin cannot bind a later D-Bus connection or prevent
an ID being reused for an unrelated job.

`delegation_systemd.observe` now brackets unit/job reads with a read-only
manager pin: current UID, kernel boot ID, selected AF_UNIX socket path and
no-follow ancestor/leaf identities, systemd version and the systemd D-Bus
unique name owner. One frozen minimal environment selects both commands.
Only a single literal canonical `DBUS_SESSION_BUS_ADDRESS=unix:path=...` is
accepted; abstract/remote addresses, options, percent escapes, lists and
symlinked paths are refused. With no bus address, the selected fallback is
`XDG_RUNTIME_DIR/systemd/private`; busctl is explicitly addressed to the same
socket, not its default session bus. The socket must belong to the current UID.
A failed/unavailable `busctl --user` name-owner query (including a private peer
without `GetNameOwner`) refuses the observation rather than inferring identity.
The pin is private immutable diagnostic data, not a persisted settlement claim.
Six sequential commands use `services.systemd_verify_timeout_seconds` and
`limits.output_bytes` individually, with no polling or retry. Endpoint stats are
rechecked within each pin capture; both pins must match across the observation.
This detects observed replacement, not transient replacement between reads or
the TOCTOU window when systemctl/busctl opens a new connection.

Intent/binding validation and nonempty observed ControlGroup accept only the
exact run unit at
`/user.slice/user-<uid>.slice/user@<uid>.service/app.slice/<unit>` for the current
UID. `/system.slice`, other UIDs/units and other slice layouts are refused;
old incompatible bindings are not migrated or inferred. The private cgroup-v2
reader traverses every exact ancestor with no-follow dirfds, and still requires
consistent unit state plus exact empty/absent cgroup evidence. It grants no
release authority. The synthetic host fixture targets a user manager too; this
is not evidence that CI or any supported host has that manager available.

Return values remain immutable diagnostics with `release_authority=false`;
jobs may remain and even an inactive observation is not settlement. Any
unknown/mismatched job, changed/unknown manager, error, timeout or incomplete
output refuses the result and retains the durable fence/reservation.
Lock acquisition failure retains the reservation without permission to stop
ahead of admitted work. Even successful stop with matching diagnostic pins does
not establish creator settlement, job settlement, cgroup emptiness or Podman
absence. The bound product handback settles only a fenced job through the exact
unit stop, the cgroup-v2 empty-scope proof, exact-identity removal without
`--force` and the pinned-store container absence proof; the prepared path
settles a never-executed recovering intent through the same unit stop and scope
proof plus container absence for every saved identity.

Consequence: the full backend above remains a design gate, not a supported
backend. Cross-process tests exercise ordered admission/cancel serialization,
delayed post-fence denial of the would-be valid next phase, death after issued,
out-of-order/unclaimed/binding-mismatch refusal and terminal fence refusal;
mocked systemctl/busctl outputs and local socket fixtures exercise address
parsing, identity-change refusal, bounded reads, exact-unit stop and
re-observation; manager-local job IDs remain diagnostic only. These prove parsing
and control flow of the fence protocol, not settlement on a supported host.
Use the existing sandbox, service-manager, lock and output bounds. Each current
systemd command uses `services.systemd_verify_timeout_seconds` and
`limits.output_bytes`; `systemd_stop_timeout_seconds` configures generated-unit
`TimeoutStopSec`, not the systemctl client deadline. The Podman identity adapter
uses the per-call `sandbox.cleanup_timeout_seconds` for its single `info` read;
cleanup commands use that same timeout, while `bulk_cleanup_timeout_seconds`
remains project-wide removal policy. Both adapters cap each command with
`limits.output_bytes`. Document the expanded cleanup-timeout scope before using
it for create/start; do not add a literal or unreviewed default.
`runner_effect` runs its caller operation under `store.lock` with no outer
timeout, so each callback must provide bounded subprocess operations;
`process.run` bounds one child, not an aggregate callback or settlement poll.
A future helper callback must keep a finite command sequence and bound each
subprocess; these settings impose per-call walls, not a callback-level deadline.
Repeated settlement polling additionally needs an explicit configured total
deadline/cadence or an explicitly broadened existing policy; do not hard-code
retries or add an unreviewed default. Add no model grants or config defaults;
keep synchronous delegation, runner integration and fan-out unchanged (the
latter two remain disabled). No release path is added until bounded tests
cover pause-before/during create and start, crash/recovery, same-boot manager
replacement, a pending or late start job, a post-fence start attempt,
changed/remote Podman stores, and exact cgroup/container cleanup on a real
supported Linux user manager. The current sandbox preflight found cgroup v2 but
no `systemctl` or `podman`; runtime guarantees remain unverified and
`runner_integration_allowed` remains `false`.

Product handback is a separate, in-process decision recorded here. Both
settlements are Mizu-owned, ordered and locked:
`runner_prepared_quiescent` for a never-executed intent fenced by
`runner_recover_prepared` (exact unit stop, cgroup-v2 empty scope, pinned-store
absence of every saved container identity), and `runner_quiescent` for a bound
job after the durable cancellation fence with a terminal execution, exact
binding and pinned intent (the same stop and scope proof, then exact-identity
removal without `--force` and absence proof). Each revalidates the same intent or
binding under the lock and only then terminalizes. Every unknown or mismatch
refuses and keeps the fence, so a retry repeats the settlement. Neither is the
effectful helper contract above and neither adds model or Engine exposure. Their
supported-host evidence is a green run of the `delegation-recovery-smoke` CI job
on the exact head, on Ubuntu 24.04 with a real user manager and rootless Podman,
which drives the production paths for both phases; the unit tests mock those
host primitives only to pin ordering and refusal behaviour, and a mocked proof is
never host evidence. `runner_integration_allowed` remains `false`.
