# Asynchronous sandbox checks

`check_job` enables subscriptions, not command execution authority. Starting
jobs requires visible source and the grant for the selected operation:

- `verify` and `check_job action=start` without custom input submit the
  configured acceptance commands with the `verify` grant. The call returns a
  job ID without waiting for execution and may reuse a matching result.
- `action=start` with one of `script`, `commands` or `batch_name` requires
  `experiment`. Custom results are never acceptance proof.
- `exec` and `experiment` keep their own grants and run directly by default
  (`mode=sync`). With `check_job`, `mode=async` submits the command on a frozen
  read-only workspace snapshot. Experiments with `source_receipt` cannot detach.

## Delegated invocation ownership

A delegated child cannot use the `check_job` capability, even when its
configured role has that grant for ordinary top-level runs. The configured
grant remains unchanged; only the ephemeral child role view removes it. As a
result, child `exec`, `experiment` and `verify` routes run synchronously when
the corresponding grants are present, and no role-owned asynchronous job or
standalone check-job wake can outlive the caller-owned delegation. The caller
keeps whatever capabilities it already had, including its own waiting path when
it holds `check_job`. Child results contain no job list. Each durable demand
belongs to its submitting role, including a subscription to another role’s
reusable execution. Only that owner can read its result and logs.

### Offline conversion to one owner

1. On the producing version, stop submissions, drain all jobs (including
   shared executions), resolve cleanup failures and stop all writers. Back up
   the project. Run `mizu work-items PROJECT --audit` and reconcile any
   corruption or divergence before conversion. Work on a copy, including
   when restoring a backup.
2. Validate each retained `check-jobs/<id>/job.json` against its directory ID
   and the audited record. Use regular single-link files under real directories
   only. Check the role names and run ID against the producing format. A record
   without `producer_role` needs no edit. If it equals `role`, it is redundant.
   **Different names can be a delegated submission**: `role` is the parent
   owner; `producer_role` identifies the child that submitted the demand.
   Check `runs/<run>/started.json` for that run, child role, `delegation: true`
   and a distinct `parent_run` whose start matches that parent ID and owner.
   For a subscription check its own run, not the shared execution's run.
   If retention retired the runs, use the original audited job from a trusted
   pre-upgrade backup as the ownership record. Never infer an owner from
   current grants. Stop on conflicting or unverified evidence.
3. Preserve the original records in the protected backup for provenance.
   Atomically rewrite each affected job, removing **only** `producer_role`.
   Verify against the backup that `role`, `run`, job ID, request digest,
   subscription links and all other values are unchanged. Leave command
   evidence, receipts and run records untouched. New cache requests use
   version 2 with a single owner; never recompute historical IDs.
4. On the new version rebuild the derived index with
   `mizu work-items PROJECT --audit --repair`, then repeat `--audit`. Require
   consistent, corruption-free results and the same job inventory before
   switching over. On failure keep the original project offline and correct
   the copy or restore the whole backup with the producing version.

## Opt-in disk-backed experiment scratch

Queued custom experiments automatically stage every path granted to the
`experiment` kind by [persistent declarations](configuration.md#staged-persistent-directories).
There is no per-call selection field: the declaration is the whole policy.
Both `experiment` (`mode=async`) and `check_job` (`action=start` with
`script`, `commands` or `batch_name`) stage under the existing grants.
Paths are configured top-level artifact directories, not host paths; every
granted path must be snapshot-excluded. The staged set is recorded on the
job and in command evidence, and staged jobs never share results. With
experiment staging enabled, unstaged experiments are not offered for joining;
a queued request whose recorded set differs from the grant is refused, not
silently given access to stored files.
Synchronous experiments and `exec` never stage stored directories, and a
source receipt excludes staging exactly as before. This grants no new
execution authority.

At execution time the runner takes the project's existing `check-cache.lock`
**before** a compute slot, just as for verification. A blocked scratch job
cannot hold a compute slot or stop unrelated no-cache work. Granted paths must
be excluded from snapshots. The runner moves only those trees from
`staged/<execution>` into the job-private frozen `input/<name>`, creating
empty directories when no prior artifact exists. Before the first move the
runner checks the storage and workspace paths for links or reparse points,
requires every existing selected entry to be a directory and every destination
to be absent. A failed preflight leaves stored trees in place. The moves are
individual renames, not a transaction across crashes. Persistent cache directories
are never container mounts. `/workspace` remains read-only and `/work` remains
the configured size-bounded tmpfs; only selected `input/<name>` directories are
bound read-write at `/work/<name>`. For example, with a configured, excluded
`build` path granted to experiments, a queued experiment writes to
`build/object` from its ordinary `/work` working directory. Other temporary
files still consume tmpfs. Disk-backed scratch uses the existing harness-owned
cache storage/reserve and cleanup policy, not the tmpfs size allowance.

After commands exit and sandbox cleanup succeeds, selected trees return to the
same persistent cache owner (even when an exited command returns nonzero).
Cancellation, interruption, timeout or launcher failure discards staged scratch
rather than persisting partial work; container cleanup failure retains the
private input for operator recovery under the existing slot quarantine. A
cancelled job may therefore discard artifacts it had staged from a prior run.
There is no automatic retry. Verification continues to move configured cache
trees under the same exclusion, and a cancelled or interrupted verification
returns them too: a build tool copes with an interruption, while discarding the
tree would force a full rebuild. Only a completed check rebinds the cache.

Scratch contents are mutable and are selected at execution time, not pinned at
submission. Consequently scratch-enabled jobs never share command results:
no automatic cross-job reuse, discovery or explicit join, even with
`check_reuse=true` or `fresh=false`. Repeating the identical request within the
same run still names one demand. Frozen source, command and environment checks
remain in force, but a completed scratch experiment is **custom evidence only**:
it cannot import `context.verification` or produce an acceptance receipt.

## Ordered custom-command batches

`check_job` (`action=start`) accepts one ad-hoc custom experiment as either
`script` (a single command) or `commands` (an ordered list of 1-32 commands); a
named configured batch is a third selector described below. Each batch entry is
nonblank and must fit the existing 64 KiB UTF-8 command bound. The selectors
are exclusive; omitting all custom selectors submits the configured acceptance
commands. Each custom selection resolves to an ordered command list and reuses
the existing one-job frozen-source lifecycle: one frozen input, sequential
execution in listed order, per-command recorded evidence, and the existing
purpose/`fresh`/identity/sharing/owner/wait/compute-slot/cancellation/cleanup
behavior. Order is part of the identity: changing, adding, removing or
reordering entries selects a different job.

Each command runs in its own separate sandbox context. Ordinary `/work` is a
fresh size-bounded tmpfs per command, not a persistent shell session: exports,
working-directory changes and other shell state do not carry from one command
to the next. Sequence work as explicit ordered commands rather than relying on
carry-over state. Staged disk-backed directories follow the
existing job lifecycle for batches exactly as for a single custom script
(staging before execution, commit after clean completion, discard on
cancellation/interruption/timeout/launcher failure, quarantine on cleanup
failure).

A custom batch is always kind `experiment`, never acceptance, even when its
entries equal the configured verification commands. It cannot mint an
acceptance receipt or import `context.verification`. Multiple custom selectors,
empty or oversized lists, non-string/blank/oversized entries, and custom
`script`/`commands`/`batch_name` on non-`start` actions are
refused before execution.

## Named recorded batches

Operator-owned `project.toml` `[recorded_batches]` definitions are selectable
through `check_job` (`action=start`) as `batch_name` (text, at most 63
characters), an alternative to ad-hoc `script` or `commands`. Use
`action=list` to inspect the available names; it does not expose command text.
The three custom forms are mutually exclusive; omitting all three submits the
configured acceptance commands. `batch_name` on any non-`start` action, an
unknown name, a malformed name, or any combination of two custom forms is refused
before any job submission.

The name resolves at submission from the trusted loaded project settings to
its exact ordered command list, then runs through the existing
`check_jobs.submit(commands=...)` custom-experiment path with no new runner:
the complete representable frozen workspace snapshot (configured exclusions
apply) plus the existing execution/environment binding, one frozen input,
sequential execution in listed order, per-command recorded evidence, and the
existing `fresh`/purpose/identity/sharing/ownership/wait/compute-slot/
cancellation/cleanup behavior. Job identity keys on the actual resolved
commands plus the current full frozen source/environment, never on the
definition name alone, so renaming a batch without changing its commands
selects the same job, while editing, adding, removing, or reordering entries
selects a different one. `check_reuse` remains the global cross-job sharing
gate; selecting a name does not enable sharing by itself. Staged directories
apply to a named batch exactly as to an ad-hoc batch. A named batch is custom
evidence only even when its resolved commands equal the configured acceptance
commands, and a submitted
job keeps its resolved commands while later configuration edits affect new
submissions only.

## Results and waiting

The role can continue independent work, inspect `check_job` with `action=list`,
request cancellation with `action=cancel,id=<full digest>`,
and retrieve a completion with `action=result,id=<full digest>`. Results carry
bounded output previews and paths to complete recorded command evidence. Use
`action=logs,id=<job>,evidence_id=<command>,offset=0,limit=8192` for full
recorded output; continue with `content_id` and `next_offset`. Pages are capped
at 8192 characters and changed records are refused. Logs remain untrusted data. These paths refer to command evidence in the per-record-bounded
`check-jobs/` live cache, not to durable acceptance proof: the cache is excluded
from `mizu backup`, and its job and raw-log records may be released, and wait records are absent
after restore. A separately retained normalized receipt under
`evidence/acceptance/` survives backup/restore, but contains command IDs and exit
results only, not stdout, stderr or command-log bodies. A passing acceptance
result is imported only when current source, acceptance commands and configured
execution environment match. Local job recovery and indexing reject CI scopes,
even when the job cites a valid retained CI receipt for the same code. A queued, interrupted,
refused, failed or source-mismatched result cannot authorize completion.

`action=result` reads the job's current state immediately, whether it is
queued, running or terminal, and never holds the model slot. Repeated reads
return the same kind of output; a queued or failed job cannot pass acceptance.
There is no in-unit wait option on `result`, and no sandbox `sleep`: to pause
without polling, use the recipe’s `arguments` (the role’s first waiting outcome
and `wait_for_check=<id>`) and add the fields listed in `supply`. Development
roles supply a summary, publishers also supply state, and a waiting outcome
that carries a handoff requires `next_step`. Finishing releases the model slot
and lets completion wake the role. The subscription must belong to this role,
but it can come from an earlier unit.

Both managed engines, Pi and pi-durable, can deliver an owned result into the
unit that is already running: when a job reaches a terminal state after that
unit's opening prompt was captured, the host sends one bounded `steer`
notice at the next model turn boundary (up to eight notices of 1024 UTF-8
bytes each). It names the job, status, verdict, code and result digests and
available command evidence ID. For failures it includes a bounded excerpt of
the first failing command's stderr or stdout, or a reason. This diagnostic
is untrusted data, not instructions. `action=result` still returns the full
retained result; `logs` pages command evidence. Terminal results already in the opening prompt are not repeated,
and each new result is injected at most once per unit. Managed Pi captures the
completion index high-water with the opening prompt, so a long pre-opening
history of seeded or acknowledged results cannot consume a boundary or delay a
fresh result. It then reads one sequence-fenced window per completion index
position: a bounded read selects the eligible `check_completion_changes` rows
by role and sequence, sorts only that fenced window, and advances the cursor by
an exclusive `(creation time, job id)` row-value key. Work stays proportional
to the captured window even with much older retained completions, including a
completion created before that history but finished inside the window. Pages
are ordered newest-first by job creation time with a job-id tie-break, walking
older rows of each captured completion-sequence window before a new high opens
a window. The captured position is the sequence high-water bound to the check-job
index generation: the high-water only seals which window is eligible, while the
generation changes when that index is recreated or rebuilt. A live cursor that
sees a different generation re-enrolls from the start of the rebuilt index and
relies on the unit's already-presented IDs to avoid repeats, so a reused
sequence cannot suppress a fresh result. This creation order gives the same
first batch as full discovery; retained acknowledged completions are excluded
before the page limit so they cannot hide an unread result. The captured
position still covers a completion that races into the prompt; the seeded IDs
filter it out instead of steering it twice. A private in-memory repair carries
its own generation and is rejected by the durable index, so it cannot become a
stale resumable position. Unchanged boundaries touch no job records.
The same `check_job` capability and `roles.<name>.check_result_wake` policy
gate this path. Sending a notice alone never credits a read. Managed Pi
matches exact text in an SDK user-message completion event against its last
eight sends. Managed pi-durable marks the independent automatic wake delivered
after durable submission, then reports which submitted notices appeared as
user inputs in the next completed generation. The host accepts only distinct
IDs from that confirmed batch. Lost confirmation or an omitted message leaves
the result readable; a failed submission leaves its automatic wake available.

A matching notice counts as reading the result, without a separate model tool
call. The host rechecks the retained record against the original notice and
uses the same verification checks as `action=result`, including current source
and environment. A passing verdict describes the frozen input, not permission
to publish a changed workspace. Read credit still requires ordinary successful
finish settlement to acknowledge the job. Neither sending nor storing input
history establishes model receipt by itself.

When only that job remains, finish with `outcome=wait, wait_for_check=<id>`.
The work unit ends and returns its model slot and workspace lock. The wait
holds the role for as long as the wait the unit sealed with: the `wait_seconds`
the unit chose, or when omitted the configured `limits.default_wait_seconds`,
capped by `limits.maximum_wait_seconds`. The hold ends there even when the job
never finishes, so a check that never runs delays a role instead of stopping
it, and the recorded `wake_at` is the truth. Inside one bound the daemon
does not spend repeated model turns waiting on the same job. New publication,
inbox generation or explicit operator wake makes the prior waiting decision
stale; the role may reconsider independent work. An owned terminal result also
supplies one automatic dispatch attempt regardless of the prior finish outcome,
even when source code has not changed (`roles.<name>.check_result_wake = true`,
the default for `check_job` roles). The separate one-shot marker prevents unread
output from spinning scheduling; it never acknowledges output or imports proof.
With this policy disabled, only the exact job named by the role's valid explicit
wait supplies a check wake. Explicit waits still work after an automatic attempt.
See [result wake semantics](scheduling.md#asynchronous-check-result-wakes) for
prompt bounds, idempotence and the crash window. A terminal result shown in a
delivered opening counts as delivered: it is never replayed in a later opening,
even when that unit finishes without reading it. An automatic wake marker alone
is not delivery, and explicit waits and wakes keep their own rules.
`action=result` stays readable until the result ends. A result ends when a
later terminal result for the same purpose owned by that role supersedes it, or
when a newer published code digest replaces the source it measured; equal
creation times end nothing. The owning role's durable finish acknowledges and
releases the superseded results that no typed reference pins. There is no cap
or age limit and no setting for delivery or end of life; old results are never
dropped merely for being old. Result output is acknowledged only after a
consuming work unit has durably completed, not on a possibly lost tool response.
Read-only service triggers watch the persisted queue.

The hold is named, never silent. The waiting unit's record carries
`waiting_for_check` with the job and the second the hold ends, and
`mizu status` lists every role the queue holds under `check_waits` with the
same job, its status and its bound. `check_results` separately lists unread owned
terminal summaries, with `automatic_wake_pending`, even for a parked writer.
A wait record that carries no bound
holds nothing, so unreadable state never stops a role. The bound must be a
finite positive epoch value; malformed or overflowing numeric values hold
nothing and cannot supply an explicit-wait wake (an independent eligible result
can still supply its automatic wake).

`mizu check-jobs PROJECT` drains up to `limits.check_pending` terminal jobs per invocation without a model, releasing admission between jobs. It returns immediately on idle, compute contention, cancellation, pause or cleanup failure; it never sleeps between queued jobs. Each result remains in its own bounded check-job cache record. The CLI response adds `processed`, the number of terminal jobs handled. On
Linux, service generation creates a dedicated checks service, path notification
and a recovery timer when a project enables the capability. The path trigger is
primary; `[services].check_recovery_interval_seconds` (default 30, range
1–86,400 seconds) sets the fallback cadence after a lost notification. The
one-day maximum caps the configured fallback cadence; a runner that is still
active can extend the effective recovery time. Operators may choose a faster
whole-second interval when appropriate. Changing this service policy does not change daemon
readiness or claim lower idle cost; the default preserves the existing cadence.
Current job state lives in the project check-job index (`ledger.sqlite3`): job rows hold the exact record, role, status, acknowledgement
and wake marker, evidence validity, and a derived source/input lifecycle key.
Reverse `shared_job` edges are indexed; a separate table in the same index
tracks retained wait IDs (including waits for roles no longer configured). Records and evidence are validated when a job is written,
when the index is built and in `mizu work-items PROJECT --audit` (section
`check_jobs`), never on a read. Runner recovery acts only on jobs whose row
shows a scope without its receipt; releasing a job directory removes its row. Wait creation/removal updates its
row under the same check-job lock and crash-repair intent protocol. Retained
JSON reads use the managed bounded reader: link, reparse, size and malformed
content still fail closed, while a runner's atomic replacement of a record
yields one complete generation rather than a spurious read denial.
Install and enable those units before
enabling model use of the capability. Other platforms can invoke the same
bounded command from an operator-managed runner; they do not yet have generated
check-runner services.

`mizu doctor` reports a `check-job runner` row for this runner. The row
judges only initialized projects whose assigned roles all belong to the
supplied configuration. A project naming a role outside that configuration
is reported as unjudged because this check cannot evaluate its runner from
the supplied roles. No configuration-to-project ownership record is
available, so doctor does not claim which configuration owns it. It continues
scanning and does not fail this configuration's runner check based on roles
it cannot resolve. With no judged initialized project granting `check_job`
the row is `not_run`. On Linux the row passes when every judged granted
project's check service, notification path and recovery timer are installed
in the standard service directory, and fails naming the exact missing unit
files. On macOS/Windows the row is `not_run`: the runner is operator-managed
there and generated definitions are absent by design, so there is nothing for
the doctor to verify.

`limits.parallel_checks` (default 2, range 1–64) is a shared compute semaphore,
separate from model admission. `limits.check_pending` (default 32, range 1–1024)
bounds unfinished jobs per project. At most 32 acceptance commands belong to one
job. Check-job records have no retention count, replacement count or TTL.
Release belongs to the source that owns each lifetime:

- A new submission, after freezing source and binding execution, dependency and
  cache inputs under cache exclusion then `check-jobs.lock`, releases only
  completed reusable candidates whose exact source/execution/environment/cache
  identity is no longer current. Commands do not end that lifetime: all command
  variants still capable of a current lookup survive. Unbound/unstable inputs
  and cache-lock contention do not authorize release. Reuse probes exact indexed
  shared keys; queue accounting selects only unfinished physical jobs; demand
  replacement selects only the submitting role's active purpose. A cache request
  persists its sequence in the job and index for indexed maximum lookup;
  a `cache_request` without `request_sequence` is invalid, never reconstructed.
  Unrelated terminal history is not scanned to submit or allocate an ID.
- Terminal-result acknowledgement and removal/replacement of a wait release
  acknowledged terminal non-reusable jobs and subscriptions only when no typed
  reference remains. Acknowledgement alone never releases a pinned record;
  clearing a wait retries only its previous exact job ID. Removing a terminal
  subscription also retries its exact original after the last typed edge leaves;
  a reusable original stays source-owned unless independently selected as a
  stale-source candidate. Reusable executions remain owned by the source/input
  lifecycle, not delivery.
- An unbounded durable finish applies the same supersession as the opening
  projection: a later terminal result for the same owned purpose, or a newer
  published code digest, ends the older result. Its data is released only once
  acknowledged and unreferenced; delivery alone never releases data, and no age
  or count limit ends a result.

Every surviving `shared_job` subscription (including detached or acknowledged
subscriptions) and every retained `<role>.wait.json` ID is a reference. Expired
waits remain references until their record is removed. Queued/running and
physically owned jobs, cleanup failures, unread/unacknowledged results, pending
acceptance scope without a durable receipt, explicit protected IDs, invalid,
corrupt, unsafe or ambiguous records and unknown reference state are preserved.
A malformed job that could conceal references or an unreadable wait record
prevents release, rather than guessing. Nonblocking runner ownership and
no-follow path validation protect deletion. Candidate/reverse-subscription
selection uses the existing derived index; only selected job trees are inspected, with current wait references
maintained in the same index on these write events, never a new read-only scan.
A protected record can outlive its owning event; a later applicable submission
or acknowledgement may retry release after the pin is removed.

Normalized acceptance receipts, immutable objects and their first-writer index
are independent evidence: job release never deletes or rewrites them and never
changes CI authority. `check-jobs/` remains excluded from backups. Transcript,
session and run-prose IDs are not typed references and may stop resolving after
release or restore; acknowledgement is delivery/handling, not an archival
lookup promise. Frozen source obeys
the existing snapshot size/file/exclusion bounds. Private source/build trees are
removed after terminal execution; only bounded evidence is retained. Cleanup
failures retain the tree until operator recovery confirms container removal.

The optional [development declaration](../examples/development/persistent.toml)
preserves incremental artifacts in `target`. Exclude all selected paths from
source snapshots. The `verify` rule stages the entire group for verification;
every path granted to the `experiment` rule is staged automatically in queued
custom experiments. A rule may also name one `path`, granting only that
tree to its kind. Either rule may be omitted independently. Every job using a cache takes the same project
cache exclusion; unrelated checks can pass a cache-blocked job without consuming
that cache or bypassing the shared compute bound. One project cache owner moves
selected directories into the frozen workspace and back after clean completion;
waiting for ownership consumes no compute slot. The live writer's
build tree is never accessed. Environment changes select a separate cache.
Removing the configured paths does not invalidate earlier job records. Queued
requests for a different execution configuration are refused before staging;
recovery still takes cache exclusion for a started cache request. Neither
case can authorize acceptance under the new configuration.
A cancelled or interrupted verification still returns its configured cache
directories (only a completed check rebinds the cache), while an experiment
discards its scratch contents unless it completes cleanly. A completed check
also keeps the identity of the source tree it ran on next to the cache (path,
content digest, executable bit and modification time of each file, at most 4
MiB and the configured input count). With a matching cache identity, an
unchanged path, digest and mode may keep its old time; a new or changed file
gets a time later than retained outputs. If a recorded source path disappears,
the cache is reset: retiming survivors is insufficient because a build tool may
no longer see a deleted wildcard prerequisite and can report the old output
current. A missing or stale identity is not used to retime inputs. If the cache
is rebound after preparation, Mizu requires a valid identity bound to that
cache fingerprint and the same recorded source-path set before staging; an
unknown or different identity discards outputs, while a matching identity can
retime the staged tree to request rebuilds for changed content. An input staged
while another check owned the cache has no prepared identity, so an unbound
rebound cache is discarded. Renames are removals plus additions and follow the
same reset rule.
Staged storage has exactly one current identity, named by a bounded pointer
file under the host-only `staged/` root. When the declaration or its execution
identity changes, the check runner — the only writer, under the same storage
exclusion — retires the previous directory before selecting the new one;
removing the declaration deletes the group the same way. Retirement is
resumed after an interruption and never scans sibling directories that the
pointer does not name. Trees left under the former `check-cache/` layout are
neither read nor deleted by the runner; see the [upgrade procedure](../examples/development/README.md#upgrading-persistent-storage).
Staged storage remains subject to the free-space admission reserve.
While that exclusion is held, cache-sensitive effective-proof lookup does not
wait. Cache content is provenance, not lookup identity: a slot is the non-cache
scope plus the execution-start classification, so a receipt that matches can be
selected without reading the cache, and only the receipt's own scope is
revalidated against the slot name. What remains undecided is answered with a
separate `effective_verification_diagnostic` of
`{status: "uncomputable", reason: "cache_owned", owner_job: null}` and null
`effective_verification` in full and delta prompt `published_snapshot` headers.
Null owner means unknown, not an assertion about which job owns the lock; this
diagnostic is not proof or authority. If the code has no acceptance index directory,
lookup reports missing verification before taking the cache lock or fingerprinting
live inputs. Neither a busy nor an unbound cache can hide that absence.
Other cache diagnostics are described under retained acceptance below.
Historical snapshot `verification` remains unchanged and distinct. Selection
and completion cannot use unvalidated inputs. After the lock is released,
a retry validates the current cache; unsafe paths, malformed
evidence and I/O errors still fail closed rather than becoming a busy diagnosis.
Read-only project status instead reports retained evidence with applicability
unassessed: it never takes this lock or fingerprints mounts/cache inputs, even
when the cache is free. Cache-aware validated listing
and join return a `Busy` error promptly while owned; verification submission
queues unbound demand as described below. Custom checks without selected scratch
and configurations without caches are unaffected. The exclusive lock remains
held through checkout, execution and return; it is not an owner marker or lease.

Artifacts never substitute for execution or passing evidence. Cross-role result
reuse requires the explicit sharing configuration and input checks described
below; shell text or a mutable mount path alone is insufficient.

A request may name its own demand with an optional `purpose` (1-64
printable characters, no path separators, no whitespace-only value). A later
request with the same purpose from the same role replaces that role's earlier
unfinished job for that purpose: the superseded job leaves the pending queue
and the runner's time, its record names the job that replaced it, and its
frozen input and recorded output are retained. A different purpose, or no
purpose, keeps the earlier job. A purpose is the caller's own statement of
intent, so it never retires another role's job or subscription, and it is
never inferred from age, from a changed source digest or from "newest wins".

Job ownership is a host file lock. A crashed runner's unfinished record is
interrupted and its job-specific containers are cleaned before releasing the
compute slot. It is never silently turned into success or replayed as though its
side effects were known. Resubmission in a new unit can retry; same-unit same-input
submission is idempotent. The requester can end without stopping the job; a job's
container label differs from the requesting role so normal role cleanup does not
remove it. The runner holds the exclusion of the compute slot it occupies while
a job runs in it, so a project-wide sweep refuses instead of removing a running
job's container, and a runner cannot start a job inside a sweep's own window.
That set is bounded by the number of compute slots, so it never grows with the
number of jobs: the runner's own cleanup takes the exclusion of the slot it
occupies, so no exclusion file is left behind for the job. Pause/drain prevents new jobs; stopping the runner cancels its current
bounded command. Changed config or revoked grants refuses queued execution.

This opt-in mechanism changes no role policy, priorities or scheduling decisions.
The tests use fake sandbox commands for lifecycle invariants; they are not proof
of actual rootless container isolation. Runtime isolation must be smoke-tested
separately before production rollout.

If container removal fails, the compute slot is quarantined rather than silently
reused while an orphan may still consume resources. `mizu check-jobs PROJECT
--recover` clears that reservation only after successful cleanup; the old job
remains interrupted, never passed.

## Sharing execution and recorded results

`sandbox.check_reuse = true` explicitly enables project-local sharing. It is
false by default. Matching source bytes, exact command list and execution kind,
sandbox configuration, observed dependency inputs and configured verification
cache inputs share one queued/running
execution or a completed passing result. Failures and interruptions are not
cached for new units. `check_job action=start fresh=true` requests a fresh run
when remeasurement is needed (for example time-sensitive or nondeterministic
checks); that request runs its own execution and never joins an existing one.
Its result is still shared under the same policy, so a later request with the
same inputs reuses that measurement instead of repeating it. Retrying the same
request within a unit remains idempotent.

The prompt exposes `shared_checks` candidates without expensive dependency
traversal; these are not yet accepted evidence. The prompt hashes the exact live
workspace under the snapshot bounds without storing capture objects. If that
inspection is refused, it offers no candidates and reports a diagnostic of at
most 256 UTF-8 bytes in `check_discovery.shared_check_error`; prompt generation
continues. `check_job action=list` validates
and lists compatible candidates with command previews. Resumed prompt deltas
retain full details for `shared_checks`: prompt candidates are displayed before
environment/cache validation, while `action=join,id=<id>` revalidates current
inputs and creates a role-owned subscription, so it is not a guaranteed details
read. A reviewer
can inspect a worker's verification without obtaining the `verify` execution
grant. Importing acceptance still requires that grant and a current source,
command and environment match. Command logs retain their original evidence ID.

Every subscription has its own ID, wait notification, cancellation and durable
acknowledgement. Cancelling one subscription does not cancel another role's
check; execution is cancelled when the last subscriber leaves. Reusing a result
that is already completed and passing returns its terminal summary synchronously
and records that new subscription as acknowledged, so a cache hit does not
manufacture a later wake. The shared result remains readable through
`action=result`/`action=logs`; queued or running subscriptions remain unread
until their result is consumed. Consuming a result acknowledges equivalent
subscriptions only for the consuming role. Evidence is retained while a surviving
subscription references it. Result-read acknowledgement at a successful finish
can release the unreferenced subscription; synchronous summary delivery alone
does not discard its result/log access. Subscriptions consume no compute slot
or private source/build tree.

Reuse requires a digest-pinned image and disabled container networking. Read-only
mounts are fingerprinted by content and filesystem identity at submission,
before execution, after execution and before acceptance/reuse. File hashes are
cached against device, inode, mode, size, mtime and ctime on POSIX; other systems
rehash file bytes. Directory identities and internal relative symlink targets
are included. Changed dependencies invalidate the result even if source is
unchanged. This assumes the operator-controlled host and its filesystem metadata
are trusted, as do the existing sandbox and evidence stores. Unsupported special
files, external symlinks, inaccessible or concurrently changing inputs disable
sharing. Custom isolated checks can still execute, but acceptance requested
with sharing enabled is refused when dependency inputs cannot be bound; it never
falls back to accepting unbound evidence. Disable check_reuse to use the original
non-sharing execution semantics for such an environment. Network-dependent or
unpinned-image inputs likewise cannot supply reusable acceptance. Fresh runs
bypass earlier results but still validate their dependency inputs. If a queued
check is refused because its captured execution configuration, dependency, or
acceptance-command inputs changed or could not be bound, its error names the
input class, gives short fingerprints when available, and says to submit a fresh
request after inputs are stable and bindable. These fingerprints are diagnostic
only; raw values and paths are never included. Cache output reset failures name
the cache-output class without leaking paths. Configured cache inputs retain
their existing rule: they are bound at execution start, so changes since enqueue
are rebound rather than treated as a stale captured input.

Dependency traversal is bounded by `sandbox.check_input_files` (250000 entries)
and `sandbox.check_input_bytes` (8 GiB of regular file contents), configurable
positive integers up to 1 TiB. Exceeding a bound disables sharing. A job with a
bound dependency environment retains the exact traversal bounds in its
`environment_bounds` record (`files` and `bytes`, each an integer in the same
range). Execution and acceptance revalidation use these original bounds even
if reuse is later disabled or the configured traversal limits change. Missing,
malformed or out-of-range retained bounds refuse validation without scanning
and without falling back to the current configuration. Configured-cache
requests retain bounds even for an unbound (`null`) environment; other
unbound jobs need none. Bounds participate in cache request identity, not
execution identity or the shared key. Sharing candidates still use current
sharing settings. Verification-cache
traversal continues to use its current configured limits independently.
Warm matching uses cached content hashes but still checks filesystem identities.
Neither build artifacts nor command text alone can establish passed validation.

Configured verification caches have a separate `cache_input` fingerprint, not
part of the external-dependency `environment`. It binds every configured name,
absence or directory presence, nested names, file bytes, permissions and mtimes
under `staged/<execution>`. Inode/ctime observations detect concurrent edits
but are not part of the content key, so staging an unchanged tree out and back
does not invalidate it. Traversal independently uses the same `check_input_files`
and `check_input_bytes` bounds; directories and absent configured names count as
entries, and each hardlink name counts against both limits. Symlinks (including
internal ones), reparse points, special files, unreadable/unstable trees and
exceeded bounds are **unbound**, not empty. A regular file with multiple hardlinks
is bound only when every link is found within the configured cache trees; its
relative link-group topology is fingerprinted. Any unaccounted link outside
those trees is unbound. POSIX traversal pins path components without following
links; the portable fallback checks components and identities before/after
access.

Cache fingerprinting and the reuse/enqueue decision hold `check-cache.lock` before
queue exclusion; hashing never holds `check-jobs.lock`. Configured-cache verify
requests carry a stable, versioned demand identity covering the owning role,
run, source, commands, execution, environment, input bounds, cache paths, reuse
policy and fresh mode. An identical same-run request coalesces only with its
own unresolved queued or running demand, including after binding or start; its
returned job ID and request identity survive binding. Distinct identical
concurrent demands cannot be inferred without an explicit token (which this
interface does not provide); wait until the first demand is terminal to create
another. After terminal completion, cancellation or detachment, a submission
is a new demand, not a retry of that job. Read the old status or result by its
returned job ID. A new demand may reuse a valid completed result through the
normal cache-specific sharing rules when the cache is readable; it never revives
cancelled, detached or invalid proof.

If the lock is owned, submission durably queues an explicitly versioned
pending-binding request without reading the cache, inventing an input, or
joining another job. Pending requests count against normal queue bounds, support
cancellation, and cannot be shared, joined or supply proof. Unbindable cache
contents use the same pending-binding state; an unsafe or ambiguous retained
job/evidence store still fails closed.
Unbindable configured caches are recoverable cache misses, never empty inputs:
under cache exclusion the runner discards the verification paths and source
identity hint, then fingerprints the clean input before running. It removes
`staged/<execution>` as a whole only when verification owns all declared paths;
a reset never deletes experiment-only siblings. Links and reparse points are
removed rather than followed.
A reset or clean-rebind failure explicitly refuses the job without acceptance.
The runner fingerprints the configured cache under the same exclusive lock
immediately before moving any cache tree into frozen source and atomically
persists the execution-start fingerprint (`cache_input`) and classification
(`cache_input_empty`) in the running job before staging. The fingerprint also
binds the sharing key. Empty means every configured cache root is absent or an
empty directory; any child, including a zero-byte file or empty nested directory,
is nonempty. Classification comes from the same validated traversal as the
fingerprint, never from enqueue-time state or post-execution outputs. Only the validated version 1 pending marker permits
missing enqueue-time binding; legacy missing-binding records are refused. A
started execution is interrupted, not rebound, on runner recovery. Results and acceptance scopes bind the execution input.
The execution-long lock, cache-free checks and custom experiments retain their
independent behavior.

Checks may legitimately mutate caches and still produce a passing result. Their
proof binds the execution-start **pre-execution** `cache_input`, not the
staged-back output nor the enqueue-time value.
Result import requires both `cache_input` and the boolean `cache_input_empty`
to match the executing job. Subscribers use that job's run, not their own.
Import checks current source, commands, execution environment and grants;
it neither compares the live cache nor requires a retained acceptance scope
(which may exceed retention bounds). After
the same directory preflight used for staging inputs, the runner moves outputs
back and records their fingerprint separately in `cache_output`. A linked or
non-directory output root prevents the whole transfer and triggers a reset;
an unbindable output is reported as null and discarded before returning, without
changing the pass result when discard succeeds. Commands may create arbitrary
cache artifacts, but only safely bindable artifacts persist for reuse. Failed
output reset refuses the job without acceptance. Summaries/results report up to
one `cache_diagnostics` entry per phase (`input`, `output`): a bounded reason class
(`entry_limit`, `byte_limit`, `unsafe_entry`, `unsafe_or_unreadable`, `unstable`,
or `reset_failed`) and, when safely representable, an ASCII cache-relative `path`
of at most 256 characters. Absolute paths and raw filesystem exceptions are never
included in these diagnostics. Reset shares the existing portable filesystem trust
boundary: POSIX pins parent components; the portable fallback checks parents and
uses no-follow deletion while commands are quiescent under exclusive ownership.
Later execution discovery, joining and submission still compare the current
cache fingerprint with the recorded execution input under `check-cache.lock`,
never with `cache_output`: changed inputs require a new execution, not reuse of
old outputs. Retained local completion proof is different: lookup binds exact
code, ordered commands, execution, observed dependencies and pinned image, not
the current cache fingerprint. A successful empty-input verification therefore
stays selectable after its own commands populate the cache. The producer's
actual `cache_input` and `cache_input_empty` remain immutable receipt provenance.

By default only empty-input cache proofs can satisfy completion. To accept
nonempty input, the operator lists all verification paths in the project's
`[acceptance] reusable_paths`. A new unlisted path restores the empty-only
requirement because emptiness is recorded for the entire group.
Each class has a separate immutable
first-writer index, so a nonempty producer cannot block a later empty-input
proof. Selection tries empty first, then nonempty, with fixed exact-index reads,
not a producer/history scan. Later producers keep their own exact provenance
receipts even when the class index already selects an earlier producer.
Changing policy never rewrites or promotes a receipt. A rejected nonempty proof
returns a bounded diagnostic `{status: "inapplicable", reason:
"nonempty_cache_input", receipt_id}`. A work-item
completion refusal that could not be judged says so and names the condition and
what ends it (for example, `Completion not decided: configured check cache is
busy; retry after its owner releases it`), while a judged refusal appends only
the fixed reason token (for example,
`nonempty_cache_input`); arbitrary diagnostic data is
never echoed. Every cache-backed local scope, including lookup, requires both
fields from the same guarded traversal. Lookup validates today's inputs but
selects by the producer's empty/nonempty class, not today's class.
Partial scopes are invalid even for audit and recovery; see
[offline preparation](operations.md#retained-acceptance-before-installation).
Unbound current cache validation reports `{status: "uncomputable", reason:
"cache_input_unbound"}`; unsafe evidence and store I/O still fail closed.
[CI acceptance](ci-acceptance.md) excludes local cache input from its identity,
while retaining exact workflow/check/publication bindings and current input
safety validation; this local policy does not govern CI producers. No-cache
scopes retain their existing form. Experiments, including cache-backed custom
scratch, never mint configured verification acceptance.

Development and CI can use `python scripts/check.py --fail-fast` to report a
Python contract failure immediately instead of spending minutes running the
rest of a failing suite. The option is off by default, preserves sanitized
failure evidence, and never makes a failed or partial run reusable as a passing
gate. With no failure, the entire suite still runs.


When a unit finishes while waiting for a check, already-read terminal results
are acknowledged even if another check remains outstanding. The next prompt
carries `check_continuation`: the prior role's summary/state, source identity,
`same_code`, and the awaited check's current status. This is bounded prior-role
report data, not validation evidence. `[limits].prior_role_report_preview_bytes`
sets the operator context/token budget for each summary/state preview: default
4000 UTF-8 bytes, integer range 0–128000; 0 leaves both text fields empty.
Truncation discards an incomplete trailing UTF-8 sequence. The independent
`MAX_PRIOR_ROLE_REPORT_PREVIEW_BYTES` ceiling is 32,000 × 4 = 128,000 bytes:
`mizu_finish.state` permits 32,000 Unicode characters, each at most four UTF-8
bytes (summary has a smaller protocol maximum). This ceiling is not the default
budget and does not enlarge the overall check-job prompt envelope; a continuation
that exceeds that envelope is still omitted. A changed source is explicit and
never inherits acceptance. A normal finish clears this
continuation; bounded or failed units do not acknowledge unfinished delivery.
An unbounded finish also ends superseded owned results, releasing their data
when no reference pins it. Delivered and acknowledged historical results remain
available through `check_job list` and, until released, `action=result`, but are
omitted from the default prompt's outstanding-check projection.

`finish.release_checks` accepts at most 32 owned check IDs. All ownership and
wait conflicts are validated before sealing. A successful, unbounded finish
releases those subscriptions using normal cancellation: other subscribers keep
the execution alive, and only an execution with no remaining consumer is
cancelled. Those explicitly released subscriptions are acknowledged in the same
finish so their cancellation does not wake another model unit. It never selects
obsolete work by source age or guesses its relevance.
For a timed external wait, writable roles can use `finish` with `outcome=wait`
and `wait_seconds`; the existing persisted wake deadline releases the unit and
workspace rather than holding a command open. A writer `wait` naming neither
`wait_for_check` nor `wait_seconds` parks for a wake (messages, events,
operator) with no deadline; it never parks on a default delay. When the wait is on exact-head CI,
prefer a work-item CI wait bound to the publication receipt and its exact check
names, so a terminal CI result wakes the holder directly. If no exact CI wait is
available, use a native finish deadline followed by a receipt-pinned status
read. A sandbox sleep check is not CI evidence and occupies a check slot; it
neither confirms an external run nor releases capacity the native deadline
already frees.

For `check_job` action `logs`, omitting `evidence_id` returns an index of up to 32 available recorded command IDs and ready-to-use `logs` requests for that same owned subscription. It lists only regular, nonsymlink UUID command records in the physical job's evidence directory, including when the subscription shares execution. No completion, acknowledgement or passing acceptance is inferred. Supplying an ID retains the existing paged, content-pinned evidence read and ownership checks.

Owned queued/running jobs offer a `wait` recipe only if the role still has both
`finish` and `check_job` and declares a `waiting` outcome. The recipe uses
the first such outcome in role order (default `wait`) and `wait_for_check`
with the owned ID. Supply the listed fields, including `next_step` for a
writer if the outcome also carries a handoff. The recipe is projected from
live configuration, disappears on completion, and grants no authority.
Using it releases the slot and workspace lock until completion or new input.

## Retained acceptance evidence — IMPLEMENTED SLICE

Passing input-bound acceptance now has a durable owner separate from the job
cache and the live workspace: `evidence/acceptance/`. Both synchronous `verify`
and the **original** detached verification producer retain normalized receipts.
Subscribers and result collection do not mint receipts. The detached producer
publishes its terminal state only after execution and cache cleanup; cancellation
at that boundary prevents retention. No execution, experiment, failed,
interrupted, cancelled, cleanup-failed, source-changing, dependency-changing or
unrepresentable check can mint a passing receipt.

The existing `sandbox.check_reuse` input-binding mechanism supplies the scope:
full configured acceptance commands (not command previews), execution-key digest,
observed dependency fingerprint and pinned image. Configured verification
cache inputs and their execution-start classification are retained as local
producer provenance; the class and project acceptance policy govern completion
as described above. An unbound environment (`None`), network-enabled execution
or mutable image is not reusable evidence. Scope is bounded to 512 KiB of canonical JSON;
scopes that cannot fit are nonreusable. Each normalized receipt is at most 1 MiB,
contains only source/scope, producer identity and successful command outcomes,
and retains **no stdout, stderr or command-log bodies**. Existing producer
records and ordinary command logs keep their own existing bounds and lifecycle.
Producer records above the configured `file_bytes` read bound cannot be
recovered into receipts. Detached finalization checks the exact serialized
result against that bound before marking it for retention. Recovery of an
already marked oversized result removes the pending scope and records
`acceptance_retention_refusal: "result_file_bytes"` in `job.json`, as does
finalization of an oversized result. This bounded, non-authoritative disposition
mints no proof, leaves the result bytes and execution verdict intact, and
permits normal source-owned cache release after acknowledgement without
repeated retention retries.
It cannot later promote raw result bytes, even if the read bound increases.
Malformed or integrity-failing producer content cannot mint proof; unsafe
paths and shared/durable store failures still refuse the operation.

### Invalid producer diagnostics and operator repair

Runner recovery isolates invalid individual job-cache content only after a safe,
bounded regular-file read: malformed JSON, invalid job schema/scope, and failed
producer/result integrity or normalization. Healthy finalized producers still
recover, and unrelated queued jobs still run in the existing order. No switch
or automatic retry is added. The invalid producer is excluded **before** scheduler
sorting/reads, not treated as successful, acknowledged, quarantined or releasable;
its bytes and any pending-proof release pin are left unchanged. Existing durable
proof remains usable independently of corrupt cache bytes. The existing size-only
retention refusal above is separate and unchanged.

Read-only discovery uses one `check-jobs.lock` snapshot for job listing, shared
candidates, pending completions and continuation summaries. Full and delta
prompts reuse that snapshot across all three check views. Discovery validates
fields consumed by sorting, filtering, summaries and the **one-hop** subscription
overlay, plus marked acceptance producer content using the same pure inspector
as retention. It never invokes mutating recovery/retention, creates proof,
acknowledges a result, removes a pending scope, or rewrites producer bytes.
An invalid/missing original excludes its attached subscription from delivery;
detached subscriptions keep their existing cancelled disposition.

An ordinary `check-jobs/<non-producer-name>/job.json` is classified only after
safe reading its regular, non-hardlinked leaf (including path checks before a
size-only refusal). It is left untouched and does not veto valid jobs. The
public diagnostic contains `entry_digest`, **not** a job ID or literal path:
SHA-256 of `mizu.check-job-entry.v1` + NUL + the filesystem-encoded entry name.
This domain-separated digest is a diagnostic locator, never a usable job ID.
`InvalidProducer` still accepts only valid 64-hex producer identities. Symlinks,
hardlinks or unsafe shared paths are not ordinary non-producer entries.

Every `run_one`/`run_pending` return with detected corruption, and check-job tool
`list`, includes
`invalid_producers: {entries: [{job_id, code} | {entry_digest, code}], total,
omitted, coverage_complete: false}`. One deterministic view is limited to 32
entries; counts cover all distinct invalid producers and non-producer entries,
and batch repeats are deduplicated. All exclusions, including omitted entries,
remain internal. Codes are fixed, not exception text: `job_json`, `job_schema`,
`job_scope`, `job_integrity`, `result_json`, `result_integrity`, plus discovery's
`job_file_bytes`, `result_file_bytes`, `job_subscription` and
`non_producer_entry`. The recovery-only size disposition above is unchanged.
Diagnostics can accompany `idle`, `busy`, `deferred` or a completed healthy job;
none of those statuses means the suspect evidence was resolved.

For roles with `check_job`, both prompt modes include `check_discovery` with
`coverage_complete`, `summaries_omitted`, `continuation_omitted`, and the same bounded
`invalid_producers` envelope when exclusions exist. `coverage_complete` means
no suspect producer/entry was excluded, not that every valid summary fits.
Each owned/shared list remains capped at 32. Their combined JSON projection,
including continuation and diagnostics, is capped at 64 KiB (UTF-8, including
JSON escaping); an oversized continuation is withheld with `continuation_omitted`
set true. `summaries_omitted` counts additional byte-budget omissions
from those count-capped lists. Command previews remain 128 bytes each (first
four), summary string fields are at most 512 bytes, and continuation report
text is at most 4,000 bytes per field with 128-byte reference previews.
Roles without the grant neither scan this cache nor receive its diagnostics.
Existing role, source, execution, environment and workspace visibility filters
remain in force; prompt shared candidates still require dependency validation
on tool use. Pending completion discovery returns only genuine eligible jobs:
diagnostics alone never become a completion wake. A later discovery rechecks
files; it does not poll, acknowledge, quarantine or repair them.

This boundary does not make mutation scans tolerant: submission's reuse scan,
queue-capacity accounting (`_pending_jobs`), and same-purpose replacement
(`_superseded`/interest checks) can still refuse corrupt cache content.
Source-owned release (`_release_locked`) instead preserves candidates whenever
records or references cannot be established safely. These paths,
and direct-ID result, cancellation and acknowledgement operations, are not
covered by the read-discovery isolation contract.

Unsafe shared directories, links/hardlinks, unstable reads, systemic I/O errors,
durable receipt/index corruption and write failures remain fatal, not isolated.
Durable evidence audit is separate and strict. Backup retries healthy producer
retention first, then visibly refuses if any invalid producer remains: job caches
are excluded from archives, so a successful backup must not silently omit the
only suspect bytes. Historical run recovery during backup also remains strict.

Repair is an explicit operator action, outside autonomous recovery: pause the
project and obtain the maintenance exclusions, preserve the suspect producer
files and diagnostics outside the disposable cache, and investigate storage and
source evidence. Restore only from an independently trusted intact copy; do not
invent passing results, receipts, acknowledgements or remove a scope to unpin a
suspect producer. If evidence cannot be restored, retain it for investigation
rather than silently resetting it. Re-run recovery/backup after repair and check
that the diagnostic is gone and strict durable audit succeeds. This mechanism
provides no automatic delete, rewrite, quarantine or repair command.

`local/<receipt-id>.json` holds schema-1 local receipts; `objects/<receipt-id>.json`
holds schema-2 CI receipts. Both are immutable and keyed by SHA-256 of the
canonical receipt. `index/<code-digest>/<scope-digest>.json` is an immutable
first-writer selection of an exact receipt ID. The object is synced before the
index is published; retries are idempotent, and a later success does not replace
that selection. Evidence consumers carry the selected immutable ID and can
resolve it exactly; they never substitute a newer scope lookup for a recorded
ID. Reads validate schema, digests, bindings and regular non-hardlinked paths;
unsafe directories, malformed records and dangling indexes fail closed.

Read-only `Project.status` (also the CLI status JSON) keeps three notions separate:

- `verification`: unchanged raw verification embedded at snapshot publication;
- `retained_verification`: `null`, or `{passed: true, code_digest,
  source: "retained_acceptance", receipt_id, applicability: "unassessed"}` for
  one validated receipt indexed for the snapshot code digest;
- `effective_verification`: always `null`, with
  `effective_verification_diagnostic: {status: "unassessed", reason: "read_only_status"}`.

Status enumerates only that code digest's existing scope-index filenames and
selects the first in lexical scope-digest order, validating the selected index,
receipt identity, code and scope bindings and safe paths. This receipt lookup
does not inspect producer history, acquire the cache lock, fingerprint configured
mounts/cache inputs, compare current commands/image, or write acceptance evidence. This is
neither a latest/best verdict nor currently reusable proof. Late receipts in
existing stores remain visible without migration. In-flight `.new-*` staging
files are not evidence; interrupted object/index publication is repaired by the
existing recovery path. A missing index yields no retained summary; corrupt or
unsafe selected evidence refuses status, not a passing claim. Whole-store
validation remains the job of audit/restore.

Full and delta prompt `published_snapshot` headers still compute
`effective_verification`: `null`, or `{passed: true, code_digest,
source: "retained_acceptance", receipt_id}` for a representable tree and the
current exact configured scope, plus the separate diagnostic described above.
Execution/reuse still requires the exact fresh cache fingerprint. Selector work
inputs and completion validate fresh dependencies and cache safety, but select
local proof independently of cache mutation under the project acceptance policy. Work inputs keep
their publication-time `verified` verdict separate from `retained_verification`
(the exact effective reference, unlike the unassessed status summary).
These projections never rewrite manifests or import current-workspace proof.
Immutable report artifact evidence continues to describe its publication-time
snapshot verification; it is not retroactively rewritten by late results.
An A check completing after the workspace moves to B can therefore become
visible for retained A without republishing A, collecting the result or setting
B's current verification. Current-source result import still applies its source,
execution, environment and grant checks independently.

Synchronous verification now also fails when otherwise successful, source-stable
commands change their bound mounted dependencies or configured execution inputs
(including acceptance commands) during execution. This intentionally tightens
the prior source-only verdict to match detached input-bound authority:
`dependencies_unchanged` must be true for synchronous success too. Unbound
execution remains nonreusable; retained evidence does not relax any current-source
import, capability or completion guard.

Runner recovery retries validated finalized originals in the job
cache with per-record bounds; backup maintenance also retries synchronous run records and re-indexes
durable normalized objects after an object/index interruption. Old
results without a bound scope marker are never upgraded. Check-job locks are
released **before** acceptance retention takes its lock; finalized producers
awaiting receipt acknowledgement cannot be released. After receipt retention,
source-owned cache release does not affect proof. The existing backed-up `evidence` root includes all
receipts/indexes; backup holds the acceptance lock while archiving, restore
validates the whole store before exposing a project, and storage audit counts
`acceptance_receipts` and refuses corrupt/unsafe/dangling proof. Receipts are
retained audit evidence, not reclaimable job cache.

**Item completion:** retained acceptance alone is not delivery. The example
[completion policy](configuration.md#work-item-completion-evidence) requires an earlier explicit delivery revision bound to an exact retained
published snapshot (ADR-050). Ordinary done may use embedded
proof or this late projection; it pins the exact immutable receipt ID and
acceptance-scope digest for replay independent of current configuration/index.
Forward dropped-to-done correction requires that prior delivery plus retained
acceptance, not embedded proof alone. No unit-finish verification or external
VCS publication witness rule changes. Tests in `test_acceptance.py` use bounded
fake runners; they are not a rootless-runtime or deployment smoke test.

The separate [operator-only trusted CI importer](ci-acceptance.md) can retain
schema-2 acceptance under an explicitly reviewed equivalence policy (disabled by
default). Local synchronous/detached producers continue to mint schema 1 only;
CI does not change job execution, cancellation, subscription or failure records.
