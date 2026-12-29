# Scheduling compatibility map (current behavior)

This is a record of current role scheduling behavior, not a target design.
It separates the code mechanisms (admission, locks, service rendering) from
the schedule settings (`daemon` / `interval_seconds` / `calendar`, event
subscriptions, `wake_rules`, and `on_change`) that operator policy selects and
`src/mizu/config.py` validates.
Wake-rule thresholds and failure subscriptions use the effective role for the
admission attempt. Queue preparation is shared by the direct wake and rule
probes; a dispatch hold prepares independently.

## Schedule modes and additive subscriptions

At most one of `daemon`, `interval_seconds`, `calendar` may be set per role
(`src/mizu/config.py` rejects combinations). Event subscriptions
(a terminal work-notice queue wake) is an independent trigger: it may accompany a schedule or run event-only
on platforms with file triggers; it does not count as a second schedule mode.
Wake rules are an additive event source over recorded queue, event and
elapsed-time facts; they do not suppress an existing schedule or the separate
`on_change` code route. Rules are alternatives with conjunctive conditions, and
`in_seconds` is measured from the role's last finished unit (a never-finished
role satisfies it once). See [wake-rule configuration](configuration.md).

`on_change` skips same-code snapshots on scheduled/explicit runs, including for
every `review_verdict` capability holder: a valid typed receipt remains attached
to its reviewed code digest across no-verdict finishes and same-code successors,
so state-only republication needs no new review while a changed digest re-arms it.
For an unscheduled role, `on_change`
also selects the published-change event wake; for an unscheduled capability
holder, that wake likewise observes the code digest rather than the exact
snapshot ID. Pending role-readable queue messages are a separate role-addressed event
source, not the project operator wake-generation cursor.

Enabled `questions` threads (including the operator answers in them) and `notices` are additional role-addressed input. With
the default `wake = true`, due messages in role-readable queues admit
event/on-change dispatch and armed daemon readiness before the `done` gate.
Existing scheduling controls still win, and no queue-message lifecycle is
changed. Service-managed scheduled, event-subscribed and unscheduled on-change
roles watch their configured queues (triggers are not recursive); a configured
wake rule can also make an otherwise explicit role autonomous. Explicit-run-only
roles without rules stay explicit-run-only. See [kernel.md](kernel.md) for
delivery facts and history page positions.

The shipped example (`config/config.example.toml`) exercises each pattern:

| Role | Workspace | Schedule | Additive gates |
|---|---|---|---|
| worker | write | `daemon = true` | writer-daemon `should_run` gate |
| searcher | read | `interval_seconds = 1800` | none |
| reviewer | read | `interval_seconds = 900` | `on_change = true` (terminal delivery is a queue wake; see [terminal work notices](configuration.md#terminal-work-notices)) |
| reporter | read | `calendar = ["07:00", "19:00"]` | none by default |
| consult | read | none (explicit-run only) | none |
| maintainer | write | `interval_seconds = 21600` | none |
| maintainer-searcher | read | `interval_seconds = 21600` | none |

A role with neither a schedule, subscriptions, nor unscheduled `on_change`
stays explicit-run-only for ordinary product work. Non-daemon roles still get
a coarse inbox trigger for explicitly addressed operator attention;
`event_watches` documents these separate paths. An event-only role uses file
triggers on Linux/macOS, including
a coarse `current.json` watch for unscheduled `on_change` roles, plus recovery
reevaluation for every unscheduled watched role at its effective
`event_poll_seconds` cadence (default 60 seconds, valid 60 through 31 days);
Windows has
no file trigger and instead renders a bounded poll task invoking
`mizu run --event` at that same effective cadence for event-only roles, as noted below.
For resident daemons the same policy is used only as a fixed-path polling
fallback when native watching is unavailable, fails, or cannot register a
watched path; healthy native waits remain tick-free.

A watched non-daemon role can instead opt into `event_batch_seconds` (integer
60–2,678,400 seconds, unset by default) for periodic event-only triggers on all
platforms, including for scheduled roles. It replaces file hints/recovery polls,
not ordinary schedules or admission. A role that also has wake rules gets a
separate rule-only path/timer: only a due rule can use that early route, while
ordinary event subscriptions remain at the batch cadence. Daemon roles reject
this setting. See [configuration](configuration.md) for the
`event_poll_seconds` service-recovery policy and its degraded native-daemon
fallback; healthy native waits remain tick-free, and delivery/acknowledgement
rules are unchanged.

`roles.<name>.event_wakes` narrows which wake kinds (`queue`, `wait`,
`operator`, `ready_work`, `code`, `unit_failure`) may admit a
standalone `--event` dispatch of a role; cached CI events use `queue`, and
receipt-backed CI waits use `wait`. The default is all kinds except the opt-in
`unit_failure` failure fact. Author notifications use `queue`. The runtime
masks unlisted kinds in the facts passed to `evaluate_dispatch`, so a masked
wake exits as `no-event` and consumes nothing, and a role with an empty list
gets no event units. Continuations, schedules and daemon loops are unaffected.

## Wake sources versus delivered inputs

Admission uses the effective role for ordinary handoffs and committed successors,
not a second lookup in project defaults. Publication still validates new yields
against the store’s configured writer and declared outcomes.

Each admission or hold probe uses one wake baseline. Publishers compare operator
wakes and goal changes with the publication; observers compare operator wakes
with their own completion cursor. Code and elapsed-time rules use the role’s
own cursor even for publishers. The probe reads each cursor only if needed.
The admitted unit keeps that baseline for opening input and finish progress.
Only deliveries and an operator wake count as input, not the expiry of the
unit’s own wait. A deferred check wait advances no completion cursor.

`should_run` (`src/mizu/role_admission.py`, re-exported from `mizu.runtime`) is the
`signals` daemon readiness gate. It requires a single configured project role;
a role outside the project cannot borrow another role’s waits, queues or
handoff. It first rejects unarmed/paused/draining control (and deferred sandbox-check
waits). For an enabled writer, an exact committed internal continuation
then supplies readiness, subject to the producer veto. See [the registry](#internal-writer-continuation-registry).
Otherwise `mizu_development.scheduling` requests facts once in order, stopping
at the first decisive fact: changed goal digest, operator wake generation,
queue-consumer wake, owned check result or direct receipt wait, then pending
messages on queues that wake the role, then actionable work already held by
this role. Queue-consumer wakes never admit writers; the installed `ready_set`
evaluator supplies the `ready_work` label. Held doing work is a separate
writer recovery signal: only a transition-capable holder with actionable work
is re-admitted when durable role health records that the last unit ended without
a finish. A successful wait, terminal or no-progress finish cannot be undone by
held work alone; open work and unresolved waits do not self-admit. After an
unsealed unit, durable per-unit journals let role-locked recovery release only
that unit's newly recorded queue deliveries, prompt-budget notices and routed
failure-event generations, including after restart. Retained input can then
re-admit without a new append; a durable finish preserves its deliveries, and a
failed unit still observes ordinary daemon
spacing. Owned check results, queue
messages and held work are checked before the `done` gate;
the existing project wake-generation cursor remains a separate signal.
`mizu arm` and explicit `mizu wake` advance the operator wake generation.
`mizu resume` resets health and clears pause/drain; a true-to-false drain
transition advances the generation once, so work preserved by a drain-bounded
yield can resume without waiting for an unrelated event. Repeated clears do not
replay the wake, and a resume without an active drain preserves the generation.
Work that became due while paused and delivered inputs still admit through their
own readiness checks. Use `mizu wake` only for an additional operator-requested
reevaluation when ordinary work is not due.
Ready work for a named role requires the `work_items_transition` capability. The writer work order (`work_order`) never admits a run: `review_due` is display only.
It means an `open` item the role can claim only while it has a free doing
slot, or an `open`/`doing` item held by that role. A held doing item stays
actionable. An item with a registered wait re-enters ready only when recorded
evidence makes the wait due, impossible, absent or terminal; pending, unknown
and receipt-bound waits stay held. A doing-to-doing transition can register a
wait while keeping its delivery binding, and a doing wait keeps its slot.
Automatic wait reopening retains the holder; see
[project wait-resolution policy](configuration.md#work-item-wait-resolution).
The authoritative daemon `should_run` gate reconciles supported exact holder waits at admission/dispatch through the holder index, without building or decoding an open/order page. A proven superseded publication wait can reopen the holder's item, but readiness alone never wakes a writer; the wake is the holder's resolution-queue message below.
Reconciliation failure supplies no proof and does not suppress unrelated wakes.
Public status, ready/open pages and read tools remain side-effect free.
Satisfied or dead blocked and held doing waits below are ready
for their holder, or claimable by any transition-capable role when unheld.
Another role's held work never admits it. Readiness is not a writer wake: a
changed eligible set (including terminal evidence bindings below) cannot admit
a writer, even after `done`, an unexpired run-level `wait`, or a no-progress
park. Writers still wake through exact subscribed events, declared wait-resolution queue messages, due reminder messages, goal/operator wakes and declared handoffs. Read-only
observer roles retain their configured `ready_work` admission. This distinction
is independent of role/holder filtering before page selection and counting;
unnamed ready-set diagnostics retain the aggregate project view.

The ready-set fingerprint is a fixed 64-hex hash of **all** eligible IDs
and receipt-route terminal evidence and immutable `wait_resolution` proof
bindings, including rows beyond the prompt
limit. Unique domain-separated SHA-256 leaves (ID plus the terminal record
reference or resolution proof when present) are summed modulo 2**256, then hashed with cardinality; the validated progress role binds the comparison,
scan order, other metadata changes, prompt size and equal totals cannot substitute
for membership or exact terminal evidence. This probabilistic fingerprint is change evidence, not an
authorization or collision-free set proof, and retains constant extra memory.

For subscribed read-only observers, the `ready_set` consumer compares only the
opening event cursor: a digest of the host-only `work_history` queue head and
the current snapshot ID from the bounded atomic publication pointer. Admission
reads neither the snapshot manifest nor history bodies, work-item rows or ready
index. An unreadable head or pointer supplies no wake. A readable cursor with
no prior observer record triggers one initial inspection; malformed or obsolete
progress evidence supplies no wake.

Either cursor component changing can wake the observer, even on an unrelated
transition or a publication with unchanged code. This is not readiness evidence:
the prompt page establishes which work is actionable. The cursor is captured
before prompt pages, so arrivals during a run remain observable after restart.
Tool, prompt and finish pages still use the full `open_pages.page_ready` scan.
Full and resumed/delta inputs capture that scan's signature when the ready
projection is built. Writer snapshots (schema 8) and observer completion
cursors (schema 12) store `ready_work_signature` (64 lowercase hex,
or null when unavailable). Observer cursors also store
`ready_work_event_signature`, a digest of the declared history queue head and
published content-addressed snapshot ID (or null when unavailable). This
constant-size cursor catches published-wait changes even when no work-history
row is appended. Receipt-bound CI wait results remain a separate routed
admission event; they are not duplicated in this cursor. Every writer finish
reads the bounded role-scoped ready page and stores its complete raw rows, total, signature and
coverage in progress, or an explicit unknown inventory when evidence is
incomplete. Ready work never refuses a finish. When the writer page is complete
and empty, its signature may reset the no-progress input baseline; otherwise
the opening signature stays intact. Finish-time `ready_work` is true or false
from the complete inventory and null when evidence is unknown. Writer
readiness cannot admit a writer. Read-only observers may use work-history
appends as their configured admission signal; page readiness, not the event
cursor, establishes what is actionable. Wait-resolution proofs are delivered
only as `until_ack` queue messages on the holder's resolution queue; a pending
unacknowledged message wakes its holder until `finish.ack_events` acknowledges
it.

Clock reminders use ordinary delayed queue messages, not `ready_work` tokens
or ledger waits. On a configured `<holder>_reminders` queue, independent
delivery lets each due message wake its reader even behind a future message.
The queue wake does not require the `ready_work` section, resolve the item or
establish wait liveness. Current readers refuse a stored deadline wait, so
offline conversion clears it; a blocked item without a wait remains visible
even before the reminder arrives.

Retired progress records require [offline migration](operations.md#progress-history-migration).
Busy
admission and failed opening delivery leave unseen causes discoverable.

An unchanged ready set remains input to the configured read-only no-progress
policy and fresh-session recovery; writer handoffs are explicit next-step wake
conditions, not progress verdicts. Neither fact refuses a finish. Every writer
finish records the complete bounded role-scoped ready rows, total, signature
and coverage when readable; an incomplete or unreadable page is recorded as
unknown. It also records the count of pending queue notices for its author, or
unknown when that bounded state cannot be read. These facts are exposed in
snapshot progress and project status. When dynamic candidates exceed the
configured probe bound, a new history record or published snapshot identity
conservatively wakes the subscribed read-only observer once, even when readiness
is unchanged; the opening composite
cursor ensures changes during a run remain visible across restart. A missing or
retired cursor admits once to establish a trusted baseline. An unreadable
history head or snapshot supplies no fallback wake. The event never wakes a
writer, proves readiness or overrides control/goal/operator gates. Receipt-pinned
CI wait results use the generic `wait` admission route. Next, an eligible
owned check-result wake or unacknowledged receipt-pinned CI wait evidence
admits the role as a generic due wait, including after `done`.
The CI wait routes only to its current blocked holder. Without an internal
continuation or a subscribed check, wait or queue signal, `done`
still ignores inbox,
ordinary routed events, cached CI without a queue event, `wake_at`, derived
ready-work changes and progress. Pending role-readable queue
messages are checked before this gate; a changed goal or operator wake also
admits it.
For other outcomes, it checks inbox generation; role-routed decision/terminal
events and due structured waits (`_role_events_due`); pending role-readable
queue messages (including the declared cached-CI wake queue); expired `wait`
`wake_at`; and finally a structurally valid writer handoff for configured
`continue`/`bounded` outcomes. A timed wait on the current snapshot wakes
only its author, not every role sharing the workspace. Other daemons do not
arm a timer for it. When an observer exhausts its no-progress allowance,
a positive backoff arms a one-shot deadline for its signals daemon. No
new file change is needed; zero backoff leaves it parked until another wake.
Writers do not self-admit on a no-progress
timer: holder-only waits stay blocked but surface as holder-eligible ready rows, and a
`next_step` requests an immediate self-continuation without a progress test.
Repeated steps are valid. Automatic self-continuations observe the effective
role daemon-spacing bound; progress alone does not schedule a run.

### Writer next-step handoff

A writer declares its next actionable step in the optional typed finish field
`next_step`, independently of the short prose `state`. The step must be 1–4,096
printable characters with no surrounding whitespace; empty values and
`none`/`nothing`/`n/a` placeholders (case-insensitive, ignoring trailing periods)
are invalid. This is an explicit writer declaration, not natural-language
classification: use `wait` with the exact check or a deadline when the next
step is not actionable yet. A writer declaring a configured continuation
outcome must supply `next_step`. A missing step returns the active role's
finish effects before sealing or acknowledgement side effects. Correct
`next_step` and retry `finish` in the same unit. Other outcomes
and read-only roles need not supply it; any supplied field must be valid. The
field requests a handoff only under a configured continuation outcome and the
normal admission gates; it cannot override pause, authority or daemon-spacing
policy. It is retained in immutable finish/run and snapshot records when declared.
A snapshot with no declared handoff omits the field; prose is never parsed for a
step.

Only the writer named as snapshot author can self-admit or receive the step,
including on an independent wake. Sharing the workspace does not transfer a
handoff. Readiness requires a configured `continue`/`bounded` outcome, a valid
typed `next_step`, and its exact published parent. Progress signals do not gate this
handoff; the same step may be repeated. Automatic self-continuations are spaced
by the declared daemon policy (`daemon_spacing_seconds` when set, otherwise
`cooldown_seconds` for `signals` or `idle_seconds` for `periodic`), including the
first handoff after a long wait. A malformed step or unavailable parent fails
closed. This reads at most one parent, adds no store or task lifecycle, and
never changes WorkItems eligibility or any wait/event routing.

At finish, a writer reads the role-scoped `open_pages.page_ready` inventory under its
100-row API bound. The full rows and inventory fingerprint are stored as raw
progress facts when coverage is complete; overflow, truncation or unavailable
evidence is recorded as unknown. Ready work and unchanged progress never block
sealing. A host-imposed `bounded` outcome does not itself require a step.
If the effective outcome carries continuation and a step was supplied, the
host checks its published parent even under a bound. The declared daemon-spacing bound
controls automatic self-admission; progress remains recorded evidence, not a
handoff gate. A host-imposed bounded yield may retain ready work.

Ready-work presence alone never authorizes a timed re-admission, for either
`wait` or no-progress `continue`/`bounded` records. Only [subscribed observers](configuration.md#observer-ready-set-subscription)
may wake on ready-work cursor changes through `should_run` or dispatch; the
installed `ready_set` evaluator supplies the `ready_work` label and no delivery
is recorded. A standalone
`--event` skips this probe when `event_wakes` masks `ready_work`; that mask
does not apply to daemon readiness or scheduled dispatch. A
drain-to-undrained control edge is also one operator wake, consumed by the next
snapshot's wake-generation cursor. Independent CI, decision, code, work-item and
wait events keep their existing routing and acknowledgement rules. Explicit
run-level wait expiry and scheduled dispatch remain independent.

A held `code_change` or `snapshot_identity` wait is holder-only when
`sole_writer_actionable` is enabled for that kind and its holder is the only
project-assigned `workspace = "write"` role with an independent dispatch route
(`event_wakes`, `daemon`, `interval_seconds` or `calendar`). A delegated-only
second writer does not make the wait external. In that case a pending blocked
row stays visible to its holder as ready with `wait_liveness.self_resolvable`.
The wait, status and age remain intact. A pending doing wait is not ready.
Held CI waits use a separate [exact absence and requester
test](#exact-sha-work-item-ci-waits).

A role asks the operator by appending to the declared `questions` queue; the
operator appends a referring answer in the same `questions` thread. Queue messages carry no
lifecycle beyond what role policy assigns them, and acknowledging a message is
not an answer.

The host records `finish.wait_liveness` in the existing finish intent/result:
`true` for an owned queued/running check, a pending external ledger wait, or a
held CI wait with an exact publication/SHA dispatch request and no terminal
evidence; `false` for proven absence/terminal/self-resolvable sources; `null`
for unknown evidence. For a writer configured without work grants the work-wait
portion is unobserved and records `null` without a blocked-work scan (an owned
queued/running check still records `true`). Pending dependencies, pending object or proposal waits,
and code-change waits with another independently dispatched project writer
remain external sources.
Admission rechecks current liveness.
Check discovery and the configured work-item prompt page bound the local reads;
incomplete, ambiguous, corrupt or unreadable evidence cannot prove absence.
A CI wait alone, including an unpublished snapshot without request evidence,
stays unknown. No provider is called or wait store created. Existing wait expiry,
subscribed event wakes and default/maximum wait durations are unchanged; a timer
fallback is not an event subscription. The `idle_with_open_work` status remains
the recorded-at-finish diagnostic, not a live scheduler verdict.

The development finish policy uses the same retained parent check at seal and
admission. A missing ID never selects the current head implicitly. The published
pair retains readiness across daemon restarts and repeated probes. A successor
publication consumes it and may establish a fresh handoff with the same `next_step`.
When the handoff is the dispatch cause,
admission is `next_task`, and both full and resumed/delta unit openings carry
the exact step in `continuation_step`. A read-only unit records a supplied step
with its finish, not as a handoff. Persistent session identity, stable
system context and cache remain unchanged. Independent events keep precedence;
`--event` probes still require their existing subscribed event, not `next_step` alone.

`mizu status` (`progress.disposition`) and `mizu explain`
(`role_facts.progress_disposition`, schema 2) report a progress-only
diagnostic, not live eligibility. Status evaluates the publication. Explain
evaluates the selected role’s admission baseline: the same publication for
a writer (`unavailable` if unreadable), or one bounded cursor read for an
observer (`missing_progress` without a usable cursor). The snapshot under
`project_facts` always describes the publication, never the observer.
A valid, matching writer progress record
reports `not_applicable` regardless of which signals fired: writer handoffs
are not progress-gated, and no allowance or elapsed backoff authorizes a writer
run. `should_run` checks the actual handoff and independent wake sources; a
malformed step or unbound parent cannot admit a handoff. Read-only roles use
the progress allowance/backoff policy for on-change dispatch as described
below. Both the diagnostic and admission require the cursor's pinned `progress`,
`no_progress` and `continuation` effects. No-progress session rotation on an already admitted run and missing-finish
nudges remain recovery mechanisms, not general scheduling sources.

Daemon readiness defaults to `signals` for every role: the daemon consults
`should_run` before dispatch. Set `daemon_policy = "periodic"` explicitly
for roles that should run at the ordinary cadence whenever the project is
armed and neither paused nor draining, without consulting `should_run`.
Workspace permissions do not select a scheduling policy.

A readiness signal does not itself name a delivered event. The normal
prompt projects ready work and the work order; terminal work-item events and
due waits use separate readers with their own role, route and batch policies.
Cached CI facts are projected only for a pending configured queue wake.

Event-triggered dispatch (`mizu run --event`, invoked by the platform file
triggers or the recovery/poll triggers below) admits on a pending role-readable
queue message (including a configured CI cache-change wake), a terminal work
notice, a due structured wait, a lazy queue-consumer wake
for a read-only observer role (installed `ready_set` label `ready_work`), an unconsumed role-cursored operator
wake for a read-only role, an unobserved code change for an unscheduled
`on_change` role, or a satisfied wake rule. A rule with `event = "code"`
checks the role’s observation of the published digest even without `on_change`.
It must also meet its other conditions; it adds no independent change trigger.
Without an eligible event the probe exits with `skipped: no-event` before
allocating a run directory or any model use. The code-change event carries
admission `change` when no more-specific event wins. For `on_change` roles
whose code snapshot is already observed, `Engine.run` otherwise skips
unchanged-code dispatch unless there is a pending role-readable queue message,
a terminal event, a due wait, or an observer ready-work cursor change.
The snapshot-publishing role additionally bypasses that skip for changed goal,
operator wake or prior-wait expiry. Operator wakes bypass it for their authorized
roles; queue-consumer wakes bypass it only for read-only observers. A writer next-step handoff or a read-only role-specific
progress continuation can also bypass the unchanged-code gate. Writers have no
self-resolvable-wait timer fallback to bypass it. Read-only roles
never inherit goal/inbox/run-wait generations or the
publisher's progress. Event probes still exclude generic goal/inbox/run-wait
changes, next-step handoffs and progress-only continuation; writer probes retain their existing
subscribed-event gate. A changed code snapshot bypasses the skip for either
workspace mode. The recorded
`admission` label is `queue` / `wait` / `operator` /
`ready_work` / `wake_rule` / `next_task` / `change` / `schedule`, or `continuation` for an exact internal
committed intent. Such an intent bypasses both dispatch skips, not
control/producer/check holds or fresh admission checks. Without that intent,
existing event labels take precedence over ready work;
read-only observers use `ready_work` for event-triggered or unchanged-code
admission when their configured policy admits that fact.
It does not add or consume terminal work-item events. The same normalized
`admission` label is exposed in both full and delta unit prompts, allowing role
policy to distinguish a schedule, delivered event source, or continuation
without operator-passed attributes; the bounded event payloads remain separate
prompt fields. The daemon's configured ordinary spacing still applies
(`roles.<name>.daemon_spacing_seconds` when set,
else the policy default: `signals` uses the role-effective `cooldown_seconds`
(`roles.<name>.cooldown_seconds` when set, else the project `[limits]` value),
`periodic` uses `idle_seconds`); it also spaces repeated immediate writer
continuations, because the daemon applies it after each run before admitting the
next handoff. It is separate from progress judgement and never changes deferred
`next_evaluation_at` re-entry. After a handled selector failure, every role
uses its effective `cooldown_seconds` for that retry deadline, regardless of
workspace access or daemon policy. Ready work
does not accelerate it. Explicit one-shot `mizu run` calls are operator-driven,
not daemon self-continuations, and do not use this spacing.

### Outcome effects

Positive outcome names are deployment policy, not runtime vocabulary. One
resolution in `mizu.config.outcome_effects` combines the built-in fallbacks
with `[limits] outcome_effects` and a role's `outcome_effects`; the existing
`progress_outcomes` setting (and its role override) owns the daemon
self-admission effect. The declared `roles.<name>.finish_outcomes` vocabulary
owns the available names. `terminal` (default `done`) closes the objective
and requires passing verification from writers, including at final capture.
It cannot overlap any other active effect. Outcomes with no effects remain
nonterminal and can still respond to ordinary events. The host seals a run
bound as `bounded` regardless of the role vocabulary. A bound is not a fresh
verdict or a safe-point handoff. `no_progress` selects the
outcomes subject to unchanged-input continuation and recovery, `continuation`
selects writer handoff and read-only allowance, `idle` selects the
idle-with-open-work diagnostic, and `waiting` selects outcomes with role-local
deadlines and eligibility for owned check waits. By default only `wait`
has this effect: `blocked` needs a separate wake, with no timer.

The host pins the effective effects for the actual sealed name (after any
bound substitution). `finish_effects` is not a finish argument. It is an
exact object: `outcome` must equal the enclosing outcome ID and all six
other fields must be booleans. A terminal pin excludes all other effects.
For example, under the defaults:

```json
{"outcome": "continue", "progress": true, "no_progress": true,
 "continuation": true, "idle": true, "waiting": false, "terminal": false}
```

The same pin accompanies that finish wherever written: at the top level of
`runs/<run>/finish-intent.json`, inside `runs/<run>/result.json`'s `finish`,
on the writer or review-receipt snapshot and on the read-only role's
`observed/<role>.json` completion cursor. Writer observation pointers have no
outcome or pin. Snapshots created without a unit finish (initial root, backup,
consultation or delegation input) pin creation-time project effects, with
role overrides only for an explicitly named author.

Removing a label or changing its mapping affects new finishes only. Historical
handoffs, terminal suppression, deadlines, progress eligibility, recovery and
idle diagnostics use the pin. Current role grants, signal selection, allowance,
backoff and normal admission checks still apply. An existing safe-point intent
requires a writable role, not a fresh grant of its original outcome. Missing,
invalid or mismatched evidence is not a nonterminal finish: snapshot reads
reject it and a named cursor cannot pass the terminal gate or self-admit.
Independent higher-priority wakes retain their ordering.

**External rewrite required before using unpinned state.** Stop all writers
and readers and work on an offline copy. For each old outcome-bearing record
above, establish the exact original outcome, sealing role (if any) and
then-effective policy, including defaults, includes and overrides. Use only
verified contemporaneous evidence. Set each bit by membership of the actual
outcome in that effect's list, using `progress_outcomes` for `progress`.
Require identical pins across copies of a seal. Never infer flags from a
label, step, timer or current configuration. If evidence is incomplete or
conflicting, stop; a new finish cannot repair historical evidence.

Rebuild snapshots in dependency order, translating parent, ancestry and
review references before computing `id = SHA256(canonical(body))` in lowercase
hex. The body includes every manifest field except `id`; canonical JSON uses
sorted keys, compact UTF-8 and a final newline. The root has `parent: null`
and `ancestry: {"depth": 0, "up": []}`. Each child names its exact parent,
increments depth by one and records consecutive `up[i]` IDs `2^i` edges back,
starting with its parent at index zero. Stop at the first unavailable jump
or `limits.history_index` entries; never pad with nulls. Rename snapshot files,
rebuild ordered history lists and their digest filenames, and update `current.json`.
Translate **all** dependent references to the new IDs and recompute derived
identities, including continuation successors (formula
[below](#internal-writer-continuation-registry)), run directories and bindings,
fences, cursors, receipts and indexes. Preserve commitment and execution state;
never fabricate or reissue external evidence. If any binding cannot be
preserved and verified, do not activate the rewrite. Validate the complete
store and switch it as a unit; there is no runtime conversion or fallback.

Every finish records ready work and progress as observed facts. Neither
gates a finish; integrity failures still do. A
`reevaluate` disposition is an evidence gap, never proof of progress.
`examples/development/outcomes.toml` records the development deployment's
choices.

### Readiness evaluation while idle

The resident `signals` daemon evaluates readiness only when it wakes — on a
writer-published state change or an exact deadline (cooldown, delayed delivery,
check wait, failure retry or explicit wake) — rather than on a fixed idle tick.
A `unit_failure` subscriber watches exact failure files from other roles,
never its own; the observer's durable `seen` record tracks generations handed
to it. If the observer's unit fails before finishing, its exact generation is
unmarked so daemon readiness can reconsider it after ordinary spacing. When an
attempted handoff did not deliver a generation, the same admission read supplies
the earliest configured retry time; zero spacing arms no retry. A wake is only
a reason to recheck: admission still reads durable state and decides whether a
role may run. A negative admission result is reused while the state fingerprint
and configuration are unchanged and no deadline has lapsed. Queue deadlines (including FIFO
barriers that can hide replies), future publisher waits and timed wake rules
stay with that negative decision: if one expires before sleep, admission
is rechecked immediately rather than waiting for a file change. A unit that ends
`waiting` or `deferred` holds the role's next dispatch until its
`next_evaluation_at` only while nothing changes. The post-unit queue probe
caps that hold at the next possible delivery, respecting ordinary spacing.
The first change to the watched state after that unit (a message, a check result, an operator wake)
lifts the hold, and the role may run again once its ordinary spacing has
passed. If spacing expires between dispatch evaluation and sleep, the daemon
rechecks immediately rather than waiting for an unrelated change.
The daemon watches for changes before checking for already completed
checks and due messages, so an arrival during that check also lifts the hold.
The bound remains a wake deadline. Event dispatch (`--event`) and the
other daemon policies are unaffected.

### Read-only completion cursors

After successful completion (excluding a deferred check wait), a read-only
role atomically replaces its existing `observed/<role>.json` cursor with
schema 1: the snapshot/code cursor plus `wake_generation_digest`, `state_digest`,
`outcome` and `progress`. Unversioned or unsupported cursors provide no trusted
observation. Reads are bounded to 4096 bytes; malformed/unreadable records
provide no trusted progress. Wake generations and state are stored as fixed-size
SHA-256 digests. The generation offered at run start is acknowledged,
not a later wake arriving during execution. Failed/skipped runs do not
acknowledge it. An operator wake therefore admits each observer once, even
via `--event`, without requiring publication or spinning on a stale global
snapshot generation.

The progress field uses schema 12 (`ready_work` is null), storing both the
ready-page baseline and the `ready_work_event_signature` bounded cursor over the
work-history head and current content-addressed snapshot ID, with
the `role_progress_signals` / `progress_disposition` policy. Tool, state,
message and input signals are recorded; code
progress is always false. State comparison uses a digest of the role's last
completion state, not another role's state. The consecutive no-progress count
saturates at 101. For the same role, signal selection and ready-page signature,
only selected progress resets it; every other completion advances it. A fresh
wake can admit a unit independently without renewing its allowance.
A progressful `continue`/`bounded` completion can self-admit
an ordinary on-change dispatch; an empty continuation replaces that evidence
and parks at the configured allowance/backoff. A fresh routed event or
operator wake can still admit parked work. Existing configuration defaults,
workspace permissions and publication/verification authority are unchanged:
granting transition capability to a read-only role does not grant source edits.
Read-only daemon cadence remains the existing control-only policy above;
this slice changes on-change dispatch, not schedule modes or spacing.

### Bounded ready-work input

Both full and delta prompts always include `ready_work`, independently of the
ordinary `open_work_items` page, filtered by the receiving role/holder. It has `items`, `total`, `overflow_count`,
`truncated`, `coverage_complete`, and a bounded `unknown_blocked` count. Each item contains
`id`, `title`, `status`, `stale`, `redecision`, ledger `updated_at`, and
`age_seconds`: time since the latest work-item ledger update (normally creation
or a transition), not time since the daemon last ran. Age is
floored to integer seconds, clamps future timestamps to zero and saturates at
2,147,483,647 seconds; invalid/missing/naive timestamps or a nonfinite clock
produce JSON null, never a fabricated age. Age is display-only and does not
prioritize admission.

A blocked item with a satisfied `code_change`, `snapshot_identity`, or
`object_resolved` wait re-enters `ready_work` for reassessment. Imported blocked
seeds may start unheld with one of these waits, with the wait recorded in the
immutable seed. No per-task transition or wait registration is needed. Once
satisfied, an unheld blocked seed is claimable just like unheld open work; a
held blocked item is routed only to its holder.
Its prompt row includes the normalized `wait`, `wait_liveness` (`state`,
`reason`, `wait_kind`), and `wait_satisfied: true` only for a due condition.
A `queue_reply` wait is instead registered by its holder on a blocked
transition. A live due same-queue direct reply from the named responder
returns the item to that holder's ready work without transitioning it,
recording delivery or disclosing bodies. Normal queue wake rules apply.
Blocks without a wait and confidently impossible object
targets (missing or currently withdrawn) also re-enter for writer replanning,
with `wait_satisfied: false`. A superseded decision is pending: the stable
target ID follows its current revision, not the obsolete decision. Unsafe or
unavailable target evidence is unknown, never a release: an `unknown` blocked
item is excluded from `ready_work` without suppressing unrelated known-ready
work, and the page reports `coverage_complete: false` with the bounded
`unknown_blocked` count so a zero `total` never reads as an exhaustive claim.
The ledger stays
blocked at the same revision until the writer decides what work or evidence
remains. An ordinary pending wait is not ready, regardless of age. A holder-owned blocked `ci` or
`publication_ci` item also re-enters when its existing
receipt-bound route validates local terminal evidence for its exact current
revision, holder and wait. CI reuses the exact source/publication/check validators
(including declared host publication outcomes). Readiness makes no adapter calls or evidence writes. Its bounded
`wait_liveness` has `state: "terminal"`, `reason: "receipt_route_terminal"`,
`wait_kind`, `outcome` (`success`/`failure` or a declared publication outcome), and `evidence: {record_digest}`; no logs or proposal body
are copied. The digest binds the same envelope as notification delivery without exposing its record ID.
Missing evidence stays pending indefinitely; corrupt, ambiguous, mismatched or
unavailable evidence is unknown and non-ready regardless of age. Notification acknowledgements stay one-shot
and do not remove readiness or cause a new ready-set wake. Re-evaluation neither
imports acceptance nor closes work automatically; terminal evidence is input
for the holder, not completion authority (`wait_satisfied` remains false).

The policy `open_pages.page_ready(store, limit=..., role_name=...)` shares the
open-page validation, recovery and locking contract. It filters before bounded selection across the
ledger, so blocked or other-holder rows cannot hide later eligible work.
Omitting `role_name` retains the aggregate page used by prompt diagnostics;
the prompt page is not itself an admission grant. Observer admission builds
no display rows and never falls back to a display scan. Prompts retain at most
`[limits].work_items_prompt` rows (1–100), with the existing 8192-byte row and
1 MiB page bounds. The page scan retains O(limit) rows; scan time follows ledger
size, as for `page_open`. Reads never change item status or resolve waits.
If the work-item store is unsafe or malformed, prompt construction fails closed rather than
silently omitting the unreadable projection. `Unknown` blocked liveness is reported as a coverage gap, never guessed ready:
an `unknown` item is skipped while known ready rows are still returned, with
`unknown_blocked` counting the skipped role-eligible blocked items. Retrying reads yields a new
live view; admission and prompt reads are not a frozen transaction.

A `blocked` transition may omit the wait. If supplied, the wait must be
supported and observable. A
work-item-only `object_resolved` wait supports one durable subject:

- `{type:"work_item", id}` is due only on validated target history with status
  `done` or `dropped` (including explicit exhausted-chain retirement). Self
  references and dependency cycles are refused before writing; missing or
  uncertain traversal cannot authorize a new edge. Cycle checks follow current
  waits on both `blocked` and held `doing` items because either pending wait
  hides work from readiness. Cleared waits and terminal items add no edges.

Missing targets are impossible only when absence is established; corrupt or
unavailable targets are unknown. Only work-item subjects are accepted; retired
object subjects and other unsupported stored waits are refused and must be
converted offline ([work-history conversion](operations.md#work-history-queue-current-only)).
Read tools never reopen items. When the holder’s effective
`work_item_wait_resolution` mode is `reopen` and the holder queue consumer
selects `object_resolved`, admission reconciliation may reopen
the waiting item for that holder with immutable proof binding the exact subject,
revision and resolving state. It never mutates or completes the target. Manual
policy leaves reopening to the holder's explicit CAS transition. See
[resolution policy and proof](configuration.md#work-item-wait-resolution).
CI/proposal notifications remain separate holder-routed wakes; validated terminal
evidence also keeps the blocked item ready after notification acknowledgement.
A run-level `wait` does not remove unrelated ready ledger work from the next
prompt, but readiness alone does not admit a writer. Record an item as blocked
when it is not actionable; otherwise it remains available on the next
independent writer wake. Cache-affinity ordering is separate.

Dispatch and its locked recheck consult pending queue messages, including for
explicit-only writers. Busy admission, restart or a finish omitting the
acknowledgement leaves a current resolution notice eligible for delivery.
Manual transitions create no automatic proof or resolution notice.

### Blocked-work liveness status

`Project.status().blocked_work` is a read-only live diagnostic over the ledger,
not a new authority or watcher. It never locks, recovers, writes, assigns or
transitions work. Rows carry `id`, `rev`, `holder`, `wait_kind`, `state`, and a
bounded reason code, plus `blocked_since`, `blocked_age_seconds` (integer seconds,
clamped to zero after clock rollback). States are
`absent` (no wait), `pending`, `due`, `impossible` (missing work-item target,
a held CI/publication_ci wait whose pinned commit can never receive a run,
or a publication_ci wait whose pinned snapshot manifest is no longer retained),
`terminal` (the same exact CI/publication/proposal route as holder readiness), and `unknown`. Generic wait diagnostics without a current
item retain `receipt_bound`; status scans have the current item and validate its
exact route. The local liveness classifier reports `self_resolvable` as
`sole_writer_code_change` or `sole_writer_snapshot_identity` (a sole writer’s
pending published wait with
`sole_writer_actionable` enabled) or `sole_requester_ci`
on the exact blocked row. Status keeps those rows in the blocked view with
unchanged counts. The witness does not change the stored wait
or grant timer re-admission.
`coverage_complete` reports inventory/observation completeness; `truncated` and
`overflow_count` separately identify omitted diagnostic rows. An incomplete
view is not proof that no holder-only or external cause exists.
Unsafe paths, inconsistent revisions and malformed evidence cannot prove an
impossible releaser or terminal outcome.

Blocked age is diagnostic only: elapsed time never changes liveness, ready-work
membership or transition permissions. Pending and unknown releasers remain
blocked indefinitely without exact due, terminal or impossible evidence, or an
explicit holder/operator transition. Age never infers completion or remote
failure.

Every transition event records and replay-validates `blocked_since`. A revision-1
imported seed may begin blocked; its first blocked timestamp is the seed
`updated_at`. Current history replay preserves the timestamp through
publication/delivery rebinding, scope changes and `blocked` → `doing` → `blocked`.
Only an explicit `open` revision resets it; `doing` and immediate reblocking
cannot renew an old episode. Open rows and work-item projections expose age too;
blocked liveness diagnostics include it even when the item is absent from full
and delta `ready_work` prompts.

On `terminal` or `impossible`, the holder must append a reasoned
`blocked` → `open` transition before claiming/reblocking, naming that observation
and what will be reassessed. A terminal completion/drop remains an explicit
holder decision under its existing evidence rules. If the wait became stale
while the holder was already `doing`, a reasoned transition to `open` is required
before another wait can be registered. Registration refuses attempts to evade
this with another wait kind, a new publication or an intermediate `doing` revision.
No read-only projection appends these transitions, acknowledges an event, polls
an adapter, or repairs history.

The default is 25 rows; the internal read API accepts 1–100. Rows and response
retain the existing 8192-byte/1-MiB bounds. Selection retains O(limit) rows in
problem/actionable rows (`absent`, `impossible`, `due`, `terminal`, `unknown`) before
`pending`/`receipt_bound` rows, with ledger order within each group; scan time
follows ledger size. `total` and fixed state `counts`
cover the full scan, including omitted rows. `truncated` and `overflow_count`
report omitted seeded rows, independently of inventory `coverage_complete`.
Unknown observations set coverage false and total/counts to null, with
`diagnostic: "incomplete"`; an unsafe, malformed or incomplete ledger scan
returns `diagnostic: "unreadable"`, empty rows, null totals/counts, null
truncation/overflow, and false coverage. These are unknown
results, never evidence of zero blockers. `Project.status()` derives both
`backpressure.open_work_count` and `blocked_work` from one validated read-only
open scan; it does not run a second count-only pass. Both values fail together
when that inventory is unreadable, and the scan still covers the full seeded
inventory. Within one process, an immutable direct creation record may be reused
only while its directory and `create.json` identity, mode, link count and
timestamps are unchanged; any changed, missing or unsafe path revalidates and
fails closed. There is no cursor: use the existing
work-item read/explain APIs for the authoritative ledger and full history.
Retries simply observe a new live view; no external facts or new CI facts are
polled. Published-code and snapshot-identity conditions retain their existing
meaning. Object and queue-reply waits use their exact authenticated routes
described above.

### Externality of a blocker

A structured wait observes recorded state; it does not prove that an outside
actor caused the condition. In particular, `code_change`, `snapshot_identity`,
and `object_resolved` do not attest who produced the code change or resolution.
The task author should use `blocked` only when its condition is genuinely
outside the active writer's control. If the writer can cause the code change or
resolution, or can retrieve the needed CI, log, artifact, or
experiment evidence with its own tools, it should keep the work actionable
rather than waiting on that condition. This is a usage rule; readiness checks
do not mechanically establish externality.

A failure hypothesis is likewise not a standing block. When the condition
that would reproduce a failure has not recurred across the number of
consecutive `ci_branch` runs set by policy, the writer closes the hypothesis
as not-reproduced and settles the work it blocked, unless a fresh
reproduction keeps the hypothesis live. Non-recurrence is evidence the
writer can gather with its own tools (`vcs_read` CI status and logs,
experiments), so an item waiting only for a recurrence is actionable, not
external; the case that motivated this rule had not recurred in five runs.
The threshold and the closure are the writer's policy judgment: no harness
check mechanically counts runs or closes a hypothesis.

### Idle-with-open-work diagnostic

`Project.status()` carries a bounded `idle_with_open_work` diagnostic of a
recorded ready-work observation, not a live admission decision. It is active
only when the published snapshot's outcome has the configured `idle` effect
(`wait` and `continue` by default), `has_progress` is false, and `ready_work`
is true. Terminal outcomes never qualify. Visible open work counts as ready regardless of
other holds; held doing and blocked items count when their releaser is due,
absent, or confidently impossible.

A writer seal records `ready_work` from the bounded role-scoped inventory:
true when nonempty, false when empty, null when unknown. An unknown inventory
is not retried and does not prevent sealing. Only a writer without a seal
observation probes one row for existence; its inventory remains unknown.

The `mizu_development.finish` policy owns the observation and diagnostic.
The diagnostic exposes only existence, not the inventory's work-item IDs,
titles, or descriptions. It reads the published snapshot, so later work
creation, drops, or due transitions never change the recorded observation.
Read-only runs create no snapshot and never move it. A recorded unknown is
inactive (`unreadable_work_state` for an idle-eligible outcome with no progress),
as is absent progress (`missing_progress_record`). Invalid or retired progress
prevents snapshot loading; it cannot produce an active diagnostic.

### Exact-SHA work-item CI waits

Only `work_items_transition` to `blocked` accepts these CI waits:

```json
{"kind":"ci","publication_id":"<64 lowercase hex receipt ID>","checks":["Offline checks / unit","Offline checks / lint"]}
```

`checks` contains 1–64 unique, nonempty exact names, each at most 256 Unicode
characters with valid UTF-8 and no terminal controls (the VCS status name
contract); the canonical serialized array is bounded to 2048 UTF-8 bytes so
compact work-item rows retain their 8192-byte limit. Names are sorted
deterministically without trimming or case folding.
Caller-supplied branch/SHA overrides are refused. The host loads and validates
the immutable completed receipt, stores its branch and published SHA in the
wait, and revalidates that binding on stored reads. The receipt is either the
product's own publish receipt or one recorded afterwards by an operator-run
publisher; both validate through the same path, and neither is inferred from a
branch head. Retired stored object waits do not accept either CI wait.

For a new `mizu_vcs_request` with `covered`, keep each work item open or doing
at the supplied revision; do not pre-register a blocked `ci` or `publication_ci`
wait. Mizu preflights the blocked transition before dispatch and, after a run is
recorded, binds the resulting wait to that exact deterministic request-batch ID
(64 lowercase hex). This binding is host-added, not a model-supplied
`work_items_transition` field. It ties the wait and its retained terminal result
to every workflow run and covered check in that dispatch batch. If dispatch is refused or every requested workflow is proven
`not_dispatched`, no wait is registered. Use a
direct `ci` wait for an existing completed receipt instead. An unbound wait
observes only its own checks.
An active waiter does not authorize bare parking. Under the default writer
policy, every dispatched run needs retained terminal evidence, even without
coverage or when other workflows were proven `not_dispatched`.
Use a timed wait while results are pending. Finish does not poll the adapter.

For an independently arriving CI receipt, use the snapshot-bound form before
a publication receipt exists. Do not pre-register this form for a new covered
`mizu_vcs_request`; leave its item active for the request to bind after dispatch:

```json
{"kind":"publication_ci","snapshot_id":"<64 lowercase hex retained published snapshot ID>","checks":["Offline checks / unit","Offline checks / lint"]}
```

It has the same exact-check bounds. Registration validates the immutable snapshot,
requires membership in retained published history, derives its whole-capture
`code_digest`, and pins the nonempty configured `vcs.ci_branch`. It holds the
existing publication lock through the work-item append. Caller-supplied digest,
branch, SHA or publication ID overrides are refused. Stored reads revalidate the
immutable snapshot/digest and pinned branch, not current configuration or rolling
history membership. A later snapshot or branch-head change never rebases the wait.
With `vcs.ci_wait_descendants = true` (the default), the host searches both the
rolling snapshot history and exact snapshot IDs from the bounded local receipt
index. A snapshot-bearing receipt can introduce a candidate even after its
snapshot leaves rolling history, including when the receipt is recorded late
while the manifest still exists. The bounded key index drives discovery;
polling does not scan the receipt directory. Receipts without a snapshot ID
still use only the original pin and rolling history. `false` keeps exact-only observation, and receipt-pinned `ci` waits
never use descendants. None of this rebases the original wait.

A different candidate must be a **strict descendant** of the wait's pin.
Immutable binary-lifting facts bound each proof to `limits.history_index`
lift reads plus endpoint reads, with a bounded parent walk for short chains.
For an exact snapshot-bearing receipt whose distance or hop count exceeds
one lift window, polling checkpoints one validated lift per due tick. Once
the distance fits the bit budget, polling tries the indexed proof. If short
tables exhaust the hop budget, checkpoints follow the same low-bit path
until the suffix fits even by parent edges or has a single exact lift.
Progress resumes even on a quiet change stream or after a daemon restart.
No status read uses that receipt until the ancestry proof reaches the exact
pin. GC uses its validated manifest inventory to protect the required route
for live waits, even before a checkpoint is written. History or receipt order
and a claimed distance cannot prove ancestry. Polling skips proven negatives;
unavailable evidence is not a match. Strict automatic-reopen reconciliation
remains a separate single-window check and stops on uncertain evidence.

Both exact and descendant targets require one validated indexed receipt for
the wait's branch and the target's whole-capture digest. Zero or multiple
matches (even at the same SHA) cannot resolve a wait. An unsafe, corrupt or
incomplete index is not proof of absence. If the selected receipt records a
snapshot ID, it must equal the exact snapshot being observed: another
snapshot with the same digest cannot use that receipt. The public-source
projection identifies the filtered Git tree separately.

Only after this match does the host query the receipt's exact published SHA.
The declared terminal predicate below is unchanged. Explicit partial/unknown
status metadata (`complete` other than true, `truncated`/`scan_stopped` other than
false, a non-null `cursor`) or supplied branch/SHA mismatches leave this wait
pending. Status without those optional metadata fields follows the existing
bounded checks-array contract. Receipt uniqueness is rechecked before recording
and each time a result is delivered; acknowledgement settles the exact frozen
envelope and token. There is no first-match or latest-head
fallback. No receipt alone releases the wait; missing publication, refusal and
supersession are not inferred from silence, another snapshot or a changed head.
An explicitly declared [host publisher outcome](shared-records.md#declared-host-publisher-outcomes)
can also wake this exact waiter when its route enables wake: `refused` with a bounded reason, or `superseded`
with the exact newer retained snapshot. These use the existing holder/revision
delivery and explicit acknowledgement path, never automatic work completion.
A pending blocked `ci` or `publication_ci` wait is actionable by its holder
when that holder is the project's only independently dispatched role with the
`vcs_request` capability and adapter request grant, the local CI request
ledger is completely known and has no unresolved attempt, and an exact poll
has established zero provider runs. This keeps the exact blocked row in the holder's ready set, not CI success,
a delivery event, an acknowledgement, or a ledger transition. A still-valid
observation applies immediately to the same held wait. It requires active polling,
the same project lineage target and the same host-only wait action; disabling
the adapter or granting the action to a role invalidates it. Missing evidence leaves
ordinary blocked and terminal handling unchanged.

A held `ci` or `publication_ci` wait is `impossible` in blocked-work and
ready-work liveness when the operator's VCS adapter answers a bounded
internal `ci_reachable` query for the exact pinned revision with `no` and a
reason; that adapter reason is shown verbatim to the holder. Each advisory
scan shares publication validation and reuses up to one page of exact-SHA
answers. Ready-work probes run before locking; the locked read checks each
wait identity and uses fresh publication evidence. Transitions do not reuse
page results. A held
`publication_ci` wait is also `impossible` with reason
`pinned_snapshot_not_retained` when its pinned snapshot manifest is proven
absent: a pinned manifest is not a retention root, and its content-addressed
identity cannot reappear, so no later fact can satisfy the wait. A recorded
terminal result takes precedence and stays `terminal`: it resolves from the
stored code digest and branch without the pinned manifest when the read
succeeds; a failed evidence read is `unknown`, never `impossible`. An
unreadable or malformed manifest is not proven absence and stays pending or
unknown.
`yes` and
`unknown` answers, adapter failures, current CI evidence, an unresolvable
receipt route and bounded read errors leave the wait `pending`. The adapter
owns reachability: Mizu infers nothing from branch heads, CI requests, poll
run maps or other local facts, and makes no coverage claim of its own. This
is a holder-action replanning signal only; it never dispatches, polls,
acknowledges or transitions work, and the holder must still append a reasoned
`blocked` → `open` revision.

Adapters may attest exact run coverage in the host-only `status` reply with
`ci_inventory: {repository, branch, sha, complete: true, run_count: N}`. The
repository is the 64-hex identity from the project's existing trusted
`[vcs.lineage_target]`; the branch and SHA must match the query. A complete
outer response has no truncation/scan-stop flag or continuation cursor.

For `run_count: 0`, the exact inventory and an empty `checks` array establish
only that no run is currently reported; they do not conclude a wait. For
`run_count > 0`, `runs` must enumerate exactly all workflow runs at the queried
SHA, including queued workflows, and every exact-SHA run must be completed
with a conclusion. The host checks the attested count against the exact-SHA
run rows. This complete positive inventory can establish a terminal `missing`
observation when a requested name was absent from every run in that inventory.
The holder receives a `missing` row for each absent requested check and the
inventory/run evidence. The separate `reported_checks` field carries up to 32
compact `{check, state, run?, terminal?}` rows actually reported for the pinned
SHA; `reported_checks_truncated` explicitly signals omitted rows. This context
is distinct from `checks`, which contains only the wait's adjudicated names.
The observation is scoped to the exact runs seen at `observed_at`, not a claim
that no later workflow rerun or separately created check run can report the
name. Active runs, count mismatches, missing or incomplete inventories, and
check rows bound to a run outside the inventory stay pending. A request-bound
wait uses its exact CI-request run ledger; its missing result carries the same
bounded reported-check context and is scoped to the dispatched runs it records.
The worker result queue delivers the validated request conclusion even when
its selected checks passed but a dispatched run failed, or no complete set
could be attributed to those runs. In the latter case `checks` is empty and
the result is failure, not evidence of passing checks.
A filtered or merely empty checks listing cannot attest run coverage. These
extra fields are host-only and not returned by ordinary `vcs_read`.

The poll keeps at most one disposable observation per live wait within the
existing target-call budget. Evidence expires after one configured poll
interval; a newer target poll or local request activity revokes the old
observation. Reads and item writes only check local evidence and do not call the
adapter; they do not retry or reconcile uncertain requests.

There is no deadline, automatic retry/CI dispatch, promotion, or item transition.
The existing daemon's configured observation cadence is used, not a writer
polling deadline. Unrelated work remains schedulable.

`vcs_read` with the `ci_requests` op lists local workflow attempts by UTC
marker day, with covered-item associations and known provider run identities.
One new batch may add several rows; historical batch rows remain grouped as
recorded. Each row is `resolved`, `not_dispatched` or `unresolved`. Validated
partial outcomes survive unknown or omitted siblings. Only the exact workflow's
durable `not_dispatched` permits its next numbered attempt. Same-attempt replay
can observe unresolved workflows without dispatching; read-only listings and
status polling cannot settle them. Invalid outcome evidence stays unresolved,
and an invalid marker is not listed. Pagination and scan bounds are reported
as `total`, `truncated` and `scan_stopped`. See [CI dispatch uncertainty](ci-acceptance.md#ci-dispatch-uncertainty-independent-of-acceptance)
for exact identity, current durable fields and retry conditions.

Runner wall time is separate from this local count view. `vcs_read` with
`ci_costs` derives an explicitly partial observed subtotal for a page of
1–8 validated dispatches (`limit`, default 8; `offset` 0–999, default 0).
The host reuses one exact publication-bound status observation per receipt
within the page and retains its evidence reference, then passes the page and
those results to the operator-declared `ci_costs` observation driver through
the generic host seam. The join runs in that driver; its single
external-untrusted observation carries the report as JSON detail, and an
unconfigured driver fails closed. Typed workflow-run/job/attempt/
repository identity is required for attribution; terminal `not_dispatched`
attempts trigger no status read and contribute no run timing. Unresolved attempts (dispatch-only markers)
have no known run IDs, so their possible spend is not converted to zero or
attributed without matching identity. Legacy identityless checks, unresolved
attempts, missing/unavailable status, missing durations and running checks
remain visible, never converted into zero time. Checks are
attributed to the UTC dispatch day even across midnight. Identical execution
tuples are deduplicated within the page; attempts remain distinct, conflicts
are excluded. Page/scan truncation is visible. Pagination is positional and
subtotals are page-local, not additive across pages or polls. No enumeration
completeness is proven; `observed_wall_seconds` is null without timed execution
evidence, and all coverage remains `partial`. The measure is runner wall time,
not billing or savings. See ADR-037 and the configuration protocol for the
exact schema, bounds, repository attestation and failure behavior. CI scheduling
policy is unchanged.

A run's `ci_requests` lists the workflow attempts it began, with their IDs,
workflow names, UTC dispatch day, attempt number, covered items, state and
bounded reason code. Entries are named before the adapter starts, then updated
as terminal outcomes are recorded. Completed, bounded and interrupted runs
report the total number of distinct attempts and the last 16 in dispatch order.
An exact replay or observation-only reconciliation adds no
new dispatch entry.

A CI request may cover work items. `vcs_request` takes an optional `covered`
list of at most 16 entries, each naming a work item, the revision it is
covered at, and the checks whose result settles it. The covered items are
checked before dispatch. An unknown item, a stale revision, a blocked or
finished item, or an open item reserved for another holder stops the entire
request before it spends a run. This check does not lock items during the
provider call: registration still checks each revision. The durable request
keeps the covered set for wall-time attribution.
After at least one validated run is recorded, the product registers the same
receipt-pinned CI wait on each covered item. The item becomes `blocked`, and
its holder keeps the completion decision, green or red. All listed checks must
have terminal evidence at the exact SHA; a provider refusal does not settle a
check, and a subsequent retry does not change the wait's check set. Without
any validated run, the call leaves coverage unchanged and reports it as
`not_applied`. Replaying or reconciling known runs can complete the original
coverage registration without new dispatch. Requested items outside the recorded
coverage are reported as not applied. Coverage registration requires automatic CI polling, the configured host-only
`wait_driver` and a current `work_items_transition` grant allowing `blocked`
with the requested `ci` wait. This applies even when the caller omits `covered`
on replay. A caller without that authority can recover the run outcome but
gets `refused` for the recorded items; an authorized caller can replay to
register unchanged items without another dispatch.

Registration requires `[vcs].poll_enabled = true`, a configured trusted VCS
adapter and the host-only `[vcs].wait_driver` for exact status/proposal reads;
otherwise it fails closed. An active polling daemon is needed to
observe new results; disabling polling later leaves existing waits unresolved
until polling resumes (already retained evidence remains deliverable).
An exact receipt that is truly absent is unresolved, not successful evidence:
new wait registration still refuses it, replay keeps the stored item history
readable, and held-wait liveness reports `unknown` with
`publication_receipt_missing`. Exact-SHA polling, evidence delivery and
acknowledgement still require the receipt; terminal CI evidence is not served
from receipt-less history. Reconciliation never resolves that wait. Its
holder can move the item to `open` with a reason, then claim it and register a
replacement wait. A present but malformed receipt remains fail-closed. A
per-publication `.lock` file is only a stable coordination inode, created
before receipt bytes and retained after a failed first write; its presence does
not prove that a publication occurred.

On each due VCS polling tick, the host selects at most
`poll_max_ci_wait_targets` unique receipt-resolved **`(branch, SHA)` pairs**
(default 16, range 1–64), separately from the actual branch-polling budget
`poll_max_branches`. Active requests, exact waits and retained descendant
candidates share this budget; all observations on one pair consume only one
slot. There is no newest/nearest-only selection. With `change_stream_enabled`
disabled (the default), a rotating lexicographic window uses one durable pair
cursor in `vcs-poll.json`, exactly a two-string `[branch, SHA]` pair or `null`
before the first poll. Invalid cursor state refuses the tick without resetting
the cursor. Operations upgrading a store with an older item-token cursor set
`ci_wait_cursor` to JSON `null`; the next successful tick starts a fresh window.
Mizu does not convert old cursor data. Failed reads and pending/unknown responses
advance the window too. When enabled, healthy
change pages instead select exact-branch invalidations plus new/unobserved
wait candidates. Active requests keep rotating even on empty pages. Unsupported or
invalid pages fall back to the bounded rotating window for that tick. Page
fanout, enrollment and retry state are described in the
[adapter polling contract](configuration.md). Missing or ambiguous
receipts never query status.

The host streams eligible waits/candidates to select the window, then streams
again to query each selected pair at most once and fan out that response to
all matching current waiters/candidates. Each item's exact declared check set,
receipt, revision, holder and wait are revalidated independently before writing
its own immutable evidence. Neither an adapter response nor fan-out releases or
settles an item. The scans retain no waiter list: extra memory is bounded by
the configured target count and parsed status-row limits, with candidate
discovery bounded by snapshot history. Adapter status responses retain their
byte limit and allow up to 1024 checks and 1024 run observations. Polls use `poll_interval_seconds` and
`poll_status_timeout_seconds`. Every query names the receipt's **recorded branch
and exact published SHA**; a moved branch never substitutes its new head.

The poller observes dispatched runs even without a work item. It retains each
exact `run_id` once a complete response reports that SHA, `status: completed`
and a valid conclusion. Only explicit `success` passes; cancellation and all
other completed conclusions fail. Missing, malformed, duplicate or mismatched
expected run evidence cannot prove completion. Unrelated run rows are ignored.
Separate polls can establish different members of a batch. Neither a failed
read nor a partial response settles a run or waiter.

Checks are independent evidence. Each declared name must occur exactly once
at that SHA in a state the adapter declares terminal (or, without a
declaration, one of `success`, `failure` or `cancelled`); only `success`
passes, so a cancelled or skipped check fails its waiter instead of leaving it
pending forever. Unrelated checks impose no requirement. For an unbound wait,
a missing name stays pending unless the exact positive run inventory above
proves that every run at the target has concluded; then the host records a
terminal `missing` row and retains the inventory proof. For a request-bound
wait, the host uses the exact dispatched-run ledger instead: once all runs are
terminal, a name absent from all of them becomes a `missing` row in the
holder's result and coverage record. A present pending, duplicate, or
run-mismatched check leaves that waiter's set unproved and its result a
failure, without attributing a check to an unrelated run. Success requires
successful runs and the waiter's complete passing check set; another waiter's
missing checks do not change this result.

Before notifying a holder, the host rechecks the blocked revision and writes a
create-only record under `evidence/ci-waits/<item>.<rev>.result.json` (128 KiB,
bounded no-follow reads). It binds the item ID, blocked revision, holder,
publication ID, branch, SHA, normalized wait digest, declared check states and
available run IDs; `publication_ci` results also bind the snapshot ID and code
digest of the original pinned wait. Every snapshot-bound result carries the host-derived `snapshot_relation`:
`exact` when the receipt is for the pinned snapshot itself, or
`strict_descendant` only after strict ancestry has been verified. Descendant
results also bind the exact `observed_snapshot:{snapshot_id,code_digest}` and a
positive `ancestry_distance` measured in parent edges; the publication ID,
branch and SHA name that descendant's unique receipt. The distance is not
trusted by itself: delivery and later evidence reads verify it
against immutable lifting facts or a bounded parent walk for short chains. For
a resumed proof, the terminal record retains the exact host checkpoint and
replays its last hop and bounded suffix. Both forms must reach the exact pin
and need not reopen its manifest. Missing or corrupt proof inputs remain
unreadable, never success or proof of non-ancestry. The relation and distance are part of the
immutable `ci.wait` payload and its digest. Delivery revalidates this **frozen**
binding, ancestry proof, receipt uniqueness and exact-SHA check binding, never
reselecting a later descendant or querying a moving head. Explicit
acknowledgement validates the delivered token and exact envelope digest, so it
records receipt without repeating that proof against later state.
Already retained evidence remains readable after history rolls forward or the
policy is disabled. The result retains `kind:"ci"` and the same shared event/ack
route. It includes conclusion and observation time. When the provider reports
them, each declared check also keeps its start, its completion and the derived
job time: the product recomputes that job time from the two instants and never
takes it from the provider, and the stored record fails closed on the same
rules as the status row. Facts remain
external-untrusted. Receipt files are never modified and polling never
publishes. Both green and red **only wake**: neither reopens, completes, drops,
nor otherwise transitions the item. Before `done`, the holder must explicitly
record a same-scope `doing` → `doing` delivery binding to the observed descendant
and satisfy the normal exact snapshot acceptance checks; CI evidence alone is
not completion proof.

Only the matching current blocked holder receives this evidence, in full and
delta prompt `wait_events` and the run's `wait-events.json` (at most ten CI
records per run, separately from other waits). Reopened/replaced waits or a
changed holder do not receive old evidence. Each eligible result is projected
into the existing SharedRecords store as `ci.wait`, writer `host.ci`, with the blocked
revision's `updated_at` as event time. Receipt-pinned results use identity
`ci-wait:<item>:<blocked-rev>`; cancellations append `:cancelled`, publication
notices use `:publication-delivered-v1`, snapshot-bound results use
`:snapshot-relation-v1`, and strict-descendant results carrying a durable
`ancestry_distance` use `:snapshot-proof-v2`. Only current eligible sources without an exact explicit generic receipt
enter the oldest-first bounded page (ten rows or the existing generic 1 MiB
frame measured against the actual serialized `wait_events` prompt contribution).
Still-current
results without a shared receipt replay. Current WorkItems history, the
completed Publication receipt, exact wait digest, holder and declared check
set are revalidated for each new delivery.
For acknowledgement, SharedRecords and the integrated `finish` path validate
the unit's frozen role/token/record-digest manifest and exact retained envelope;
they do not recheck mutable waiter or source eligibility. A waiter revision,
holder change or wait replacement
does not invalidate acknowledgement of an event already delivered.
The current source eligibility is required for every new delivery.
Acknowledgement never changes work status or revives an obsolete wait. This is
repository behavior, not an installed-host guarantee. Until deployed-host
behavior is independently established, preserve the safe order: acknowledge
the handled token in a successful finish before changing the waiter; if a
transition is needed, hand it off and perform it in a resumed unit. The
per-source 128 KiB evidence limit and existing generic record bound are
unchanged; no smaller aggregate cap is added. A page stops before the next
oldest row that would exceed the remaining frame; after the delivered prefix is
explicitly receipted, replay starts at that row. Each individually valid source
event fits an empty frame under the per-source bound. No timestamp cursor is
introduced.

Full and resumed openings include `wait_delivery` only for nonempty frozen
manifests. Its `sources` lists `ci`, `proposal` or both and its `trust` is
`external-untrusted`. The `wait_events` rows carry `record_id`, `record_digest`
and `ack_token` alongside the evidence. The `finish` tool describes the shared
acknowledgement contract: only unique tokens explicitly selected in `ack_events`
can produce per-role receipts after successful completion. Omitted rows stay
pending. Missing or mismatched retained envelopes fail closed. Bounded/bound-hit
units and finishes registering another check wait write no wait receipts.

Status diagnostics remain holder-only, bounded and read-only; they report a
corrupt shared receipt only after validating the current source evidence. There
are no per-item acknowledgement files; only SharedRecords receipts are
authority on this route. Invalid or unreadable result
evidence still fails closed for that waiter and does not block unrelated
waiters. Invalid ledger/seed/history or shared receipt bindings fail the whole
scan. Records and receipts use existing backup/restore coverage. Interrupted
create-only writes may leave a prefix: exact replay reuses it and unreceipted
events remain pending. There is no second CI receipt store, model activation
tool, or automatic deployment. See [operations](operations.md) for required
grants and invocation.

Control and configured ordinary spacing remain in force (explicit
`daemon_spacing_seconds` when set, else the policy default: `signals` uses the
role-effective cooldown, `periodic` uses `idle_seconds`; ordinary spacing only,
never deferred re-entry). Daemons wake on writer-published state changes and
exact deadlines rather than on idle ticks; observation also touches the existing
`waits` directory as a best-effort hint to already-configured platform event
watches. Those hints never carry authority: dispatch revalidates the exact
waiter and evidence.
Unscheduled/unsubscribed roles keep their existing explicit-run policy.

A deferred decision does not admit a run on its own: its revisit condition is
recorded on the decision, and later evidence is delivered as insight input for
a new decision. Terminal work items have no subscribed ledger route: each terminal head is fanned out to opt-in work-notice queues (see [terminal work notices](configuration.md#terminal-work-notices)), and readiness is a pending role-readable queue message like any other. Structured due-wait rows
carry exact registration identities and role/source/payload-bound `ack_token`s
in full/delta prompts. Only handled tokens explicitly selected in
`finish.ack_events` are consumed/receipted after durable successful result and
writer publication; unselected rows replay oldest-first, and a re-registration
survives selection of the prior identity. Progress records keep a constant
`obligations_digest` (the digest of an empty identity list) for schema
continuity; there are no delivered obligation rows.
See [the receipt contract](configuration.md) for bounds and failure behavior.

Cached-CI wakes are ordinary declared queue events, not a role-specific
schedule setting. `[vcs].ci_wake_queue` names a host-only-writable, host-readable
queue; its explicit `read` and `wake` grants select recipients, and each
non-daemon reader must include queue prompt context and subscribe to the
`queue` event kind. `mizu configure` generates `ci_wake_observations` with
seven-day retention and unread-message expiry. An empty route disables this
notification path, and red cache presence alone never wakes a role. The poller
persists the cache before publishing a compact digest/snapshot event. Changed
selected failure facts (including a changed CI branch head) replace the prior
event; a project-snapshot change alone does not replay unchanged facts.
Unchanged red is re-emitted at `ci_rewake_seconds` only after every declared
reader has delivered the previous event. The prompt includes cached aggregates
only when the event digest still matches the selected failure rows; a cache
race omits them until the replacement queue event arrives. Receipt-pinned wait settlement remains separate.


Independently of holder notification, the existing `ci_waits.poll` producer
routes `ci_succeeded` or `ci_failed` to the subscribed author of the exact published
snapshot observed (the observed descendant, not the wait pin, for descendant
results). The receipt must be unique for its branch and code digest, match the
observed SHA, and explicitly name an intact snapshot with that digest. A
receipt without a snapshot binding may still serve its holder but cannot wake
an author. The fact's evidence ID hashes the exact snapshot ID, publication ID,
branch, SHA, normalized terminal check names, states and run IDs (when present),
and conclusion. For requests the author receives one run-level fact per batch,
bound to the request ID and terminal run summaries, not one per covered waiter.
The holder still receives the independent check result. Optional timing/cost telemetry remains in each durable waiter
result but does not change the author identity. Identical observations share one
author fact across waiters, while each waiter retains its own result record.
Neither conclusion creates acceptance;
`ci_passed` remains reserved for retained passing CI acceptance.

For unbound waits the poll writer records one bounded pending marker before
creating the terminal result and removes it after routing the fact. Its next due tick can replay that
one marker, checking the exact retained result digest and receipt/snapshot
binding, even if the holder has moved on. A marker without matching durable
evidence emits nothing. Replay uses the original queue operation ID without querying the adapter;
readiness and read tools do not produce these facts. No poll is scheduled solely
to observe a snapshot on behalf of its author.

## Platform triggers

One schedule model is rendered per platform by `src/mizu/services.py`
(`event_watches`, `_render_systemd`, `_render_launchd`, `_render_windows`;
covered across hosts with `system=` in `tests/test_platform.py`). `event_watches`
selects non-daemon roles with applicable event sources or wake rules.
For `wait` subscribers, `check_job` adds a `check-jobs` watch and
roles with `work_items_transition` watch `waits` for receipt hints regardless
of workspace access or a periodic schedule. A hint never substitutes for a
due result at admission.
Daemon roles wait on state changes and exact deadlines instead of service
triggers.

- Linux (systemd user units): timers (`OnBootSec`/`OnUnitInactiveSec` for
  intervals, `OnCalendar` for calendar entries) invoke `mizu run`; daemon
  roles get a service with restart policy instead of a timer. Every
  watched role additionally gets a `-event.service` (oneshot,
  `mizu run --event`) plus a `.path` unit with `PathChanged` watches on
  applicable sources (including `wake` for queue notifications and individual
  queue directories for rules); unscheduled `on_change` roles additionally watch the
  published pointer `current.json` (the persisted level state). Every
  unscheduled watched role also gets an `-event.timer` with
  `OnBootSec=<event_poll_seconds>s`,
  `OnUnitInactiveSec=<event_poll_seconds>s`, and `AccuracySec=1s` (defaults
  60s/60s), targeting the same event
  oneshot. The install result lists both path and recovery timer for enabling,
  not the event oneshot itself.
- macOS (launchd): `StartInterval` / `StartCalendarInterval` plists invoke
  `mizu run`; daemon roles get `KeepAlive` + `RunAtLoad`. Every watched
  role additionally gets an `-event.plist` with `WatchPaths` on the same
  directories and `mizu run --event` arguments, likewise including
  `current.json` for unscheduled `on_change` roles. That same event job also
  has `StartInterval=<event_poll_seconds>` for unscheduled recovery (default
  60); no second job is added.
- Windows (Task Scheduler XML): schedule triggers only for scheduled roles —
  `TimeTrigger` with repetition for intervals, `CalendarTrigger` per `calendar`
  entry, `LogonTrigger` for daemons.
  There is no file trigger in the current
  schema: scheduled subscribers still see event inputs at the next timer
  firing (admission applies on every dispatch). Each event-only role
  (watched but unscheduled, including unscheduled `on_change`) instead gets
  an `-event.xml` task invoking `mizu run --event` on a
  `TimeTrigger` repetition at the role's effective `event_poll_seconds`
  cadence (default `PT60S`); admission still exits cheaply with
  `skipped: no-event`/`unchanged` when nothing is due, so the poll cannot
  change trigger semantics.

The descriptions above apply when `event_batch_seconds` is unset. With it set,
Linux renders an `-event.timer` with `OnBootSec` and `OnUnitInactiveSec` equal to
the batch cadence, targeting the existing event oneshot, and no `-event.path`.
macOS renders `StartInterval` equal to the batch cadence and no `WatchPaths` in
the event plist. Windows renders an `-event.xml` repetition at the batch cadence,
also for scheduled roles. Ordinary schedule files are byte-for-byte unchanged.
When a batched role has wake rules, platforms with file triggers additionally
render a separate `-wake-rule-event` service on the rule's queue/event paths;
all platforms poll that rule-only service at `event_poll_seconds` for recovery
and elapsed-time rules. It admits only a true wake-rule fact, so the normal
`-event` path keeps the batch cadence. Rendering only produces definitions; the
operator must replace any previously installed immediate file triggers to use
the new cadence.

Path/WatchPaths notifications are coarse reevaluation hints, not a
durable transactional queue. If a write is coalesced or a dispatch is busy,
there is no trigger record to replay. For every unscheduled watched role,
recovery reevaluation at its effective `event_poll_seconds` cadence (default
60 seconds) re-invokes `mizu run --event`: for unscheduled `on_change` roles
this rechecks persisted `current.json` against the
role's observed code cursor, so a lost notification delays rather than loses the
unobserved published-code input. This is not a model-start guarantee at that
cadence:
service-manager availability, a busy job, and all routing/admission gates still
apply; Linux's interval is measured after the event service becomes inactive,
with up to one second of timer accuracy slack. Scheduled services are unchanged.
Daemon wakes and
scheduled runs likewise recheck their inputs (`src/mizu/services.py` and
`docs/configuration.md` terminal-subscription section).

## Workspace and lock isolation

`Engine._admit` (`src/mizu/engine_admission.py`, lock resources asserted in
`tests/test_admission_queue.py`) holds dispatch locks for the whole run:
every role takes `locks/run-<role>.lock`; `write` roles additionally take
the project `locks/workspace.lock`. FIFO slot admission itself lives in
`src/mizu/admission.py`.

Workspace selection (`Engine.run` in `src/mizu/engine_dispatch.py`): `write` roles
run on the project workspace; any other role runs on `runs/<run-id>/input`,
which is created empty for `workspace = "none"` and otherwise filled by
materializing the published snapshot (`project.snapshots.materialize`).
No role gets an empty run-local input by accident: read roles observe the
same content-addressed snapshot the writer published, mounted read-only by
the sandbox — never the live workspace, never an unseeded directory.

On-change and event attempts evaluate the same scheduling conditions before
entering execution admission and again after obtaining its locks. An unchanged
or unsubscribed attempt returns its ordinary `skipped` reason without queueing
or using a model request. A queued attempt can still become obsolete when
another run consumes its event; the locked recheck returns `skipped` in that
case, preserving pending events until their actual consumer acknowledges them.
A disappeared admission ticket by itself is not evidence of completed work:
consult the command result (`skipped` or `Busy`) or the run's terminal receipt.

A role with no daemon, interval/calendar, or decision/work-item subscription is
explicit-run only. A `check_job` grant adds owned-result wakeups, not authority
to start unrelated project ledger work on every shared check-directory change.
Explicit invocations and actual owned-result continuations remain available;
this distinction uses the existing scheduling configuration, not role names.

## Asynchronous check-result wakes

`roles.<name>.check_result_wake` defaults to `true` for roles with `check_job`
(and has no effect without that capability). A terminal owned result
(`completed`, `interrupted`, `refused`, `cancelled`, or `cleanup_failed`) that
is unacknowledged and has not supplied an automatic dispatch attempt admits
its owner, independent of the previous `continue`, `bounded`, `wait`, `blocked`
or `done` outcome. Joined checks use their own role-bound subscription identity;
another role's completion is not an event. Existing control, check deferral,
producer, budget and execution admission gates still apply. No pending result
means no change to no-progress parking. `false` opts out of this automatic
signal; it does not disable explicit check waits or other wake sources.

`check_job action=result` reads the current state immediately and never holds
the model slot. To pause without polling, finish the unit with
`outcome=wait, wait_for_check=<owned id>`; its detached `wait_seconds` bound
(when omitted, `limits.default_wait_seconds`) sets the wake deadline
(see [results and waiting](check-jobs.md#results-and-waiting)). The check hold and published wake share one deadline. An empty check ID
is refused. A timed writer wait after no tool calls except finish is capped at
`limits.default_wait_seconds` unless it acknowledges events or names a check.
A `wait` naming neither `wait_for_check` nor `wait_seconds` parks for a wake
with no deadline; it never parks on a default delay. An explicit deadline
belongs to the sealing role: `wake_at` on its publication or, for observers,
on its completion cursor. A review receipt mirrors that instant. Expiry makes
a signals daemon ready and permits unchanged-input dispatch; it does not
create a service schedule, override a check hold or count as new input.
The next completion replaces the deadline. Check waits defer cursor advancement.

Readiness/status polling has no side effects. After locked admission and prompt
construction, at the actual prompt handoff immediately before execution, Engine
writes a `check-jobs/<id>/wake.json` sidecar under `check-jobs.lock` and records
opening delivery for each eligible terminal summary in that prompt.
Each sidecar contains the job `id`, owning `role` and dispatch `run`; there is
at most one per owned job. A wake marker's existence suppresses only the
automatic wake, including when malformed (fail closed for scheduling). It is
not a second result store, output acknowledgement, or acceptance evidence.
Repeated dispatch bookkeeping is idempotent. A failure before that handoff
leaves the markers unwritten, so the result stays eligible for a later opening;
a driver failure after the handoff still counts as presented. Unread results
remain retrievable, and an exact explicit wait can still wake. No
model-receipt/exactly-once execution guarantee is made. Marking failures are
contained with the other handoff measurement credits: one failed credit cannot
block another or fail dispatch. The sidecar lives with the existing job
directory; retention and result authority do not change.

Automatic wake candidates take priority in the existing bounded prompt job page
(32 summaries, within the aggregate 65,536-byte check projection). Only
included terminal summaries are marked: omitted results or jobs completing
after prompt capture keep their independent wake. On both managed engines, Pi
and pi-durable, such a result is additionally steered once into the
already-running unit at its next model turn boundary, using the same capability
and policy gate. That in-unit delivery is presentation only: no polling, no
sleeping, no output acknowledgement and no model receipt; output stays behind
`action=result`. Managed Pi captures the completion index position with the
opening prompt and reads only later indexed changes: a sequence-fenced window
is sorted newest-first by job creation time with a job-id tie-break, and the
cursor advances by an exclusive `(creation time, job id)` row-value key. Work
stays proportional to the fenced window even beside older retained completions.
The captured
completion position binds the sequence high-water to the check-job index
generation: the high-water seals which window is eligible, and each window
drains before a new high opens another. A rebuilt index gets a new generation;
a live cursor re-enrolls from its start and uses the unit's already-presented
IDs to avoid repeats, so a reused sequence cannot hide a fresh result. A
position from a private in-memory repair is rejected by the durable index.
Work per boundary stays bounded, unchanged boundaries are constant-cost, and
pre-opening history cannot delay or repeat a fresh result. A completion that
races into the prompt is seeded as seen and filtered by that position, never
steered twice. Managed
Pi writes no wake marker, so the independent wake and the marker written by a
later dispatch stay unchanged. Managed pi-durable submits the notification as a
durable steer input and marks that result's automatic wake as delivered for the
running unit only after the adapter confirms the durable submission; a failed
or unsubmitted steer leaves the wake available. That acknowledgement is dispatch
bookkeeping, never output acknowledgement or acceptance. An unread result
remains in ordinary job listings after its automatic attempt but cannot cause a
scheduling spin. Existing `result` retrieval and successful-finish
acknowledgement alone consume output; a wake marker never imports verification.
Exact explicit waits retain their signature/deadline/ownership checks and
existing acknowledgement semantics, even with automatic waking disabled or
already marked. A live wait on a queued/running job still holds the role until
completion, expiry or changed inputs, including when another result becomes
terminal.

`mizu status` exposes `check_results`, keyed by enabled owning role, with up to
32 unread terminal summaries per role and an `automatic_wake_pending` boolean
on each. This includes a parked writer and already-dispatched unread results;
acknowledged results disappear. It is scheduling/visibility data, not acceptance.

## Local shadow queue observations

Execution admission optionally supplies a best-effort local observation sink;
its elapsed-float context-manager API and scheduling policy are unchanged.
Fresh top-level and child runs claim a new private directory exclusively; an
existing path never authorizes evidence writes or cleanup. Only a committed
successor may reuse a validated unstarted directory. Top-level admission
creates `started.json` durably before setting the active pointer. Later
selector admissions can update the existing run’s bounded evidence.

`Engine.run` retains observations in `started.json` under
`queue_observations = {version: 1, observations: [...], omitted: N}`. The run id
joins them to `dispatch-attempts.json` in the same run directory. This is local,
source-owned evidence, not a public report or an ordering input. It adds no model
calls. FIFO, blocked-head bypass, retry/pending reuse, cancellation and failure
behavior are unchanged.

An observation uses the live FIFO snapshot from the successful queue transaction,
after stale tickets were reaped:

- `admission_id`: this request's 32-hex identity (the reused ticket id if queued).
  `queued` indicates whether its row was present; `fifo_position` is its one-based
  position, or null when unqueued.
- `live_ticket_ids`: live FIFO order, including this request if queued.
  `bypassed_busy_ticket_ids` names only older tickets whose resource probes
  actually raised Busy in the decision scan. External peers skipped without a
  probe are **not** reported as busy.
- `later_tickets_unexamined`: later tickets not examined by the **FIFO decision
  scan**. Choice capture adds no follow-up readiness probes.
- `elapsed_seconds`: the existing monotonic admission duration, also yielded to
  the caller; not a wall-clock instant or a reused ticket's total lifetime.
- `profile`, `engine`, `profile_engine_reason`: fixed configured hints for this
  role only. Selectors remain null with `selector_not_resolved_at_admission`;
  unavailable fixed hints use `configured_hint_unavailable`.
- `affinity` remains null with `affinity_reason = not_available_before_dispatch`.
  Neither this field nor the session facts below assert provider cache state.

`choice_set = {candidates: [...], total: N, omitted: N, complete: bool}` includes
all live queued candidates, including later tickets, and the current request.
An unqueued current request is appended to the FIFO list for evidence only.
Each candidate has `admission_id`, `readiness`, `unknown_reason`, fixed configured
`profile`/`engine` when attributable, and
`session = {key, generation, unknown_reason}`. Session keys are the existing
content-bound SHA-256 local directory keys, not native/provider session IDs.
The selected candidate's generation is read at admission using the dispatch
evidence reader (missing `generation.json` means zero); alternative generations
remain unknown. Admission never reserves a dispatch ordinal, creates a session
or resolves a selector.

Choice capture runs only after the real FIFO scan allows this request through
and its actual resource and execution-slot acquisitions succeed. It acquires
**no additional role/workspace exclusions or execution-slot locks**. The selected
request can be `ready` only with those actual locks held and an attributable
identity; only its session facts are read, while its resources remain held.
An earlier candidate is `busy` only when the real FIFO scan already observed
its resource lock unavailable (`bypassed_busy_ticket_ids`). No alternative's
profile, engine or session identity is resolved. External and later/unexamined
tickets remain `unknown`; they are not probed even when they might be ready.
These facts never change which request is selected or promise later availability.

`unknown` is separate from `ready` and `busy`, and must never be counted as
eligible. For the selected request it also covers tickets without optional
evidence metadata, absent observers, unresolved selectors, nonpersistent/ephemeral
sessions, unreproducible or stale identity bindings, unsafe session paths or
generation records, and unavailable identity. Pi family indirection remains
unknown rather than invoking its potentially locking/writing selection logic.
Native Codex/Claude persistent identities remain
`session_identity_unavailable_at_admission`: they require the dispatch Context's
pinned goal/policy, not an unbounded pre-dispatch snapshot/policy read or a guess
about that Context. Supported fixed Pi/Pi-durable session identity uses the
existing conversation-identity logic, not a parallel key algorithm.
A bypassed resource-busy candidate has known `busy` readiness but unknown session
facts (`resources_busy`), even without identity metadata. Known selected session
facts are observations at admission, not proof of the session ultimately
selected after routing, recovery or rotation. Unobserved alternatives keep the
choice set incomplete; the scheduler aggregate fails closed rather than
attributing eligibility or affinity to them.

Version-1 queue tickets carry required `enqueued_at` and may carry optional
`evidence = {binding: <64-hex SHA-256>}`. `enqueued_at` never affects ordering,
cancellation or lock liveness; a ticket without a valid `enqueued_at` is
malformed and fails admission read and dequeue without reaping or reordering,
while valid tickets stay inspectable and cancellable. `evidence` hashes the fixed
role/profile, effective settings and content identity; it copies none of those
inputs into the queue. The observer must reproduce it from its current source
configuration and project before reporting the selected request ready. A ticket
without evidence stays lawful but unknown, never ready; its missing binding is
not silently upgraded by an observer. An unqueued current request supplies its
own fresh binding. Metadata has the ticket's existing lifetime and is removed with that
row, including on death/reaping. Drain stale tickets before installing a build
that requires `enqueued_at`.

Bounds and omissions: `total` is at most
`max(admission_queue_capacity, parallel_runs) + 1` (the extra request is unqueued).
`complete` is true only when every candidate is retained and every readiness
is known; unknown session facts on a resource-busy candidate do not themselves
make readiness incomplete. `omitted` counts candidates not retained and
`total = len(candidates) + omitted`. Unknown candidates remain represented, not
silently excluded. The configured `[limits].queue_observations` bounds retained
contended admissions, including successful retry re-admissions. Setting it to
zero retains only the outer omitted count and disables choice-set detail
capture. The existing `started.json` cap (64 KiB or lower `file_bytes`) also
applies: trim alternative candidate details first, keeping the current candidate
if it fits, and mark the choice set incomplete with exact omissions. If necessary
remove whole observations and increment the outer `omitted` count. The ordinary
live-id lists remain subject to the same cap; a view too large even without
candidate details is omitted as a whole. Run retention owns the evidence's
lifetime.

Uncontended admissions with no live tickets, unsuccessful/cancelled admissions
and failed dispatch revalidations emit nothing. Successful unqueued bypasses do
emit evidence, with no queue position. Capture, identity and sink failures never
refuse admission; missing/stale evidence is not proof of no contention. No
resource/project paths, prompts, credentials, token payloads, native/provider
session IDs or arbitrary configuration are copied. No record claims cache
residency, warmth or TTL. Outcome analysis continues to use the existing
`cache_read_tokens / input_tokens` share (unknown when unavailable), not a new
cache measurement; a choice observation alone cannot attribute a cache benefit.

## Internal writer-continuation registry

`PendingUnits` validates a single publication generation. Admission uses its
role roots; safe-point reconciliation and retention use all source bindings,
including children not yet eligible to run. Neither view depends on wire order.

`mizu.run_records` validates the same writer transaction for publication,
recovery and retirement. `mizu.pending_units` owns single-use execution
and pointer edits for an **internal host-owned intent**; the deployment
interprets its task and authorizes new commitments. Ordinary finishes,
drain/deadline wrap-up and model arguments never create intents.

1. At a cooperative safe point, while owning the writer's role/workspace
   exclusions, create the immutable seal. After preparing the result, the host
   checks the full durable finish intent against the finish used for preparation
   before pinning the fence target. Publication and recovery both derive the
   successor obligation from that intent. For an unbounded continuation
   (default `continue`), the host passes `yielded_by=(role, run)` to `Snapshots.publish`. A new intent
   requires a role-selectable outcome with the pinned continuation effect.
   Development handoff policy checks selectability only at commitment: later
   changes to outcome names or effects do not reinterpret the seal. Admission
   still requires its author to be an authorized writer.
   Publication and safe-point recovery require the same top-level `started.json`
   as committed execution: exact run, writer and input snapshot, with a
   timezone-aware start (at most 32 characters) no later than validation. The
   new snapshot must name that source run and current parent. Re-publishing the
   current snapshot cannot add a successor. The source must have a lone
   prepared result matching the snapshot and its finish. Both start and result
   must identify the same pending predecessor, or neither may name one if
   there is none. Missing evidence, terminal results and errors are refused.
   Recovery checks the same obligation from the sealed effects and bound evidence. Removing a writer cannot waive
   a missing commitment or authorize that writer to execute again.
2. Publication adds the `committed` successor in **the same atomic `current.json` replacement** that commits
   the snapshot/history pointer. A prepared result, existing manifest or
   orphan history generation is not commit evidence. A crash before pointer
   replacement leaves only the workspace fence for recovery; a crash after replacement retains
   commit proof even when the caller never observed success.
3. Every subsequent publication carries the pending entries forward. Commit
   proof therefore survives restart and later writers advancing/truncating
   the current history window; it does not depend on the source still being
   head. Source manifests remain retention references. The successor opening
   names that seal as `continuation_source_snapshot` and takes `continuation_step`
   from it (null if absent), never from a newer head. Reassess the step against
   the current `published_snapshot` and workspace before acting.
4. Engine uses one admission path for ordinary and committed runs,
   with its existing role/workspace/slot exclusions, stop checks, fresh
   authority/budget/disk checks, capacity bounds, FIFO ordering and
   resource-blocked-head behavior. A waiting request joins the FIFO tail;
   a failed or cancelled admission retains the same intent. No publication
   lock is held while waiting. After admission it re-reads the pending entry
   and current published snapshot without rewriting either, then yields a
   descriptor under the execution exclusions. Pending-unit binding checks the
   source run and author; development policy takes the task from that source
   seal, not from a later publication. The descriptor names the
   **then-current** tree and the stable successor identity, not the old yield
   tree. An ordinary wake that discovers a new
   intent after queueing skips without allocating a random successor. Racing
   consumers that find their exact intent already settled likewise skip.
5. The enabled writer's committed intent admits daemon readiness even
   when ordinary progress policy parks the published head. Armed, paused, draining, check-wait and producer gates remain in
   force. Event/on-change dispatch also recognizes this exact intent, without
   turning ordinary `continue` into an unconditional wake.
6. Before executing, Engine verifies that the workspace is the then-current
   published tree (dirty or uncapturable input refuses without discarding it).
   The start requires both the same committed root and the same admitted
   head ID, even across publications with identical code. Engine creates
   the deterministic successor directory and durably writes its
   `started.json` **before** its active pointer or any model call. The start
   carries `run`, `role`, current input `snapshot` and `continuation` containing
   exactly `role`, `source_run`, source `snapshot`, and `successor`. Acceptance
   is create-only. A pre-start crash retries the same ID; an empty directory
   or abandoned regular single-link `.new-*` atomic-write temporaries can be
   reused without overwriting files. Other unbound files fail closed.
7. A matching existing start is an execution fence, not permission to replay a
   provider session. Under execution exclusions, return its existing terminal
   `result.json` unchanged (`completed`, `waiting`, `bounded`, `interrupted`).
   Without a terminal result, write/report `interrupted`; a `prepared` result
   is not terminal and does not authorize re-publication. Before committing
   a successor or recovering a prepared result, the host checks the same run,
   role and timestamp bounds as for terminal evidence and requires a matching
   output seal. An interruption recorded before the result rewrite may accompany
   the prepared result, but never supply or replace its finish. Recovery validates the input snapshot and requires each
   result and error to carry the exact commitment identity from the start. Mismatched,
   malformed, unsafe or unreadable evidence fails closed, retaining the row.
   Writer evidence excludes child starts and `child.json`. Recovery rechecks
   result and error contents before writing an interruption and uses exclusive
   creation when no result existed.
   Active pointers matching the recovered ID are cleared; no provider state
   is invented or resumed by recovery.
8. For committed root rows, only a durable matching start plus terminal
   result allows atomic retirement of that exact row. Engine keeps it throughout
   execution; failed retirement leaves the terminal record pinned for a later
   idempotent reconciliation.
   A crash after start but before any later pointer update resolves from the
   start, never from a guessed registry state. Run evidence and manifests stay
   pinned until retirement. Existing run-envelope reads are bounded to 1 MiB.

### One bounded next-yield child

An executing continuation successor can publish one same-role child intent.
The parent row’s `successor` must equal the child's
`source_run`, and its durable `started.json` must carry the parent's exact
continuation identity. The child still needs a new continuation seal based on
its own started input and the current head. Unrelated same-role publication of an intent
is refused; a second child or deeper pending chain is refused.

Reads and reservation select the root first, regardless of on-disk row order.
A committed child is not independently ready, reservable, startable, recoverable,
or settleable while its parent remains. Recovery reconciles the parent first,
without provider replay. Only validated parent terminal evidence permits atomic
parent retirement; that same pointer replacement exposes the child as the new
root.
Before retiring a root, settlement verifies that the history generation named
by the same bounded pointer ends at its published snapshot. A mismatch leaves
the root in place and its child ineligible.
Settlement matches the full identity, not merely the role: replaying settlement
of an already-retired parent cannot consume its child or later same-role rows.
Once the child is the executing root, it may publish its own child;
there are never more than two pending rows for that role. This is bounded
chaining support only, not a yield producer or a change to ordinary `continue`.

### Ownership and bounds

An invocation-lifetime, nonblocking `locks/continuation-<role>.lock` owns the
identity from reservation through settlement, including selector retry waits
that temporarily release execution admission. This lock holds no model slot;
it prevents a racing wake from reporting a live start as interrupted. Lock
order is identity ownership -> ordinary FIFO/execution exclusions ->
publication. Engine retains identity ownership outside its releasable admission
stack. Process death releases ownership; the durable start then fences recovery.

The optional pointer member is exactly
`continuations = {version: 2, entries: [...]}`. Each row contains `role`
(a normal bounded role ID), `source_run` (32 lowercase hex), `snapshot`
(64 lowercase hex), and `successor` (32 lowercase hex). Presence is commitment;
the invocation lock owns admission, and `started.json` proves execution.
The successor is the first 32 hex
characters of SHA-256 over canonical JSON
`["writer-continuation-v1", role, source_run, snapshot]`; validation recomputes
it. Source runs and successors must each be unique. A role has one root and
at most one immediate child (two pending rows); the exact successor/source
link must hold. A child proves the parent started: if that start record is
missing, recovery refuses to dispatch the parent again.
Unrelated, cross-role, malformed or deeper chains fail closed. There are at
most 64 rows per project; pointer reads are bounded to 64 KiB and source
run-envelope reads to 1 MiB. Missing metadata means no
intent. Malformed, oversized, unsafe or unreadable local state fails closed;
there is no repair-by-guessing or provider/network input. Registry overflow or
a conflicting pending role is `Busy`. Identical current publication or reservation is
idempotent, including after restart. All mutations use the existing publication
lock after execution exclusions, never before admission. The pointer and run
records are already covered by project backup/restore.

Run retirement pins each pending source run and any existing successor run;
an absent successor directory is normal because reservation precedes run
creation. A missing source or invalid registry makes the retirement plan
incomplete. Snapshot audit treats pending source snapshots as live even after
they leave current history; an invalid registry is an incomplete reference
scan. No new snapshot/object reclamation or smoke expiry is introduced.

**Safe-point handoff:** cooperative preemption is integrated but remains
default-disabled by `[limits].safe_point_yield_quantum = 0`. A nonzero quantum
permits an opportunity only at a supported, quiescent driver checkpoint when a
live FIFO waiter is observed; the observation does not admit or prioritize any
request. At checkpoint creation, claim, launch and settlement the effective role
and its authority must both retain workspace write and `finish` without native
tools. Ephemeral contexts, including children, cannot checkpoint.
The host obtains one finish-only seal and preserves its chosen outcome.
Only an unbounded continuation seal gets an intent, committed in the atomic
snapshot pointer update. No registry entry exists for an unpublished yield.
Non-continuation outcomes are not requeued. Ordinary
`continue`, FIFO admission, drain and deadline behavior remain unchanged.
