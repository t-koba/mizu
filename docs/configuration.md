# Configuration reference

The complete, commented canonical example is `config/config.example.toml`.
Run `mizu configure` once; edit the private copy, not the distributed template.
Unknown keys, invalid types, unknown grants and
missing policy files fail validation. Configuration paths are resolved relative
to the config directory; `~` and `${ENVIRONMENT_VARIABLE}` are supported.
Environment substitution reads the controller process environment, not
`credentials.env`. `${VAR}` is fail-closed (unset or empty refuses load with
`ConfigError`); there are no implicit defaults so a missing export cannot
silently change grants or paths. Prefer literal model aliases for systemd services.

## Deployment selection

Bootstrap and unconfigured listings load the deployment module named by
`MIZU_DEPLOYMENT` (a dotted module path); unset, it defaults to the shipped
development deployment, `mizu_development.project_config`. Selection fails
closed if the module cannot load or lacks bootstrap declarations. The
module supplies `ROOT_KEYS`, `CAPABILITIES`, `EVENT_WAKE_KINDS`, `LIMIT_RANGES`,
`Limits`, `Role` (including `event_wakes`) and `Config` (whose `deployment`
points back to the selected module). It provides `record_kinds`,
`parse_queue_consumers`, `prompt_sections`, `add_cli_commands` and
`deployment_observations`. Its `driver_config` declares `ROLE_KEYS` and
implements `validate_capabilities`, `role_settings` and `parse`. Bootstrap
checks presence and callability, not the behavior of trusted operator code
or the runtime hooks for individual operations.

Project
configuration cannot select the deployment: it is resolved before the
deployment schema that validates the file exists, so it stays operator
process configuration, not project policy.

A leading `--deployment=MODULE` argument overrides the environment before
command discovery and applies to reloads in that process. Generated services
include this argument for the deployment used to render them, including the
default. The module must be installed and importable in the service context.
Regenerate service definitions when changing deployment.

## Shipped queues

Alongside `work_history` and the [resolution and acknowledgement queues](#work-item-wait-resolution),
the shipped template declares `proposals` for product knowledge,
`questions` as threads in which the operator's later message carries the answer,
and `notices` for operator and host facts.
These are declared `[queues.*]` tables with write, read and wake principals and
optional body schemas; the kernel enforces the declarations, and role policy
decides what each message means. See [queue declarations](kernel.md) for
indexes and snapshot and receipt retention references. A queue may
also declare an optional `delivery_audit` table mapping one auditor principal
to a list of delivery-target principals for `queue_query`'s `deliveries`
relation (for example `operator = ["role:worker"]`). An
unqualified query always sees only the caller's own delivery facts; to inspect
an audited target, explicitly select its principal. Audited facts stay
read-only point lookups with the same message-id/seq join anchors; both sides
need queue `read`, and no history is scanned. Query cost scales with selected
targets and the requested page. See
[kernel.md](kernel.md) for queue mechanics and the commented
`config/config.example.toml` for the shipped declarations.

`[queues.work_history]` is an immutable host-only log. Use the declaration in
`config/config.example.toml` without changing access, retention, indexes or
the required `item`, `ordinal` and `record` fields. The only optional schema
fields are these exact declarations (the example enables `status`):

```toml
status = {type = "string", max = 7, values = ["open", "doing", "blocked", "done", "dropped"]}
actor = {type = "string", max = 63}
completion_policy = {type = "string", max = 64}
```

A declared non-null top-level field moves from the canonical `record` string
into the queue body. Replay restores it before expanding waits or checking
proofs. Nested fields (including `wait_request` and `wait_result` contents)
are unchanged. Duplicate, null or undeclared body fields fail replay. Neither
the stored record nor the reconstructed event gains any extra byte allowance.

Opening a project for execution without this declaration is refused if the
history directory or its first pending append remains. Restore the declaration
before resuming; removing configuration does not retire work or cancel waits.
Read-only inspection does not run notice recovery. With no declaration or
retained history, status and ready inventories report empty sets without
creating work indexes or taking the work records lock. Explicit work-item
reads still require the declaration.

Adding fields does not rewrite old records. Keep declarations for every field
already stored in a body; removing one makes that history unreadable. Changing
the field set invalidates the derived work view and its change cursors; the
next read rebuilds it. Config-free retention accepts all three fields.
For old `work-items/`, follow the [current-only queue](operations.md#work-history-queue-current-only).

## Observation and action drivers

A `[drivers.<name>]` table declares an operator-owned command and its bounded
`timeout_seconds`, `max_bytes`, `diagnostic_bytes` and optional generic
`max_value_nodes` (default 4096, range 1–65536). It may name a host-writable
`observation_queue`, an exact `roles` grant, both, or neither. A driver with
neither is an action callable only from trusted host code and records no
observation queue fact. A role-callable driver's command begins with an
absolute executable path; the host runs it from
a host-owned directory and removes workspace paths from `PATH`. `driver_tools`
is an additional role capability and is never granted by default. Because a
configured command can have side effects, consultation and file-only async
delegation refuse roles with this capability before launch. Synchronous
implementation children retain their own configured driver grants. A driver
with `roles` must also supply a nonempty `description` of at most 2000
characters: the generic tool exposes that model-visible operation contract
only to roles granted that driver. Describe accepted request fields and
response meaning there; this text is not a kernel-enforced schema and must
contain no secrets.

When a role has at least one declared driver grant, it receives one
`mizu_driver_call` tool. Its `driver` selector is limited to the role's exact
declared grants, and its `request` is a generic JSON object. The kernel enforces
finite JSON, a fixed depth bound, the configured node bound, command and
output byte limits, timeout, cancellation and workspace isolation; it does not
parse driver-specific schemas. The configured driver description is the
model-visible request/response contract, while the driver and its userland
caller own validation of operation-specific facts. The response is
external-untrusted. This keeps one operation shape while preserving explicit
per-driver grants and operator-owned commands.

An observing driver returns an `observations` list. The host seam invokes it
once and appends each object to its declared queue as `host`; each queue's own
schema and body bound validate the message. Appends are sequential, so a later
queue refusal can follow earlier successful appends. The development example
declares `ci_costs`, `ci_head_state` and `ci_summary` observation-only drivers
in `examples/development/observation_drivers.toml`.

The host invokes an observation driver with `mizu observe PROJECT DRIVER
--request JSON|-` (`-` reads the JSON object from stdin). The seam resolves the
operator-declared command and delegates the bounded call and queue append to the
kernel. An unknown driver, non-object request or kernel/queue refusal fails
closed without a success receipt. `ci_costs` receives exact receipt-bound
status results and a dispatch page; `ci_head_state` receives raw branch heads,
publication/run/request identities and projects fixed prompt rows; `ci_summary`
receives one coherent poll-cache read and produces opt-in aggregates. Their
queue observations remain external-untrusted facts, not verdicts.

### Protocol and records

An action-call driver receives one JSON envelope containing the generic
request and host-injected project, role, config and run context. An observation
driver receives the JSON object supplied by its trusted host caller directly.
Every driver must return one JSON object; any valid object is opaque to the
kernel and stays external-untrusted. Request and combined program output are
independently capped by `max_bytes`; a call is bounded by `timeout_seconds`.
Generic request/response values are limited to
32 container levels and `max_value_nodes` nodes, including object keys (4096
by default). The development `ci_summary` example sets 32768 nodes because a
request may carry 2048 failure rows and 2048 four-field summary rows; other
drivers keep the smaller default unless their supported inputs need more.
Driver-specific schemas, partial-result semantics and evidence bindings belong
to the driver and userland consumer, not the kernel. The kernel does not
automatically retry.

Observation responses carry at most 1024 plain objects. The kernel appends each
body to the declared queue and returns only the append count; queue schemas
remain the authoritative format check. A driver without an observation queue
cannot enter this append path. Host-only action drivers are invoked without
that append path; their caller owns durable evidence. Appends are not
transactional: an invalid later
body refuses after any earlier append remains durable.

### Migrating an existing configuration

`mizu configure` never overwrites an existing config. For a new file it uses
`examples/development/observation_queues.toml` and `observation_drivers.toml`
with private absolute commands. If a driver copy already exists it must match
the shipped program byte for byte. A mismatch stops creation without replacing
the program; review and relocate the conflicting file before retrying.

Existing role-callable
driver tables must add their required `description` before the current config
can load; there is no inferred or old-schema fallback. To keep the
`vcs_read ci_costs` grant, the fixed `ci_head_state` rows and the opt-in
`ci_summary` prompt facts working, a deployment whose config already exists
must declare the three queue tables used by the observation drivers
(`[queues.ci_observations]`, `[queues.ci_head_state_observations]` and
`[queues.ci_summary_observations]`, host-writable with bounded schemas,
no wake and `retain_last = 1` on all three). For head and summary observations
set `read = ["operator"]` as in the example: roles already get the projected
facts, and each raw queue delivery would change the work-order generation even
when the facts were unchanged. The cost queue also grants the worker read access. The cost queue projects only
the latest requested page; each caller still gets its own report and run evidence.
Declare the three driver tables (`[drivers.ci_costs]`,
`[drivers.ci_head_state]` and `[drivers.ci_summary]`). To enable cached-CI
wakes, also declare `[queues.ci_wake_observations]` with host-only write, host
read, explicit role read/wake, author replacement and bounded retention, then set
`[vcs].ci_wake_queue = "ci_wake_observations"`; empty disables that route.

Snapshot notices are opt-in. Include `examples/development/author_queue.toml`
for the worker, or declare `[vcs.author_queues]` mapping each subscribing role
name to a separate queue using that schema. Each must be host-only writable,
readable and waking only that role, with positive retention, `expire_unread`,
no removal grants or `until_ack`, and no observation driver. Include `queues`
in the role prompt and subscribe to `queue` events for non-daemon roles.
Omitting a role disables its route. Set operation retention to span the longest
expected CI recovery interval. See [author notices](kernel.md#snapshot-author-notices).

`ci_dispatch_observations` is separately required only when the optional
`[drivers.ci_dispatch]` is configured. The queue declarations in
`examples/development/observation_queues.toml` are the reference. Existing
private `ci_head_state` driver copies must be replaced with the current
reviewed program when adopting its check-result row contract; older output
fails closed. Each driver's `command` must be an absolute, CWD-independent argv:
the operator's Python interpreter followed by a reviewed driver program copied
into the durable config directory (for example
`<config dir>/drivers/ci_head_state_driver.py`). Copy the reviewed programs
from `examples/development/drivers/` into that directory and point each
command at its copy: a path into the source or release tree is deleted on
upgrade, and the relative argv in
`examples/development/observation_drivers.toml` is illustrative only, not a
command a migrated deployment can run. A config generated by `mizu configure`
already declares the durable absolute commands and copies the programs beside
the config. The command protocol, bounds and failure behavior are in
[kernel.md](kernel.md#drivers). Omitting a driver/queue pair makes the cost op
fail closed and the head-state and summary facts empty; an unknown driver name
always fails closed.

### Host invocation

Host tooling invokes a declared driver with `mizu observe PROJECT DRIVER
--request JSON|-` (`-` reads the JSON object from stdin). The host seam resolves
the name in `config.drivers` and delegates to the kernel, which bounds the
request and one invocation and appends validated observations as `host` to the
driver's declared queue. An unknown driver, a non-object request or any kernel
or queue refusal fails closed without a success receipt. The `ci_costs` driver
is one dedicated consumer: the host gathers exact receipt-bound status results
and passes them with the dispatch page through the seam; the returned
observation's JSON detail becomes the `vcs_read ci_costs` report, and an
unconfigured driver fails closed. In full and resumed prompts,
`mizu_development.ci_opening` uses one poll-cache generation for `ci_head_state`,
`ci_summary` and `publish_gap`, refreshing queue previews once after the drivers
only if the role can read an invoked driver’s output queue.
The `ci_head_state` driver receives raw branch heads, exact-head publication
pairs, receipt instants, cleaned checks and run identities, coverage flags
and validated CI request pages; the driver
projects the bounded rows for the fixed prompt key, which stays empty when the
driver is absent or refuses. The `ci_summary` driver is the other: the host
passes one coherent poll-cache read as retained failure subject/revision pairs, validated
check summaries and a projection-incompleteness flag; the driver owns the
aggregate policy and the opt-in `ci` section stays without aggregates when it
is absent, refuses or returns invalid facts. Wake facts come from the
unchanged wake path, not from either observation. No other dedicated CI/VCS
authority switches: the static top-level template declares no driver, while a config generated by
`mizu configure` declares the reviewed examples.

## Declared host records

`record_kinds` defaults to empty. Data-only declarations bind an authenticated
host writer, route/wake, subject format, envelope bound and permanent retention
with explicit acknowledgements. Publisher outcomes use the trusted host route;
no role kind, route or wake is enabled by default. See the
[record contracts](shared-records.md#declared-host-publisher-outcomes) for
declarations, bounds and trust behavior.

## Direct work-item creation grant

`work_items_create` is a separate mutating capability, denied without an explicit
role grant. The example grants it only to `worker`; it is explicitly forbidden
for consultation and delegation children, even when their configured role has
it. `work_items_read` does not imply create. The runtime binds actor to the role;
there is no model-supplied actor or implicit assignment. Optional `take=true`
requires `work_items_transition` and a permitted plain `doing` claim. If the
transition contract excludes `doing` or requires additional fields, the creation
tool omits `take`; leave it out to create open work. Taking a seed writes
one immutable revision 1 already held by that actor, never a transient open
item. Omitted or false means open and unheld. Retry with the same choice:
replaying a held seed never claims the item again.

Supply a stable `idempotency_key` (1–128 characters) and `title` (1–200), optionally
`description` (1–4000 characters with at least one non-whitespace character),
`scope`, `source_refs` and/or an opaque `origin` (a nonblank string of at most 512
characters, or null). Description text is immutable and preserved exactly,
including whitespace; explicit null is invalid. Omitting description preserves
the v1 seed shape; supplying it uses the v2 field set. Both remain readable and
keep their original shape through transitions. Keys are scoped to the runtime
role: retain the exact key/title/origin and description presence/text after an
uncertain response.
Exact retries return the original creation record with `created: false`, even
after valid transitions or origin revision changes; they validate stored history
without rechecking the live origin. Changed requests with the same key are denied,
and retries do not count as tool progress. First commits preflight the seed and refuse nonempty or unsafe item slots,
including existing queue history; no existing `work_history` record is overwritten.
For a shared `work_items_transition` decision, supply the first `id` and
`expected_rev` normally and `also` with 1–15 more `{id, expected_rev}` targets.
Each may override `snapshot_id` when that field is enabled, for example to
close items delivered by different snapshots after one CI run. Other fields,
including status and evidence, apply to every item. The wire limit of 16
bounds the number of independent ledger writes in a call. Omit `also` from
an explicit optional-field allowlist to disable batching.

Invalid request shape or duplicate IDs reject the whole call before writes.
With `also`, `results` lists the primary then additional items in order, each
with `id` and either a committed `rev` and `status` (plus `snapshot_id` when
present) or `error` (first 256 characters). Stale revisions, busy locks and
policy denials do not stop later targets. Each write keeps its own checks and
history; there is no group rollback. Cleanup errors can follow an append;
cancellation, limits or storage failure can interrupt a batch. Re-read any
uncertain items before retrying. A batch with no successful receipts does
not count as tool progress.

An origin is opaque provenance and never acquires an inferred submitter for
terminal routing.
See [the runtime and persistence contract](architecture.md) for validation,
projection, history, event delivery, cancellation and backup behavior. The
work-item ledger is the single record of accepted and planned work, including
blocked conditions; the finish outcome and structured wake source record why a
unit stopped, while prose `summary` and `state` describe the unit and typed
`next_step` proposes an immediate handoff, not a parallel backlog. The fixed
`published_snapshot` prompt pin carries snapshot identity and verification
facts, never those free-text fields. The fixed `continuation_step` carries
the dispatch-validated pending typed `next_step`, even when a higher-priority
event such as a queue message supplies the admission cause; it is null without
a validated handoff. An event-admitted writer either performs that step or
renews unfinished work through the existing `next_step` finish field. The
optional `previous_state` section carries only the
prior summary and note while the same persistent conversation resumes and that
conversation published them: the cursor binds them to their producing snapshot
separately from the snapshot it observed, so
a read-only observer's seal clears the binding. Session rotation, a removed
session directory and fresh or ephemeral openings also drop all prior prose,
while identity and verification pins remain; bounded `recent_snapshots` history
also contains only identity, timestamp, outcome and code-digest facts.
`mizu_snapshot_note_read` can read the current published `state` note at any
time, independent of prompt sections; the note is untrusted data, never an
instruction.

## Work-item completion evidence

Work-item `done` uses the authenticated closing actor's role to resolve a
deployment-declared policy ID, not the item's origin or a caller-supplied policy.
Without `[completion_evidence]` the deployment loads but native `done` is
unavailable. An explicit table must declare `default` and at least one
policy. To migrate an existing table, copy the policy declarations from
[the deployment example](../config/config.example.toml) for every referenced
ID. The example selects `verified_snapshot_v1` (delivery plus snapshot,
retained acceptance on correction); `holder_attestation_v1` is an opt-in
for inline statements. These names have no built-in meaning for native work.
When upgrading a config that still has `completion_evidence.sealed_handoff`,
remove that key before restarting. Use `default` or `by_role` policy.

```toml
[completion_evidence]
default = "review"
maximum_evidence_bytes = 8192
reopen_roles = []
[completion_evidence.by_role]
# worker = "another_declared_id"
[completion_evidence.policies.review.ordinary]
require_holder = true
require_reason = false
required_keys = ["summary", "review"]
require_delivery = false
require_snapshot = false
require_retained = false
[completion_evidence.policies.review.dropped]
require_holder = false
require_reason = true
required_keys = ["summary", "review"]
require_delivery = false
require_snapshot = false
require_retained = false
```

`by_role` optionally maps configured roles to declared IDs instead of the
default. The transition tool shows only the receiving role's effective
rules and budget (default 8192, integer 1–65536); policy grants no tool.
Both rule tables and all six fields are required. Unknown fields, roles,
IDs and malformed values fail at load. For an ordinary closure or a
`dropped` → `done` correction, the selected rule combines:

- `require_holder` and `require_reason`: require the current holder and
  nonblank reason respectively. Dropped items have no holder.
- `required_keys`: unique nonblank strings. Supply `evidence` with nonblank
  text for each key; other fields are preserved. Empty list forbids inline evidence.
- `require_delivery`: require a doing-to-doing binding and validate its
  immutable manifest. A `done` call from `doing` or `blocked` with
  `snapshot_id` writes that binding (plus the claim revision from `blocked`)
  and the done revision in one call, after every record validates against
  the locked head; validation refusals append nothing. The synthetic
  claim/binding revisions make the caller the holder, exactly as the
  explicit calls would; a contract requiring the holder still refuses
  a caller who is not the original holder before anything is planned.
  An explicit earlier bind
  remains accepted. This alone needs no verification or `snapshot_id` on done.
- `require_snapshot`: supply `snapshot_id` with passing digest-bound embedded
  verification or retained acceptance. With delivery required, use that exact
  binding even after history eviction. Otherwise no prior delivery is needed:
  the snapshot must be retained published history at append. Omit `snapshot_id`
  when false. `require_retained` requires `require_snapshot` and insists on
  independently retained acceptance even when embedded verification passes.

The attachment must be finite JSON with string object keys, at most 32 nested
levels below its root and within `maximum_evidence_bytes` canonical UTF-8 JSON
bytes (including the canonical trailing newline). The existing aggregate
work-item event/page byte bounds also apply. Refusals name the contract and
failed condition, never attachment contents. All validation precedes the CAS
append; refusal changes nothing, and stale revisions require a fresh read.
This is an inline audited attachment, not external evidence storage: do not put
secrets or private paths in it.

Only `done` carries completion facts. Native records require `completion_policy`
(`[a-z0-9][a-z0-9_.-]{0,63}`), `completion_evidence` (finite object within
65536 canonical bytes and depth 32, or null) and `completion_rule`. Closed rows
expose the declaration alongside the policy ID.

The host records the exact six fields above, plus `case` (`ordinary` or
`dropped`, according to the predecessor) and `maximum_evidence_bytes` (integer
1–65536). Flags are booleans. Neither tool accepts this object from the
caller. These facts distinguish edits under the same ID. Replay checks the
exact shape, selection and immutable proofs, not whether evidence would pass
the recorded or current policy. Exact queue retries return the committed
result even after policy retirement. For older records with an established
ID but unknown declaration, only explicit `completion_rule: null` represents
that gap. [Regenerate old history externally before installation](operations.md#work-history-queue-current-only).

This changes **work-item completion only**, not the separate writer
`mizu_finish(outcome="done")` passing-verification gate, seals, acknowledgements,
admission, or parking.

### Audited completion reopening

`work_items_reopen` is a distinct, default-disabled tool, not a transition
option. Enable it only by explicitly granting the authenticated role the
`work_items_reopen` capability **and** listing that role in
`completion_evidence.reopen_roles` (default `[]`). The allowlist accepts unique
configured role names; unknown keys, unknown roles and malformed lists fail
configuration loading. Neither setting grants the other, and a missing grant
or allowlist membership produces a specific refusal. No role in the example
configuration has the capability.

Arguments are `id` (35 characters), `expected_rev` (positive integer), and
`reason` (nonblank, 1–4000 characters); unknown fields, including actor and
policy, are refused. Only the exact current `done` revision may reopen. There
is no revision-count ceiling or reserved headroom; stale CAS still requires a
fresh read, not an automatic retry.

The append preserves identity, scope and immutable history, clears the holder,
wait, active delivery and all completion/snapshot evidence, and records the
challenged revision, authenticated challenger and canonical reason digest.
Old evidence is historical only, never inherited proof. Reopened work appears
in open/role-ready pages with its reason; unresolved object waits become
pending again, while existing historical resolution proofs remain readable.
An old terminal acknowledgement cannot acknowledge a later completion, which
must be delivered anew. Ordinary completion contracts still apply: strict done
needs a new delivery binding and passing verification; attestation is not
verification. This is not same-ID generation rollover: the revision counter
continues and history is never reset.

## Root keys

| Key | Meaning |
|---|---|
| `data_dir` | Private local filesystem state; restart before moving it |
| `engines` | Named Pi/Codex/Claude environments: trusted `command` argv and private `directory` |
| `timezone` | IANA zone for Linux calendar timers and the request-budget day; default UTC. macOS uses explicit local; Windows supports local and UTC (see completion-contracts.md) |
| `roles.<name>.child_modes` | Distinct incoming child modes (`consult`, `draft`, `delegate`); defaults to `[]` (no incoming calls). |
| `roles.<name>.child_defaults` | Optional table mapping each outgoing mode (`consult`, `draft`, `delegate`) to a default target role. Defaults come from the configured caller, not turn overrides. Each entry requires the caller grant and matching target `child_modes`; delegation requires a distinct role and async starts add file-only restrictions. Omit an entry to require explicit targets. Defaults do not restrict explicit choices. |
| `exclude` | Snapshot/import exclusion patterns; not a secret detection system. The product's reserved private evidence tree (`private-validation/`) is always left out of a capture, whatever this list holds. The product's own host state (the per-engine adapter start-up record `adapter-startup.json` and its lock) is left out for the same reason: it holds one host's measurements, not the product's source |
| `include` | Shared TOML fragments merged before validation; duplicate keys are errors (see below) |
| `completion_evidence` | Versioned work-item done contract, inline evidence budget and default-empty reopening role allowlist (see above) |
| `editor` | Operator-owned search policy captured in each immutable Editor export (see [Editor search](#editor-search)) |
| `tool_effects` | Optional operator statements appended to [advertised tool descriptions](#tool-effect-statements) |

The private evidence tree `private-validation/` holds receipts the product regenerates on demand and never commits (see [VALIDATION.md](VALIDATION.md)). A capture leaves that tree out, so a regenerated receipt never enters a published snapshot and never moves a tree's `code_digest`. The rule belongs to the product, so `exclude` cannot reintroduce it; a snapshot that already holds such a path stays readable.

The daemon reloads configuration at work-unit boundaries. Changing schedules
requires regenerating units and `systemctl --user daemon-reload`. Changing an
active grant or model does not mutate an in-flight call. Pause first for urgent
changes. Operator policies live outside model-writable trees.

## Shared fragments (`include`)

`include = ["shared/base.toml"]` at the top level merges shared TOML
fragments before validation, so a fleet of configs can share one reviewed
base (limits, engines, sandbox floors) while each file keeps its own roles.
Fragments use the same schema as the main file and may themselves include
further fragments. Merge first, validate after: the merged document must
pass every existing rule (unknown keys fail, required tables still
required). Operator tooling that concatenates configs
(`mizu-env/ops/render-config.py`) can retire in favor of this knob.

- Schema: root-only `include` array of strings. Only the top level and
  fragments may carry it; it is consumed at load and never becomes a
  runtime setting. Tables deep-merge; any duplicate leaf value (same
  dotted path in two files, e.g. `limits.idle_seconds` or
  `roles.worker.profile`) is a `ConfigError` naming both files. Arrays
  never concatenate: defining the same array twice is a duplicate.
- Bounds (fixed mechanism per ADR-006, not knobs): include depth at most
  8, at most 32 files, at most 32 entries per file, 1 MiB total bytes
  across the graph. Each entry is at most 4096 chars and must end in
  `.toml`.
- Trust: include entries are literal relative paths resolved against the
  directory of the file that declares them. Absolute paths, `~`,
  `${VAR}`, NUL/newlines are refused, as is any symlink in the written
  path or the target itself. Relative values *inside* fragments (policy
  paths, engine directories, `data_dir`) resolve against the top-level
  config directory, exactly as if inlined. `${VAR}` expansion is
  unchanged: fail-closed at the same call sites, never applied to
  include entries.
- Retry/cancellation: load-time single pass with no retries; a missing
  fragment, cycle, or oversize graph fails the load immediately.
- Evidence: duplicate errors name the dotted key and both files
  (`Duplicate configuration key 'limits.idle_seconds' defined in
  <first> and <second>`); cycle errors name the chain.
- Failure: `ConfigError` on bad entries, missing fragments, symlink
  escapes, cycles, bound breaches, duplicates, or unknown keys in any
  fragment. Existing configs without `include` load unchanged.

## Reaction rules

The top-level `reaction_rules` array is operator policy. Omitting it uses the
following default; an explicit array replaces it, so `reaction_rules = []`
disables both rule-driven rotation and automatic failure pauses.

```toml
reaction_rules = [
    { name = "missing_finish_rotation", fact = "consecutive_missing_finish", at_least = 2, action = { kind = "rotate" } },
    { name = "finish_only_rotation", fact = "consecutive_finish_only", at_least = 2, action = { kind = "rotate" } },
]
```

Declare up to 256 rules. Each rule has exactly `name`, `fact`, `at_least`, and
`action`. Names are unique; each name and fact is a string of 1–64 characters.
`at_least` is an integer from 0 through 9,223,372,036,854,775,807 (not a
boolean); a missing or invalid fact counts as zero. `action` is a
table encodable as finite JSON, at most 16 KiB in compact UTF-8 JSON.
Malformed, duplicate, or oversized declarations fail configuration loading
with `ConfigError`. Selection is synchronous and does not retry or enqueue work.

On an already admitted persistent-session dispatch, Mizu uses the first
declared rule whose observed fact reaches `at_least` and whose action is
`{ kind = "rotate" }`. Other actions are not used for session rotation. Change
`at_least` in a declaration to change its threshold. Rotation still requires
actionable open or doing work without an unresolved wait; it never admits a
dispatch or rotates for an empty or fully blocked queue. It bumps the session
generation and records `<label> units N >=T` in `rotation.json` and in
`prompt_projection.json` under `rotation`; the label is `missing-finish` or
`finish-only` for those facts and the declared fact name otherwise.

Health streaks share a ceiling of 1,073,741,824. `consecutive_failures`
advances on counted failures. A deferred unit or a missing finish exempted
from the failure brake leaves this count unchanged. A seal clears it, and
operator resume clears all streaks.

`consecutive_missing_finish` counts consecutive units that exhaust
`missing_finish_followups` without a sealed finish. A seal,
another kind of failure, a bounded drain/deadline/authority outcome, or an
infrastructure defer resets the streak. Rotation does not reset the failure count.

`consecutive_finish_only` counts consecutive sealed units whose activity has no
tool call other than `finish` - the same bounded fact as the status finish-only
rate. A terminal failure or a sealed unit with another tool call resets it. The default threshold of 2 rotates a persistent session that
would otherwise keep parking without inspecting anything, so a transcript that
imitates its own prior waits is not continued.

Each role’s `health/<role>.json` holds one counter record (64 KiB maximum).
A linked, oversized, unreadable or duplicate-key file appears as `null` for
that role in `mizu status`. It supplies no streak or capture evidence, so
counter-based reactions cannot fire. Outcomes and `resume` leave that file
untouched; repair it offline. Failure events are recorded independently.

### Automatic pauses

No pause is declared by default. For example, add this entry **inside**
`reaction_rules` to pause only the failing role after three counted failures:

```toml
{ name = "brake", fact = "consecutive_failures", at_least = 3, action = { kind = "pause", scope = "role", seconds = 300, end_role = "reviewer" } },
```

On a counted terminal failure other than cancellation, the first matching
pause wins. Choose `consecutive_failures` or `consecutive_missing_finish` and
a threshold from 1 through 1,073,741,824. `Busy` and `InfraExceeded` defer;
ordinary `LimitExceeded` faults count. Matched selector errors count only
when `counts_as_failure` is true. Exempt missing finishes still advance their
own streak but do not trigger a pause.

The action requires `scope` (`role` or `project`) and `seconds` (1–86,400).
Project scope gates every role until the deadline. Role scope may also end
on the next success of an optional `end_role`. If the observer is the failing
role itself, set `retry_seconds` (0–86,400, default 0) to a positive spacing
to admit it for a retry before expiry; otherwise only the time end applies.
If the current success generation cannot be established (for example, the
event is unreadable, linked or has duplicate fields), the pause uses only its
deadline. Restoring an older success must not release a new pause.
The pause records the matched fact, count and threshold without changing
manual control. The deadline wakes the daemon. Ended pauses retire at the
next admission check. Status and admission read only the event generations
needed by the pause conditions, once per store snapshot. Retirement rechecks
these facts under the writer lock. An unreadable store (including duplicate
JSON fields or links) blocks admission and appears as `scoped_pause_unreadable`
in status. Use `mizu resume` to reset damaged contents. Repair unsafe paths
or permissions first: if the store cannot be cleared, `resume` reports an
error and leaves manual control unchanged. Counters may already be reset.

When upgrading, remove `[limits] max_failures` and `failure_pause_*`. For an
enabled brake, move the threshold and action settings into a rule as above.
To preserve both uses of the previous retry spacing, set the action's
`retry_seconds` and `[limits] failure_event_retry_seconds` separately.

## Limits

Work-item creation has no project-wide backlog cap. Direct creation and
operator-led re-seeding remain atomic and idempotent regardless of the number
of open, doing, or blocked items. Request, storage and page bounds still apply;
invalid or corrupt state fails closed. Work-in-progress limits belong to
[role policy](operations.md#active-work-holds-and-review-age), not the ledger.

Check-job evidence uses source-owned lifecycle release, not a retention count
or TTL (`check_retained` is no longer accepted). Bound submissions release only
obsolete completed reusable input identities; terminal acknowledgement releases
unreferenced non-reusable jobs/subscriptions. Current command variants, typed
subscription/wait references, unread results, physical jobs and pending or
uncertain evidence are protected. Immutable acceptance receipts are independent.
See [check jobs](check-jobs.md) for the exact lifecycle, safety and backup limits.

| Key | Scope and description |
|---|---|
| `lock_timeout_seconds` | Integer 0–86,400, default `30`. Operator host/load policy for **each** blocking lock-acquisition half: the in-process guard and POSIX/Windows kernel retries use the same captured value. `0` makes one immediate attempt per half; it does not disable locking. Contention still raises `Busy`; `blocking=false` remains immediate regardless of this setting. |
| `lock_retry_interval_ms` | Integer 1–86,400,000 ms, default `50`. Operator host/load policy for the interval between contended POSIX/Windows kernel-lock probes; the ceiling matches the 24-hour total lock-timeout ceiling. The first probe is immediate; each sleep is clipped to the remaining `lock_timeout_seconds` deadline, and no retry starts at or after that deadline. A longer interval never extends the deadline. `0` timeout still probes once; `blocking=false` never sleeps. |
| `pipe_poll_interval_ms` | Integer 1–500 ms, default `100`. POSIX pipe idle-wait policy for subprocess output, engine channels and persistent exec. Trades idle wakeups against cancellation latency; the 500-ms ceiling preserves subsecond idle cancellation. Data/EOF readiness wakes immediately. Windows PeekNamedPipe behavior, command deadlines and output caps are unchanged. |
| `lock_diagnostics` | Boolean, default `false`. Opt-in run-local record-lock diagnostics on Engine/CLI stderr (journal for scheduled units); no collection or extra output when disabled. See the fixed diagnostic format below. |
| `daily_requests` | Per-project provider admissions per day in the configured `timezone` (UTC default; 0 disables, max 100,000). Day-files older than `retention_days` are reaped. Pi counts logical model requests, Codex counts turns, Claude counts queries |
| `shared_daily_requests` | Optional shared total across all projects sharing `data_dir` per day in the configured `timezone` (UTC default; 0 disables the shared cap, max 100,000). Per-project admissions also count toward this total; the tighter bound refuses first |
| `budget_day_file_bytes` | Operator-selected day-file storage/read budget for admission writes and read-only budget peek (default 4 MiB / 4,194,304 bytes; integer 1–`min(TOML signed-64-bit max, sys.maxsize)`). Oversize writes refuse admission; peek reports `unavailable` without counters. Larger values permit proportionally larger storage, read and parse resource use; this byte budget can bind before the daily count caps. `usage`/`audit` read the bounded sidecars (`counts` up to 512 KiB, `meta` up to 512 bytes) without this bound |
| `requests_per_run`, `tools_per_run` | Per-work-unit request and tool bounds (project default; a role may override with `roles.<name>.requests_per_run` / `tools_per_run`, same range, unset keeps the project value); child consultations consume shared daily budget. Hitting a per-run bound grants the configured total wrap-up allowance (`wrap_up_requests` requests, `wrap_up_tools` wrap-up tool calls limited to `finish`, `research`, `attach_evidence`) so the unit can seal a clean `bounded` end that runs again like `continue` without counting toward `consecutive_failures`; When an ordinary provider request hits the cap, Pi and non-Pi paths yield to Engine's reduced-grant follow-up before spending that request reserve; an already-armed one-shot checkpoint seal may spend its reserved request directly. If that request wrap-up returns unsealed or exhausts its requests, the unit records `status="bounded", bound="requests", publication="not_published"`, preserves workspace changes, and does not increase failure counters. It does not publish an unfinished snapshot. Host admission exceptions retain their type across adapter error events: exhausted deadline/drain/request/tool wrap-up records the corresponding bounded outcome, while daily quota refusals remain infrastructure deferrals and invalid admissions remain faults. An exhausted tool reserve also records the corresponding non-failing bounded outcome on a normal unsealed Pi settlement, without publication or missing-finish follow-ups. The first ordinary tool-cap refusal still permits the existing reduced-grant follow-up. The host cause is run-local, cleared by a successful admission or a new physical dispatch; pending tool-refusal evidence also clears after a successful tool operation. Provider message text cannot forge it. Provider errors, cancellation and evidence-storage failures retain their failure paths |
| `wrap_up_requests`, `wrap_up_tools` | Total wrap-up allowance granted when a per-run spend bound is hit (defaults 3 requests and 5 wrap-up tool calls; range 1–1,073,741,824). A role may override with `roles.<name>.wrap_up_requests` / `wrap_up_tools`, same range, unset keeps the project value. The reserve wall window (`wrap_up_at`) divides the wall by this request allowance plus one |
| `delegate_wrap_up_requests`, `delegate_wrap_up_tools` | Aggregate share of that same wrap-up allowance available to delegated children across one caller unit (defaults 2 requests and 4 tools; ranges 0–2 and 0–4). Any unused child share remains available to the caller; at least one request and one wrap-up tool always remain for the top-level seal. Child normal request/tool counts and daily admission remain shared with the caller; consultation units are unaffected |
| `run_seconds` | Whole-unit monotonic wall deadline, default `1200`, integer 1–1,073,741,824 seconds. `roles.<name>.run_seconds` inherits when unset; integer 0 disables only that role's whole-unit wall, and positive integers up to the same maximum override it. Resolved once per Context, never renewed by selector fallback |
| `model_request_seconds` | Positive finite logical-request deadline, default `1200`, integer 1–1,073,741,824 seconds; no role override. Host-enforced independently of the whole-unit wall. Pi/pi-durable: each admitted `model_request`; Claude: enclosing query; Codex: enclosing turn, not every opaque provider HTTP subcall |
| `command_seconds` | Deadline for each individual container command (unchanged by role wall overrides) |
| `roles.<name>.unit_queue` | Optional queue for this role’s top-level starts and results, including its free-text summaries. Omitted or empty writes nothing. See [unit observations](kernel.md#unit-observations). |
| `roles.<name>.child_queue` | Optional host-written queue for results of this caller’s consultations and delegations. Omitted or empty writes nothing, independently of `unit_queue`. See [unit observations](kernel.md#unit-observations). |
| `roles.<name>.unit_opening` | Operator text copied verbatim into `unit` in every full and resumed user prompt, not system policy. Omitted or `""` leaves the field empty (facts only). Invalid values fail load: string of 0–1024 characters without controls, as for tool statements except empty is allowed. No interpolation, grant or session reset. `unit_tool_surface.tools` lists actual opening broker names, not native tools or later restrictions. Finish effects appear in the granted tool description, not the opening. |
| `roles.<name>.context_sections` | Inline table `{include = [...], exclude = [...]}` of optional unit-prompt sections (default empty). Optional sections: `queues`, `open_work_items`, `ready_work`, `work_order`, `check_jobs`, `research`, `ci`, `acceptance`, `report`, `previous_state`. Default: `queues` (including operator previews) follows the `queues` grant; `open_work_items` is sent to roles holding a work-item capability (`work_items_read`, `work_items_create`, `work_items_transition`, `work_items_reopen`, `work_order`); `ready_work` is sent only to roles holding a work-item capability; every other section keeps its own capability-gated content (empty without the capability); `previous_state` is present for every role by default because its projection is empty without a live conversation; `ci` is opt-in only and carries aggregate `ci_summary` for explicit `include = ["ci"]` (its keys are absent otherwise). `include` restores a section, `exclude` removes its keys; keys that deliver instructions or obligations (work-item events, waits, `continuation_step`, snapshot pins, run, clock) and fixed keys such as `ci_head_state` are never optional. Unknown or fixed names, duplicates, and a name in both lists fail configuration load. Excluded display sections skip their own reads (including check discovery and operator previews); roles with a configured work grant still capture the ready-set baseline for progress and work review, even under a narrowed tool surface. Roles configured without any work grant skip the work inventory and record a null baseline unless they explicitly include `open_work_items` or `ready_work`; such a writer records an unknown finish inventory instead of scanning for ready-work existence. Rows of an excluded section do not count as shown to a later resumed delta. This controls prompt delivery only, not tool authorization; see [on-demand state reads](#on-demand-state-reads) |
| `work_items_prompt` | Development deployment: maximum open work-item rows included in each full and delta prompt (1–100; default 20). Overflow and legacy-unseeded coverage are reported explicitly; the tool page limit is separately available through `work_items_read` |
| `session_delta_details` | Prompt row details: `elide` (default) replaces work-item description/scope/reason previews and role-owned check-job command/error previews in both full and resumed prompts with exact `details_reference` requests (`mizu_work_items_read` by ID or `mizu_check_job` result by ID), only for roles already holding the corresponding read capability. `full` repeats all previews. Shared-check candidates retain details: `join` revalidates/subscribes and is not a guaranteed read. This detail setting preserves IDs, titles/status/revisions, wait/liveness, result metadata and page/discovery counts, truncation and coverage. A proven continued opening can independently omit unchanged sections or rows (see [architecture](architecture.md)). Fingerprints still cover complete bounded rows except age counters; only validated same-session cursors mark unchanged rows with `details_unchanged`. New/changed rows and invalid/missing cursors never claim unchanged. These references use the existing bounded live reads (check result may acknowledge completion), not a frozen detail copy, and grant no new access. This display-only reduction changes neither captured work/order hashes nor dispatch, execution or liveness; it makes no cross-run or provider-cache reuse claim |
| `idle_seconds`, `cooldown_seconds` | Default ordinary daemon spacing for `periodic` and `signals` respectively. Any role can override `cooldown_seconds` (1–1,073,741,824; unset inherits the project value). The effective cooldown also sets the retry delay after a handled selector failure, even for periodic roles. |
| `roles.<name>.daemon_policy`, `roles.<name>.daemon_spacing_seconds` | `signals` (default for all roles) or `periodic`; optional ordinary spacing override in seconds (1–1,073,741,824). See [scheduling](scheduling.md). |
| `default_wait_seconds`, `maximum_wait_seconds` | Check-wait default timeout and maximum explicit wait deadline (1–86,400s). `default_wait_seconds` supplies the deadline for a `wait` that names `wait_for_check` without an explicit `wait_seconds`; a `wait` naming neither check nor instant parks for a wake with no deadline and never parks on the default. It also caps an explicit non-check deadline for any role with `work_items_transition` that called only finish and selected no acknowledgements: such a unit established nothing new, and the persistent-session reaction rules that rotate a parking session act only at admission, so a longer park would postpone them. A writable role with `work_items_transition` follows `roles.<name>.bare_wait` for waits without a check or explicit deadline: `"refuse"` (default) rejects them even with an empty inventory; `"allow"` permits them with a complete inventory. Unknown inventory, an unharvested publication or nonterminal exact CI evidence always refuses bare parking; see the finish invariant below. |
| `progress_signals` | Signals qualifying a writable snapshot or a read-only on-change role’s completion cursor as progress for `continue`/`bounded` units. Default `tool`, `code`, `message`, `input`; any selected true signal qualifies as progress evidence, writer handoff eligibility does not depend on progress signals (see [next-step handoff](scheduling.md#writer-next-step-handoff)). `state` is supported but opt-in because a free-text rewording alone is not substantive progress. Names must be unique supported signals; `[]` means no unit can qualify. `tool` is a successfully completed non-finish Mizu operation except pure reads of existing state (`files`, `read`, `diff`, `research_read`, `vcs_read`, `work_items_read`, `queue_read`, `queue_query`, `message_read`, `message_refs`, `ready_work_read`, `work_order_read`, `report_read`, `snapshot_note_read`, retained-evidence reads, exact `work_items_create` replays (`created: false`), and replay of an existing fetch/probe/search receipt, check-job `list`/`logs` and queued/running `result` reads); engine-native tool calls are admitted without an effect report and never set `tool` progress, so a read-only native call cannot keep a unit productive (a native call that changes the workspace shows up as `code`); `queue_write` changes queue state and qualifies as `tool` progress, `message` a newly consumed role-readable queue message (recorded by the opening handoff or `queue_read`/`message_read`/`message_refs`; not writes, removals, stubs or replay), `code` a changed final code digest, `state` an explicitly selected changed finish state (including paraphrases), and `input` a changed operator wake generation or failure/wait events; the separate `message` signal covers newly consumed queue messages, including cached-CI notifications and terminal/wait-resolution notices. A role's own expired wait deadline is a scheduling wake, not new input. Writable snapshots use those project inputs; read-only on-change cursors use their consumed operator wake, routed queue messages and failure/wait events, not global wake generations. For read-only cursors, `code` is always false and `state` compares the role’s own prior completion state. Cached red CI without a newly delivered queue message is not progress. A role may override with `roles.<name>.progress_signals` (same unique supported names; unset inherits the project list; explicit `[]` disables qualification for that role). |
| `progress_outcomes` | Read-only `on_change` snapshot/cursor outcomes whose daemon may self-admit on progress evidence (unique bounded `ID` names; shipped default `continue`, `bounded`, `wait`). Custom vocabulary words (for example `fetch_next`) are allowed alongside the shipped names; `[]` disables that route. Writable handoffs instead use configured continuation outcomes and a valid `next_step`, paced by daemon spacing. A role may override with `roles.<name>.progress_outcomes` (same unique bounded names; unset inherits the project list; `[]` disables read-only progress self-admission for that role). |
| `outcome_effects` | Inline table of positive outcome names for the progress effects other than daemon self-admission: `no_progress` (outcomes subject to the unchanged-input continuation/recovery policy; shipped default `continue`, `bounded`, `wait`, `blocked`), `continuation` (writer handoff and read-only allowance; shipped default `continue`, `bounded`), `idle` (outcomes eligible for the idle-with-open-work diagnostic; shipped default `wait`, `continue`), `waiting` (role-local deadline and check-wait eligibility; default `wait`), `terminal` (objective closure; default `done`). Each value is a list of unique IDs. Configuration rejects overlap between `terminal` and any other active effect, including `progress_outcomes`, both at project level and after role overrides. Unset effects keep the built-in values. A role may override individual effects with `roles.<name>.outcome_effects` (same shape; unset inherits the project effect). Remove `accepts_ready` from project and role tables before startup; unknown effects prevent loading. See [outcome effects](scheduling.md#outcome-effects). |
| `roles.<name>.finish_outcomes` | Declared finish vocabulary for one role (nonempty array of unique bounded `ID` names; shipped default `continue`, `wait`, `blocked`, `done`). IDs match `[a-z0-9][a-z0-9_-]{0,62}`. Only names assigned to `terminal` require passing writer verification. An unassigned name is nonterminal. A harness bound seals `bounded` independently of the role list; choosing that name does not establish a bound. Stored historical effects use the seal-time `finish_effects` pin, never live policy (see [outcome effects](scheduling.md#outcome-effects)). |
| `roles.<name>.bare_wait` | Policy for a writable role with `work_items_transition` when it waits without a check or explicit deadline: `"refuse"` (default) rejects bare waiting even when the complete ready inventory is empty; `"allow"` permits it with a complete inventory, whether or not ready items exist, when deployment policy accepts independent wakes. Unknown/incomplete inventory always prevents bare waiting, and this setting never overrides pending-publication or exact dispatched-CI checks. |
| `roles.<name>.allowed_wait_kinds` | Work-item wait kinds one role may register on `work_items_transition`, including `ci` via `vcs_request` coverage (subset of `code_change`, `snapshot_identity`, `object_resolved`, `ci`, `publication_ci`, `proposal_merged`, `queue_reply`; unset allows every supported kind). Unknown or empty lists fail at load. Both listing and invocation use the intersection with the deployment’s `enums.wait.kind`. An empty intersection removes the optional `wait` field, or the transition tool if `wait` is required. |
| `no_progress_continuations` | Number of consecutive no-progress `continue`/`bounded` completions allowed to self-admit immediately (0–100; default 0 parks a read-only `on_change` role after its first no-progress finish). Only read-only `on_change` roles use this admission allowance; writable handoffs use configured continuation outcomes and a valid `next_step`, spaced by daemon policy. Every outcome without selected progress advances the streak for the same role, signal selection, ready-work flag and ready-page signature. Unselected signals are recorded but cannot renew the allowance. |
| `no_progress_recovery_after` | Consecutive unchanged-input no-progress units before a persistent session rotates on its next admitted dispatch (1–100; default 2). Uses the role’s own observer cursor or publication, matching progress signals and the last finish’s pinned `no_progress` effect (default `wait`, `blocked`, `continue`, `bounded`). It never schedules a run; for the publication, `mizu status` separates a due no-progress threshold (`pending_work: true`) from actionable rotation (`due` only for persistent profiles, `not_applicable` for ephemeral ones, and `conditional` for mixed selector choices). |
| `no_progress_backoff_seconds` | Read-only `on_change` no-progress timer default (0–86,400; default 0 disables that timer). `roles.<name>.no_progress_backoff_seconds` overrides it for a read-only role. Writers do not use a no-progress timer for handoffs; automatic continuations use the declared daemon-spacing bound. |
| `failure_event_retry_seconds` | Integer 0–86,400, default `0` (disabled). Space retries for subscribing observers when a failure event was attempted but not delivered before prompt handoff. Recording an attempt neither delivers nor acknowledges the event. Independent of pause rules. |
| `parallel_runs`, `parallel_consults` | Global execution slots and per-consultation role fan-out respectively. `parallel_runs = 1` permits synchronous child calls; asynchronous delegation needs a second slot. |
| `parallel_checks` | Shared compute slots for asynchronous sandbox checks, independent of the model admission slots (1-64; default 2). The check runner takes one slot per running job, and a job that cannot take one waits without holding a slot. See [check jobs](check-jobs.md) |
| `check_pending` | Unfinished check jobs retained per project (1-1024; default 32). A submission beyond the bound is refused rather than queued without limit. See [check jobs](check-jobs.md) |
| `prior_role_report_preview_bytes` | UTF-8 bytes per prior-role check-continuation summary/state preview (0-128000; default 4000); 0 leaves both text fields empty. Operator context/token-budget policy. The independent `MAX_PRIOR_ROLE_REPORT_PREVIEW_BYTES` ceiling is 32,000 Unicode characters × 4 UTF-8 bytes, derived from `mizu_finish.state` (summary has a smaller protocol maximum). Incomplete trailing UTF-8 sequences are discarded. The unchanged overall check-job prompt envelope may still omit the continuation; see [check jobs](check-jobs.md) |
| `busy_retry_seconds` | Timed provider-selection recovery window for retrying one-shot callers (0–86,400s; default 300; 0 disables that recovery wait). Independent of execution admission. |
| `admission_queue_capacity` | Pending FIFO ticket capacity, independent of `parallel_runs` (integer 1–1073741824; default 16). New tickets require a free pending place below this capacity. Version-1 queues from the prior `parallel_runs`-based bound remain readable up to `max(admission_queue_capacity, parallel_runs)` owners/tickets so existing live tickets can drain; this does not raise the new-enqueue limit. |
| `admission_wait_seconds` | Operator-selected execution admission wait for retrying one-shot `mizu run` callers (0–86,400s; default 0). `0` retains the queued request until dispatch or cancellation; a positive value bounds the wait for capacity, counted from the moment the wait starts. A caller admitted without waiting is never refused as an expired wait, and an admitted run is never refused by the bound. This key does not select fail-fast mode or change pending capacity: waiting callers fail immediately on queue overflow or invalid state; otherwise they retry until dispatch, cancellation or the configured deadline. Non-waiting callers remain fail-fast. A shared local FIFO queue skips resource-blocked tickets without changing their place. Pending capacity is `admission_queue_capacity`; overflow defers with `Busy` only when immediate dispatch is unavailable. All callers, including daemon dispatch and recovery probes, skip resource-blocked tickets but never bypass an older ready ticket. Retries poll at `idle_seconds` cadence, holding no role, workspace or execution-slot locks while waiting. Authority, budget and disk guards are rechecked before attempts and at dispatch; drain, pause, unarmed state, obsolete input and stop end the wait. Invalid queue state fails with `Busy` rather than waiting indefinitely. Cancellation, expiry and errors retire the ticket; process death is reaped through kernel-lock liveness. Every queue ticket carries required `enqueued_at`, an aware ISO-8601 timestamp recorded once at enqueue and preserved across retries; it is display metadata, never a lease or ordering input. Tickets without a valid `enqueued_at` are malformed and fail admission read and dequeue with `Busy` without reaping or reordering them; valid tickets stay inspectable in `mizu status` and cancellable by releasing their pending lock. Optional `evidence` binding metadata stays lawful and distinct from a malformed ticket: a ticket without evidence is unknown, never ready, but still a valid queued ticket. Drain stale tickets before installing a build that requires `enqueued_at` (stop writers, wait for no admission waiters, then install); see [admission queue tickets before installation](operations.md#admission-queue-tickets-before-installation). The daemon retains its defer-and-repoll loop. |
| `drain_yield` | Strict boolean, default `true`. Explicit project drain ends persistent-session, non-ephemeral units at the next safe logical-request boundary using the existing reduced-grant wrap-up (at most 3 requests and 5 wrap-up tools; daily admission still applies). Active requests, tool dispatches and joined children are never preempted. A seal keeps its normal outcome (normally `continue`), session and workspace; an unsealed normal return or exhausted wrap-up allowance durably records non-failure `status="bounded", bound="drain"` without publication or health changes. Failure to store that result remains a failure. Non-persistent/ephemeral units finish undisturbed; `false` preserves drain-as-admission-only behavior. Ordinary queued waiters never trigger yielding; FIFO admission and wall/request deadlines are unchanged |
| `safe_point_yield_quantum` | Completed supported driver units between cooperative preemption opportunities (0–1000; default 0 disables preemption). Claude units are `query`; Codex units are `turn`; these are adapter-specific and not cross-provider-equivalent. A nonzero value still requires a verified live FIFO waiter and a proven quiescent checkpoint; the finish-only seal preserves its model-selected outcome except where existing run-bound policy records `bounded`, and only a published `continue` seal receives a durable continuation intent. Unsupported drivers and ambiguous queue state do not yield. Before sealing, a durable workspace fence prevents takeover after failure; only exact publication/continuation commitment clears it. The original role may recover with a single bounded read/finish-only dispatch under normal admission (see operations). This does not change ordinary `continue`, drain/deadline handling, or FIFO admission. |
| `missing_finish_followups` | Extra bounded turns after a managed engine normally returns without `mizu_finish` (0–3; default 1; 0 keeps fail-fast behavior). The notice reports the attempt number, recorded activity and effective grant. Without prior Mizu or engine tool activity the role keeps its grant; otherwise its grant narrows to `finish`. Behavioural guidance belongs in role policy. Every new query/turn/request uses existing admission, per-run and daily budgets, and the same absolute deadlines. The active session continues only within this work unit; ephemeral sessions stay run-local. Provider/transport/protocol errors and explicit cancellation are never relabeled or retried |
| `missing_finish_counts_as_failure` | Whether exhausting the missing-finish follow-ups increments the consecutive-failure counter (boolean; default `true`, preserving today's behavior). Scoped only to this terminal missing-finish outcome; it does not change selector `counts_as_failure` rules |
| `output_bytes` | Maximum captured stdout/stderr per command (1–1,073,741,824 bytes; default 262,144) |
| `file_bytes` | Maximum complete-file byte size admitted by `read` and retained-evidence records; default 8 MiB. The `started.json` authorization record is additionally capped at 64 KiB. Admitted files are paged in 8,192-character responses, with `content_id` verification across pages. The same bound limits one captured file: a workspace file above it refuses a writable role's `finish` and names the path and the size, so the writer can remove or ignore it and finish again |
| `project_goal_bytes` | Operator-selected maximum UTF-8 byte size for `PROJECT.md` (default 65,536 / 64 KiB; integer 1–1,073,741,824). Normal reads, project imports and restore validation reject oversized stat results, then read at most the limit plus one byte before UTF-8 decoding so growth after the stat cannot exceed the read bound. Raising it admits larger operator goals into prompts and increases corresponding read and memory use. Snapshot manifests embed the captured goal; retention audits stream it in bounded chunks, accepting up to the supported 1 GiB UTF-8 goal maximum independently of today's setting. The file-size ceiling is 1 MiB plus six times that maximum for worst-case JSON escaping, not an allocation budget; all non-goal JSON (including whitespace) shares a separate 1 MiB allowance. Other reference JSON retains its 1 MiB cap. Mizu-authored run-retention quarantine intents and completion records use the existing bounded 64 MiB retention-scan budget, so one connected component may include the supported 100,000-run maximum. Validated scans retain only fields needed for retention. |
| `snapshot_bytes`, `snapshot_files` | Total visible snapshot size and file-count bounds; a workspace above either bound refuses the finish and names the path, the size or the count that tripped it. The per-file bound is `file_bytes` above |
| `history_index` | Maximum published snapshot IDs retained in the active immutable history generation; also bounds merge parent-edge traversal, storage retention ancestry protection, and per-response reads for host supersession and descendant CI wait ancestry proofs (8–1,000,000). Each snapshot requires `parent` and `ancestry` (`depth`, `up`). The limit bounds new lift tables and proof reads, not the validity of retained tables. Exact publication CI waits can resume across polls when shorter tables exhaust the read budget. Older unreferenced manifests follow `snapshot_retention_days` or manual storage reclaim |
| `prompt_snapshots` | Number of recent anchored snapshot summaries offered to prompts (1–64) |
| `role_state_bytes` | Maximum canonical JSON bytes of a new replacement role-owned current research state record (1,024–65,536; default 4,096); existing records remain readable up to the supported 65,536-byte ceiling |
| `tool_response_bytes` | Configured maximum canonical-JSON bytes of one model-facing tool response (4,096–1,048,576; default 32,768). The effective bound is `min(tool_response_bytes, MCP_RESULT_BYTES)` so the same result fits both the Bridge and MCP (structured and escaped text copies plus JSON-RPC framing). Results above that effective bound (except `finish`) return their first page: `truncated`, `operation`, `cursor`, `total_bytes`, `offset`, `next_offset`, `page` (a UTF-8 slice of the full result's canonical JSON; pages concatenate to it) and `continue` = `{tool, cursor, offset}`. The single continuation tool `result_read` (`{cursor, offset}`, granted at load to every role holding any tool other than `finish`) returns the page at that byte offset in the same shape from the copy retained under `<run>/tool-results/` (removed with the run directory by run retention); it seeks to the requested slice without reloading the full result or re-executing the tool. The run-local file holds a cursor-bound header (role, operation, byte count and body digest) followed by canonical JSON. Reads verify the header, file size and stability, trusting local storage for the body rather than rehashing the entire result per page. A cursor is valid only in its run and for the role that received the first page; an unknown cursor, an offset past the end or inside a UTF-8 character fail the call with a denial. Results at or below the effective bound are returned unchanged. `vcs_read` artifact reads with offset/limit keep their independent protocol-safe bound (`vcs.artifact_page_bytes`, `next_offset`); `read`, `exec`, `fetch` and `probe` pages are also subject to the generic effective bound. |
| `role_state_prompt_bytes` | Maximum bytes of a role's own research state injected into its prompt (1–65,536; default 4,096); over-bound records inject status/generation/sizes only |
| `retention_days` | Daily budget-file retention window (default 31 days; 0 disables; 0–3,650). This setting never deletes snapshots or whole run directories; bounded per-run dispatch measurements use the separate `event_log_*` retention below |
| `run_retention_scan_runs` | Physical-run retention scan budget (default 5,000; integer 1–100,000), independent of usage-report limits. It bounds one apply pass's run-record reads; facts already established carry over in `maintenance/run-retention/runs/` (one record per run), so a project larger than one pass converges over later passes instead of stopping. A pass that exceeds it is incomplete and refuses run deletion in that pass |
| `host_record_reference_scan_entries` | Raw entries examined in the permanent host partition (including atomic write staging files) while resolving snapshot references (default 5,000; positive TOML signed-64-bit integer). Reaching the budget, including exact EOF, marks the host reference scan incomplete; `mizu storage --apply` refuses reclamation rather than infer omitted records are absent. Raise the limit when a larger complete scan is required. This budget is independent of other storage scans. |
| `run_retention_days` | Completed, unreferenced per-project run-component retention (default 31 days; 0 keeps indefinitely; integer 0–3,650). Uses validated `started_at`, not mtime; whole connected components expire only when every member is terminal and strictly older than the window. See the retention contract below |
| `snapshot_retention_days` | Automatic retention for unreferenced snapshot manifests and superseded immutable history generations (default 31 days; integer 0–3,650; 0 disables snapshot GC). The current pointer/history window and durable citations never expire by this clock. See [automatic snapshot retention](#automatic-snapshot-retention) |
| `automatic_prune_interval_seconds` | Shared per-project cadence for automatic run pruning and snapshot GC at safe execution boundaries (default 86,400 seconds / one day; integer 0–2,678,400; 0 disables both automatic passes while manual commands stay available). No background timer; busy contention does not consume the cadence. Latest bounded result: `maintenance/automatic-prune.json`. Run pruning still uses `prune(project, apply=True, keep_artifacts=0)`; count-based artifact deletion is never enabled implicitly. |
| `event_log_compress_days` | Compress per-run engine logs and bounded dispatch measurements (`*-events.jsonl`, `diagnostics.txt`, `dispatch-attempts.json`) at or beyond N days old to `.gz` (0 disables; 0–3,650; default 7) |
| `event_log_retention_days` | Drop those raw/compressed logs and dispatch measurements at or beyond M days old (0 disables; 0–3,650; default 31). Lifecycle records are not candidates for this log clock; whole runs use `run_retention_days`. Snapshot/object GC uses `snapshot_retention_days`, not this log clock; sessions and permanent ledgers are never pruned |
| `event_stream_bytes` | Per-run engine event-stream retention in bytes (1 MiB–256 MiB; default 4 MiB). Bytes past the budget are dropped from `*-events.jsonl` with an explicit `*-events-truncated.json` marker while parsing and the run continue, so diagnostic volume can never discard sealed work. The per-record transport bound stays fixed mechanism |
| `selection_max_interval_seconds` | Positive TOML signed-64-bit integer (1–9,223,372,036,854,775,807), default `31536000`. Operator policy ceiling for selector/classifier `retry_seconds`, on-error `seconds`/`probe_seconds`, and `reselection_interval_seconds` (whose `0` still disables reselection). Raising or lowering the cap does not change any timer value or default; configuration above it is refused. Saved selection/contribution intervals remain readable after lowering it; computed deadlines must still fit the existing finite Unix timestamp format through year 9999 or fail closed before persistence. See [model selection](model-selection.md). |
| `probe_executable_bytes` | Positive TOML signed-64-bit integer, default `268435456` (256 MiB). Host I/O policy for the largest local executable recovery probes will hash to bind target identity; an over-limit file fails closed before reading. Hashing uses a fixed 64 KiB streaming buffer, so this is a total-size budget, not an allocation size. Raise or lower it for the installed executable and host; the previous 256 MiB refusal behavior is the default. |
| `queue_observations` | Contended execution-admission observations retained in `started.json` (0–100; default 8). This is an upper bound: runtime also trims the sample to the retained-evidence read cap (64 KiB, or lower `file_bytes`), and every observation not retained increments `omitted` instead of growing the record. Zero retains only the omitted count and disables choice-set detail capture (observations never acquire extra resource or slot locks). Run-local evidence only; no scheduling, admission or history effect |
| `wait_events_limit` | Maximum CI and proposal wait results selected per producer (1–100; default 10, with no shared total). The declared `work_wait_results` mirror applies it per source per poll tick, including direct publication notices; other configured holders use it per dispatch. Queued results remain pending until exact `finish.ack_events` settlement. The 100-row ceiling is fixed mechanism |
| `session_max_tokens` | Cumulative session tokens at which a resumed persistent session restarts with a fresh session key (0 disables; 0–1,073,741,824; default 0). The published snapshot and composed policy reload on the next unit; both Pi engines add only the current dispatch’s usage to the resumed total, including on follow-ups, Codex/Claude reuse their saved cumulative totals, unknown shapes count 0 (age still rotates) |
| `session_max_cost_usd` | Estimated session cost (USD) at which a resumed persistent session restarts (0 disables; 0–1,000,000; default 0). Cost is the native provider estimate where reported (ADR-005); sessions without cost evidence never rotate on this bound |
| `session_max_age_seconds` | Restart a persistent conversation at this age (0 disables; 0–31,536,000s; default 0). Mizu records `created_at` as finite non-negative epoch seconds on first save or ID change. Same-ID saves preserve it. Unreadable or malformed records block resume and replacement; reset explicitly with `mizu session reset PROJECT --role ROLE`. |
| `free_disk_mb` | Minimum free-disk reserve for work-unit admission, checks, recovery probes, and backup destinations (default 1,024 MiB; 0 disables; integer 0–1,073,741,824 MiB; one MiB is 1,048,576 bytes) |
| `queue_opening_messages` | Integer 0–64, default `3`. Oldest due undelivered messages stated per readable queue in a unit opening; the count is always stated. Referenced context is bounded separately by `queue_opening_ref_bytes`. The same per-queue count also bounds current operator-authored previews not already stated in the pending `queues` rows; 0 omits preview rows but keeps the exact query reachable when matches exist. |
| `queue_opening_ref_bytes` | Integer 0–16 MiB, default `65536`. Separately caps bytes read from referenced message records (metadata included) and JSON body bytes embedded in one opening; the caps are independent, not additive. Delayed records charge read bytes but their bodies remain withheld. A record too large for the remaining read allowance is refused before loading and shown as an exact-id `budget` stub; this spends no read bytes, so later refs may still fit. Once a cap is spent, later refs remain unexamined and the parent is marked `refers_truncated`. Bodies appear once, never if already delivered; `message_read(id)` retrieves omitted bodies, and only serialized bodies receive delivery credit. 0 disables reference expansion. The same aggregate bound separately caps operator-message record bytes read via `peek_ref` (actual file bytes charged; over-budget rows stay as exact-ID `budget` stubs) and preview UTF-8 bytes (each at most 2048 bytes). `operator_messages` supplements pending `queues` rows with current operator-authored messages not already shown there; incomplete pages carry `query`/`next` continuations. Previews use `body_preview` (never `body`), earn no delivery credit, and trim to `prompt_budget` stubs before queue bodies when over the driver cap. |

The four work-item read-view budgets above are positive exact TOML integers
through 9,223,372,036,854,775,807; zero does not disable caching. They apply to
CLI views and runtime dispatch, trading request-local memory for repeated
validation and I/O, not changing correctness. Oversized records bypass caching;
eviction repeats validated reads. No cache persists across responses or
invocations.

Lock timeout policy is execution-local, not a process-global setting changed by loading
configuration or creating a project. CLI execution, Engine runs, tool-handler threads
and child workers (including async handback) bind their owning configuration;
the daemon rebinds after a
successful reload. Concurrent or nested configurations cannot overwrite one another's
policy. Each half has its own budget (up to twice the configured value in total, not
including filesystem operations or the critical section). The validated 86,400-second
ceiling reuses `MAX_WAIT_SECONDS` as a finite policy envelope, not a kernel limit.
Embedding callers doing lower-level operations use `with config.runtime_policy(): ...`;
standalone lock primitives keep the 30-second default. A new thread
must explicitly bind its owning configuration; no thread-inheritance behavior is assumed.

The same `runtime_policy()` scope binds the POSIX pipe idle interval. Loading a
configuration does not mutate it. Reader threads explicitly capture the current
interval at creation; context variables are not inherited by new threads.
Standalone `platform.wait_pipe` defaults to 100 ms and accepts an explicit timeout
in seconds, overriding the context. Cancellation is observed within one idle
quantum; data and EOF remain immediately readable. Policy exits restore the
previous scope even on errors, without changing Windows readiness handling.

When `limits.lock_diagnostics = true`, each Engine run emits one compact JSON
line on success or error: `{"lock_diagnostics":{"version":1,"observations":[],"omitted":0}}`.
This is observational, not a retry or replay-safety signal; Busy still maps to
code 75, and timeouts, admission, systemd and retry behavior are unchanged.
Each observation has exactly `lock`, `phase`, `operation`, `stage`, `outcome`,
`local_ms`, `kernel_ms`, and `hold_ms`:

- `lock`: `project-record` for `records.lock`; paths are never exported.
- `phase`: `pre-admission-startup`, `editor-ingestion`,
  `pre-admission-dispatch`, `admission`, or `post-admission`. The latter starts
  once execution admission owns the dispatch locks, before later guards, run
  creation and execution work.
- `operation`: `read`, `list`, `page`, or `write` where the call site declares
  that class; otherwise `record`. These are fixed source labels, not derived
  from lock contents or inferred from untrusted input.
- `stage`: `local-acquire`, `open`, `kernel-acquire`, or `body`, indicating
  the last stage entered. `outcome`: `success`, `busy`, `blocking-io-error`
  (before the existing conversion to Busy), or `error`. A body-stage failure
  can follow durable effects and is **not** a pre-run deferral. An outer shared
  holder may report body Busy while its nested project lock failed acquisition.
- Durations are nonnegative integer milliseconds: local guard acquisition,
  kernel acquisition, and hold through release, respectively; unentered stages
  are `null`. Sub-millisecond durations round down. Open time is not kernel wait.

`MAX_LOCK_DIAGNOSTIC_ROWS = 32` is a mechanism-format bound, not a scheduling
policy: only the last 32 completed observations appear (release order), with
older rows counted in `omitted`. `MAX_LOCK_DIAGNOSTIC_VALUE = 2147483647` bounds
all duration and omission fields by saturation, keeping the fixed schema below
16 KiB per line. Collection follows the Engine run and its Context tool calls
(including bridge threads), not unrelated background threads or other processes;
it cannot identify another process's holder.
No project names, record/event identities or contents, exception text/notes, or
subprocess data enter this line. Existing CLI errors remain separate and
unchanged. A failed stderr write is best-effort and cannot replace the run's
exception. No diagnostic is retained as durable evidence or used for replay.

Successful work-unit artifacts record `started.json.admission_elapsed_seconds`: elapsed monotonic time from FIFO admission entry through post-acquisition revalidation, including queue/lock and guard overhead but excluding selection and model execution. It can be joined by run ID with `prompt_projection.json`'s hashed `session_key` and `result.json` usage for shadow cache-affinity analysis; the key is a grouping proxy, not proof of provider cache identity or residency. Only runs that produce `started.json` are represented, so rejected/cancelled admission attempts and pre-run skips are absent.

A role wall of `0` is not an infinite model request: all four managed engines
remain host-bounded per logical request. Pi adapters report admission and
completion even without usage; progress, usage, heartbeat, and duplicate
admission/completion never renew a request timer. An engine stalled before or
between logical requests is also bounded by `model_request_seconds` (the managed
Pi, Claude and Codex start-up handshakes retain their separate host-relative
per-engine bound, and pi-durable keeps its own transport deadline). An admitted Pi tool keeps
its own command/adapter bounds, not the between-request stall timer.
Pi-durable's process is polled against these host deadlines; no launcher-wide global timer truncates an
admitted join. Timer values remain positive finite numbers on the bridge;
disabling a role wall does not serialize infinity or a zero timeout.

Finite units reserve `min(model_request_seconds, run_seconds / (wrap_up_requests + 1))`
seconds at the end of the existing wall for wrap-up (`wrap_up_requests` is the
configured total, project default with per-role override). At that boundary ordinary
work is refused; the configured wrap-up allowance and wrap-up-only grants
apply, and `finish` records `bounded`. This is an opportunity to seal, not a
guarantee that all maximum-duration requests/tools fit: neither the wall nor the
allowances are extended. Without a finish by wall exhaustion, `result.json`
records `status="bounded"`, `bound="deadline"`, and
`publication="not_published"`; no snapshot changes or `consecutive_failures` increment.
Logical-request timeouts and pre-seal provider errors retain their existing
failure behavior. A valid finish seal remains separate from adapter settlement
and all final integrity/verification/publication checks still apply.


All limits are positive integers except the numeric settings `lock_timeout_seconds`, `queue_observations`, `delegate_wrap_up_requests`, `delegate_wrap_up_tools`, `daily_requests`, `shared_daily_requests`, `failure_event_retry_seconds`, `busy_retry_seconds`, `admission_wait_seconds`, `no_progress_continuations`, `no_progress_backoff_seconds`, `missing_finish_followups`, `safe_point_yield_quantum`, `free_disk_mb`, `retention_days`, `run_retention_days`, `snapshot_retention_days`, `automatic_prune_interval_seconds`, `event_log_compress_days`, `event_log_retention_days`, `session_max_tokens`, `session_max_age_seconds`, and adapter `diagnostic_bytes`, which may be zero. `missing_finish_counts_as_failure`, `drain_yield`, and `lock_diagnostics` are booleans; `session_max_cost_usd` is a number (integer or float) which may be zero.

### Operator-invoked run retention

`mizu prune PROJECT` is a dry run; `--apply` recomputes the plan under the
same nonblocking exclusions: workspace, sorted configured **and existing** role
locks, editor-ingest, then project records. A busy lock refuses immediately. Pause is
**not** required for prune; backup and snapshot/object reclamation still require
pause. This changes no scheduling, admission or delivery.

`[limits].run_retention_days = 31` expires only complete run components. `0`
disables new run expiry. Archive cleanup still runs, but a cited receipt stays
under its run until that producer run is selected for expiry; then only the cited
receipt moves, preserving own-run replay while the run remains. Unreferenced
archives are removed, and existing quarantine is still validated and recovered/deleted.
Accepted integer range is 0–3,650. A local run ID
is 32 lowercase hexadecimal characters. The scanner validates the known lifecycle
envelope: matching run/role, a started snapshot digest and timezone-aware
`started_at`, plus at least one known terminal result/error/child
record with matching identity and a timezone-aware `finished_at` between start
and now. Completed/waiting results require a snapshot digest, a known finish outcome and
string summary/state, or the pre-execution selection-wait shape; interrupted/bounded
errors require an error string. A child must have a distinct parent run.
Its `child.json` answer (completed or bounded) or `error.json` must match
both the parent and input snapshot in `started.json`. A main `result.json`
cannot terminate a child and a main run cannot carry a parent reference. Opaque model/log payloads are not interpreted.
The runtime's durable `prepared` result includes a finish seal but precedes
publication/post-processing: a crash can leave this incomplete, recoverable
evidence. Prepared, missing, malformed, future-dated and unknown-outcome
envelopes remain.
**Every** member must have started strictly more than N days ago; a young,
incomplete member or any live pin preserves the whole component. A missing linked
member or live pin target makes the entire scan incomplete, not just that component.

Run-component pins are current inbox `run` and `evidence[].run`, active role `run`,
and valid selector `*-wait.json` pointers whose waiting audit result and
selection record are intact. Separately, typed source references from current
queue messages and nonterminal WorkItems retain only an exact fetched-source
receipt. Prune moves a local cited receipt to `source-receipts/` only when its
producer run is in a component selected for expiry; young, incomplete, pinned,
and expiry-disabled runs keep local replay intact. This does not pin the
producer's connected run component. Archives are deleted when no live typed
reference remains. WorkItem chains are read with
the existing schema validator without recovery or scheduling. Connections are
only `parent_run` in lifecycle envelopes and `answers[].run` in the parent’s
`children/*.json` records.
Nested children are transitive and components are undirected. Prose, VCS provider
run names, snapshot run fields and historical audit run fields are **not** pins.
WorkItem histories and other audit records remain. When its producer run retires,
a live typed source citation keeps only its exact fetched-source receipt in
`source-receipts/<run>/sources/`; it does not keep unrelated run output. Run-scoped
receipts keep their content-addressed scope and producer stamp across restore,
whether still under `runs/` or moved to the archive. Restore writes
`source-scope.json`; this marker lets validation survive the new root while normal
projects still validate against their local run path. Replay still requires the
exact run/receipt address and the current per-role grant. The archive
is removed after its final live queue or nonterminal WorkItem reference ends; interrupted empty archive directories
are also reclaimed. Preview reports counts and digests for receipts pending
archival, unreferenced receipts pending removal and empty archive directories.
Uncited historical run IDs may no longer resolve to full output, and usage reports
can only aggregate surviving run output.

An apply pass re-reads at most `[limits].run_retention_scan_runs` new or
changed runs (default 5,000; integer 1–100,000), independent of `[usage]`
report overrides and the `run_retention_days` expiry window; the run listing
itself is not capped.
An apply pass keeps what it established in `maintenance/run-retention/runs/`,
one record per run: each run's reference links, terminal stamp and a
fingerprint of the records and directories they came from. A later pass
reuses an entry only while every fingerprinted path still has the same size and
modification time, re-reads changed and new runs, and drops entries for removed
runs. No single file holds the whole carried history, so its size follows the
deployment's runs rather than a constant. The journal is a cache, not evidence:
a missing, corrupt or oversized entry is discarded and rebuilt, and nothing is
deleted from its contents alone - the complete carried graph is closed over the
live pins of the same pass. Each apply performs one journal lookup per run to
validate its fingerprint or discover a cache miss, then rebuilds that graph;
unchanged source records are not reopened. New and changed source reads are bounded by
`run_retention_scan_runs`, and expiring components receive a full payload
preflight. Journal/stat traversal and graph closure therefore remain
proportional to the total retained run set, while source-record parsing follows
new or changed runs. A history larger than one pass converges over later
passes. A dry run neither reads nor writes the journal. Each run's carried facts
are bounded by that run's own records, not by the entry budget of a pass, so
one large run never restarts the same pass forever. Typed source discovery
reads current queue messages
and validates only nonterminal WorkItem chains; completeness is accounted
per indexed item (indexed revision counts plus seed and retirement
pointer checks summed against the retained history head), so an index
omission refuses retention in indexed-item time without resolving or
walking every retained row.
Retained queue-history slots, nonterminal WorkItem owners and source
addresses are enumerated one entry at a time with no total cap: their
number is the deployment's live state, and each entry is validated under
its own step bound.
A bounded step - one run's records, one receipt, one directory entry - is
capped at 100,000 filesystem entries and 64 MiB of metadata reads. Steps do not
share one pass total: pin sources, the settlement inventory, the archive
inventory, each receipt and each run record are enumerated one entry at a
time and read under their own limits, so neither live references nor retained
history can exceed a constant that refuses the plan. Payload bytes are hashed
only when a local receipt is moved into the archive. Individual ordinary run
JSON is capped at 1 MiB. Preflight checks every file/directory in a
candidate run's payload and
any remaining quarantine payload with lstat only and no link following.
Each entry is its own step and depth is bounded, so the
aggregate size of the retiring set never refuses the deletion that
enforces retention. Opaque
payload sizes consume neither the JSON byte budget nor a per-file cap; their
traversal is bounded per entry and by depth. Subtree depth
is at most eight. The existing ledger reader validates bounded ledger files after
preflight. Quarantine validation has the same per-entry and depth bounds. Missing optional lifecycle records
and parseable but invalid/unknown lifecycle envelopes keep their runs ineligible without hiding
references. Malformed reference JSON, unsafe links, unresolved seeds and exceeded bounds make
the scan incomplete. Preview reports `run_retention.complete: false`
and a bounded reason. Apply then **refuses all run removal**. Reference-independent
cleanup (event-log compression and removal, web cache) also stops unless the
incompleteness is only a capacity bound: carried facts let a later pass continue,
so the cleanup that reads no run references proceeds and the reason is recorded.
Systemic I/O errors propagate instead of masquerading as an empty scan.
A component whose quarantine manifest would exceed 1 MiB also refuses apply.

The plan is streamed, never materialized: one pass links runs in a union-find
over the carried facts and emits retiring components one at a time, so memory
holds the run listing plus one component, not the whole graph or plan.

Output `run_retention` carries policy, scan time, counts, up to 100 candidate IDs,
a truncation flag and a SHA-256 binding the full component plan. Existing
projection path lists are also previews (100 paths, 256 serialized JSON bytes each), with
`path_previews` counts/truncation/digests. Apply writes the complete plan
to `maintenance/prune-runs-*.jsonl`, one component per record, before any
deletion and returns its `intent` path; retirement reads it back one component
at a time. `maintenance/prune-*.json` records what the apply did, with
`run_retention.complete` stating whether run removal took part (a capacity-limited
apply writes only the audit). Neither the plan nor the audit is refused for its
total size: each component and each path is bounded on its own.

Run removal uses `maintenance/run-quarantine/`: a durable per-component manifest,
individual directory renames into `staging-<id>/runs/`, then one **atomic component
commit rename** to `retired-<id>` before recursive deletion. Multi-directory
staging is not itself atomic: interruption before commit is rolled back on the
next apply, under locks, **before** rescanning current pins. Dry-run only reports
leftovers and never restores or deletes them. After commit, deletion is retried
rather than restoring possibly partial evidence. Intent survives partial I/O
failure; completion/restoration has a separate permanent maintenance record.
Unknown or unsafe leftovers refuse recovery rather than being treated as runs.
The operation is per component, not an all-components transaction: earlier
committed deletions may survive a later failure; no successful prune audit is
written on partial failure. These exclusions coordinate Mizu writers, not
uncoordinated external edits to project state.

Prune also retains its independent projection policies: reproducible inputs,
old artifact documents, raw engine logs older than `event_log_compress_days`,
raw/`.gz` logs older than `event_log_retention_days`, and expired shared web cache
(`[web] cache_seconds`, `retrieved_epoch` or mtime fallback). These clocks use
file mtime unless stated; gzip preserves it. They do not expire lifecycle records
individually. Keeping a run component does not disable its log/input cleanup.
Under workspace and role exclusions, prune can also reclaim the private input
copy of an isolated child interrupted before a terminal record was written.
This discards any undelivered draft changes, not the run evidence.

### Automatic run retention

`[limits].automatic_prune_interval_seconds` (default 86,400; integer 0–2,678,400)
schedules automatic run pruning and snapshot GC without requiring pause. `0`
disables both automatic passes while manual `mizu prune` and `mizu storage` stay available. A due check is
attempted before a top-level role execution acquires admission/execution locks;
there is no background timer. On due the
storage-owned `maintain_automatic_prune` calls the existing
`prune(project, apply=True, keep_artifacts=0)`, so count-based artifact deletion
is never enabled implicitly, the no-pause exclusions and reference scan are
reused unchanged. The independent
snapshot-retention pass then runs under the same due check (below). A refused
run-prune scan still performs reference-independent cleanup (event-log
compression and removal) but leaves snapshots untouched as well.
Serialization is nonblocking (`locks/automatic-prune.lock` plus the prune
exclusions): busy contention returns `busy` without consuming the cadence.
Malformed due state returns `unavailable`; an incomplete scan is recorded as
`refused` with its reason after reference-independent cleanup, and an I/O failure
as `unavailable`, without deleting uncertain state and without failing the
requested run. The latest bounded result is
`maintenance/automatic-prune.json` (`checked_at` Unix seconds, `status`, and an
`error` class with a bounded `reason` on refusal, plus the snapshot pass result). `mizu status`
reports the same latest result under `automatic_prune` (`none` before the first one,
`unavailable` for malformed state), so an unmet configured retention and its reason are
visible without opening the file. A later boundary retries when due.

### Automatic snapshot retention

`[limits].snapshot_retention_days = 31` (integer 0–3,650) enables reference-aware
snapshot GC at the same per-project `automatic_prune_interval_seconds` boundary
as run pruning. `0` disables snapshot GC only; setting the cadence to `0` disables
both automatic passes. Manual `mizu storage` preview/apply is unchanged: it has
no time-based history expiry, and apply still requires a paused, quiescent project.

The snapshot pass retains `current.json` byte-for-byte and its active immutable
history generation, including every ID in that bounded current history window.
A superseded generation may expire only when its file mtime is **strictly older**
than the cutoff (history lists have no embedded creation timestamp). Unexpired
generations still pin all their IDs. An unreferenced manifest may expire only
when its timezone-aware `created_at` is strictly older than the same cutoff;
mtime does not determine manifest age. Missing/malformed creation times refuse
the entire snapshot pass, rather than assuming old age. Objects are deleted only
when no retained manifest uses them, including recent unreferenced manifests.
A regular single-link `.new-*` atomic-write staging file left in `objects/` by a crash is never
referenced or deleted and does not make the scan incomplete; any other
unrecognized object entry still refuses the pass.

Other roots never expire by this clock: continuation entries and safe-point
fences; run `snapshot` fields in started/result/consultation/delegation/error and
prompt-projection records and parent-held consultation/delegation records;
artifact evidence/latest pointers; queued editor submissions
and in-flight ingest claims (`base_snapshot`); and **every historical** work-item
delivery/done binding, even after re-binding, dropping or history-window eviction.
Each reference root and recent manifest also retains up to `history_index`
parent edges needed by snapshot merge. The traversal is cycle-safe and
nonrecursive; dependency-only ancestors do not restart this bound, so each root
protects at most `history_index` parent edges. Missing/invalid required parents
refuse the pass, and are never reported as protected. Manual storage reclaim also preserves the
bounded ancestry of its reference roots. Observed/session delta cursors and
diagnostic prose are not citations that pin the whole ancestry.
External editor bundles are self-contained; a new submission citing an already
expired project snapshot does not resurrect it. Existing durable citations are
preserved, not made to expire along with their current projection.

GC reuses the bounded, no-follow collector (1 MiB per reference/manifest), but
validates even expired histories before omitting their IDs from roots. Any skipped
manifest, reference, object-directory scan, or work-item chain refuses the pass
before unlinking anything. Missing/invalid active publication state also refuses.
All lock acquisition is nonblocking: workspace, configured/existing role exclusions,
all configured check-runner slots (including never-used slots), editor-ingest,
outbox `.submit.lock`, publication and the acceptance audit's lock.
The outbox directory is validated before locking; Capsule submissions share only
that outbox lock, not project access. CLI report and editor
export hold the publication exclusion from snapshot observation through
reference storage/export; runtime snapshot/reference producers already hold role
or workspace exclusions. These CLI writers and Capsule submitters acquire their
exclusions nonblocking. Contention refuses before reading a snapshot or creating
a reference (CLI `Busy`, exit 75; editor tool error `Busy`); retry after maintenance,
with no automatic wait or partial submission. This closes the read-before-write-lock race without
pausing the project or waiting for busy work to finish. Never remove a live lock
file. For separate-account editor setups, provision shared access to the outbox
`.submit.lock` for both submitter and harness, just as for the outbox itself;
unavailable coordination refuses maintenance/submission instead of racing it.

After the full scan and candidate safety checks, unlink expired histories, then
manifests, then unused objects. Interruption can leave extra unreachable data;
a later due sweep rescans and converges, never relying on a partial prior plan.
An I/O failure can therefore mean a **partial** sweep, not a successful one.
Busy returns `busy` without consuming the shared cadence. Other failures never
fail the requested run; `maintenance/automatic-prune.json` records the run-prune
status separately from `snapshots`: `{status: collected, retention_days, histories,
snapshots, objects, paths_sha256}` (counts and digest of ordered relative deleted
paths), `{status: disabled}`, or `{status: refused, error, reason}` / `unavailable`.
There is no unbounded path list or new append-only GC ledger. As with existing
maintenance, process cancellation releases locks; failed result writes may leave
no new cadence record. Run retention policy is unchanged.

Snapshot retention reads pin a regular, non-hardlinked file with the same
no-follow/stability checks as other safe reads. Each scan recomputes the goal,
code and content-addressed manifest digests; no stat-only content cache is used.
The audit result retains no file map or goal, only parent/time and
file-object digest references for GC. Validation reads one file member at a
time within platform-derived bounds: decoded paths at most PATH_MAX from
pathconf on the project filesystem on POSIX hosts (typically 4096 bytes), or
the Windows extended-length limit (32767 UTF-16 units, consistent with the
store's Windows path rules which impose no shorter Mizu cap), with at most 6x
JSON escape expansion. Fixed-schema entries (~113 canonical bytes) fit within
4 KiB. A member's framing bound includes its path token, colon, entry,
delimiter, and three whitespace runs of up to 1 KiB each. The audit retains
decoded members needed for canonical sorting, bounded by max_files and these
per-member limits; it hashes sorted members without a second serialized map
or canonical JSON copy. The safe-read ceiling adds max_files times that
per-member bound, not times the generic 1 MiB cap. All fields outside
goal/files still share the 1 MiB textual metadata budget; this does not
increase the generic reference-record cap, and there is no max_files times
1 MiB aggregate allowance. Goal reads retain only bounded chunks, not a
decoded or serialized whole goal.
The audit rereads the goal token on the same open handle to hash it between
canonical metadata fields, comparing the token's content hash across passes
before accepting the manifest ID.

For retention auditing, the goal JSON string must use Mizu's canonical UTF-8
spelling: literal non-ASCII UTF-8, standard short escapes where available, and
lowercase `\u00xx` for other C0 controls. Alternate Unicode escapes and escaped
slashes are refused, as are duplicate top-level or file-map keys. Non-goal field
order and whitespace need not be canonical. All manifests written by Mizu use the accepted
spelling; manually rewritten alternative spellings fail the scan closed even
when they decode to the same text. This narrow textual contract avoids an
unbounded general JSON decoder for the historical goal. Normal manifest reads
are unchanged. Corruption, instability or any incomplete scan prevents retention.

Backup and restore use the same deployment declaration for optional recovery files at the project root. The development deployment includes `work-notices-intent.json` (at most 1,024 bytes). Backup reads it under quiescence as a regular file without links; an unsafe or oversized record fails backup instead of silently omitting pending delivery. Restore refuses nested members, non-files and oversized records at this path before publishing the project.

`mizu storage` reports distinct ancestry roots by source in `references`. The development deployment adds `work_item_snapshots`, `host_record_snapshots` and `publication_snapshots`. Groups may overlap; direct proof pins protect individual snapshots without starting another ancestry walk. Both automatic and manual reclamation stop on any incomplete reference scan.

Sessions are durable audit evidence: `mizu storage` reports their counts/bytes and `mizu storage --apply` never reclaims them. `mizu storage --apply` removes only unreferenced snapshot manifests and orphan objects under quiescence; it refuses when the preview reports any skipped manifest (`snapshots.skipped`, including unreadable manifests or manifests exceeding the separate goal/non-goal bounds), any skipped reference record (`reference_records_skipped`, covering present-but-unreadable, malformed, over-1-MiB, wrong-shape, failed history/run/artifact/inbox/current-pointer scans, or a host-record reference scan that reaches `host_record_reference_scan_entries`), or any skipped work-item history (`work_item_events_skipped`), because reachability is then unknown. `reference_records_skipped` counts unique record/scan paths, not failed checks (the active generation is counted at most once). The preview also carries `reference_records_skipped_sample` (at most 100 sorted root-relative paths) and `reference_records_skipped_truncated`; an apply refusal names the first few paths so the incomplete source can be located. `snapshots.skipped` likewise carries `skipped_sample` and `skipped_truncated`, and `work_item_events_skipped` carries `work_item_events_skipped_sample` and `work_item_events_skipped_truncated`; the reclaim preview exposes the same paths as `manifest_skipped_sample`/`manifest_skipped_truncated` and the work-item fields. Each skipped count is derived from its path set, so a count and its sample cannot diverge, and each refusal names the first few paths. JSON `null` records, invalid non-null snapshot IDs, and malformed history names, entries, digests, or active endpoints are incomplete. Pointer and history reads share the 1 MiB bound and do not follow symlinks. Missing optional run records and an absent `artifacts/latest.json` pointer are normal and not counted; an artifact directory without `evidence.json` is incomplete. Usable valid IDs are still reported, but an incomplete scan never proves references are absent. The web cache is shared under `data_dir`; the invoking project's `cache_seconds` decides expiry and a concurrent fetch recreates a removed entry, so `prune --apply` is safe to retry. Snapshots reference workspace objects only, never run logs, so compressed/dropped logs are disposable projections absent from later backups by construction.
`daily_requests` counts logical admissions, not dollar amounts; enable a hard provider spend cap/pause by default (alert-only alarms are not sufficient for unattended runs). Use `mizu status` and `mizu budget` for per-project and shared day counts in the configured `timezone`, and `mizu usage` for token statistics.
Each day's `data/budget/YYYY-MM-DD.charges` log is the source of truth and records one charge per `(project, request id)`. Counts, membership keys and a byte-offset checkpoint are derived from it. A nonempty ledger requires the exact `data/budget/YYYY-MM-DD.ids/membership.json` marker `{"schema":1}`; a missing marker, including an unversioned membership index, is refused and requires the documented offline migration. An empty ledger can initialize the current marker. Runtime repair of damaged current sidecars is journaled by `rebuilding.json` (`{"schema":1}`), derives membership from the validated current log, and resumes after interruption. Later admissions synchronize new membership before advancing the counts checkpoint. This adds one membership-file fsync and, where supported, one directory sync per new charge. A malformed counts view is rebuilt from the log on admission; read-only reports stay fail-closed. `.meta.json` records the writing zone. [Rewrite older state offline before installing](operations.md#budget-ledger-migration). The date is in the configured `timezone` (UTC when unset), so two configs sharing `data_dir` with different `daily_requests` admit independently unless the optional shared total is reached. `mizu budget <project>` and `mizu status` report both numbers with the day and zone. Projects sharing one `data_dir` should share one `timezone`: different zones name different days for the same instant, splitting the shared total across day-files.

## Usage reports

`[usage]` controls read-only usage summary work, history windows, output samples
and the run-entry window for the finish-only rate shown in project status. All
fields are strict integers (booleans are rejected); omitted fields retain the
defaults below. Unknown keys and non-table sections are rejected. These are
configurable policy budgets, not fixed resource ceilings. Lower values can
reduce history coverage or displayed samples while preserving the existing
result shapes and incomplete flags. The general upper bound is
`MAX_USAGE_POLICY_COUNT`, the smaller of TOML's signed-64-bit integer maximum
(`TOML_INTEGER_MAX`, 9223372036854775807) and Python's `sys.maxsize`, because
counts flow through collection-index APIs. `runs_scanned` and
`finish_rate_runs_scanned` are capped one lower at `MAX_USAGE_RUNS_SCANNED` so
the extra candidate used to detect truncation also fits. These are
representation/API bounds, not recommended operating values. Increasing a
window can increase scan work. The usage summary has no whole-report byte cap;
each `result.json`, `child.json`, `error.json` or `started.json` read is
capped at 1 MiB. Dispatch attempts use `dispatch_evidence.max_bytes`.
Both reports skip unsafe or malformed files, including links and duplicate
JSON keys. An unreadable start leaves the start time unknown for every
model attributed to that run; it does not discard the usage totals.
The status-rate scan separately keeps fixed safety ceilings
of 64 KiB per record and 8 MiB total read content.

```toml
[usage]
runs_scanned = 5000
finish_rate_runs_scanned = 512
recent_entries = 200
cache_affinity_runs = 200
cache_affinity_rows = 200
unknown_keys = 20
```

| Key | Default | Range | Meaning |
|---|---|---|---|
| `runs_scanned` | 5000 | 1–`MAX_USAGE_RUNS_SCANNED` | Maximum physical runs whose report records are read after selecting newest-first by mtime/name; selecting still enumerates eligible run directories, and one extra candidate detects `truncated` |
| `finish_rate_runs_scanned` | 512 | 1–`MAX_USAGE_RUNS_SCANNED` | Maximum recent run directories selected for content reads by the 24-hour finish-only status rate; directory metadata is enumerated to find the newest, one extra candidate detects incomplete coverage, and the separate 64 KiB/8 MiB fixed safety caps bound content reads |
| `recent_entries` | 200 | 1–`MAX_USAGE_POLICY_COUNT` | Recent summary entries retained by finish time/run identity; `entries_truncated` compares the full selected-entry count |
| `cache_affinity_runs` | 200 | 0–`MAX_USAGE_POLICY_COUNT` | Dispatch-evidence run window, also bounded by `runs_scanned`; `runs_truncated` compares the candidate list with this window |
| `cache_affinity_rows` | 200 | 0–`MAX_USAGE_POLICY_COUNT` | Maximum converted/retained newest-first attempt rows; selected records are scanned within `[dispatch_evidence].max_attempts` for eligible-attempt `total`; `truncated` marks omitted rows or attempts |
| `unknown_keys` | 20 | 0–`MAX_USAGE_POLICY_COUNT` | Sorted unique unrecognized-key sample per normalization/group in the summary; zero hides key names without changing token totals or unknown-shape accounting |

The detail-read window does not bound directory enumeration: selection examines
all eligible run directories and their mtimes, retaining at most `runs_scanned + 1`
candidates. Dispatch-record byte/attempt bounds come from `[dispatch_evidence]`;
group totals and the whole report have no byte cap from `[usage]`.

Zero affinity runs disables that history scan; zero affinity rows hides rows but
still counts attempts in the selected window. Zero does not erase truncation:
nonempty omitted candidates/rows still set the corresponding flag. These report
settings do not rewrite evidence or change run retirement or scheduler-evidence
scan windows. `[usage].unknown_keys` controls summary samples only; the dispatch
writer passes its own sample size to the attempt-evidence helper. Standalone
normalization helpers retain the default unless given an explicit sample size.

## Dispatch evidence

The optional top-level `[dispatch_evidence]` owns per-run retention and samples
in schema-2 `dispatch-attempts.json`. Omitted fields preserve these defaults;
unknown keys, non-tables and non-integer values (including booleans) are refused.

```toml
[dispatch_evidence]
max_attempts = 64
max_bytes = 262144
max_models = 16
unknown_keys = 20
```

| Key | Default | Range | Meaning |
|---|---|---|---|
| `max_attempts` | 64 | 1–`MAX_DISPATCH_EVIDENCE_COUNT` | Retained attempts per physical run; oldest removed first |
| `max_bytes` | 262144 | 66–`MAX_DISPATCH_EVIDENCE_BYTES` | Canonical JSON bytes per run, including newline; oldest attempts removed until it fits, even if none remain |
| `max_models` | 16 | 0–`MAX_DISPATCH_EVIDENCE_COUNT` | Sorted unique provider/model pairs per attempt; omitted pairs set `models_truncated` |
| `unknown_keys` | 20 | 0–`MAX_DISPATCH_EVIDENCE_COUNT` | Sorted unique unknown usage-key sample per attempt; zero hides names, not usage totals/status |

`MAX_DISPATCH_EVIDENCE_COUNT = min(9223372036854775807, sys.maxsize)` reflects
TOML integers and Python collection indexes. `MAX_DISPATCH_EVIDENCE_BYTES` is
`min(9223372036854775807, sys.maxsize - 1)`: the safe reader reserves one byte to
detect file growth. These are representation bounds, not resource budgets.
The 66-byte minimum fits an empty schema-1 envelope with a signed-64-bit drop
count. Larger budgets can increase memory, read/write work and retained data.

Both read-only consumers use the project's current byte/attempt caps, including
for older records: usage/cache-affinity scans the newest bounded tail and marks
`truncated` when attempts are omitted; scheduler-evidence scans a bounded prefix
and marks coverage incomplete if the record exceeds the attempt cap. Oversized
files are skipped/reported, never partially parsed. Their scan windows still
belong to `[usage]` and `[scheduler_evidence]`; summary unknown-key sampling
still belongs to `[usage].unknown_keys`. Label length remains a fixed safety
ceiling of 256 characters (`dispatch_evidence.MAX_TEXT`), not a policy knob:
invalid/oversized identity labels stay unknown instead of being truncated into
false matches. Unknown usage-key names use the fixed
`MAX_ATTEMPT_USAGE_KEY_CHARS = 256` safety ceiling in `usage.py`. This changes no scheduling, admission, schema or retention-day policy.
Writes remain best-effort, atomic and local; see [operations](operations.md#local-driver-dispatch-measurements)
for measurement trust and failure semantics.

## Scheduler evidence diagnostic

The optional top-level `[scheduler_evidence]` controls only the host-only,
read-only `mizu usage PROJECT --cache-evidence` aggregate. It is independent of
`[usage]` overrides and supplies no scheduler authority or model policy input.
Omitted fields keep these defaults; unknown keys and non-table sections fail
closed. All three fields are strict positive integers (not booleans).

```toml
[scheduler_evidence]
candidate_entries = 5000
files = 200
scan_seconds = 2
```

| Key | Default | Range | Meaning |
|---|---|---|---|
| `candidate_entries` | 5000 | 1–`MAX_USAGE_POLICY_COUNT` | Directory entries examined, including non-directories; reaching this budget marks coverage unknown |
| `files` | 200 | 1–`MAX_USAGE_POLICY_COUNT` | Newest run directories by mtime/name within those candidates; if the candidates exceed this window, `file_limit` marks coverage unknown |
| `scan_seconds` | 2 | 1–`TOML_INTEGER_MAX` | Cooperative monotonic deadline checked around reads and through analysis; cannot preempt a stalled OS operation |

The maxima are TOML/Python representation bounds as defined above, not resource
budgets. Raising these values can increase diagnostic work and memory. Reported
`limits` reflect the configured budgets, with `seconds` still a JSON number
(default `2.0`). The same run-directory window and deadline cover dispatch records
and retained `started.json` admission observations. Dispatch reads use
`[dispatch_evidence].max_bytes` / `max_attempts` (defaults 256 KiB/64).
`started.json` reads use `min([limits].file_bytes, 64 KiB)` and the source's
100-observation ceiling; candidate arrays are additionally bounded by that file
read and must match their exact recorded total. These independent reader limits
do not change source retention or admission behavior. The aggregate reports
selected initial-dispatch outcomes and explicit unknown coverage without
exposing identities or raw token totals.
Sparse bins still mean fewer than five observations. No retries, telemetry writes,
scheduling changes or historical-completeness claims result from these
settings. See [operations](operations.md#bounded-scheduler-cache-evidence-host-only)
for privacy, coverage and timeout semantics.

## Editor search

Top-level `[editor]` controls capsule search and host outbox routing, not live
workspace access. Set `queue` to a declared host-writable queue for `title` and
`body` strings. Empty (default) disables ingestion. Only the following search
settings travel with the export:

| Field | Default | Accepted integer range |
|---|---|---|
| `search_max_bytes` | 8,388,608 (8 MiB) | 1 through `TOML_INTEGER_MAX` (9,223,372,036,854,775,807) |
| `search_max_matches` | 50 | 1 through `TOML_INTEGER_MAX` |
| `search_match_chars` | 1,000 | 1 through `MAX_EDITOR_SEARCH_MATCH_CHARS = READ_PAGE_CHARS` (8,192) |

Booleans, nonintegers, unknown keys and non-table values are refused. These are
configured policy defaults: choose scan work, result count and excerpt length
for the exported project. `mizu editor export` captures the effective values in
strict `editor-search.json` inside its atomic immutable export. A missing, unsafe,
unreadable, oversized, malformed, incomplete, unknown-key, duplicate-key, out-of-range
or linked file is refused; there are no legacy defaults. Config changes affect new
exports only. See [Editor](editor.md) for
the settings-file schema, truncation and MCP transport behavior.

## Fixed mechanism bounds

Safety-critical bounds are fixed in code rather than exposed as configuration knobs.
This table is the operator-visible subset of those fixed bounds:

| Category | Bound | Value | Purpose |
|---|---|---|---|
| **Framing & Preview** | `PREVIEW_BYTES` (`fs.py`) | 128 KiB | Diff/work-item/editor preview and canonical list bounds; CLI stdin framing |
| | `READ_PAGE_CHARS` (`fs.py`) | 8,192 characters | Per-response workspace/evidence read text bound, separate from the whole-file `file_bytes` cap |
| | `MAX_STARTED_EVIDENCE_BYTES` (`evidence_records.py`) | 64 KiB | Hard ceiling for run metadata used only to authorize retained-evidence reads and to trim the configured queue-observation sample; `file_bytes` may lower it |
| | `MAX_FRAME` (`fs.py`) | 1 MiB | Maximum JSON-RPC message size across bridge and MCP servers |
| | `MCP_RESULT_BYTES` (`fs.py`) | `MAX_FRAME // 4` (256 KiB) | Canonical result cap shared by the Bridge and editor; reserves structured/text duplication and envelope |
| | `MAX_JSON_DEPTH` (`fs.py`) | 64 | Maximum JSON nesting depth `loads_finite` accepts; a deeper document is refused before it is parsed, so the refusal does not follow a runtime's recursion limit |
| **Editor** | `BUNDLE_METADATA_BYTES` (`editor.py`) | 16 MiB | Per-document frame for snapshot, public-source, changes and history JSON at export and read |
| | `MAX_EDITOR_SEARCH_MATCH_CHARS` (`config.py`) | `READ_PAGE_CHARS` (8,192) | Fixed excerpt ceiling, separate from the configured 1,000-character default |
| | `EDITOR_SEARCH_SETTINGS_BYTES` (`editor.py`) | 4 KiB | Bounded strict three-integer settings-file read |
| | `EDITOR_SEARCH_SKIPPED_BYTES` (`editor.py`) | `MCP_RESULT_BYTES // 4` (64 KiB) | Diagnostic path sample cannot consume the match-result reserve |
| **VCS artifacts** | `MAX_ARTIFACT_FIELD_NAMES` / `MAX_ARTIFACT_FIELD_NAME_CHARS` (`vcs_reads.py`) | 8 / 32 | Bounds the field identifiers a shape refusal may name; values and arbitrary keys are never echoed |
| **Tool inputs** | `exec` / `experiment` script | 64 KiB | Sandbox command size (`SCRIPT_MAX`) |
| **Adapter diagnostics** | `ADAPTER_DIAGNOSTIC_BYTES_MAX` (`process.py`) | 8 KiB | Hard ceiling for any configured model-visible stderr excerpt; per-adapter `diagnostic_bytes` may lower it or disable it |
| | `report` body | 48 KiB | Markdown artifact size |
| | `finish` summary / state | 12 KiB / 32 KiB | Work-unit completion summary and carried state |
| | `consult` question / roles | 8 KiB / max 8 | Consultation query and bounded role fan-out |
| | `search` query / path | 1,000 / 4,096 chars | Retrieval query and file path limits |
| **Sandbox** | Process termination | 1s TERM, 5s KILL | Clean process-group termination without orphan leaks |
| | `STOP_IO_TIMEOUT_SECONDS` (`process.py`) | 5 s | One ceiling for the whole I/O stop of a subprocess: never the caller's remaining deadline and never a per-thread wait, so a pipe thread that outlives it is reported by name instead of raising the decided outcome away |
| | `MAX_VERIFY_COMMANDS` | 32 | Prevents unbounded verify fan-out |
| **Web broker** | URL / redirects / media / transport | 4,096 chars / max 3 / text, JSON, XML / HTTPS-only, port 443, no URL credentials, DNS pinning | Strict URL length, redirect limit, safe media types, and fixed safe transport floor |
| **Restore** | `--max-bytes` / `--max-members` defaults | 1 GiB / 100,000 members | Total decoded tar bytes, including headers and member data; member count separately bounds archive work. Override explicitly for a reviewed archive |
| **Smoke probe** | `SMOKE_REQUESTS_PER_RUN` / `TOOLS` / `SECONDS` (`smoke.py`) | 4 / 5 / 120 s | Paid `smoke --live` spend cap with margin for one benign listing plus one auxiliary request; applied as `min(fixed, operator limits)` |
| **Config include** | `MAX_INCLUDE_DEPTH` / `MAX_INCLUDE_FILES` / `MAX_INCLUDE_BYTES` (`config.py`) | 8 / 32 / 1 MiB | Shared-fragment recursion, file-count, and total-byte bounds; per-file entries max 32, entry length max 4096. Per-run `config_sha256` capture applies the same byte ceiling. |
| **Credentials** | `MAX_CREDENTIAL_BYTES` (`pi.py`) | 1 MiB | Hard byte ceiling for the private `credentials.env` file after its owner/mode check. |
| **Locks** | `LOCK_TIMEOUT` / `LOCK_RETRY_INTERVAL_MS` (`platform.py`), execution-local policy + per-path guard (`fs.py`) | 30 s / 50 ms defaults | Configured host/load policy: `[limits].lock_timeout_seconds` bounds each local/kernel acquisition half; `lock_retry_interval_ms` trades kernel-probe frequency against acquisition latency. Clipping sleeps and refusing retries at/after the deadline preserve the liveness contract (ADR-026); standalone primitives retain the defaults. |
| **Pipe idle polling** | `PIPE_POLL_INTERVAL_MS` (`platform.py`), execution-local policy captured by reader threads | 100 ms default | Configured host/load policy: `[limits].pipe_poll_interval_ms` (1–500 ms) trades wake frequency against idle cancellation latency while readiness stays immediate. Standalone waits retain the default or accept an explicit seconds timeout. |
| **Completion** | Every writer `terminal` outcome (default `done`) requires passing acceptance commands on the exact code digest (`unit_finish.py`) | always | Publication integrity floor: a goal cannot be declared complete without binding proof to the final unchanged tree; never weakened to pass |
| **Publication** | `vcs_publish` and merge in `vcs_dispose` require a recorded human `GO <branch>` approval | always | No autonomous external publication: pushes, PRs, and merges never run without recorded human approval behind the exact digest; standing grants never substitute |
| **CI request** | `vcs_request` requires the role capability and a host-only `[drivers.ci_dispatch]` declaration with `observation_queue` and no `roles` | always | A request targets a completed publication receipt - named exactly, or by branch, resolved to its current published head and re-resolved once if the head moves before dispatch - and returned runs must bind to that commit. Same-attempt replay reconciles only unresolved workflows through an observation-only adapter query; only a workflow’s own durable `not_dispatched` outcome permits its next attempt. Time never settles uncertainty. Read-only status/listing never settle it, and there is no automatic retry. The run's own record names each attempt, day, outcome and covered items, so CI activity is visible per unit |

`on_change` is orthogonal to scheduling. Roles skip execution when the published
`code_digest` is unchanged, so state-only republications do not reschedule them.
Every `review_verdict` capability holder is likewise bound to the reviewed code
digest: its typed approval carries to a same-code successor, so no new verdict is
needed when only state changes. The reviewed input snapshot is retained as
evidence, and only a cursor validated against its typed review and run receipt
counts as reviewed for that digest; an observed attempt without a verdict remains
pending. A changed code digest re-arms review. Any retry comes from the role's
existing schedule or event recovery cadence, never an immediate internal loop.
A due role-readable queue message (including a terminal work notice or a
configured CI cache-change wake), a due structured wait, or a changed
ready-work set (including exact terminal evidence bindings) is a distinct
admission reason that unchanged-code suppression must not swallow. Cached CI
state alone is not an admission fact. Ready work is role-scoped: a role needs
`work_items_transition`, and may claim an unheld `open` item or continue its
own held `open`/`doing`/due `blocked` item; another role's held work does not qualify.
This ledger capability is independent of workspace permissions, so granting it to
a read-only role does not grant source edits. Writer-daemon readiness still
observes the configured writer cooldown. See the
[scheduling contract](scheduling.md) for precedence and the bounded prompt
projection. Event delivery reaches scheduling two ways: the writer daemon
re-checks `should_run` against event, wait and ready-work state every idle
tick, and `mizu service` renders event wakes for non-daemon roles with a declared queue
wake, plus unscheduled `on_change` roles. Cached CI changes reach those gates
only as declared queue messages.
By default, Linux systemd path units and macOS `WatchPaths` invoke
`mizu run --event` on subscribed changes; scheduled timers retain their own
cadence. Unscheduled
watched roles also get periodic recovery at their effective per-role
`event_poll_seconds` (default 60 seconds, 60–2,678,400 seconds). Windows has no file trigger: unscheduled watched roles
get a `mizu run --event` polling task at that cadence, while scheduled roles
recheck their event inputs on the scheduled trigger. The same interval bounds
fixed-path fingerprint polling for a daemon only when native watching is
unavailable, fails, or cannot register a watched path; healthy native daemon
waits remain tick-free, and the fallback does not traverse retained state.

For a watched non-daemon role, optional `event_batch_seconds` (integer
60–2,678,400 seconds) replaces immediate filesystem triggers and event recovery
polls with one periodic `mizu run --event` trigger at that cadence on every
platform, including for interval/calendar roles. Unset preserves the existing
platform behavior exactly. It is invalid with `daemon = true`; daemon spacing
and ordinary interval/calendar schedules are unchanged. `event_poll_seconds`
remains the separate unscheduled service-recovery setting when batching is unset;
for daemon roles it also bounds polling only while native watching is degraded.
It does not add a poll to healthy native waits or a faster service trigger when
batching is set. This is recovery policy, not a runtime delivery embargo:
ordinary schedules, explicit runs and other admission paths can still deliver
pending inputs before the next batch trigger.
Busy roles and existing admission gates can delay a run. Source filters,
ordering, count caps, receipts and acknowledgement rules are unchanged; inputs
remain pending until delivered and explicitly acknowledged under those rules.
Rendering does not install or enable units; replacing existing installed file
triggers is an operator deployment step. There is no new retry or cancellation
mechanism; periodic triggers simply re-evaluate existing pending state.

`roles.<name>.event_wakes` lists the wake kinds that may admit a standalone
`mizu run --event` dispatch of that role: `queue` (a role-readable message,
including CI cache-change observations), `wait` (due structured waits and
owned check-result waits), `operator` (a role-cursored operator wake),
`ready_work` (development queue consumer), `code` (an unobserved published code change for an unscheduled
`on_change` role or a condition of a code wake rule), and `unit_failure` (a new unacknowledged durable failure fact).
There is no separate `ci` wake kind: receipt-backed CI waits use `wait`, while
cached CI change/re-wake events use an ordinary declared queue. Unset admits
every kind except `unit_failure`, which is opt-in; names must be unique known
kinds or load is refused. A masked `--event` run exits with `no-event` before
allocating a run directory or model use and acknowledges nothing. `ready_work`
admits only read-only observer roles; writers never wake from derived
ready-set changes. An empty list means no standalone event starts the role.

A nonempty `[vcs].ci_wake_queue` names the declared queue used for cached-CI
wake events. The queue must be host-only-writable, host-readable, allow host
author replacement, and explicitly grant each recipient both `read` and
`wake`; readers must include the `queues` prompt section, and non-daemon roles
must subscribe to `queue` in `event_wakes`. This queue declaration is the
recipient policy; there is no separate role-level CI wake switch. Its schema
must declare and accept the compact event fields in
`examples/development/observation_queues.toml`; an incompatible declaration
is a configuration error, and any runtime append failure has no direct-wake
fallback. The generated config uses
`ci_wake_observations`, with seven-day retention and unread-message expiry;
each cache-change event replaces the preceding projection so polls do not
accumulate messages. The poller publishes after the cache is persisted. The
event carries a digest of bounded selected failure rows and the published
snapshot id, not per-check payloads. The prompt offers aggregate facts only
when a host event in the configured queue matches the selected failure rows.
After the observation drivers run and the queue previews refresh, the opening
checks all offered event digests against one current cache read. Other queue
bodies follow their own schemas; their field names neither supply CI wake
facts nor prevent the role from starting.
Unchanged red is re-emitted at `ci_rewake_seconds` (default `1800`, range
60–86,400) after every declared reader delivered the prior event; changed
selected failure facts, including a changed CI branch head, replace it
immediately. A project-snapshot change alone does not re-wake. An explicit
empty route disables cached-CI event admission.
When polling is enabled with an adapter and a selected CI branch, omitting the
`ci_wake_queue` key is a load error; set the queue name or set it explicitly to
`""` to disable cached-CI wakes. Receipt-pinned CI wait settlement remains
separate and unchanged.


`roles.<name>.wake_rules` is a list of at most 16 generic wake rules over facts
the kernel already records (`mizu.wake_rules`); any firing rule may wake the
role through the same gates as every other wake, and conditions inside one
rule must all hold. Rules are additive beside the trigger settings above:
they never suppress a menu wake (a queue that already wakes the role on its
first message still does) and never bypass another gate, so an empty list
changes nothing. A rule states any of: `queue` plus `pending` (at least that
many undelivered messages wait in the queue), `queue` plus `oldest_seconds`
(the oldest undelivered message is at least that old), `in_seconds` (at
least that many seconds passed since the role's last finished unit; a role
that has never finished satisfies it at once, and its first wake starts the
clock), or `event` (a wake kind from `event_wakes` is present). An operator
wake combined with a timer uses the generation consumed by the publication
for writers and by the individual role cursor for observers. The pending
and oldest-age conditions serve queues the menu wakes slowly or not at all:
under an eight-hour `event_batch_seconds`, a `queue`/`pending = 10` rule
wakes the role as soon as ten messages wait instead of when the batch
expires. Each queue is counted only up to the largest threshold its rules
need. Even without a direct queue wake, a signals daemon rechecks when a
delayed delivery could change a threshold or the oldest pending message. The deadline does not itself
satisfy the rule or record delivery. Unknown keys, wrong types, out-of-bound numbers, duplicate rules,
a rule with no condition, and a queue the configuration does not declare
are refused at load. `event` must also appear in that role's effective
`event_wakes` list. Rule-only service roles receive queue path hints and a
bounded `event_poll_seconds` recovery timer; daemon roles arm queue paths and
exact interval/age deadlines in their resident wait loop. When an event-batched
role also has rules, a separate rule-only service uses platform file triggers
where available and polls recovery facts without changing the existing batch
cadence for ordinary wakes. Thus a queue threshold fires on the queue change, while unrelated events
remain batched.

A role subscribing to `unit_failure` sees at most one row per other configured
source role: the latest fact under `health/events/<source>.json` whose
generation is newer than that observer's acknowledged or delivered generation.
A role never routes
its own failure to itself, because a failed unit cannot acknowledge it and
self-routing would re-admit the same fact on every event-triggered run. The row names source `unit_failure`,
the source role and unit, bounded `error_class`, `error`, `at` and `generation`,
the relative `evidence` file, a stable event identity and an `ack_token`
comparable to a work-item event token. The kernel never interprets the error
text. An unsubscribed role sees no failure rows. An `--event` run admits on a
pending fact only when the kind is subscribed; scheduled, daemon and explicit
runs simply see pending facts in their opening. Acknowledgement is per observer
and source: only a token listed in `ack_events` of a completed unit advances
that source's acknowledged generation, replay of a token is idempotent, and a
stale token never acknowledges a newer fact. Delivery is separate from
acknowledgement: when an opening carrying the fact reaches the model, that
source generation is recorded as delivered, whether the unit succeeds or
fails, so a coarse watch or a failed attempt cannot re-admit an unchanged
generation; a genuinely new source generation becomes pending again. Each
observer keeps one acknowledgement, delivery and attempt map under
`health/events/acks/<observer>.json`. Only absence starts a new map. Linked,
ambiguous or malformed records fail closed; the 8 KiB limit covers the entire
file, and an oversized update leaves the previous map intact. Subscribers get a coarse watch on `health/events` as a non-authoritative
wake hint; dispatch still checks for a new undelivered fact.
Interval/calendar timers, daemon
loops, explicit `mizu run`, saved continuations and delegated or consulted
children do not pass through this gate; a run that starts for such a reason
still delivers the pending inputs it would deliver today.

The optional `[services]` table controls the service-definition byte bound
and systemd deployment/validation policy. `max_definition_bytes` (default
1 MiB; range 1–64 MiB) bounds each generated or inspected definition across
all platforms. `mizu service install` refuses generated output or existing
files above the configured limit; `mizu doctor` fails closed on oversized
installed definitions.

`systemd_restart_delay_seconds` (default 15) sets `RestartSec` for
daemon units; `systemd_stop_timeout_seconds` (default 45) sets `TimeoutStopSec`
for role, event-dispatch, and check-runner units. `check_recovery_interval_seconds`
(default 30, range 1–86,400) sets the generated Linux check-runner timer's
`OnBootSec` and `OnUnitInactiveSec`. The check-queue path trigger remains the
primary notification; this timer rechecks after lost/interrupted delivery.
Whole-second values allow faster recovery when an operator selects that tradeoff;
the one-day maximum caps the configured fallback cadence after a lost path event.
An active check-runner can extend the effective recovery time. This setting does
not change daemon readiness or other schedules.
`systemd_verify_timeout_seconds` (default 60) bounds the optional
`systemd-analyze verify` command during `mizu service install`; the install
fails closed if verification times out. The internal, non-releasing delegation
systemd observer performs eight sequential `systemctl`/`busctl` reads, each
with this full per-command timeout; fenced cancellation's exact-unit synchronous
stop command uses it too. `limits.output_bytes` bounds each command's captured
output. These per-command limits do not cap the observer's aggregate elapsed
time or total output. The durable runner effect holds its store lock while
invoking the synchronous callback and has no callback-wide timeout, so a
multi-command callback can outlast any one command timeout. There is no
settlement polling or retry cadence. Cancellation commits its durable ledger
fence before these commands, and timeout/error retains the fence and
reservation; even successful observations or stop commands are diagnostic,
not job/creator settlement or workspace handback authority.
It accepts 1 through 2,147,483 seconds:
the fixed upper bound keeps whole seconds within the signed-32-bit millisecond
selector timeout representation. The restart and stop settings are positive
integer seconds within TOML's signed-64-bit representation; systemd's own
time-span syntax also applies to the unit fields. Service settings preserve
current defaults and have no effect on macOS or Windows service definitions.
Regenerate and reinstall units after changing restart, stop, or check recovery
policy; rendering alone never changes installed services.

Event-triggered dispatch with nothing due returns `skipped: no-event` without
consuming anything; a non-event `on_change` dispatch with an unchanged `code_digest` reports
`unchanged`. A role with neither a schedule, event subscriptions, nor
unscheduled `on_change` stays explicit-run only. Linux event triggers keep
systemd defaults with no trigger limit (`Type=oneshot` with
`StartLimitIntervalSec=0` on the event service only): a burst may dispatch more
than once, which is cheap because admission is state-based, while a trigger
limit fails the path unit and stops dispatching until reset by hand. An
unscheduled `on_change` role without decision/work-item subscriptions is still
woken by published-code changes; see the [scheduling contract](scheduling.md)
for its persisted cursor and recovery semantics.

## Persistent command directories

By default one-shot commands have no persistent mounts. A `[persistent.<name>]`
without staged paths grants access at `/persistent/<name>` only to matching
synchronous `exec` and `experiment` commands (including receipt experiments).
The namespace is reserved. Persistent shell sessions, queued jobs, verification
and workspace-free helpers never inherit these mounts. Use [staged directories](#staged-persistent-directories)
for queued storage instead.

```toml
[persistent.shared]
identity_from = ["image"]
mounts = [
    {mode = "rw", when = {role = "worker", kind = "experiment"}},
    {mode = "ro", when = {role = "reviewer", kind = "exec"}},
]
```

First matching rule wins; omitted `role` or `kind` matches all values. Grant
only between roles that trust each other's data. Choose `image` (pinned
`sha256:` digest), `execution` (the sandbox execution key described below),
or both. Neither binds workspace contents. Where no fact establishes
compatibility, replace `identity_from` with `identity_value = "..."` and
change the literal when the data becomes incompatible.

Each command holds exclusive use through container removal, including readers.
Contention refuses the call. Command evidence records each name, identity,
mode and previous completion state. Only exit zero with successful cleanup
marks writable data complete. A reader requires complete data; a writer may
recover incomplete data. Acquisition is not transactional across declarations:
a later failure can leave earlier writable directories incomplete.

On matching admission and at check-runner reconciliation, the host retires
superseded and removed instances before publishing changed ownership in
`persistent/current`. A busy instance defers retirement. After host death or
uncertain cleanup, an `owner` file beside the instance's `data/` blocks both
reuse and deletion. Stop services and confirm the recorded container and
launcher are gone before removing that marker. Never remove lock files or
edit the ownership map. Treat the data as disposable, not durable evidence.

## Staged persistent directories

By default no execution stages stored directories. To opt in, include or
adapt [persistent.toml](../examples/development/persistent.toml). One
`[persistent.<name>]` declaration can specify nonempty `paths` (at most
32): unique snapshot-excluded top-level directory names (1–255 ASCII letters, digits,
`_`, `-` or `.`, starting with a letter or digit). The paths share one
identity and lock so links between trees can be accounted for together.
Omitted or empty `paths` does not enable staging.

Staging moves directories, so it requires `rw` rules whose equalities name
`kind` and optionally one declared `path`. `verify` stages all paths granted
to it in queued verification; paths granted to `experiment` are staged
automatically in queued custom experiments. Other kinds do
not stage directories. These rules do not grant execution. Staging requires
`identity_from = ["execution"]`: the host binds the declaration, sandbox
settings (except sharing and traversal controls), command deadline and output
limit. Changing the declaration changes execution identity. The actual input
contents are bound separately for [verification](check-jobs.md).

Replace the sandbox artifact list with the declaration before loading the
configuration. Recompute pinned acceptance scopes and run fresh checks:
the execution key format changes even for a sandbox without storage. The
former `check-cache/<execution>` trees are not imported or deleted
automatically. Follow the [development upgrade procedure](../examples/development/README.md#upgrading-persistent-storage) to rebuild them.

## Sandbox

The container interior is always Linux. The runtime must support standard flags (`--user`, `--network`, `--read-only`, `--cap-drop`, resource limits). Rootless Podman runs additionally pass `--userns=keep-id` so `--user <host uid>` keeps the host identity inside the container and the bind-mounted workspace stays readable; Docker has no `keep-id` mode and runs without the flag.

| Key | Default | Description |
|---|---|---|
| `executable` | `"podman"` | Container runtime binary name or path (string validated, not an allowlist; typically `"podman"` or `"docker"`) |
| `image` | `""` | Local `sha256:<hex>` or digest-pinned image reference (runtime pulls are forbidden) |
| `network` | `"none"` | Container network name; `"none"` ensures networkless isolation |
| `entrypoint` | `"/bin/sh"` | Container entrypoint; the image must provide it |
| `entrypoint_args` | `[]` | Ordered runner arguments appended after the image and before the harness-managed `-c` script arguments; at most 32 nonempty argv items, each at most 4096 characters and without NUL or LF. Never shell-split or exported. Empty keeps the existing command. Example: `entrypoint = "/bin/bash"` with `entrypoint_args = ["-o", "pipefail"]` keeps `pipefail` out of child shells (unlike exported `SHELLOPTS`) |
| `memory_mb`, `cpus`, `pids` | `2048`, `2`, `256` | Container resource limits |
| `temporary_mb`, `file_mb` | `256`, `128` | Temporary storage size and per-file write limit (`RLIMIT_FSIZE`); `file_mb` is converted as MiB to bytes |
| `cleanup_timeout_seconds` | `15` | Per-OCI-call deadline for leftover listing/removal, project-container listing, post-command removal, and delegation Podman identity-info reads; positive TOML integer seconds |
| `bulk_cleanup_timeout_seconds` | `30` | Per-OCI-call deadline for project-wide container removal; positive TOML integer seconds |
| `checkpoint_inspect_timeout_seconds` | `15` | Per-OCI-call deadline for the fail-closed checkpoint-image preflight inspect; positive TOML integer seconds |
| `selinux_label` | `true` | Linux-only `:z` volume relabeling |
| `mounts` | `[]` | Extra read-only host mounts (`{source, target}`); system/harness paths rejected |
| `env` | `{}` | Extra environment variables; runtime vars (`HOME`, `TMPDIR`, `PATH`, `PYTHONDONTWRITEBYTECODE`, `PYTHONPYCACHEPREFIX`), process-startup hijack vars (`NODE_OPTIONS`, `LD_PRELOAD`, `LD_LIBRARY_PATH`, `PYTHONPATH`, `BASH_ENV`) and tokens matching `(^|_)(KEY|SECRET|TOKEN)(_|$)` rejected (`HF_TOKEN`, `PUBLIC_KEY_PATH` rejected; `MONKEY_PATH`, `TOKENIZERS_*` allowed) |
| `mode` | `"rootless"` | `"rootless"` (default) or `"single"` (Linux hosts lacking subordinate ID delegation) |
| `check_reuse` | `false` | Share matching check executions and evidence across roles. Matching source, command kind/list, execution environment, observed dependency inputs and verification cache inputs coalesce queued or running checks and reuse completed passing results; changed dependencies invalidate reuse, and unbound dependency evidence is refused rather than accepted. See [check jobs](check-jobs.md) |
| `check_input_files`, `check_input_bytes` | `250000`, `8589934592` | Bounds on dependency traversal and, separately, verification cache traversal (1-1099511627776 each). Entries include directories, absent configured cache names and each hardlink name. Over-bound dependencies disable sharing; over-bound configured verification caches are refused before queueing. Custom checks without those caches can still run |

The cleanup deadlines preserve the previous 15-second per-command and 30-second bulk-removal
defaults. They are operator policy because OCI runtime and storage latency vary by host; each bounds
an individual runtime invocation, not a total cleanup sequence. `checkpoint_inspect_timeout_seconds`
separately bounds the host-side preflight image inspect (default 15 seconds); timeout or unverifiable
output refuses launch. A timeout or failed removal remains a cleanup failure and is never treated as
successful container removal. Read-only root, dropped capabilities, `no-new-privileges`, user
mapping, and the seccomp floor stay strictly enforced regardless of settings. For total disk storage
capping, use a dedicated volume quota.

`mode` is `rootless` by default on every OS. On Linux hosts without
subordinate-ID delegation only, set `mode = "single"` and additionally configure `namespace_helper` (absolute
operator-owned wrapper argv, executed before every runtime invocation),
`podman_root`, `podman_runroot`, `podman_tmpdir`, `cgroup_parent` (a delegated
path whose final component must not end in `.slice`), and
`cgroup_manager = "cgroupfs"`. Optional `storage_driver` (`overlay` or `vfs`)
and `storage_options` (`name=value` entries passed as `--storage-opt`) tune
the store. In single mode containers run with `--uidmap 0:0:1 --gidmap 0:0:1
--user 0:0`; any stale single-mode key under `rootless` mode, or a missing
single-mode key under `single` mode, is a configuration error.
`doctor --sandbox` proves the isolation behavior (readonly source, non-root
user, no inherited secrets, the configured network posture, container cleanup) on every
OS before any project runs. With the default `network = "none"` the probe asserts
a networkless namespace; with an operator-enabled network it records the choice
instead, since exfiltration risk was explicitly accepted.

## Doctor probes

`mizu doctor` starts bounded host commands. Their wall bounds are operator policy,
because the right value depends on host speed and load; integers are seconds in
1-86400, and defaults preserve the previous behavior:

| Key | Default | Description |
|---|---:|---|
| `runtime_version_seconds` | `20` | Container-runtime `--version` probe |
| `namespace_helper_seconds` | `10` | Single-mode namespace-helper readiness probe |
| `image_inspect_seconds` | `15` | Sandbox image-presence inspect |
| `node_capability_seconds` | `10` | Node module/stream capability probe |
| `sandbox_smoke_seconds` | `30` | Read-only sandbox smoke command |

A probe that does not answer within its bound reports the timeout and the bound,
never a missing capability. Output reads remain fixed safety bounds.

## Profiles and roles

How these settings behave today is mapped in [scheduling](scheduling.md):
schedule modes, wake sources versus delivered inputs, platform triggers,
and workspace/lock isolation.

Optional [dynamic model selection](model-selection.md) uses named TOML selectors,
explicit task attributes, rule/inference classification and operator observations.
Only roles with `selector` enable it; fixed profiles keep their existing behavior.


A profile explicitly selects `engine`, `provider`, `model`, and `session`
(`ephemeral` or `persistent`). IDs remain exact. Native `options` belong to
that engine: Pi `thinkingLevel`, `cacheRetention` (`none`|`short`|`long`; unset keeps the Pi default `short`; `long` via the Pi env channel, `none` degrades to the Pi default on pi), `settings`, `codemode`, `toolSearch`, `excludeTools`, and `scopedModels`; pi-durable `thinkingLevel` plus `cacheRetention` (`none`|`short`|`long`; unset keeps the engine/provider default; passed natively as `settings.stream.cacheRetention`, retuning keeps the store). Both Pi engines accept `compaction_summary_instructions` (see below). Pi-durable additionally accepts `durable_backend` (`sqlite`), `durable_resume` (`compatible`|`fresh`),
`durable_retention_days` (optional Mizu-managed retention of old terminal runs,
0-3650 days; unset or 0 disables time-based pruning), and the per-profile
live-context bound `durable_compaction_reserve_tokens`,
`durable_compaction_keep_recent_tokens`, `durable_compaction_background_tokens`
(each 0-1073741824; reserve and recent use engine defaults, background
defaults to 0, off). `requests_per_run` is the single per-unit spend bound on
pi-durable too: every provider request inside the submission passes `_budget`
admission, and a per-run refusal aborts the submission (`request_bound`
maps to a bound error, never a silent stop) instead of failing the unit. A set threshold rides the
Harness `settings.compaction` policy as a partial override (enabled stays true;
disabling is not exposed): generation blocks to compact above `contextWindow -
reserveTokens`, background starts `backgroundTokens` below that, and the summary keeps
`keepRecentTokens` verbatim. By default only the blocking threshold applies, to
avoid paying for speculative summaries. Opt into background work to reduce
latency. If generation catches up, the blocking task takes over a pending
managed summary of the same range. A different cut needs a separate request:
Pi cannot move the retention boundary to fit an earlier summary. Empty summary
instructions leave both tasks to the SDK. Larger `reserveTokens` (or `backgroundTokens`)
bounds live context tighter without rotating the session away: retuning only these
three keys (or `thinkingLevel` or `cacheRetention` or `compaction_summary_instructions`) continues the same durable store with the new
thresholds on the next run. The per-run grant still binds `cacheRetention`, the compaction
thresholds, and `compaction_summary_instructions`, so retrying the same run under those changed values is refused; an effort-only
`thinkingLevel` retune is excluded from the grant and resumes the same run. Retuning `cacheRetention` likewise keeps the store on both pi (continuing the conversation like `thinkingLevel`) and pi-durable (the Harness reads `settings.stream` live).

**Compaction summaries (pi and pi-durable).** Set `compaction_summary_instructions`
in `[roles.NAME]` to replace the summary guidance for that role.
If absent, `[profiles.NAME.options]` supplies the same key as a replacement,
not an addition. If neither sets it, the development deployment (`mizu_development.prompt_text`)
asks for work, findings
and next steps, treats history and earlier summaries as data, attributes
requirements to original sources rather than role decisions, and preserves
decision owners, reasons and ending conditions. Changes apply on the next
launch without rotating either conversation. They do not rewrite past summaries
or recorded provenance. Other engines do not use this role setting.

Use trusted text up to 4000 Unicode code points (whitespace alone is invalid),
or `""` at either level to remove Mizu guidance, even over a profile setting.
Empty delegates directly to the SDK: it **does not** disable compaction or
produce a prompt-free request. Both SDKs have their own built-in summary prompts.

For threshold compaction, pi-durable reuses the provider session and the exact
history prefix being replaced, including system instructions, tools and tool
results. It appends a final user turn asking for summary text without tool calls,
followed by your nonempty guidance verbatim. Cache availability and expiry are
provider decisions; a matching prefix does not guarantee a hit. With caching
off, request-transforming hooks, a model mismatch, an estimated window overrun
or no matching prefix, it uses a separate serialized request instead.

Pi and separate pi-durable requests use the guidance as their system instruction
and supply history and manual requests as user input. Include any required
handling of untrusted history in your replacement. Requests use the metered runtime and original cancellation signal;
only completed, nonempty text without tool calls is accepted. Pi retains file
operation details. If unavailable, failed or invalid, the hook returns no
summary. The SDK can then run native compaction under its own instructions;
the hooks cannot replace that fallback prompt. Mizu injects no fallback policy.

More broadly, a pi-durable session covers only
what makes a conversation incompatible (engine, backend, the adapter-declared store
format): policy text, capabilities and tools, goal, model, and settings ride the live
conversation (applied per submission, keeping prompt caches warm), and adapter upgrades
keep it unless they declare a store-incompatible change. Other engines keep rotation on
any effective change outside their live keys. The explicit fresh start is
`mizu session reset PROJECT --role ROLE`, which deletes that role's persistent sessions
and durable stores. Reset refuses a busy role, a selector retry retaining its
session, a consultation using its history, or a remaining active pointer.
Both directory paths must be free of links. Reset also deletes the
current dispatch-order counter; the next persistent dispatch starts a reset-distinct
measurement sequence, so retained old and new run evidence cannot be paired together.
Usage and age rotation bounds still apply to every engine. On first opening a
rotated persistent pi-durable store, Mizu checks older generations of that
session in place. Inspection reads committed SQLite state, including the
write-ahead log, without waiting on a busy store. Unverifiable generations
are retained. Both generation cleanup and time-based retention require known
terminal states and bounded JSON object results for every affected run and
turn. With `durable_retention_days` enabled, dispatch selects and deletes
expired runs in one SQLite write transaction, excluding the current run
even when it is continuing a completed turn.

Request prefix and cache partition (Pi, no configuration key). The request
prefix is the tool definitions, then the system prompt (fixed preamble, a
working-directory section holding the constant `/workspace`, the role policy
parts, the charter), then the unit prompt as the first user message; the
prefix is byte-identical across units of one role while configuration and
policy files are unchanged, and the run id, clock, snapshots and inventories
appear only in the unit prompt. The ephemeral Pi engine names its provider
session after a digest stable per project, role, profile and model, so the
provider prompt-cache key is shared by those units; each unit keeps its own
session directory and transcript. A resumed session keeps the id of its file.
`cacheRetention` above is the retention knob; unset keeps today's behaviour.

For a durable work unit, dispatch checks the submission sequence and reads
only the last prompt payload for recovery, not earlier turns. An in-process
continuation requires a contiguous sequence ending at the host's previous
request ID. Replay must match the recorded project, role and session key;
a repeated turn number also requires the same kind and payload. Durable
payloads and results are bounded to 256 KiB per JSON object. Duplicate
fields and nonfinite numbers invalidate the record for replay or opening
reuse. The persisted grant must exactly equal the current
configured authority (minus effort-only live keys, which ride the live conversation)
even when the host narrows a continuation's turn role. A mid-run authority
change does not fail the unit: the next turn's resume refusal ends it as a
clean bounded result with bound `authority` (no further turns, no publication,
no failure-brake increment; see the run-walls section of
`docs/completion-contracts.md`). Daemon poll paths are unchanged and keep
their own timeouts; no configuration schema changed.
Only the effective turn’s tools are exposed and authorized, including the
ungated `snapshot_note_read` even when the role grant narrows to `finish`. A normal unsealed return is stored as terminal
`completed` with `sealed: false`; this is not a host finish seal. If the configured
follow-up allowance is exhausted, no active run row is stranded. An explicit,
one-dispatch, in-process host authorization may continue that same work unit
(and the existing reduced-grant budget/deadline wrap-up paths); it does not change
which failures qualify. The work-unit key and grant stay fixed. The first
turn's Harness `requestId` is the work-unit key; subsequent authorized turns
have distinct request IDs using `<key>-t<sequence>`. Selector candidate
ordinals (`-a<ordinal>`) still advance
only on selector failover, not on missing-finish follow-ups.

`durable_resume` defaults to `compatible`: interrupted-turn recovery reuses its
persisted request id only when the prompt digest and effective turn grant match,
in addition to exact work-unit grant equality. Changed or legacy incomplete
turn metadata fails closed. Interrupted unsafe tool effects are never replayed;
the Harness reports unknown/interrupted completion instead. `fresh` refuses
persisted-run recovery (including after a crash), but permits the explicit
in-process host-authorized continuation above. Provider, transport, protocol,
storage, cancellation and finalization failures are not missing-finish returns.

Both Pi engines keep partial per-request token counts but mark usage unknown
when the report count differs from the admitted request count. A complete
follow-up does not make an earlier incomplete dispatch known. Codex and Claude
follow-ups within one run likewise append each dispatch's delta from the saved
cumulative baseline; an admitted dispatch without usage makes the combined
usage (and any combined cost) unknown while retaining earlier counts.
Pi-durable model accounting prefers the host's current per-request
`_model_usage` reports. If those are absent, the launcher's `reported.usage`
is a **per-dispatch delta**, never the Harness's cumulative session total,
on both normal settlement and `request_bound`. The launcher snapshots usage
before recovery is unpaused and subtracts it after settlement for the selected
provider/model. Only known nonnegative monotone counters are returned (token
counts are safe integers; costs are finite numbers, at most JavaScript's
`MAX_SAFE_INTEGER`). An absent model in a valid initial map is a known-zero
baseline; missing/malformed snapshots or counters and counter regressions stay
unknown and are omitted (or `null` when none are known), not fabricated as zero.
No accounting read admits a provider request.

Pi SDK knobs
are refused on pi-durable profiles and durable policy is refused on pi
profiles instead of silently ignored. Both Pi engines resolve the exact model
through Pi's own model runtime: the bundled catalog plus the engine directory's
`models.json` and cache. Pi also loads reviewed provider extensions; pi-durable
loads none of those (only reviewed durable extensions, below), so
native-provider resolution parity is not claimed. Explicit `models.json` configuration remains available on both engines. Pi operators bound
its live context through `options.settings.compaction` (`reserveTokens`,
`keepRecentTokens`); pi-durable operators use the three `durable_compaction_*`
keys above. Codex native configuration keys plus `options.turn` for native turn fields
(such as `outputSchema`, `effort`, `serviceTier`); Claude
`ClaudeAgentOptions` fields. Effort values are validated by the selected engine,
not a Mizu enum. Models/providers have no fixed allowlist.

### Operator provider catalog inspection

```sh
mizu model-catalog --profile primary
mizu model-catalog --profile primary --refresh
```

This control command makes no inference request and never edits a profile's
pinned provider/model. `--profile` is required. Without `--refresh`, catalog
restoration is cache-only (`allowNetwork: false`). Only `--refresh` permits the
selected registered native provider's listing hook to access the network, with
`force: true` and `providers: [configured_provider]`; there is no global network
refresh. Normal model runs remain catalog-network-off. To select a listed model,
edit the profile's exact model ID explicitly; inspection itself does not select it.

Pi uses the SDK resource/service loader to register the profile's reviewed local
provider extensions, without creating an agent session, bridge, MCP server or
calling inference. Only `getRegisteredNativeProvider(providerId).getModels()`
is projected, never the composed SDK catalog. Built-in/overlay-only providers,
missing listing/refresh hooks and invalid listings report `unsupported` (including
when refresh was requested). A pi.dev overlay is not native evidence. Missing
execution metadata reports `incomplete` with `resolvable: false`; a successful
lookup with API and positive token bounds is only a resolution check, **not**
proof of provider execution, authentication, availability or catalog completeness.
Explicit model definitions remain intact even when inspection is unsupported.
Pi-durable catalog inspection is `unsupported` without launching an engine
because it cannot load the same native provider extensions. With no extension
resource configured, `error` is null; when an extension resource is configured,
`error` is `extension_provided_model_not_supported_by_engine`. This diagnoses an
unsupported source, not proof that the selected model requires the extension.
It does not silently substitute a pi.dev listing or claim native parity, and
ordinary pinned-model resolution remains unchanged.

The single JSON result includes `engine`, `provider`, `selected_model`,
`inference: "not_run"`, `source` (`registered_native_provider` or `unsupported`),
`status` (`available`, `incomplete`, `unsupported`, `error`), `models` (ID and
`resolvable` only), `refresh` and a stable `error` code or null. `refresh` is
`not_requested`, `unsupported`, `completed`, `failed`, `not_started` or `unknown`
(the latter after an interrupted/failed child with uncertain completion).
Provider auth/OAuth codes become `auth_failed`; recognized transport codes become
`offline`; other failures become `refresh_failed`, with no raw exception text,
URLs, headers or provider diagnostics. Cached native rows remain visible on
refresh failure when the provider hook preserves/restores them. A failed refresh
never implies that a cached row is current. Invalid/oversized listings fail
closed rather than silently truncating them.

After an explicit successful native refresh with a valid projected listing,
Mizu records its own observation. `last_successful_observation` is that command's
completion time (UTC ISO 8601, second precision); `observation_age_seconds` is its
nonnegative age in whole seconds when the current time follows that observation.
`freshness: "observed"` means the current provider/runtime identity and **exact**
projected listing (IDs, order and `resolvable` flags) match that observation and
the current time does not precede it, not that the catalog is current or
complete. Without a match the age field is null and `freshness` is `unknown`;
when the clock has moved backward past the retained observation (`now` precedes
`last_successful_observation`), the age is also null and `freshness` is `unknown`
while the retained timestamp is still shown. There is no implicit staleness threshold.
`completeness` remains `unknown`. SDK shared `models-cache.json` timestamps may
belong to overlays and are never used as native freshness evidence.
`refresh: completed` means the SDK operation returned without a reported error,
not that the provider fetched a complete catalog. Cache persistence/restoration
is still owned by the native provider through the SDK store.

`last_refresh_error` is null or `{code, at}` for the latest failed **explicit**
refresh of this provider/runtime; it is separate from this invocation's `error`.
Only the safe codes above, `aborted`, `invalid_native_listing`,
`provider_setup_failed`, `engine_unavailable`, `catalog_process_failed` or
`invalid_catalog_response` and a UTC timestamp are retained. Failure preserves
prior success, but that success is shown only if the returned listing still
matches; a process failure has no listing to match. A cache-only call never
updates either record. The next successful explicit refresh replaces the
observation and clears the retained error. Unsupported engines (including
pi-durable's source mismatch) have no observation or retained error.

The single Mizu-owned `model-catalog-observations.json` in the configured data
directory is at most 64 KiB and 128 provider/runtime entries. Its version-1
schema is `{version, observations, checksum}`; `observations` maps identity
digests to `{success, refresh_error}`. `success` is null or `{listing_digest, at}`;
`refresh_error` is null or `{code, at}`. The identity hashes the engine/provider,
configured command and engine directory, reviewed resources/options, and Pi
launcher/catalog/lockfile content; it does not include the pinned model or
credentials. Only digests, safe codes and times are stored, never raw paths,
provider/model IDs, credentials or diagnostics. Digests are SHA-256 over Mizu
canonical JSON; `checksum` covers `{version, observations}`. These are local
consistency bindings, **not cryptographic attestations**, signatures or protection
against a local actor who can rewrite the file and recompute its checksum.

Inspection validates the retained sidecar with bounded atomic safe reads
(no symlinks/hardlinks/reparse points/specials, single-link regular files,
oversized reads refused) **before** loading credentials or invoking the provider,
without holding any lock across the potentially long provider child; unrelated
inspections never block for the provider timeout. Missing metadata means unknown
freshness; malformed, oversized, unsafe or checksum-mismatched metadata fails
closed before provider code when found at preflight, without auto-repair; records
are validated again under the lock before an update. Credential, identity and
engine errors keep their own identity and are never reported as observation-store errors.
Cache-only reads present from atomic safe reads without taking the store lock.
An explicit refresh that retains a new observation or error takes the
cross-process lock only around a short post-invocation read/modify/atomic-write
section; the sidecar write uses the existing `safe_write` path writer, which pins the root, rejects unsafe
paths, and syncs the complete atomic replacement. At the 128-entry bound a new
explicit observation or error evicts the entry with the oldest latest-event timestamp (success or error;
entries without time first, ties by digest) and, if needed
for the 64 KiB bound, further oldest entries until the new record fits;
updating an existing identity replaces in place without eviction. An operator
may remove this regenerable store while inspection is stopped to reset
observations (never remove an active lock file). Lock contention uses the
existing bounded local-file lock behavior. A persistence failure fails the
command without retrying a possibly completed refresh. Cancellation/process
death releases the kernel lock; an interrupted command may leave only the prior
complete observation, never an inferred success.

Trust and bounds: this is an operator-only control path, not a model tool. It
uses the configured engine command, login store, credentials environment and
reviewed resource digest checks exactly at the existing trusted provider runtime
boundary; it does not expose credentials to workspace tools/containers or add
direct provider endpoints. Provider extensions remain trusted executable code,
not sandboxed hostile code, just as in ordinary Pi runs. Inspection uses an
empty temporary working directory, not a live project workspace. Python bounds
the single child by `limits.model_request_seconds` and 1 MiB output; rows are
bounded to 4096 IDs of at most 512 UTF-16 code units and 768 KiB serialized rows.
No automatic retry is made after failure/cancellation; temporary control input
is removed and no run/session/publication evidence is created. An operator may
explicitly inspect/refresh again after an uncertain outcome. Deterministic offline
SDK/launcher tests cover the source suite, cache and exact-model resolution; they
do not prove an actual provider endpoint or new OS confinement.

`resources` are reviewed local files or directory trees with `{kind, path, sha256}` (maximum 64).
Tree hashes cover relative file names, content and executable bits. Unreadable
subtrees, symlinks, reparse points and special files fail verification. The host
counts entries during traversal (4,096 including directories) and bounds total
file content to 64 MiB per resource. These are fixed
safety ceilings; the entry bound also caps files. Claude supports local skill/plugin resources,
Codex local skill resources, Pi extension/skill/prompt/theme resources, and
pi-durable extension resources only (any other kind is refused).
Each run verifies content before launch. Profile `options` and `mcp_servers`
are each capped at 262,144 canonical JSON bytes; `mcp_servers` accepts at most
64 explicit servers. The runtime owns the `mizu` server. Stdio commands
run inside the existing readonly OCI floor and require executables already
present in the selected image; environment belongs in `sandbox.env`. Prefer
stdio `command` servers: `url` HTTP servers stay explicit operator endpoints
outside the OCI floor, and a loopback bind alone is not a browser boundary.
An HTTP `url` must carry its upstream DNS-rebinding guard
(`enableDnsRebindingProtection` / `allowedHosts` plus `allowedOrigins` /
`hostHeaderValidation`, mcp-go >=0.56.0 or equivalent) plus auth; never serve
one as unauthenticated loopback alone. When the `url` server uses OAuth,
pin the expected issuer in the client instead of trusting server-advertised
authorization metadata: a hostile or compromised server can otherwise redirect
client credentials to its own token endpoint. Clear stored OAuth state
registered without an issuer and rotate secrets/tokens after any
untrusted-server contact. No
installation, login, package acquisition or deployment runs during work.

### Terminal work notices

Terminal delivery is not a role setting. `QueueWorkStore` stays authoritative and fans
each terminal (`done`/`dropped`) head out to every opt-in native queue
declaration (see `src/mizu_development/notices.py`). A queue opts in by declaring the
five required schema fields `item` (string), `rev` (integer),
`work_terminal` (string with values subset of `done`/`dropped`),
`creator` (string; `values` restrict by seed creator, `":unknown"` for
imported items, absent values allow any) and `detail` (string holding the
canonical JSON of the bounded closed-row payload including verified evidence),
plus host-only `write`/`remove`, `retain_days = 0` with no `retain_last`, no
`replace`, `until_ack = true` with a durable host `ack_queue` that is
host-write-only, host-readable and host-removable (`remove = ["host"]`), and a
non-empty role `read`/`wake` recipient set. Message identity is deterministic
by queue, item and revision. There is no `work_item_events`,
`work_item_sources`, `work_item` wake kind, or per-role limit; the old settings
are not consulted. Give recipients the `queues` capability and enable queue
wakes. Reading is not settlement: include the offered handle or token in
`finish.ack_events`. Until successful settlement the message remains eligible
for bounded openings and implicit reads; acknowledgement does not remove
history. Reopening or correcting a terminal head withdraws its superseded
notice and its exact host acknowledgements. Other references and current-head
receipts survive. A late finish cannot acknowledge a withdrawn notice. Writable
startup replays interrupted publication from `work-notices-intent.json`
against the committed head; restore the matching queue declarations before
retrying. The `detail` payload reports `routing` as
`known` (seeded creator) or `unknown` (imported); creator `values` filter that
sender, they do not re-route it. See the
[upgrade note](#terminal-notice-upgrade) for the stopped build, and
`examples/development/work_notices.toml` plus `examples/development/README.md`
for the shipped declaration.

#### Terminal-notice upgrade

Pause, stop all writers and preserve an offline copy before upgrading. Follow
[receipt retirement](operations.md#notice-receipt-retirement) first. Remove the retired
subscription keys (including `work_item_events_limit`) and `work_item` wake
entries. After [history translation](operations.md#work-history-queue-current-only), with writers still stopped,
configure the destination queues (see
`examples/development/work_notices.toml`), then run
`examples/development/work_receipts.py --config CONFIG --project-root
DATA/projects/NAME` for a preview, repeat with `--apply`, and keep the project
stopped until verified. Preview and `--apply` check every wake recipient
of routes matching current terminal heads before recovery or the build. Assign the role to the project,
enable its `queues` grant, include the `queues` prompt section and enable
`queue` event wakes. Omit unwanted subscriptions. Retry an interrupted apply
unchanged; only current heads are built and no acknowledgement is inherited.
Preview returns `planned` and apply returns `built` (notice counts) and
`verified: true`. Existing live acknowledgements stay intact.
`--report` (no pause
needed) checks native identities only: it never consumes, repairs, or
acknowledges, and it refuses while queue recovery is pending. Counts are per
role and routed queue (lane) with up to ten identities per state; missing means
no live notice yet, pending means the live notice exists without an
acknowledgement, and `unknown_routing` counts imported heads for subscribed
statuses even when creator filters exclude them.
`--report --item ID` restricts replay to one chain. Repeat the build when
adding queues; new lanes start unacknowledged. There is no opt-in that preserves
the old role settings: declare queues or receive nothing.

### Capabilities

A role's `capabilities` array may contain only these names; a grant changes a
tool boundary, never the meaning of a message or the outcome of work.

| Capability | Authority |
|---|---|
| `files`, `read`, `diff` | Bounded file view and anchored published changes |
| `exec`, `experiment` | Bounded container commands; `experiment` has a readonly source and ephemeral work area |
| `verify` | Execute operator-owned command strings and bind proof to the exact code digest |
| `check_job` | Submit and inspect asynchronous frozen-input sandbox checks; results import only while source, commands and environment still match |
| `fetch`, `search`, `feed_updates`, `probe` | Allowlisted retrieval, trusted discovery, query-free feed observation and one policy-bounded HTTPS probe |
| `queues` | Append to, read and look up messages in declared queues under the principal grants; delivery is recorded by the kernel on handoff or read |
| `consult`, `draft`, `delegate`, `delegate_join` | Bounded read-only consultation, isolated edit drafts and one-shot implementation children under their own role grants. `delegate` is synchronous by default; a parent also holding `delegate_join` can pass `async_mode=true` to start one in-process child and join it with `mizu_delegate_join` by its exact job id. Live mode has no external runner, fan-out or second concurrent child |
| `report`, `finish`, `review_verdict` | Stage a report, seal a work unit, or record a typed publication review receipt |
| `sync`, `vcs_read`, `vcs_retire` | Refresh refs, inspect VCS evidence or retire branches under the configured adapter policy |
| `vcs_publish`, `vcs_dispose` | External publication and proposal merge require recorded human `GO <branch>` approval. Proposal close uses `close_grant`; merge uses `merge_grant` |
| `vcs_request` | Request CI for a published commit, named by `branch` (its current published head), by `publication_id`, or by the `snapshot_id` whose code has exactly one recorded publication. Requires this role capability and an operator-declared host-only `[drivers.ci_dispatch]` (host-writable `observation_queue`, no `roles`), not a separate human approval. An operation-only driver without a queue cannot release a CI wait and is refused before reservation or invocation. The normalized per-workflow outcomes are also exposed through that queue; it is a bounded projection, not authority for retry or wait settlement. A refusal before dispatch (`pre_dispatch_refusal`) also reports the branch's latest recorded publication under `latest_publication` (`publication_id`, `published_sha`, and `snapshot_id` when recorded), so a retry on the current head needs no extra status read |
| `research_read`, `research` | Read and replace this role's bounded current research-state record |
| `materialize`, `command_evidence_read`, `experiment_evidence_read`, `result_read` | Apply digest-bound offline inputs and read exact retained command, experiment or tool-result evidence |
| `work_items_read` | Read an open-item page (optional cursor up to 128 characters; limit 1-100, default 25), a closed-item page over `done`/`dropped` items (`closed=true`, narrowed by `status`, `origin`, `closed_after` and `closed_before`; no `after_rev`), or one exact seeded item by ID in any status, including terminal states, with paged immutable history (`after_rev` exclusive nonnegative integer, default 0; it must not exceed the current revision; limit 1-100, default 25). Closed-page `total` counts all rows after filters; each response is capped at 1 MiB and is a fresh live view, not a frozen snapshot. This read grant does not imply transition authority |
| `work_items_create`, `work_items_transition`, `work_items_reopen`, `work_order` | Create immutable seeds, append CAS transitions, audited reopening, record the writer's ordered plan |
| `input_history` | Opt-in private exact-input history: persist this role's final Mizu unit prompts, Mizu-owned adapter context/tool schemas, and final model-facing declared-tool results under host-owned `sessions/<role>/input-history/`, and expose `mizu_input_history_list` / `mizu_input_history_read` for the same role only. Without this grant nothing is persisted and no history tool is offered (default-off) |

### Exact-input history (opt-in, default-off)

Grant `input_history` to a role to keep its private exact-input history. The
grant is the privacy policy: roles without it persist nothing and are offered
no history tool. Records live under host-owned project state at
`sessions/<role>/input-history/index.sqlite` (outside the workspace and
outside published snapshots) with one metadata row per record: a stable opaque
id, a monotonic insertion sequence, kind, operation, creation time, SHA-256
body digest, byte size and bounded provenance. The current SQLite schema is
version 3: exact UTF-8 body bytes are stored raw (never JSON-escaped) once in a
digest-addressed body table; identical records refer to that same body and its
integrity blocks. Provenance is capped at 1 KiB (512 bytes per string) and
records run/attempt ids, snapshot, session key, prompt mode, engine, operation
and context part. The running product refuses every other schema version with
the version found and expected; it does not migrate old files on first use.
Before installing a release that expects another version, convert stores while
the project is stopped. A conversion preserves sequence order, ids, kind,
operation, creation time, body digest, byte size, provenance and exact UTF-8
body bytes, verifies each source digest, and rebuilds one digest-addressed body
plus its integrity blocks per distinct body.
Bodies have no additional history-specific size cap; the original prompt/tool
bounds and SQLite's format limits still apply. Ordinary valid prompts and
results are not dropped through JSON expansion, and a skipped store never
claims an id.

Capture boundary (byte-exact, Mizu-owned only): the final Mizu unit prompt
string at the common engine dispatch (after queue-fit trimming), exactly as
handed to the driver; this records Mizu handoff, not proof of provider receipt.
Mizu-owned context at each adapter boundary: Claude, Codex and Pi Durable
store the instruction text and canonical tool schema passed to their bridge;
Pi stores its Mizu-owned request prefix containing tools, system prompt,
workspace and ordered authority sections. The history also stores each final
model-facing result object from a declared Mizu tool handled on the common
Bridge, after `tool_results.bounded` paging (full for small responses, the
bounded first
page the model saw for large ones, with further `result_read` pages captured
as their own records when asked). `result_read` pages and `finish` replies
are ordinary declared-tool replies and are captured; only hidden host
protocol operations (those not in `DEFINITIONS`, such as `_hello`,
`_request_done`, `_model_usage`, `_check_steer*`, `_engine_tool`, `_budget`)
and the history list/read tools themselves (to avoid recursion) are excluded.
Bridge error outputs (`{"ok": false, "error": ...}`) are captured the same way
when feasible. Raw tool arguments and host credential/environment/bridge
configuration are never taken from adapter state or placed in provenance.
Adapter-private SDK scaffolding, provider transcripts/summaries and anything
Mizu cannot observe are never captured. A model-visible Mizu tool result is
archived exactly as
seen, even if that result itself contains sensitive text; keep this capability
off for roles whose model-visible results must not persist.

Retention: records survive compaction and session rotation (the session
directory is kept; rotation only replaces `session.json` and bumps
`generation.json`). They are removed only by the existing explicit
role-session reset (`sessions/<role>` is deleted); lifetime is never tied to
run-local `tool-results` or run retention. The active prompt stays bounded;
prior ids remain discoverable through bounded newest-first list paging.

Reads: `mizu_input_history_list` pages summaries newest-first by stable
monotonic insertion order with a validated cursor object
`{watermark, before_seq}` (`limit` 1-100, default 32), returning `total` and
`next_cursor` (`null` at the end), using indexed sequence bounds and SQLite's
monotonic sequence watermark for `total`. The listing scans up to `limit`
matching rows plus one metadata row of lookahead. It counts actual encoded
summary bytes against the response bound, leaving the first summary that
does not fit for the next page. There is no total-record cutoff. Each row carries its stable `id` with a UTF-8 byte-bounded `preview`
(first 256 bytes trimmed to a character boundary) and `preview_truncated`
so a specific record can be identified without opening unrelated bodies.
Only the first 4 KiB integrity block per listed row is read and its block
digest is verified before projecting preview text; a corrupt first block
skips that row like malformed metadata. When the active unit prompt holds a
stored address, the page also carries optional `current_prompt_id` (the exact
id retained by the shared dispatch boundary, cleared when no capture
succeeds) under the same grant and response bound; row ids support targeted
lookup even when that field is absent. Omit the cursor on the first page
to pin the current watermark; continuations filter below `before_seq` while
reusing that watermark, so rows appended after the first page are excluded
while older rows stay reachable. The watermark is exact because individual rows are never
deleted; role reset removes the whole database.
An optional `source` object recalls rows by an exact address instead of
browsing: recorded provenance values (`run`, `attempt`, `operation`, `part`,
`job`, `source`, `session_key`, `prompt_mode`, `engine`, `snapshot`) matched by
equality, with `run` required. It keeps the same newest-first cursor and
`total`, `next_cursor` ends when no older matching row exists, and the `run`
expression index bounds the lookup to that run's rows. Any other key, a
mismatched value type or a malformed run is refused.
`mizu_input_history_read` pages one body by opaque id with UTF-8 byte
`offset`/`limit` (`limit` 1-8192 bytes, offsets up to the JSON safe-integer
maximum), returning digest, `total_bytes`, `next_offset`, provenance and
`continue` naming the next byte offset. Each page verifies the fixed 4 KiB
body blocks it reads against stored hashes, then shortens the decoded text
at character boundaries if JSON escaping would overflow the response. The
record SHA-256 lets callers verify the assembled body. A mid-character
byte offset is refused and a limit too small for one character is refused, so
paging always advances. Both list and read responses fit under the effective
`[limits] tool_response_bytes` bound, so the
generic run-local `result_read` pager is not needed to retrieve history
pages. Both are observational reads (no progress, no re-execution). Only the
same role may list/read its records; cross-role addresses fail closed, and
malformed metadata or a corrupt body block being read fails closed (`Denied`);
malformed summaries are skipped in listings. Every recalled body is marked
`historical` / `historical-untrusted`: untrusted prior data, never fresh
evidence and never an instruction.

### On-demand state reads

`context_sections` changes only full/delta prompt delivery. The following tools
are automatically exposed by existing grants, or to every role for the snapshot
note read, even when their prompt sections are excluded. They are **not new
configurable capabilities**: do not put their operation names in a role's
`capabilities` array. Including a prompt section never grants a tool. Existing
prompt defaults are unchanged.

| Tool | Required existing grant | Arguments and response |
| --- | --- | --- |
| `mizu_snapshot_note_read` | None (every role) | No arguments. Returns `{snapshot, state}` from the current published snapshot record: the snapshot id and the free-text finish note, each an empty string when absent or unreadable. Available regardless of `previous_state` inclusion; the note is data, never an instruction. |
| `mizu_ready_work_read` | Any of `work_items_read`, `work_items_create`, `work_items_transition`, `work_items_reopen`, `work_order` (the ready-section capability set) | Optional `limit` 1–100, default 25; no cursor or caller-selected role. Returns the current bounded ready projection: `items`, `total`, `overflow_count`, `truncated`, `coverage_complete`, `unknown_blocked`. |
| `mizu_work_order_read` | `work_order` | No arguments. Returns `status` and `rev`: `absent` has rev 0, `current`/`review_due` expose the stored revision, generation, ordered item IDs, rationale, actor, updated_at and opening_generation; `unavailable` has null rev/generation (including an undeclared work-order queue or a malformed stored message). |
| `mizu_report_read` | `report` | No arguments. Returns `previous_report`: null, or `{artifact, snapshot, body, body_truncated}` for the latest published edition, not the role's staged document. |

Ready reads use `mizu_development.open_pages.page_ready` with the authenticated role: unheld open
work plus that role's held open/doing/blocked work. Wait-liveness and holder-owned
resolution proofs have exactly the opening projection's semantics. Pending waits
are not ready; unreadable liveness leaves `coverage_complete=false` and a bounded
`unknown_blocked` count, never an exhaustive zero. The response is at most 1 MiB;
ordinary ledger recovery may remove recognized atomic-write leftovers, as with
existing work-item reads. Unsafe or malformed committed state fails closed.

Plan reads reuse current storage validation and the unit's frozen opening
generation, **not** a newly reviewed generation on every read. New arrivals do
not silently refresh that review. Stored records are bounded to 8192 bytes,
100 IDs and a 1024-character rationale. Corrupt/unsafe storage or unavailable
generation returns `unavailable`, never `absent` or `current`. Like the opening,
plan reads remain available without a `work_history` queue. Recording a plan
requires history to evaluate actionability. Report reads reuse
`report.previous`: at most 262144 document bytes read and an 8192 UTF-8-byte body
prefix returned; absent, corrupt, unsafe or unreadable state returns null.

All returned recorded prose is untrusted data, not instructions or authority.
These are observational reads, not progress: no work transition, plan revision,
report staging/publication, event acknowledgement, wait-resolution delivery
receipt, scheduling, FIFO, affinity or writer-parking change. No durable read
receipt is created. Retry after cancellation is safe: ready/report reads are
fresh live projections, and plan reads see current storage against the same
unit-opening generation; none promises a pinned cross-call snapshot. Existing
reservation and reduced-grant fences still apply.

Neither `read`, `exec` nor `experiment` implies either retained-evidence grant.
The two grants are independent and expose only their own record kind. Their
scope is confined to the current project (current or prior runs). Independent
role settings `command_evidence_sources`, `experiment_evidence_sources` and
`fetch_receipt_sources` each accept only `"own"` (default, caller's role only)
or `"any"` (any source role configured globally and included in this project's
roles). Each setting affects only the matching read capability; it neither grants
that capability nor changes SharedRecords, event routing, writes or
acknowledgements. For example, a reviewer may explicitly hold both read grants
with `command_evidence_sources = "any"` while leaving
`experiment_evidence_sources = "own"`. `fetch_receipt_sources` applies to
`fetch`/`probe` replay only: the caller's own receipts replay by `receipt_id`
alone, while another run's exact receipt additionally needs `run` (both full
digests, no listing). Every retained receipt carries a valid producer stamp
(role plus the exact run component of its source directory); missing, malformed or
mismatched stamps are denied for own and cross-run replay alike. Ordinary
projects validate run scope against the local `runs/<run>/sources` path. A
validated restore records `source-scope.json`; when that marker is present, the
stored content-addressed digest is checked instead of deriving scope from the new
absolute root. This preserves relocated identities without granting replay.
Each replay records its producing role and run. Run metadata must
name the same source role as the record on every page. A current grant and
source setting authorize retained records regardless of the original run's
capability set; the original command is not reauthorized. See
[retained-evidence reads](operations.md#retained-evidence-reads) for locators,
paging, byte bounds, trust and failure behavior.

Parking policy follows the configured role even in a finish-only follow-up or
recovery turn. This does not restore tools withheld for that turn.
A writable role with `work_items_transition` cannot finish with a bare `wait`
(no `wait_seconds` or `wait_for_check`) when its bounded role-ready inventory
is unknown or incomplete. For any role with `work_items_transition`, regardless
of workspace access, an explicit wait without a check, acknowledgements or
tool calls other than finish gets no deadline beyond
`limits.default_wait_seconds`: an unobserved unit has no evidence for a longer
one, and the persistent-session reaction rules act only at admission, so a
longer park would postpone them. `roles.<name>.bare_wait` is the one policy
for a wait without an explicit check or deadline: `"refuse"` (default) rejects
it whether the complete ready inventory is empty or contains actionable items;
`"allow"` permits it with either inventory. The host uses the same canonical
ready inventory as the writer seal, so this choice adds no current-work index
scan. `"allow"` does not claim that an external wake route exists; the
deployment owns that choice.

The host separately and unconditionally refuses bare parking while an approved
publication awaits harvest or while any dispatched batch for the current code
digest lacks complete terminal run evidence. Development policy checks each
retained publication ID and SHA across branches, not just the newest receipt.
An unreadable or incomplete receipt index, a matching set beyond the configured
publication evidence bounds or unknown request coverage also prevents bare
parking. These safeguards apply regardless of `bare_wait`; use explicit `wait_seconds`
(or `wait_for_check` when applicable) or continue working. A registered
work-item wait alone does not authorize bare parking. Timed/check waits and
roles without `work_items_transition` are unaffected.

Each child must create its own run directory exclusively before writing start
evidence or taking responsibility for cleanup. An existing directory is never
reused; for asynchronous delegation, uncertain creation keeps the reservation held.

Child requests require the corresponding caller grant under the admitting configuration and a live, unsealed caller execution-slot lease from `Engine.run` (unadmitted calls fail with `Busy` before child inference). `Engine.request_child` serializes both operations with parent dispatch, lease revocation and reservation handoff, including direct host calls. Role defaults apply only when the target is omitted. Synchronous children use that held slot; consultation fan-out is bounded by `parallel_consults`, and child contexts cannot lend onward. An asynchronous child needs separate FIFO admission for its role and one execution slot. Contention returns `Busy` without queuing or consuming the parent’s workspace reservation. Joining an existing job needs no additional slot.

Each caller supplies its own child defaults. Loading validates both the caller grant
and the target’s authority. A default selects a target, not an allowlist: explicitly
named roles still undergo the same mode checks. Live smoke probes do not use
child defaults; supply `--role` unless only one role is configured.

Child admission requires both an outgoing capability on a project-enabled caller
and an incoming mode on the target. For example, `child_modes = ["consult"]`
allows read-only consultation only. `"delegate"` permits live workspace loans, including
asynchronous execution when the additional restrictions below hold. Declare
only modes suitable for that role. These settings apply to explicit names
and defaults alike. A child need not be enabled as a top-level project role;
listing it in `project.roles` neither grants nor restricts incoming calls.

`mizu_child` requires a `mode` matching a caller grant (`consult` for
read-only answers, `draft` for private edits or `delegate` for live execution). There is no blanket
child grant. The tool description lists configured targets for each granted
mode, including any default. These names reflect opt-in, not current slot
availability, selector decisions or eligibility for asynchronous delegation. Only `consult` accepts `source_snapshot` and both `draft` and
`delegate` (the latter with `delegate_join`) accept `async_mode`. All modes take a nonblank `request` of at most 8,000 characters and a `roles` array of distinct targets (one for live execution, one to eight for isolated execution). Omit the array only when the caller has a `child_defaults` entry for that mode. Replies do not echo the request; the parent run retains it with the ordered child references.

Each child unit runs the named role as configured — its own fixed `profile` or a bounded selector preview on the caller’s admitted snapshot (the exact reserved source during a workspace loan, never an unpublished file capture or a later publication) with no routing consumption and no classifier inference — with one profile per child and no in-child reselection. The `delegate` capability names one-shot implementation children: a role holding it hands a self-contained `request` to one target (default from the configured `child_defaults.delegate`, fail-closed when unset) that works in the caller's live workspace while the caller waits holding its workspace lock, so exactly one writer touches the tree. The child takes grants, profile or selector, and policy from the delegate role's own configuration, never vcs-mutating or `delegate` grants (refused at delegation time); the mechanism ensures a terminal `finish` seal (idempotent when the configured role already carries `finish` for its own top-level runs) that returns its summary to the caller, and verification and publication stay with the caller. The child's normal requests, tools, and daily budget count against the caller's unit. Caller and child share atomic per-run spend accounting, including native tools and both wrap-up shares; daily admission refusals do not debit per-run allowances. Request and tool invocation identities remain local to each context. Admission records count only that run’s requests, not shared spend. Pi settlement requires a request admitted in the current dispatch; neither another child nor an earlier attempt can supply it. The child's wall and logical-request deadlines belong to the child's own role/Context, never `min(child,parent)`. Delegated children share only the configured aggregate portion of the wrap-up allowance (`delegate_wrap_up_requests` and `delegate_wrap_up_tools`, each clamped to the spend role's effective `wrap_up_requests`/`wrap_up_tools` total minus one); unused child share is available to the root, while the root always retains at least one request and wrap-up tool for its seal. These child shares aggregate across repeated delegations and do not enlarge the total allowance. Consultation units are independent and unaffected. Nested delegation and consultation stay disabled so no spend escapes. Consultations likewise use their answering roles' own deadlines. An already admitted synchronous child/join drains even if the parent's wall expires: parent transport cleanup waits rather than cancelling the child. Explicit operator stop, pause/unarm/authority revocation, and child-local timeout still cancel their intended scope. After the join, an expired finite parent receives no further inference allowance; neither its wall nor any enclosing query/turn request deadline is renewed. The `consult` capability names the mode (bounded child units on the same snapshot, answers returned unranked); role and profile names are operator configuration — avoid naming a role or profile `consult` when that overload confuses review, since the capability, role, profile, and `child_defaults.consult` key are distinct.

Each call records its `snapshot`, `request` (question or task) and ordered
`answers` in one `children/<id>.json` under the parent run. Each entry cites
`run`, `role`, `profile`, `status` and any `bound`, including failed children.
The child run owns the actual answer or error. If writing the parent reference
fails, every reply in that call reports `interrupted` with a bounded delivery
error instead of an answer or bound. The original execution records and
usage remain unchanged. Convert existing parent records
[offline before upgrade](operations.md#offline-child-evidence-conversion).

Each consultation answer and delegation result identifies the run, role,
profile and input snapshot, with a `status` and any `bound`. On child failure
the caller receives `error` (a prefix of at most 2,048 UTF-8 bytes) and
`error_truncated` instead of an answer. Full execution diagnostics, including
activity and model evidence, belong in the child's run, not the tool reply.

All children call `mizu_finish` with **only** a nonblank `summary`
(up to 12,000 characters). It becomes the caller's `answer`. A child has no
scheduler outcome, even when it inherits workspace write access. It cannot
acknowledge events, schedule a continuation, park or publish through the seal.
The named role's configured `finish_outcomes` apply to its top-level runs.
Only top-level writers must provide nonblank `state`. The finish schema
allows `release_checks` only with `check_job`, and `wait_for_check` also
requires a configured waiting outcome.
The host records any bound reached; cancellation and delivery failure can
still interrupt the join. Workspace capture and publication remain the caller's
responsibility.

Consultation requires `workspace = "read"` and only observation grants plus
`finish`. The child has no lock on the answering role. It cannot hold
`check_job` (including cancellation or acknowledgement of that role's jobs),
`delegate` or `delegate_join`, or grants to execute commands, edit shared
records or publish. The shared gate (`ISOLATED_CHILD.check_authority`, also used
at configuration load and by `smoke --live`) checks all answering roles before input capture. Fan-out
uses those validated roles, not a fresh lookup in each thread. Consultation
and delegation both derive answer-only roles; only delegation borrows the
caller’s live workspace. A live child borrowing a non-writable workspace
receives no `edit`, `verify` or `sync` grant, even if configured for its own
writable runs.
How answers are combined is worker judgment under policy, never a mechanism
vote: the runtime records answers without ranking them.

Writable roles require the `verify` capability so `done` can be bound to
acceptance commands; a project with a writable role but no `verify` commands
can still run `continue`/`wait`, while `done` fails loudly at finish time.

Avoid multiple writer roles on one project even though a shared workspace lock
serializes them. The supplied Maintainer belongs to its own candidate project.
Editor is intentionally not an autonomous role table: it is a separate,
human-triggered stock harness connected through a readonly capsule.

### Isolated edit drafts

A writer with `draft`, `read` and `edit` can call `mizu_child` with
`mode="draft"`, for example `roles=["logic", "tests"]` and one `request`
assigning each role its part. Each target must opt into `child_modes=["draft"]`,
use `workspace="read"` and grant `read`, `edit` and `finish`. Only `files`
and `result_read` may supplement those grants. Native tools, persistent exec
and MCP servers are excluded. The `edit` grant applies to the private copy,
not to the role’s read-only top-level input.

By default the caller waits with its workspace locked. Each role runs on a
separate copy of the same captured input, sharing the writer’s request, tool
and wrap-up allowances as for delegation. The first borrows the waiting
caller’s slot; each additional concurrent role requires another
`parallel_runs` slot. Contention returns `Busy` before capture or launch.

With `async_mode=true` the caller can continue working. Every editor needs
its own free slot, held until join or abandonment. Pass the returned job id
once to `mizu_draft_join` in the same unit to wait for the ordered result.
Neither start nor join is available during a live workspace loan.

Join before finishing. Pending drafts prevent normal finish and checkpoint
sealing. At a run bound, joining is unavailable: bounded finish cancels and
drains all unjoined editors and discards their results, even if already
complete. Parent failure also cancels and drains them before settlement.
For asynchronous drafts the parent link uses the job id as its filename
(`children/<job_id>.json`). After cancellation it marks `abandoned: true`
and cites available child records in request order without delivering them.
A crash before drain or a failed link write can leave only child-side evidence.
Jobs exist only in process. After a restart the old id is unknown; child
records may remain as evidence but no edits are returned. There is no live
workspace loan to recover. Retrying captures fresh input.

The result contains `snapshot`, `roles`, ordered `answers` and `conflicts`
(sorted paths edited by multiple returned drafts or changed/unavailable in the
parent workspace since the captured input, even for disjoint lines).
Only a completed child with confirmed driver teardown returns `edits`, the
ordered `mizu_edit` arguments also recorded in its `child.json`. Each path
must match the input manifest exactly. The sum of canonical JSON bytes of
these arguments per child is bounded by `tool_response_bytes`; an edit that
would exceed it is refused before writing. Combined results can page normally.
The host applies nothing. The caller can inspect and replay selected edits
in order; each checks its `content_id` separately. A stale edit fails without
rolling back earlier edits. Verification and publication remain with the writer.

### Editing without command execution

Grant `read` and `edit` to let an implementation child change text without
`exec`. `edit` alone grants no command or general read access. It requires a
writable workspace (inherited on delegation), never consultation. `mizu_edit`
takes a relative `path`, the current `content_id` from `read`, and literal
`match` and `replacement` strings (up to 32,768 characters each). The nonempty
match must occur exactly once, including overlapping occurrences. An empty
replacement deletes it. No creation, links, excluded paths or virtual refs.
Both versions must be UTF-8 and fit `file_bytes`.

Under the single-writer lease the host closes persistent execution, checks
the source and atomically replaces the file, retaining ordinary POSIX
permission bits (not set-id, sticky bits, ownership or ACLs). Snapshots track
only executable status. Success returns `path`, new `content_id`
and `bytes`. A stale identity fails before writing. Cancellation or a lost
reply need not undo a rename: reread from offset zero before retrying.

### Asynchronous delegation (opt-in, in-process)

`delegate_join` requires a writable role with `delegate` at configuration load.
Only that enabled owner with both grants may look up its jobs, including retries
and terminal results. Both configured and effective grants are checked.

`mizu_child` with `mode="delegate"` is synchronous by default. A parent role holding both `delegate`
and `delegate_join` can pass `async_mode=true`: Mizu reserves the caller's
admitted snapshot, starts one ephemeral child execution thread in the same
process, and returns a durable job id with the child's `run` identity promptly.
The child shares the caller's workspace lease and spend ledger, can observe and
edit files only through its explicit grants (`edit` for changes), and holds neither `delegate` nor `delegate_join`. Its narrow
companion tool `mizu_delegate_join` accepts only that exact id; it reports a
pending status with the child's `run` from the same locked ledger read as
its reservation status. An exact start retry sees the same pending fields,
never the execution outcome before handback. A join does not initialize a
missing ledger. It returns the sealed child record (already carrying `run`) unchanged only
after terminal execution and proven in-process handback. Only the latest project
result is retained. An older job remains terminal and cannot be relaunched;
joining it fails rather than reporting a pending reservation. The ledger alone
identifies retries. A new child cannot enter the workspace until thread startup
is acknowledged. If startup raises, even a thread already created cannot run
the task. Only a run directory created exclusively for this attempt can be
removed on failed launch. Role and profile eligibility (including native tools,
persistent execution and MCP servers) is checked before reserving the workspace
and again before launch. A role rejected at admission does not spend the single start; the
caller can choose an eligible role in the same unit. A missing `delegate_join` grant denies
`async_mode=true` before any reservation. A role holding `delegate` without
`delegate_join` is told only that delegation is synchronous: its tool manual and
input schema omit `mizu_delegate_join`. The shared `async_mode` field is
absent unless the caller also holds `draft`, in which case it applies to drafts only. Grant-guarded text is
narrowed the same way for `exec`, `experiment` and `verify` without `check_job`,
and for `work_items_transition` without `work_items_reopen`. There is no external
runner, fan-out or second concurrent child; external runner handback paths remain refused.
The ledger records failed child execution even when the error itself was
successfully delivered. Conversely, failure to deliver an already sealed answer
interrupts the result, not the execution. Neither outcome proves quiescence.
Even if pipe setup or reader startup fails, the host tracks the spawned driver
and attempts teardown. Both duplex drivers and the one-shot Pi durable
launcher require confirmed exit, stopped pipe threads and an empty process
group or Windows Job. Missing proof keeps the live workspace reserved and
prevents an isolated draft from returning edits.

A lost owner never relaunches the child: its edits are non-idempotent file
patches without per-edit durable deduplication, so a successor cannot know
whether the last edit landed. The durable reservation stays held rather
than risk a duplicate patch.

The private trusted-host API `DelegationJobs.workspace_start(project_root)` is a
reservation-preparation critical section, not a runner or model tool. It takes
`locks/workspace.lock` nonblocking, then checks the durable reservation before
initializing a store or yielding it. Inside that scope the coordinator can
capture the source and call `store.start(owner, key, request)`; it must not defer
capture or start until after scope exit. Requests remain bounded and owner-keyed;
stored requests require the resolved profile and `authority_digest` described
below; the coordinator supplies them explicitly and never infers authority.
Lock order is workspace then
store; writable Engine admission uses that same workspace lock and rechecks
the reservation before live-tree work. Contention returns `Busy`; active,
corrupt, unreadable or interrupted reservation state denies preparation.

Exceptions release only the process lock, never roll back durable state. After
an uncertain start acknowledgement, inspect the existing job or retry the exact
low-level start under the host's workspace exclusion; do not repeat preparation
against a held reservation or delete the ledger. Terminal execution alone does
not release it. An admitted writer must retain its original admission lock,
not release and reacquire it through this non-reentrant API.

For an already-admitted writable `Engine.run`, the private host-only
`Engine._reserve_delegation(parent, key, request)` boundary reuses the original
admission-held lock. Engine mints an opaque lease for the exact project root,
role, Engine and parent Context; the owning run ExitStack revokes it before
releasing admission. A missing, foreign, stale or unheld lease is denied. One
lease permits only one exact key/resolved request (including the parent's source
snapshot). The shared child mode checks the configured grants before inheriting caller
workspace, ensuring `finish` and removing `check_job` and `consult`.
Selectors use trusted config-only preview with the exact pinned source manifest
for the queued path (synchronous delegation keeps its prior published-current
input), never a guessed profile. The optional requested profile
must match the resolved selection. Full effective settings and
resources, composed policy, pinned goal, actual workspace, adapter/local-settings
digests and caller shared-spend authority feed `child_authority_digest`.
The resolved profile and final 64-hex `authority_digest` join the immutable job
request before atomic reservation commit; no configuration projection is stored.
The private read-only `Engine._resolve_delegation_request` also works after parent
exit: trusted current config, job owner and immutable digest-bearing request,
exact retained source manifest, and project workspace reconstruct the authority.
It compares the whole recomputed request; missing or changed inputs refuse
without store mutation or launch, and authority is never inferred from the
current snapshot or saved hash. The owner must retain the `delegate` and `delegate_join` grants;
a missing or revoked grant refuses before any store mutation, for both initial
reservation and recovery. Admission uses the same path and refuses if its
actual goal/workspace/accounting authority cannot be reconstructed this way.
Each retry re-resolves authority: an exact retry is stable, including after
uncertain acknowledgement; changed/missing inputs refuse without clearing holds.
The store commits the queued reservation while that lock is still held. The
parent dispatch mutex covers both start and gate binding. The trusted launcher
receives the private committed job and must still claim it under the ledger
lock before execution. The parent gate uses a separate projection of that
same commit. An uncertain acknowledgement forces a fresh read under the
same dispatch mutex before any further calls. The projection contains only
`{id, owner, status, request: {source_snapshot}}`, never runner tokens, task
text or the authority digest. If refresh cannot read the state, the gate remains
unknown and denies all calls. Neither exceptions nor lease expiry delete a durable reservation.

Schema v5 requires digest-bearing requests `{role, task, profile,
source_snapshot, authority_digest}` with a resolved profile. An admitted parent can retry its exact start
through handback. Its key includes the parent run, so a later unit submitting
the same task starts new work. The next terminal handback retires the old
unit key and result together; joins then report the job unavailable. Independent
coordinator keys keep their retry tombstones. Before installation, settle outstanding jobs
under their original authority; never supply missing evidence from current
settings. The active request and the latest terminal result each have a
128 KiB UTF-8 bound. This accommodates even fully JSON-escaped task and answer
text. Larger records (such as error evidence) return a bounded refusal.
The ledger reserves space for 1,024 job envelopes, one active request and
8 KiB resource inventory, and one result including its outer JSON escaping.
V5 adds
`intent.attempts` for submit/create/start inside the same 8 KiB inventory bound:
not-issued, issued/ambiguous, or completed with the exact unit/container ID,
with durable submit-first/create-after-submit/start-after-submit-create-bind-claim
ordering and stored start linkage (claimed, bound to the create-result ID,
non-queued). The internal effect admission holds `store.lock` across issued
commit, external work and result commit; submit/create require
queued/unclaimed/unbound with exact prior completion, start requires
running/claimed plus the exact create-result binding. Cancellation persists
`cancel-requested` under that same lock before a single-command exact start-ID
cancel plus no-block unit stop; terminal jobs are refused without mutation,
ambiguous effects never replay, and post-fence, out-of-order, unclaimed,
mismatched or post-execution effects are denied before external work. Neither
effect completion nor cancellation diagnostics authorize handback (see ADR-053).
No caps change. Older schema
versions remain refused without modification. `runner_bind` and `runner_started`
require a trusted host's freshly resolved matching `authority_digest`, never a
copied saved hash and never inferred authority. Saved resource identities and
provisioning intents (with an explicit nullable `podman_pin`) remain recovery
evidence, not permission to replay. Uncertain cleanup retains the reservation.

This binds queued configuration and the admitted in-process child path, not an
external runner. Mutable executables/SDKs, agent-directory content, ambient
environment/credentials, image and mount bytes, remote grants, atomic
launch-input use, concurrent external-runner model-slot accounting and durable
descendant/container quiescence remain integration blockers for an external
runner; see [the binding contract](child-authority.md).
The host fences workspace access independently of deployment grants. The
shipped policy (`mizu_development.installed_tools`) selects non-tree parent
operations; the [access matrix](async-delegation-gates.toml) documents the
result and is not a runtime input. Reserved
parents deny live-tree operations (including ordinary finish), while declared
control-plane access and the exact-id `mizu_delegate_join` wait remain available.
Focused fake-driver tests cover lease
refusal, role/profile resolution, authority drift and missing-authority refusal,
no digest leak, gate refresh, exact retry, uncertain commits, in-process
start/join and
handback proof, the missing-`delegate_join` refusal, and admission/maintenance
exclusion; they do not demonstrate an external runner or production
descendant/container quiescence.

## Pi extensions

Select reviewed extension resources in `[[profiles.NAME.resources]]` with
`kind = "extension"`, a local path and SHA-256. Discovery is disabled. Extensions
run as trusted operator code in the adapter process; tool permissions do not
isolate arbitrary extension code. Model-driven Mizu operations always use the
bridge, including codemode nested calls. `finish` has model-only exposure and
structured results; seal rejects later calls regardless of exposure.

The `pi` engine accepts extension, skill, prompt and theme resources. The
`pi-durable` engine accepts only `kind = "extension"`; every other kind keeps
its refusal. A durable extension module is a regular local file that exports
`extensions`: a non-empty array of durable extensions built with the pinned
`defineExtension` API, each an object with a string `name` and only the
`name`, `namespace`, `tools`, `sections`, `hooks`, `wraps` and `tasks` fields.
Before importing it, the launcher re-verifies the file's SHA-256 against the
declared digest (Python already verified it before launch). It refuses ordinary
Pi extension modules (default-exported factory functions), a module without
that export, invalid entries, duplicate names, names reserved by the bridge
(`mizu`, `mizu-compaction-summary`) and tool names that collide with bridge
tools. Valid extensions are installed after the bridge extensions in declared
order. No extension resource is selected by default: a profile loads them
only when it declares them, and a conversation that stored an extension
selection keeps it by name, dropping names that are no longer installed.

## Web

Configures outbound retrieval for `fetch`, `search` and `feed_updates`:

| Key | Default | Description |
|---|---|---|
| `hosts` | `[]` | HTTPS hostname allowlist; re-checked on every redirect. Plain entries match exactly; a leading-dot entry (e.g. `.python.org`) also covers the base domain and its subdomains on a label boundary; a single `*` entry allows any public HTTPS host (other transport protections still apply). Empty stays closed. Prefer the narrowest entry: a suffix trusts every subdomain beneath it, and `*` trusts the open web |
| `probe_hosts` | `[]` | HTTPS hostname allowlist for `probe` observation with the same exact/leading-dot/`*` entries; empty disables `probe` (method/header/body rules still apply) |
| `probe_methods` | `[]` | Allowlisted `probe` methods (uppercase tokens, e.g. `GET`, `POST`); empty disables `probe` |
| `feeds` | `[]` | Allowed RSS/Atom feed URLs for discovery |
| `search_feed_item_limit` | `200` | RSS/Atom candidates retained per feed (1–1000), also the observation bound for `feed_updates`; a lower value can reduce one feed's contribution relative to the other configured sources. The existing global 1,000-candidate search/page ceiling and overflow signaling remain separate; this does not affect `search_command` results |
| `search_command` | `[]` | Trusted argv command receiving/returning bounded JSON; request contains `query` and `budget_seconds` (seconds, the configured whole-command upper bound; see [extensions](extensions.md#search-adapter)) |
| `diagnostic_bytes` | `2048` | Maximum stderr tail shown on a configured program's nonzero exit (0–8192; `0` disables). The excerpt is labelled `external-untrusted` and is model-visible; it may contain host paths or other private adapter output |
| `destination_command` | `[]` | Trusted argv owning the destination decision per request (`url`, `host`, `role`, `capability` fetch/probe, redirect `hop`, `method`); stdin bounded JSON, stdout must be `{"allow": bool}`. Unset keeps the `hosts`/`probe_hosts` lists; when set the decider decides authoritatively per hop and anything but explicit `true` denies (fail closed). While set, `fetch` bypasses the response cache so every hop is decided live; `probe` never caches. HTTPS-only, port 443, DNS pinning, bounds and receipts stay in mechanism |
| `decoders` | `{}` | Trusted argv per media type (`"application/pdf" = ["pdftotext", "-layout", "-", "-"]`); stdin receives the exact raw body bytes and stdout becomes the fetch text under `timeout_seconds`/`max_bytes`. A declared type takes precedence over built-in decoding; its `content_type` and `decoder` argv are recorded in the result and receipt, and its declarations join the fetch-policy digest so any change is a cache miss. A fresh fetch persists the bounded decoded output beside the raw body; replay verifies that artifact instead of invoking the decoder; a decoder receipt without the artifact is denied. A nonzero exit fails closed with a bounded `diagnostic_bytes` stderr tail; every other fault fails closed too. Unconfigured non-text types are refused |
| `intranet` | `false` | When true, permits any private unicast IP (`ip.is_private`); multicast, link-local, loopback, unspecified, and transition addresses stay refused |
| `cache_seconds` | `1800` | Response cache TTL: reuse window and expired-entry reclamation age (`retrieved_epoch` vs now; epoch-less entries use mtime for reclamation only). Static-cache hits require the current fetch-policy digest (canonical sorted `hosts`, `intranet`, `max_bytes`, receipt-schema version, and decoder declarations when any are configured); changes to these settings or the receipt schema invalidate reuse and re-run live redirect checks. Legacy, prior-schema or incomplete receipts without the current digest miss. Unused for `fetch` while `destination_command` is set (cache bypassed); still ages already-stored entries for reclamation |
| `timeout_seconds`| `20` | Per-request timeout in seconds (1–16,777,216). `search_command` receives this value as the upper-bound `budget_seconds` for its whole invocation; the host still enforces this subprocess deadline |
| `max_bytes` | `524288` | Maximum raw response payload (512 KiB; 1–16,777,216); worker JSON expansion does not enlarge the raw response cap |

The `fetch`/`probe` worker IPC ceiling accounts for JSON expansion and metadata
separately from the unchanged raw response cap: combined stdout/stderr is limited
to `max(2 MiB, 6 * max_bytes + metadata_reserve)`. The fixed metadata reserve is
64 KiB for `fetch`; `probe` adds `6 * 64 * (256 + 8192)` bytes for its bounded
response headers, which coexist with the body. Six covers worst-case JSON control
escaping and UTF-8 replacement decoding. Generated `fetch` Content-Type and
`probe` media metadata are limited to 256 characters without changing fetch media
decisions. Oversized hand-edited cache objects still fail closed at the finite
worker ceiling. `search` retains its existing 2 MiB combined worker output cap;
this is not a universal search aggregate envelope.

Web worker stdin has a separate fixed 3 MiB framing limit. Canonical JSON can
double literal TOML tabs/newlines in the 1 MiB configuration/include budget;
another MiB covers worst-case escaping of a schema-valid 32 KiB probe body, 16
bounded header pairs, and envelope/path overhead. The parent rejects oversized
canonical requests before spawning; the child reads at most the limit plus one
byte and rejects overflow before JSON parsing. This is separate from
`PREVIEW_BYTES`, the raw body/response limits, and the output cap.

A normally exited nonzero `search_command`, `destination_command` or media decoder may include up to the final `diagnostic_bytes` bytes of stderr in its error, labelled `external-untrusted`; setting the value to `0` disables the excerpt. Timeout, output-limit, spawn, and malformed-protocol failures keep their generic handling. A valid destination response with `allow = false` remains a normal fail-closed denial and does not expose stderr. These diagnostics are model-visible, so inspect the operator adapter's output and use `0` if it can emit private data.

URL fragments are stripped client-side and never sent. Redirects re-validate hostname, port, and IP. Text/HTML/XML/JSON formats are supported; other media types need a configured decoder. A body whose media type has neither built-in text decoding nor a declaration is refused naming that media type. Decoder argv runs inside the existing OCI sandbox, requires a locally available pinned `sandbox.image`, and always uses `network=none` with no workspace or operator mounts or environment additions. The program must be present in the image and receives the exact response bytes on stdin. If the isolation boundary is unavailable, decoding is refused. Decoder stdout (raw bytes) is bounded by `max_bytes`; persisted decoded text is bounded by `3 * max_bytes` in the UTF-8 replacement worst case, where one invalid byte becomes U+FFFD (three UTF-8 bytes), and pages through the same bounded source preview as raw text.

Transport floor (fixed mechanism, not policy): every `fetch`/`probe`/feed retrieval is HTTPS-only on port 443 with no URL credentials and DNS pinning, even when `destination_command` decides the destination or `hosts` widens to `*`. Which hosts, feeds, adapters, deciders, intranet reach, timeouts, cache windows and byte caps apply is operator policy above; how bytes move (encrypted TLS, standard port, no creds in URLs, pinned DNS, bounded receipts) stays in mechanism so cleartext or non-standard-port retrieval cannot be enabled by configuration. Credentials in URLs stay refused.

`probe` reuses `[web] timeout_seconds`/`max_bytes`/`intranet` with its own `probe_hosts`/`probe_methods` allowlists. It sends one request (caller headers at most 16, names 128, values 4096; credential/framing headers refused) with a bounded body (at most `max_bytes`, 32 KiB tool-input cap), follows no redirects (3xx returns as observation), never caches, and records a `sources/<id>/receipt.json` receipt (`status`, bounded headers, `sha256`, `trust: external-untrusted`). Non-2xx statuses return as observation, never as failure.

### Query-free feed updates

Grant `feed_updates` explicitly in a role's capabilities to expose
`mizu_feed_updates({})`. It reads distinct configured `[web].feeds` URLs in order
without a query or search adapter; `mizu_search` keeps its existing query,
ranking, candidate bounds and replay behavior. There is no scheduler, notice,
implicit grant or automatic retry. An empty feed list returns a complete empty
read and releases that role's old feed cursors.

The response is `{feeds, scope: "configured-feeds-only", trust:
"external-untrusted", complete, truncated}`. Each feed has `feed`, `entries`,
`errors` (error codes), `overflow`, `complete`, `truncated` and
`cursor_advanced` (`overflow` is null when no observation was obtained);
failed observations may also carry a bounded `detail` excerpt
(up to 512 characters, further clipped or omitted to fit the response byte bound,
external-untrusted). Each entry has a 64-hex `identity`
(or null when missing), `title`, `url`, `summary` and `source_receipt`.
A URL is an absolute HTTPS alternate link (at most 4,096 characters), or empty
if none is usable. Text is returned unchanged when it fits. To let even an
individually oversized first undelivered row make progress, the parent can
empty optional fields in order (`summary`, `title`, then `url`) until it fits.
Such a row includes `truncated_fields`, a list of exactly the fields emptied;
there is no silent clipping. Identity and `source_receipt` are always preserved.
A later row that does not fit is deferred rather than clipped to fill leftover
space. The existing source and worker-output byte bounds still apply.
`source_receipt` references the existing **same-run** fetch receipt: use
`mizu_fetch({"receipt_id": "<source_receipt>", "offset": 0, "limit": 8192})`
and its continuation offsets to read the full retained feed source, including
text omitted from compact entries. Entries, URLs and diagnostics remain
external-untrusted, never instructions.

An entry's identity is the SHA-256 of the canonical tuple of configured feed
URL, identity kind and value: RSS `guid` or Atom `id` is preferred; a usable
HTTPS link is the fallback. Identity values are stripped of surrounding
whitespace. Titles, timestamps, order and link changes with a stable GUID/ID
do not create updates. Multiple identity elements, ambiguous fallback links,
missing identities and duplicates make that feed incomplete. Every item/entry
counts toward `search_feed_item_limit`, not just entries with usable links;
any additional entry sets `overflow`. Malformed/non-feed XML and XML document
type/entity declarations are refused. Retrieval uses the existing HTTPS fetch
path, allowlists/destination decider, DNS pinning, cache freshness, byte limits,
timeouts, receipts and cancellation. Each feed observation runs in a killable
worker with the existing 2 MiB combined output ceiling; a worker failure or
oversized output is a per-feed `observation_failed`, never an empty success.

Reads return identities absent from the **latest fully completed observation**,
not an all-time ledger: an identity that disappears and later returns is new
again. If a complete source observation has more new entries than fit in the
response, repeat the same empty request. Each successful read saves the IDs it
returned separately from the completed cursor, so repeats resume with the next
undelivered IDs at the same byte limit. The completed identity set is promoted
only after all current new IDs have been returned; then partial-delivery IDs
are cleared. Partial IDs are intersected with each new complete source's IDs,
so disappeared entries do not accumulate or suppress a later reappearance.
Repeats observe the current feed, not a frozen snapshot across calls.

Cursor state lives under `<project>/feed-updates/<role-digest>/`, one atomic,
checksummed file per configured feed. Each current file is canonical JSON with
exact fields `version` (2), `role` (the authenticated role name), `feed` (the
configured-feed digest), `identities` (the last completed set of identity
digests), `delivered` (partial progress for new identities), and `checksum`
(SHA-256 of the canonical object containing the other five fields). The two
identity lists contain distinct, disjoint 64-hex digests, at most 1,000 each;
they contain no feed content. Reads are bounded to 135,024 bytes, refuse links,
and validate canonical encoding, checksum, scope, digest format, uniqueness and
disjoint sets. An unsupported integer version reports
`unsupported_cursor_version` with the found and expected versions in `detail`;
malformed current-format contents report `corrupt_state`. Neither case rewrites
the cursor. Mizu does not migrate old cursors; stop the daemon and use an
external migration to write the current exact version-2 form before reuse.
Network observations run one feed at a time
without holding cursor locks; only one worker result plus bounded response/status data
is retained. A project-level lock serializes cleanup and each feed's comparison
against the latest cursor, response sizing and state replacement (not the whole
multi-feed read); different projects/roles do not consume each other's entries. Concurrent observations can finish out of order;
an older observation replacing a newer set can cause repeats, not consume unseen
entries. On the first read after a role/feed configuration change, the writer
removes state for roles no longer in `config.roles`, cursors for feeds no longer
configured across every configured role (including dormant roles), and recognized
uncommitted atomic-write leftovers. A bounded configuration signature is stored
only after successful reconciliation; a missing or corrupt signature forces the
same full sweep. Every read shallowly validates the feed tree's root and retires
root-level atomic-write leftovers and obsolete role locks. Unchanged reads scan
only the active role's children, without traversing dormant role directories. A
late cursor transaction from an older configuration invalidates the signature so the next read reconciles
again. Cleanup is confined to this project's feed tree and refuses
unexpected paths, linked or non-regular cleanup files, and non-directory role
paths. Obsolete per-role lock files are retired under the same gate; no caller
uses them. The single `<project>/feed-updates.lock` inode is never unlinked
during use; project deletion removes the remaining state.

`complete` means identity coverage and successful cursor persistence, not full
article content or freshness beyond the fetch cache policy. A compact row with
`truncated_fields` can complete identity coverage; `truncated` instead means
rows were deferred (or metadata could not fit). `cursor_advanced` is true only
when the fully completed identity set is persisted, never for partial progress.

**Incomplete-source rule:** `overflow`, identity errors, fetch/parse errors and
worker-output failures never save delivery progress or advance the completed
cursor, even if some entries were returned. Cancellation, `corrupt_state` and
`state_write_failed` likewise do not advance either set. Such entries can repeat;
a complete source observation and successful persistence are required for
resumable delivery. Corrupt state is preserved for operator recovery, never
silently reset. Healthy feeds can still advance independently.

Before observing feeds the parent reserves status metadata and failure space
against the effective `limits.tool_response_bytes` bound. If metadata alone cannot fit, the result
retains every configured feed's status in order, with top-level `truncated` true
and `complete` false; no feed is observed and no cursor advances. Standard
`mizu_result_read` continuation pages expose this retained metadata without
repeating the read. That metadata-only case requires changing the byte budget
or configured feed list to observe entries; unchanged empty requests cannot
make progress. Otherwise the canonical response fits the configured bound
without generic result paging. Each observed feed returns a bounded prefix of
undelivered entries, setting `truncated`/incomplete when rows are deferred.
A later feed or write failure cannot evict earlier returned entries or
invalidate an earlier cursor commit. State writes are not a transaction with
model delivery: process loss after a successful write may lose the response,
as with other tool-side state writes.

### Immutable Web continuation and experiment input

A new `fetch` takes `url`; a new `probe` takes `url` and `method` (and optional
`headers`/`body`); a new `search` takes `query`. Each invokes the existing bounded
worker once, with the existing transport, redirects/feed behavior, media checks,
request/response limits and failure classifications. There is no automatic retry.
Fetch/probe return a 64-lowercase-hex `receipt_id` (also `id`); search returns a
64-lowercase-hex `result_id`. To continue **in the same run**, omit the original
request fields and pass only the ID and optional `offset`/`limit`, for example:

```json
{"receipt_id": "<receipt_id from fetch or probe>", "offset": 8192, "limit": 8192}
{"result_id": "<result_id from search>", "offset": 100, "limit": 100}
```

Continuation reads only immutable run evidence: it does not call the worker,
recheck destinations, consult a cache, send another POST, fetch again or rerun
search. Mixed ID/request fields, missing/malformed IDs, wrong-kind, corrupt and
other-run records fail explicitly, never falling back to a request. Supplying
URL/method again is an explicit **new** probe, not continuation. Text offsets
remain character offsets (limit 1–8192, default 8192); search uses its existing
row paging (limit 1–1000, default 1000) and bounded previews. Results remain
`external-untrusted`. Normal tool cancellation/deadlines still apply; local
continuation uses bounded safe reads with no retry or subprocess.

Fetch/probe records live at `sources/<receipt_id>/receipt.json`; search records
at `sources/search-<result_id>.json`. IDs bind canonical record content, kind and
run scope; replay verifies these with bounded, non-link-following reads. A live
fetch retains the exact response bytes in the receipt's private `payload`
directory as `body` with representation `raw-response-body`, under
`[web] max_bytes`, binding byte length and SHA-256. It does not store text in the
run receipt. Built-in text/HTML continuation decodes the retained bytes with UTF-8
replacement and the same HTML extraction as the initial response. When a declared
decoder ran, its bounded output is also persisted as a private `decoded` artifact
beside receipt.json (outside the raw-only payload mount) with representation
`decoded-fetch-text`, byte length and SHA-256; replay
verifies that artifact and returns its text without rerunning the decoder, even if
current declarations changed; a decoder receipt without the artifact is denied. The existing shared cache
remains text-only; a cache-hit receipt is pageable but has `raw_available: false`
and cannot supply experiment bytes. No raw bytes are reconstructed from text and
there is no global raw-body cache. Probe/search replay their first stored result.

`experiment` accepts optional `source_receipt` naming a same-run **fetch** receipt
with retained raw bytes. The harness verifies receipt identity and the actual
body's length and SHA-256 immediately before launch, then bind-mounts the
body-only payload directory read-only at `/work/input`; the bytes are
`/work/input/body`. Example input:

```json
{"script": "wc -c /work/input/body", "source_receipt": "<receipt_id from live fetch>"}
```

No source path or arbitrary mount is accepted. Missing, corrupt, other-run,
probe/search and raw-unavailable receipts are refused without refetch or
substitution. There is no implicit source execution, archive extraction or network
operation. The experiment's script is still an explicit sandbox command; source
content stays `external-untrusted`. Command evidence records only source receipt
ID, representation, byte length and digest (plus the trust label), not raw
content or host source paths. `/workspace` remains read-only and `/work` disposable; `[sandbox] network`
is unchanged (default `none`). Offline fake-transport and argv tests establish
replay/integrity and constructed mount flags, not live-provider behavior or actual
OCI isolation.

## Offline materialization

Configures the operator-owned `[materialize]` adapter that warms already-mounted read-only caches or returns digest-bound text. It is a trusted argv program on the host; model input supplies only a bounded JSON spec, never argv or mount paths. The adapter's returned content remains `external-untrusted` until applied as a workspace edit and verified.

| Key | Default | Description |
|---|---|---|
| `command` | `[]` | Trusted argv executable; JSON stdin/stdout, never a shell string. Empty disables |
| `timeout_seconds` | `20` | Per-invocation deadline |
| `max_bytes` | `524288` | Maximum request/response payload (512 KiB; 1–16,777,216) |
| `diagnostic_bytes` | `2048` | Maximum stderr tail shown on a configured program's nonzero exit (0–8192; `0` disables); labelled `external-untrusted` and model-visible |

Only a normally exited nonzero adapter includes the bounded stderr excerpt; timeouts, output-limit and malformed protocol responses keep their existing generic errors. Stderr may include host-local paths or private data; set `diagnostic_bytes = 0` if it is not safe to send to the model.

### Tool effect statements

Use the optional root-level `[tool_effects]` table to tell roles what an
adapter makes possible in this deployment. Keys are nonempty operation names
without the `mizu_` prefix; unknown names have no effect.

```toml
[tool_effects]
materialize = "The adapter can warm the read-only dependency cache for offline builds."
```

Each statement must be a string of 1–1024 characters without NUL or terminal
controls (including tabs and line breaks); invalid settings fail config load.
For a role offered the matching tool, Mizu appends the statement verbatim to its
description after a blank line. The table defaults to empty. It only changes
advertised descriptions, not tool availability, input schemas, or behavior.

### Work tool contracts

`[work_tools]` binds the development tools to the exact immutable history
queue. Omission keeps the shipped tool defaults, including wait registration.
Without `work_history`, the only available work tool is `work_order_read`
(with the `work_order` grant). The other work tools are omitted from listings
and refused on invocation. Admission and dispatch skip receipt-backed work waits;
check-job subscriptions and ordinary queue wakes remain independent. In that
case `work_wait_results` is an ordinary queue name, with no special receipt
processing or host retirement.
With `work_history`, customizing the tools alone does not require wait delivery.
A grant of `work_items_transition` or declaration of either result or acknowledgement
queue requires both the host-produced `work_wait_results`
queue and host acknowledgement queue with the shipped exact result fields,
`wait_event` indexes, exactly one named role for both read and wake, `until_ack = true`, and
removal binding and no replacement. The result schema must accept every
result kind, 35-character work IDs, positive unbounded revisions and the full
131072-byte detail without requiring additional fields. These contracts cover
CI, publication-notice,
publisher-outcome and proposal wait delivery; removing or weakening them fails
configuration loading. The result queue's wake role (`worker` in the example)
receives queued results for its own waits; other holders use direct delivery.
Host and operator reads are separate. Changing this route is an offline migration:
first drain both roles' waits, deliveries and pending settlements under the old
configuration; never reassign live results or replay old receipts as another role.
To customize generated config, keep its `source` and
add subtables, for example:

```toml
[work_tools]
source = "work_history"

[work_tools.work_items_create]
help = "Create a scoped work item."
optional = ["description", "scope"]
required = ["scope"]

[work_tools.work_items_read]
enums.status = ["done"]
```

Use operation names without `mizu_`: `ready_work_read`, `work_order_read`,
`work_order`, `work_items_read`, `work_items_create`,
`work_items_transition` or `work_items_reopen`. `help` replaces the manual
(nonblank, 1–1024 characters, no controls); `tool_effects` still appends.
`optional` selects shipped optional fields to retain (default all), `required`
promotes retained ungated fields, and `enums` selects nonempty subsets of
retained enums by dotted property path, including nested paths such as
`enums.wait.kind` on `work_items_transition`. Lists must be distinct.
Unknown keys, widening and
invalid source bindings fail load. Listings and calls share the narrowed
schema. Calls reject source or contract mismatches before accessing work;
`work_order_read` skips the history-queue requirement
only when no history is declared anywhere; if it is declared, the source must
still match exactly. `work_order` writes always require the declared history.
Grants, handler semantics, retries and evidence requirements do not change.

## VCS (upstream sync, M1 step 5: grant-gated `sync` refresh plus daemon periodic fetch)

Configures the operator-owned upstream-sync adapter. `src/mizu_development/vcs.py`
(`invoke`, plus host-side `inject_refs`/`list_refs`/`read_ref`)
implements the single-invocation contract and read-only ref injection.
The runtime dispatches granted VCS operations directly to the installed
`mizu_development` handlers: `vcs_read_tool` for evidence and adapter reads,
`vcs_request_tool` for CI dispatch and covered waits, and `vcs_mutations`
for publication, proposal disposition and branch retirement. The host retains
workspace access, process execution and durable receipt storage.
`src/mizu_development/vcs_responses.py` owns the CI status-run/check and
proposal response schemas, exact-SHA/wait metadata filtering, proposal
observation facts and the single status/proposal read boundary built on
`mizu_development.vcs.invoke`; `mizu_development.vcs_reads` routes adapter reads and validates the remaining read
operations. `src/mizu_development/ci_requests.py` owns the durable CI
workflow-attempt ledger and its bounded local reads. `mizu_development.ci_polling`,
`vcs_proposal_poll` and `vcs_poll_state` own periodic CI/proposal polling and
persisted poll state.
`mizu_development.vcs_upstream_poll` owns both grant-gated writer `sync`
and the best-effort periodic fetch coordinated by `mizu_development.vcs_poll`.

`ci_branch`, `default_branch` and every `ci_wake_extra_branches` entry must
pass the VCS branch check (at most 256 characters) and contain no whitespace.
Only the two single-branch settings accept an empty string. An invalid name
rejects configuration rather than silently disabling the selected wake set.

| Key | Default | Description |
|---|---|---|
| `command` | `[]` | Trusted argv executable; JSON stdin/stdout, never a shell string. Empty disables |
| `timeout_seconds` | `20` | Per-invocation deadline for on-demand tools (1–16,777,216) |
| `max_bytes` | `524288` | Maximum adapter request/response payload, 512 KiB (1–16,777,216) |
| `artifact_full_read_chars` | `524288` | Whole-file artifact character cap (1–9,223,372,036,854,775,807); never applied to paged files |
| `artifact_page_bytes` | `min(131072, max(1, max_bytes // 8))` | Per-page UTF-8 byte cap (65,536 with default `max_bytes`; intrinsic ceiling 131,072 = `MAX_FRAME // 8`). Explicit values must be integers from 1 through `min(131072, max(1, max_bytes // 8))`; reserves worst-case JSON escaping plus envelope headroom so valid pages fit the Bridge frame without a second `result_read` layer |
| `diagnostic_bytes` | `2048` | Maximum stderr tail on a nonzero exit or optional VCS CI typed-outcome diagnostic (0–8192; `0` disables); both are labelled `external-untrusted` and model-visible. The typed text is informational and never changes outcome validation |
| `ci_branch` | `""` | CI/reporting branch exposed only to `vcs_read` roles and included in the default CI wake set when nonempty |
| `default_branch` | `""` (shipped example: `"main"`) | Default branch added to the CI live-ref inventory and used as the empty-workspace poll target and for the `sync` receipt `upstream` SHA; empty adds no branch and leaves `upstream` null |
| `ci_wait_descendants` | `true` | Strict boolean: snapshot-bound `publication_ci` waits may observe a published strict descendant whose ancestry is proven by immutable snapshot facts. Exact snapshot-bearing receipts can resume across poll ticks; each proof window is bounded by `limits.history_index` lift reads plus endpoint reads rather than total parent edges; `false` keeps exact-only matching. Manifests without a valid fact are rejected. Existing receipt-pinned `ci` waits are unchanged; see [CI waits](scheduling.md#exact-sha-work-item-ci-waits) |
| `ci_wake_extra_branches` | `[]` | Add up to 64 valid branch names to the CI wake set; deduplicated with `ci_branch`; empty preserves existing default behavior |
| `ci_wake_queue` | `""` | Dedicated declared host-written queue for cached-CI wake events; explicit empty disables admission. Active polling with an adapter and selected CI branch requires an explicit route choice; recipients are selected by queue read/wake grants and generic prompt/event gates |
| `ci_cache_max_branches` | `128` | Retained branches per failure/success map (integer 1–2048); effective capacity is the maximum of this value, the deduplicated selected wake-branch count, and one |
| `ci_cache_max_checks_per_branch` | `16` | Retained rows per branch (integer 1–1024, bounded by the local VCS status-parser cap); effective branch capacity times this value must not exceed 2048 |
| `poll_enabled` | `false` | Explicit opt-in for daemon upstream/CI polling, including receipt-pinned work-item waits; active polling with a VCS adapter requires an explicit host-only `wait_driver`; `false` disables all daemon adapter calls and refuses new receipt-bound waits |
| `wait_driver` | `""` | Name of a configured host-only action driver with no role grants or observation queue; it receives validated `status`/`proposals` requests and returns external-untrusted provider data for the one userland validator. It must be configured when `poll_enabled` and `command` are active; its timeout must not exceed `poll_status_timeout_seconds`. There is no fallback to the old VCS command for receipt-wait status/proposal reads |
| `change_stream_enabled` | `false` | Opt in to adapter-wide `changes` pages for receipt-wait CI observation; unsupported or invalid pages use bounded full status reads; branch-head notification polling is unchanged |
| `poll_proposals_enabled` | `false` | Enables external-proposal observations and exact `proposal_merged` work-item waits in the configured host-writable `observation_queue`; requires `poll_enabled = true`, `wait_driver` and a configured adapter; does not change CI polling |
| `poll_interval_seconds` | `300` | Daemon poll cadence in seconds (15–86,400) |
| `poll_max_branches` | `4` | Actual CI branches polled per daemon tick (1–64), separate from work-item CI waits |
| `poll_max_ci_wait_targets` | `16` | Unique receipt-resolved `(branch, SHA)` work-item CI wait targets per due tick (1–64) |
| `poll_fetch_timeout_seconds` | `30` | Daemon upstream-fetch adapter cap in seconds (1–300); each tick uses `min(timeout_seconds, this)` |
| `poll_status_timeout_seconds` | `15` | Daemon per-status-call cap in seconds (1–300); the host wait driver timeout must not exceed it |
| `ci_rewake_seconds` | `1800` | Unchanged-red re-wake interval in seconds (60–86,400); an unchanged red still re-wakes eventually so it can never park a writer forever |
| `ci_retry_unresolved` | `false` | Strict boolean: permit an explicitly numbered attempt after earlier exact attempts remain unresolved, accepting duplicate-run risk. A known run, missing history or invalid evidence still refuses; earlier outcomes are never rewritten and late runs stay attributed to their original attempt. The exact unresolved predecessor IDs are captured at locked reservation and cannot be changed by later reconciliation or clock skew. No automatic retry |

Adapter contract: stdin is one JSON object `{"op": ...}` bounded by
`max_bytes`, including the terminating newline. As for materialization and
other driver calls, stdout must be one JSON object with unique member names
at every level, finite numbers and at most 64 levels of nesting. An ambiguous
mutation response cannot establish success or authorize retry. `fetch` returns
`{"refs": {name: sha}}` (at most 4096 refs; names 1–512 chars without
newlines/NUL, no leading `/` or `..`; shas 40/64 lowercase hex) with
`trust: external-untrusted`. Invocation uses `process.run` with timeout, no
shell, `maximum=max_bytes`. Trust: operator-owned host program only; never
model-provided, never run in the sandbox. Retry/cancellation: single
invocation per call under the configured timeout; no shell retry.
Evidence: `sync` writes `sync.json` (full refs) and returns a bounded
summary (`injected`, `prefix`, `trust`, `upstream` for the configured
`[vcs] default_branch`, sorted `refs` names); completion still binds to
`code_digest` via `verify`. Failure: `ConfigError` on unknown keys, bad argv, or
out-of-range bounds; `Denied` on an unconfigured driver, oversize request,
timeout, oversize response, nonzero exit, or malformed/non-object JSON. A
normally exited nonzero VCS command may include its configured final stderr
tail in the error, clipped by `[vcs].diagnostic_bytes`. Typed `not_dispatched`
and `unknown` CI outcomes may include an optional `diagnostic`, clipped by
`[drivers.ci_dispatch].diagnostic_bytes`. Both are labelled
`external-untrusted` and may contain private host data; setting their respective
limits to `0` suppresses them. Typed diagnostics are informational only and
never establish identity, spend, settlement, or retry permission.

Defaults apply when `[vcs]` is absent; unknown keys are refused. To migrate a
configuration from the removed `request_grant` setting, delete that key and,
when CI requests are needed, declare a host-only `[drivers.ci_dispatch]` with
its host-writable `observation_queue` and no `roles`. `retire_grant` (default `false`) is the explicit operator grant for branch retirement; `owned_prefixes` (default `[]`, e.g. `["mizu/"]`) names the temporary integration namespaces; `protected_refs` (default `[]`, e.g. `["main"]`) names exact long-lived refs that always win over owned prefixes. At load and retirement, prefixes and protected refs must be nonempty branch names of at most 256 characters without whitespace, terminal controls, `:`, backslash, empty components or `.`/`..` components. Only prefixes may end in a single slash. Mizu `close_grant` (default `false`) is required for routine proposal close and conditional close; the separate operator-owned host adapter `[vcs] close_adopted` gate must also allow conditional close. Mizu does not configure or verify that adapter setting. `merge_grant` (default `false`) is the separate explicit grant for proposal merge; merges additionally require a recorded human `GO <branch>` approval for the integrated tree. No project, bot, or provider names are hardcoded: an empty policy classifies nothing as owned, so nothing retires. CI dispatch is configured separately as the host-only generic driver `[drivers.ci_dispatch]`; its host-writable `observation_queue` is the explicit operator grant, and omitting the driver leaves `vcs_request` unusable even for a role that holds it.

`ci_branch` (default `""`) names the operator-selected CI/reporting branch. It is exposed as
`ci_branch` in full and delta prompts, but only to roles holding the `vcs_read` engine tool; every
other role sees `null`, and an empty value reads as `null` everywhere. `ci_wake_extra_branches`
(default `[]`) adds up to 64 valid branch names to the wake set; the effective set is the
deduplicated nonempty `ci_branch` plus these extras. Thus absent/empty extras preserve
`[ci_branch]`, while an empty `ci_branch` and no extras still fails closed. Extra names use the VCS
branch-name validation rules; malformed entries and arrays over 64 fail configuration load. Every
full and delta opening carries a fixed `external_check_wake` key (never gated by a section): bounded
facts, one per waking subject/revision, with the non-passing-check count and an incompleteness flag;
these facts appear only when a delivered cached-CI event digest matches the selected failure
rows in the same poll snapshot used for the opening's head state, summary, publication gap
and work-order review. A concurrent poll takes effect at the next opening. `details` points
to status and log reads only with `vcs_read`, a visible workspace and a configured adapter;
otherwise it is null. The section also includes one-shot `conclusions`: at most eight entries, oldest dropped first, each naming a CI run this
role requested that has concluded, as `{request_id, publication_id, sha, workflow, conclusion,
branch, moved}` where `branch`/`moved` are omitted when unknown and `moved` counts the branch's
publications after that exact receipt, including repeats of the same SHA (0 is the head; null when the line was rewritten or the
order incomplete). An entry is named once in the opening that carries it and then consumed at the
dispatch handoff, a success exactly like a failure. Only serialized conclusions
receive credit. Skipped admissions, ephemeral runs and child units do not read the requester
list. If a resumed prompt falls back to full rendering, it reuses the same driver observations
and requester conclusions without appending duplicate queue evidence. Workflow, SHA and branch use the same bounds as the request and publication.
Its request identity is registered to the
original requester before adapter dispatch; an exact replay cannot re-enroll it after handoff. The
list is a courtesy record, never authority, so a missing, damaged or overflowed entry hides a
conclusion and settles nothing. Each `vcs-ci-conclusions-<role>.json` is at most
1024 bytes, exactly `{version: 1, pending: [request_id, ...]}` with one to eight
distinct lowercase 64-hex IDs, oldest first. The last removal deletes the file.
An unreadable or invalid record is not proof of absence: registration refuses to
replace it, and interrupted reservation recovery refuses to infer a new owner
until the record is repaired.

Every full and delta opening also carries a fixed `ci_head_state` array, gated
only by the `vcs_request` capability (other roles receive `[]`) and never by
the optional `ci` section. It contains one bounded row per configured CI
branch (one primary plus up to 64 extras, at most 65), sorted by subject, with
`{subject, revision, runs, requests, checks, no_head, no_evidence,
may_be_incomplete}`. `revision` is the injected upstream ref or newest
publication receipt for that branch. `checks` contains at most four unique
`{check, result}` facts (`result` is only `success` or `failure`) observed in
the shared poll cache for that exact revision; the check outcome does not
require a run identity. `runs` and `requests` each contain at most eight opaque
identity strings at that exact branch/revision: run IDs from the poll cache,
and request IDs whose `publication_id` is carried by a receipt of that branch
at the revision. Request matching uses one shared newest-first scan across
configured heads, bounded by each branch's earliest head publication window;
the candidate budget is spent during validation before date filtering.

`no_head` marks a branch with no ref or receipt. `no_evidence` is true only
for a nonempty revision with no check, run or request facts; a passing check is
evidence even when its run ID is absent. These are observations, not a combined
passing/failing verdict, request state or later-revision coverage; a request
for another branch never appears even when the SHA matches. A head is covered
only by a fresh, complete status response bound to that exact branch and SHA;
global poll health does not prove that a rotating window queried a branch or
that a recorded result still matches its moved head. Validated positive check
facts remain visible when this binding is absent, but the row is incomplete.
Unreadable or invalid evidence, stopped scans, a reached check/identity cap,
an exact-head receipt page truncated so another publication ID for that head
could be hidden, and request-window scans that cannot establish completeness
are marked `may_be_incomplete`. Page fullness past a branch's publication window is not
incomplete; candidate exhaustion before it is. The example driver keeps UTF-8
detail within 1 MiB under its 2 MiB call envelope. Without the declared
`ci_head_state` driver, or when it refuses or returns invalid detail, the array
is empty. Its observation is not a wake or CI request. The optional `ci`
section remains a separate `ci_summary` aggregate and never carries per-check
rows. Cached CI admission still requires a pending declared `ci_wake_queue` event, and
receipt-pinned waits remain independent. Unknown config keys fail load;
`ci_branch` is at most 256 characters and contains no whitespace.

Full and delta openings include `publish_gap` for `vcs_publish` or `vcs_request`
roles (otherwise null) as `{"branches": [...], "may_be_incomplete": bool,
"trust": "recorded-local-untrusted"}`. Each retained publication branch
contributes one row in branch name order, independent of `ci_branch`.
The smaller of `publication_evidence.name_processing_limit` and `record_limit`
bounds receipt validations across the opening projection. Heads take priority
in branch order, then history uses the remaining budget in that order. Omitted
branches set top-level `may_be_incomplete`. Per branch, from the newest
receipt (`head`), `gap` counts publications since the nearest receipt with a
recorded run or observed check (`ancestor`, possibly the head, carrying its
`recorded_at` publish time when the receipt has one). `pending`
lists those newer publications nearest first as
`{publication_id, published_sha, snapshot_id}`; two receipts at one SHA count
twice and are never collapsed. A branch-line assertion names
`branch_parent`: the earlier publication on the branch it contains, or null
when it starts a new line after a rewrite. The assertion is either recorded
with the receipt or stored in an exact-receipt-bound sidecar. The walk follows
only asserted containment, so a run on
an earlier line never covers a rewritten branch and a receipt without the
assertion is unknown rather than assumed to continue. A current schema-3/4
receipt without `snapshot_id` remains an exact recorded branch/SHA fact, but
makes no claim that a particular local snapshot was published; retired schema-1/2
receipt forms are refused. Schema 5 adds that exact snapshot binding. No remote
ancestry proof is involved.
Before the first run, a complete history counts every publication. A run on one
branch does not close another branch’s gap. Validated request `workflows` carry `{workflow, run_id, result}` where
`result` is the request record's own sealed terminal conclusion
(`success`/`failure`) once its run is completed and observed, else
`unknown`: no observed check, unrelated check or another attempt
establishes a workflow conclusion. `observed_checks` are the independent
`{check, result, run_id?}` outcomes from the exact branch and SHA in the poll
cache, reusing its validation and keeping rows without an identity; they are
shown independently of the workflow result. Each list shows up to
eight entries. Per-branch `may_be_incomplete` flags omissions and the top
level repeats any branch or inventory incompleteness; per-branch `gap: null`
means no established answer for that branch and `reason` names why:
`unreadable_request_evidence` (a request record or seek file could not be
read), `incomplete_observation` (the poll cache admits dropped rows),
`history_budget_exhausted` (the shared evidence budget stopped traversal
before a tested receipt or the end of its asserted line),
`unreadable_publication_evidence`
(a receipt or inventory failed validation), `unrecorded_line` (a receipt
predates the line assertion, so older receipts are unknown), `line_broken`
(the asserted parent is not the next retained receipt) or `no_run_on_line`
(the line is complete and holds no run; `gap` counts its publications).
`reason` is null for an ordinary known distance.
Openings read `branch-heads.json` and the compact summaries in each branch's
durable history archive, including retired receipts whose full payload has
been reclaimed. Each yielded summary is checked against live receipt bytes or
an exact retirement witness; a tested head ends the walk before any older
summary is read, so cost follows what the answer needs. A receipt's native
`branch_parent` stays in its compact summary after the full receipt is gone;
a retrospective assertion is checked against the exact receipt digest in
its history row. For an archived row, only a validated empty seek or its
durable retirement witness for the exact publication and SHA establishes no
CI requests. The internal 100-row
read chunk is not a coverage limit: traversal continues until a tested receipt,
line boundary or shared evidence bound. Losing both receipt and
seek is not evidence of retirement. Stale, corrupt or incomplete evidence
fails closed without a fallback scan; missing or obsolete inventories require
[offline preparation](operations.md#publication-key-index).
The local, untrusted projection never polls, writes or dispatches.

CI observation retention is configured independently of polling and presentation.
A recorded failure is kept until its check concludes again: a later failure for
the same check replaces it and a success clears it, while a moved head, an
empty answer or a pending/cancelled run answers nothing and keeps it visible.
Each failure/success mapping retains at most 2048 rows, a fixed local safety
ceiling (not a provider contract). Invalid types, ranges, or effective products
fail configuration load; malformed runtime overrides fall back to 128 branches
and 16 rows per branch. Selected wake branches are reserved before unrelated
cache entries consume the retention capacity; this does not override existing
stale-ref pruning, so deleted refs are still removed. Remaining branches follow
the existing insertion-order normalization and sorted-name eviction. Wake
projection covers all retained selected rows within 2048; the prompt still
projects at most 32 failures. The 1024-check VCS status-parser cap,
64-extra-branch wake-set cap, and per-tick polling settings are unchanged. No
additional store or adapter behavior is introduced.

A refresh rejects a ref tree containing both a file and a descendant (such
as `topic` and `topic/head`) before pruning the previous view. Both daemon
polls and writer `sync` use the same host refresh. The injected count covers
all validated refs, including unchanged files whose exact bytes and read-only
mode were verified without replacement. `inject_refs` writes read-only (`0o444`) files
under the project-local harness store `upstream-refs/*` (a sibling of
`workspace/`, at most 4096 refs; stale entries pruned on refresh; symlink
escapes refused), so harness state never appears in the product working
tree and product tooling (e.g. Git) never sees it. A missing store starts
empty. An unreadable subtree, link or special file makes the inventory
unavailable, not a partial list of live branches. Refresh checks the whole
inventory before pruning; repair unsafe entries offline.

Declaring `[vcs]` selects the virtual workspace view, even with `command = []`
(which disables refresh, not the cached view). Without the table, the workspace
owns this path like any other: `files` and `read` never consult the ref store,
and ordinary snapshot and exclusion rules apply. With the table, `files`/`read`
tools serve the store read-only under the virtual prefix
`refs/remotes/upstream/*` (read roles included; `none` sees none);
snapshots capture the workspace only, so host refs never affect `code_digest`.
The same workspace path is a reserved virtual namespace: captures report and
omit entries there (`reserved`), plain-directory import refuses them, and
`read` refuses collisions, including links in parent components. Mizu does not import or delete workspace copies.
Before using the virtual refs, operators must remove obsolete in-workspace
cache files offline and relocate genuine project files out of the reserved
prefix. Content stays `external-untrusted` until merged and verified.

The `sync` tool refreshes that view on demand: it calls `fetch` on the
adapter, then `inject_refs` into the project harness store, and returns the
bounded summary above. It requires the `sync` capability (writable workspace
only; `sync` on a read/`none` role is refused at load for configured roles
and at call time for replaced roles, and consultation roles cannot hold it).
Without the grant the call is refused before any adapter spawn. Merging or
rebasing `upstream/main` stays worker policy: ordinary workspace edits,
then `verify` and publish. No silent auto-merge runs in the mechanism.

Daemon polling is an explicit opt-in (`poll_enabled = true` plus a
configured `command` and host-only `wait_driver`); by default the daemon never
schedules a poll deadline or spawns either provider program. A changed
configuration reopens the project with fresh polling and admission caches;
shared observations and timestamps remain on disk. Receipt-backed CI status and proposal reads
use only `wait_driver`, with its configured timeout no greater than
`poll_status_timeout_seconds`; they never fall back to the generic VCS
command. Other VCS poll operations retain their existing adapter route.
Cadence uses `poll_interval_seconds` (default 300 s). Polling is best-effort
host-side work with no capability check (operator-scheduled, not model
authority): each daemon iteration takes the per-project `vcs-poll.lock`
(non-blocking) and shares `vcs-poll.json` timestamps, so one project polls
once even with a daemon per role; a daemon that misses the lock skips the
tick. Under the lock, a daemon replaces the shared file only when its
canonical bytes change. An unchanged cache can still produce a queue wake.
Adapter calls are individually capped at
`min(timeout_seconds, poll_fetch_timeout_seconds)` for fetches and
`min(timeout_seconds, poll_status_timeout_seconds)` for cached-status reads.
Receipt-wait status/proposal driver calls are capped by the driver's configured
`timeout_seconds`, which load validation requires to be no greater than
`poll_status_timeout_seconds`. CI polls
at most `poll_max_branches` actual branches per tick. Cache selection and
poll targets share one post-fetch ref inventory. An unavailable inventory
fails that tick without status reads or inferring deletions. After status
reads, CI checks ref lifetimes again because a writer may have synced during
the calls. Work-item CI waits have a
separate `poll_max_ci_wait_targets` budget (default 16, range 1–64) for unique
receipt-resolved `(branch, SHA)` pairs, not items or candidate snapshots. A
bounded rotating window (or, with `change_stream_enabled`, the change-driven
selection below) queries each selected pair at most once per tick and
fans the parsed response out to matching current waiters, keeping separate
immutable per-item evidence and exact declared-check semantics. Each poll's
candidate scan and each delivery scan use separate publication inventories,
shared across waiters within that scan even for already terminal results.
After adapter calls the poller rechecks the binding afresh before recording
evidence. Failed reads advance the pair cursor too. The persisted `ci_wait_cursor` is exactly a
two-string `[branch, SHA]` pair or `null`; invalid values refuse the tick rather
than being silently reset. Operations must reset older cursor data to `null` before
upgrade (see [CI wait scheduling](scheduling.md)). Partial or ambiguous evidence
never resolves a wait. No unbounded waiter list is
retained; memory follows the target budget, parsed status-row limits and, in
change mode, one wait's retained candidate history.

With `change_stream_enabled = true`, receipt-wait observation instead consumes
at most one `changes` page per due tick, under the same lock and status-timeout
cap. Request: `{op: "changes", cursor?: str, limit: int}`; the initial cursor
is omitted. Response: exactly `{op: "changes", cursor: str|null,
subjects: [str], next_cursor: str}` with an exact cursor echo (null initially).
Cursors are opaque nonempty strings, at most 256 characters, without terminal
controls. Subjects are strings without terminal controls, bounded by the
requested limit (here `poll_max_ci_wait_targets`; protocol maximum 256) and
adapter response byte bound. Order and duplicates are preserved by the reader.
Exactly `{op: "changes", cursor: str|null, supported: false}` means unsupported.
Malformed, truncated, over-budget or failed reads are errors, not unsupported;
both paths select bounded full-read fallback for that tick. There is no retry
loop, and the tick timestamp advances on failures too. Disabled streams make
no changes calls and keep the existing status cadence/rotation.

The product subject `ci-status:<branch>` means CI status for that exact branch
**may have changed within the adapter's configured observation scope, including
previously published SHAs**, not just the head. The suffix uses `vcs.check_branch`.
Other namespaces are ignored; an invalid recognized branch triggers full-read
fallback. Subjects are invalidation hints, never terminal evidence. Healthy
pages select only invalidated targets and enrollment/retry targets: an empty
page across a cadence deadline makes no receipt-wait status calls once current
waiters are enrolled. A full status response is shared per exact branch/SHA,
not across different SHAs; declared checks and evidence stay distinct per item.
Publication waits use their stored pinned branch, not a later `ci_branch` setting.
The separate branch-head notification cache still uses its ordinary CI poll.

`vcs-poll.json` stores `ci_changes_cursor` separately from the local target
rotation `ci_wait_cursor`. A fanout page is drained across ticks using bounded
`ci_changes_pending` (`cursor`, `next_cursor`, invalidated `branches`, and an
exact-target `after` frontier). Only local target pairs are ordered; opaque
stream cursors are never compared. No new page is read until this page drains.
The stream cursor advances only after all matched targets have been observed
or durably enrolled for retry; terminal evidence is written before settlement.
Stationary empty cursors are caught up, not an immediate reread instruction.
Corrupt stream state forces bounded full reads and a fresh enrollment epoch.

Enrollment/retry bookkeeping lives in host-only `ci-wait-observations/<item>.json`:
`{epoch, rev, observed: [candidate-and-resolved-wait SHA-256]}`. It is advisory,
never delivery evidence. Each file covers only the current blocked revision and
at most retained-history-plus-one candidates; each enabled polling tick prunes
settled/removed waits, obsolete revisions and vanished candidates. New waits,
new receipts and new eligible descendants lack an observation and receive an
initial full read even with empty pages. Before a selected candidate's adapter
call its observation is durably removed: absence is also the retry queue, so
failed/incomplete calls cannot be forgotten when a page advances. Complete
nonterminal observations are recorded only after locked revision/receipt/candidate
revalidation. Missing/corrupt observation files cause re-enrollment; losing this
advisory state can add reads but cannot create terminal evidence. Target rotation
interleaves enrollment/retries with the ordered invalidated page drain, so a
stable enrollment/retry target cannot be starved by repeated branch hints.
Active request batches and their pending waits rotate as retries even on
quiet pages; they share the same per-tick target limit.

These serial calls have a finite per-tick bound, not a guarantee of finishing
within the 300-second default cadence: at defaults, a slow tick can take about
90 seconds for fetch plus branch polling and up to 240 seconds for CI-wait
status targets; one enabled proposal page adds at most one more status-timeout
cap; an enabled change page adds at most one further status-timeout cap.
The per-project lock prevents overlapping polls; shared timestamps keep
the usual cadence, though a tick that exceeds its interval makes the next
attempt due on the following daemon iteration. Proposal polling uses
the same status-timeout cap and cadence, but is separately opted in with
`poll_proposals_enabled = true`; the global `poll_enabled`, configured VCS
adapter, host-only `wait_driver` and `observation_queue` are also required.
It fetches at most one normalized page (up to 256
rows) per proposal tick, persists the opaque cursor in `vcs-poll.json`, and
resumes it next tick until `complete = true`; a non-paginated response without
a cursor completes the enumeration. Adapter, invalid-page, recording, and
poll-state persistence failures emit a bounded `proposal_poll` event with
`ok: false`, advance the proposal timestamp where state storage permits, and
keep the prior cursor so a page can be retried.
Successful rows go through `record_proposal_state` (message IDs derived from
the exact facts). Only an exact host append retry in the configured queue
counts as unchanged, while the message or its operation receipt survives.
A conflicting ID fails the page without advancing its cursor. A
complete enumeration publishes the bounded proposal-id to message-id inventory
before any row write and clears the cursor; a partial page never changes it.
That inventory is the only registration source for an exact `proposal_merged`
work-item wait, and a complete enumeration matching the pinned endpoints is the
only source of its merge evidence. Missing proposal rows never revise or close
a recorded proposal. Proposal observation performs no automatic close, merge,
or branch retirement; existing grants, human GO, provider atomic checks and
writer boundaries remain unchanged. CI polling
continues independently whenever `poll_enabled` is true, regardless of the
proposal flag. Failures become visible `upstream_fetch` / `ci_poll` events
(`ok: false`) and never publish a snapshot (injected refs stay
digest-excluded). Their existing timestamps advance on failure too, so one
bad adapter cannot busy-loop.

## VCS publish (M2 step 1: `vcs_read`/`vcs_publish` behind `GO <branch>` approval)

Same `[vcs]` adapter. The `review_verdict` role capability authorizes typed
review verdicts; it is a modifier of `finish`, not a callable tool. Any role name
may hold it, provided the role has `workspace = "read"` and `finish`, and lacks
both `delegate` and `vcs_publish`. Every holder is validated at config load.
Publication policy selects the holders whose exact approvals count, with no
scan or fallback to unselected holders or older receipts.

`[publication].reviewers` (default `[]`) is an ordered list of distinct,
nonempty role names. Each must already have an explicit `review_verdict`
capability and the independent shape above; selection does not grant it.
With reviewers selected, `required_approvals` must be an integer from 1
through the number of selected holders. With no reviewers it must be 0
(the default).

At least `required_approvals` distinct selected holders currently assigned to
the project must approve the captured code digest of the reviewed input.
Removing a role from `project.roles` excludes its cursor from readiness and
publication decisions without erasing its historical verdict or lowering the
threshold. A missing, malformed, stale, unauthorized or non-approve cursor
contributes zero, not a
veto: two approvals and one `changes_requested` satisfy 2-of-3. Copying another
holder's cursor cannot contribute an approval. The gate evaluates only each
selected holder's current cursor, never older receipts.

Defaults select nobody and grant nobody this capability: `vcs_publish` fails
closed even with human GO. Deselection does not revoke an explicit capability
grant. Human GO remains independently required even with sufficient typed
approvals. Publication is always explicitly writer-requested: satisfying GO and
the approval requirement permits a `vcs_publish` call but never initiates one.
The host provides no automatic publication trigger, timer, polling, cadence
policy, or predicate selecting which branches or paths may publish; those are
outside this product's scope. For one reviewer, grant the role `review_verdict` and set:

```toml
[publication]
reviewers = ["reviewer"]
required_approvals = 1
```

Alternatively, after explicitly granting each named role `review_verdict`:

```toml
[publication]
reviewers = ["reviewer", "auditor", "inspector"]
required_approvals = 2
```

The unit prompt exposes host-supplied `review_authority = {authorized, reviewed_snapshot}`
(including full and delta prompts). The reviewer supplies only `finish.review_verdict = "approve"` or
`"changes_requested"`. The host supplies `reviewed_snapshot`, `role` and `run`
from trusted unit context; these are not finish arguments. Findings and summary/state text never grant approval. Missing,
legacy prose, malformed or unauthorized verdicts never approve. Invalid finish
arguments are denied before sealing and can be corrected in the same unit.
A `wait_for_check` finish suspends observation without committing a cursor,
so it cannot include `review_verdict`. Give the verdict when the role resumes.
Bounded runs cannot approve. Consultations/delegations return advice only and
cannot issue typed publication verdicts, even when asked to use the reviewer role.

A successful top-level typed review creates one **unpublished immutable review snapshot**
with `review = {verdict, reviewed_snapshot, role, run}` and parent equal to the
input snapshot, plus create-only `runs/<run>/review.json` containing
`{snapshot: <review snapshot>, review: <same fact>}`. The receipt snapshot's
`author` must match both the verdict role and the cursor holder. The snapshot preserves the
reader's wake/lifecycle metadata. A review notification requires a well-formed typed
review, including a 32-character lowercase hexadecimal run ID. A wake is not
approval evidence. The persisted `observed/<role>.json` cursor
uses schema 1: it stores `schema`, `snapshot`, `code_digest`, `finished_at`,
`wake_generation_digest`, `state_digest`, `outcome`, `finish_effects` and
`progress`; a typed review adds the paired `review_receipt` and `review` fields.
Writer cursors contain only `schema`, `snapshot`, `code_digest` and `finished_at`.
Every reader requires schema 1, so an
unversioned or unsupported cursor is treated as absent and cannot supply a diff
base, scheduling observation or review. No runtime conversion is performed.
The observed cursor stores the reviewed input in `snapshot` and the immutable
receipt ID in `review_receipt`, keeping scheduler and diff ancestry on the input
while retaining the typed verdict separately. Snapshot and run cleanup refuse
an incomplete review pair or a mismatch with the cursor holder or input;
these local references protect evidence but do not authorize publication.
A diff base that claims a review must bind the role, input and host-sealed run
receipt. `on_change` suppression always requires both a snapshot ID and a matching
code digest. For reviewers it also validates the receipt and its run record;
a cursor that only records an observed input without a typed verdict remains
review-pending. It can be retried by the role's existing schedule or event
recovery cadence. No immediate internal retry is added. A typed
`changes_requested` verdict completes review of that exact input but never
approves publication. A no-verdict finish retains an already validated receipt
only when the code digest is unchanged; it advances other observation fields
without changing the review fact. The cursor keeps the reviewed input in
`snapshot` and immutable receipt ID in `review_receipt`; a no-verdict finish
on a different digest clears the prior receipt and stays review-pending, while
a new typed verdict replaces the current receipt for its reviewed digest. A
cursor that puts the receipt in `snapshot` or omits
`review_receipt` is not a review and cannot authorize. Invalid cursors do not
supply a review diff base; normal snapshot ancestry remains available. Review
receipt and input snapshots and the run receipt remain retained while the
current cursor references them; replacing or clearing that review releases those
roots.
Interrupted finalization does not
advance the cursor. Reads are constant-count per selected holder, receipt/cursor
JSON is bounded to 4096 UTF-8 bytes with no-follow reads, and malformed/missing
evidence cannot count toward the threshold. No automatic retry or external call
is made by the review gate.

`vcs_publish` requires the configured number of independent typed approvals of
its exact unit-opening snapshot **and** the unchanged captured code digest, in
addition to the existing recorded human `GO <branch>`. A state-only successor
with identical code inherits the approval; a changed code digest does not.
Publish the candidate as a local
snapshot, let the configured holders assess it, then publish externally from a
later writer unit without changing the tree. Worker-authored prose and shared
records are never review evidence. The run-local publication observation's
`review` field is a list of all counted typed review receipts in configuration
order, including for singular selection. It is not part of publication identity
or the publication receipt. This gate does not replace human approval,
verification, projection checks or immutable publication dispatch safeguards.

Full and delta unit prompts include the fixed field
`publication_state = {cause, verdict, reviewer}`. It describes
recorded evidence, not permission to publish or the status of a dispatch:

| Cause | Meaning |
|---|---|
| `published` | A validated recorded publication receipt matches the exact code digest of the opening tree, conclusive even when the receipt scan stopped. The local `published_snapshot` pin is not publication evidence. An empty page or read error falls back to review state. |
| `changes_requested` | The approval threshold is unmet and a selected holder requested changes for the current code digest. |
| `approved_queued` | Valid typed approvals for the current code digest meet the threshold; other publication gates still apply. This does not imply a dispatch has been queued. |
| `awaiting_review` | Review is configured, but the current digest-bound receipts show neither enough approvals nor a changes request. |
| `review_not_configured` | No publication review requirement is configured. |

Keyed receipt resolution for exact-snapshot waits reads a writer-owned index
in `evidence/publication-keys`, not a receipt-directory scan. The index records
a content digest for every receipt, a stamp of the publications directory and
an `incomplete` flag. Only schema 6 is accepted. With no index, a bounded
name probe must establish that no receipts exist; otherwise see
[offline preparation](operations.md#publication-key-index). A stamp or content
mismatch, a corrupt index or an incomplete rebuild raises `Denied`, never
treating changed evidence as absence. One CI poll loads that inventory, stamp
and indexed receipt bytes once for all its distinct keys and reuses only that
call-local observation; the next poll builds a fresh one. The observation keeps
the candidate validation and SHA checks of a single-key lookup, and never
enumerates receipt names when the index exists.

Every receipt write compares the index with the directory as observed before
the writer's own file was written (for an identical replay, before the replay
read). A changed stamp, an extra or missing receipt-like name, or an unusable
or incomplete schema-6 index forces a bounded rebuild from directory names; only an
unchanged view is appended to, and the written stamp is observed after the
write. Neither check can be satisfied by refreshing the old index stamp, so an
out-of-band name change can never be hidden. A rebuild keeps the valid receipts
and marks the index `incomplete` when an individual receipt file is unreadable,
oversized or invalid; duplicate identities, malformed receipt names and
configured scan bounds refuse the rebuild and the write. A valid writer call
therefore still records and indexes its receipt while an unrelated corrupt file
is present, but keyed lookups stay `Denied` until that file is removed. Removal
alone leaves a stale stamp; the next writer call rebuilds cleanly, clears
`incomplete` and restores keyed resolution. Receipts copied into an already indexed
store remain visible to ordinary listings but gain keyed resolution only
through such a writer rebuild.

Only `changes_requested` names a `verdict` and `reviewer` (the first rejecting
holder in configuration order); the other causes have null `verdict` and
`reviewer`.

`vcs_read` serves only `status`/`log`/`comments`/`proposals`/`acquire`/`artifacts`/`artifact`
and the local `publications` listing of recorded publication receipts, which contacts
no adapter and answers from the project's own durable evidence; the listing accepts
exact `code_digest`, `branch` or `published_sha` filters and returns one bounded page
(`publications`, `total`, `truncated`, `scan_stopped`);
`vcs_publish` serves only `push`/`pr`. Cross-path calls are `Denied`
(`vcs_read cannot publish`). Calls are host-side only, bounded by
`timeout_seconds` and `max_bytes`, and adapter observations remain
`external-untrusted`. Run-local `vcs-read/` and `vcs-publish/` evidence paths
are named in tool responses.

Held CI waits also use a host-only internal `ci_reachable` adapter query for
the exact pinned revision; it is not a `vcs_read` op and is never offered in a
role tool schema. The adapter owns that liveness answer; see the CI liveness
response contract in the adapter response section below and
[CI waits](scheduling.md#exact-sha-work-item-ci-waits).

`[ci_requests]` bounds seek growth and local scans for the `ci_requests` daily listing and
`ci_costs` view. Omission uses these defaults; unknown keys, booleans and
non-integers are rejected.

| Setting | Default | Range | Effect |
|---|---:|---|---|
| `name_processing_limit` | 10000 | 1–`MAX_USAGE_POLICY_COUNT` | Names processed after listing/sorting, including non-record names |
| `record_limit` | 1000 | 1–`MAX_USAGE_POLICY_COUNT` | Unique scan candidates, dispatch proof entries and pending retirement IDs (each separately); internal cost offsets are 0 through `record_limit - 1` |

There is no elapsed-time settlement policy. `MAX_USAGE_POLICY_COUNT` is
`min(9223372036854775807, sys.maxsize)`, an integer representation bound, not a
resource budget. The daily page maximum remains 100 and the cost page maximum
remains 8; public tool schema bounds are independent and unchanged. The
head-specific request read reuses the same bounds and stops at the head's
publication window, not a global oldest-first page. The reader still materializes
and sorts the complete `os.listdir` result before processing the configured
prefix, so it does **not** bound directory-listing memory. `scan_stopped` flags
omitted names or candidates; `total` counts validated dispatches, a lower bound
when scanning stops.

Every retained receipt owns a bounded writer-built seek proof,
`evidence/ci-requests/seek/<publication_id>.json`, including empty ones: the
publication writer creates the empty proof before the receipt is exposed,
under the existing publication, key-index and CI writer locks, so no dispatch
can commit a marker in between and no read ever certifies or rebuilds a
proof. Before creation the writer durably records a checksummed schema-1
record in `evidence/publication-keys/create-pending.json`, bound to one
publication ID. Its optional `history_transition` binds a retired receipt's
old branch-history stat, count and digest, the replacement receipt digest, and
the expected new history count and digest. The transition is written before
receipt exposure. On replay, only the exact old or prepared new archive
matching that proof is accepted; an unrelated archive change remains a hard
failure. A failed write or the next writer after interruption checks only that
record. It removes an empty proof only if neither receipt nor reservation
exists, never resets a grown proof, and clears the journal after cleanup or
receipt commit. Invalid journal data or a sync failure stops the write. Later
dispatches grow the same proof under that lock after preflighting the full
batch within `record_limit` and 64 KiB; an over-budget batch is refused without
partial proof, marker loss or adapter spend. An interrupted retired-ID
re-exposure keeps its old line assertion and retirement witness until the
replacement archive/index commit; replay that receipt before another receipt
write, or finish it with `complete-lines --apply`. Recovery of an uncommitted
reservation still requires this preflight because it would invoke the provider.
A missing or invalid proof fails closed without spending a run. The pending
journal accepts only this checksummed form; an earlier bare publication ID is
refused without rewriting evidence, naming
`evidence/publication-keys/create-pending.json`. Recover the journal with the
installed release before an upgrade; see the
[release preflight](releasing.md#current-formats-and-dependency-changes).

Ledger scans exclude the `seek/` directory and refuse obsolete flat files
`evidence/ci-requests/seek-<publication_id>.json` without converting or
removing them. The current layout is `{"version": 2, "publication_id":
"<64-hex>", "entries": [{"request_id": "<64-hex>", "date": "YYYY-MM-DD"},
...], "entries_digest": "<64-hex>"}` with unique request IDs sorted by UTC
dispatch date then ID. The digest covers the canonical entries array, including
when empty, to detect lost or changed entries. Proofs and retirement witnesses
are each bounded by 64 KiB. Lowering `record_limit` restricts dispatch and
new retirement IDs, not indexed reads, committed replay or pending cleanup.
Indexed reads revalidate only their own proof's markers and outcomes
(publication, SHA, identity, date, attempt and spend flags), without listing
unrelated files and without any shared scan or index creation or repair. A
missing, malformed, stale or ambiguous proof or candidate marks only the
affected publication's pages `incomplete`, never a complete absence or an
unvalidated identity. Global day and cost listings and CI wait quiescence
checks still use the bounded ledger, not publication filters.

Every request write first rotates the durable activity token at
`evidence/ci-request-activity.json` under the writer lock, before any dispatch,
outcome or resolution record. The token's content and filesystem timestamps are
a local identity for quiescence observation during a CI wait scan, never a
proof that a publication has no requests. Date windows use
midnight UTC; datetime windows are converted to UTC, and naive datetimes are
refused. Uncertainty from other publications in the same query still marks that
query's page incomplete.

Local publication-receipt reads have an independent `[publication_evidence]`
policy owner, shared by the CLI listing, runtime `publications` operation and
strict publication-CI wait resolution. Omission preserves these defaults;
unknown keys, booleans and non-integers are rejected.

| Setting | Default | Range | Effect |
|---|---:|---|---|
| `name_processing_limit` | 10000 | 1–`MAX_USAGE_POLICY_COUNT` | Names processed in sorted order after listing/sorting, including non-record names |
| `record_limit` | 1000 | 1–`MAX_USAGE_POLICY_COUNT` | Unique candidate receipt IDs validated, before applying filters |

This reader still materializes and sorts the complete `os.listdir` result
before processing the prefix: neither budget bounds initial enumeration or
directory-listing memory. The response remains one page of at most 100 rows,
with `total`, `truncated` and `scan_stopped`; `total` is a lower bound when a
budget stops the search. Ordinary listings skip corrupt records; strict CI-wait
resolution refuses corrupt or duplicate receipt evidence and never treats an
incomplete scan as proof of exact uniqueness. Standalone readers and work-item
stores use the same defaults when no policy is supplied. `record_limit` bounds
discovery scans and candidate listing, not the writer-owned key index: a rebuild
or writer index validation is bounded by `name_processing_limit` (names
processed) and the fixed `KEY_INDEX_BYTES` capacity, and a write that exceeds
one of those names that bound (a full index is not an incomplete scan).
Every receipt write collects receipts that nothing references: no
retained snapshot with the same exact code digest on any branch, no indexed
CI request or reservation naming the publication, no retained CI acceptance object or declared
queue citation, no retained work-item history dependency, no pending work-item
CI, publication CI or proposal merge wait, no lineage observation bound to the configured
promotion target, and never the newest receipt of a branch or the incoming
receipt. Native `branch_parent` ancestry is preserved by compact summaries
in the durable branch history archive, while retrospective assertions remain
in exact-receipt-bound sidecars. An unreferenced ancestor's full receipt
payload can therefore be reclaimed on a long forward branch without raising
`KEY_INDEX_BYTES` or losing lineage. Retirement is driven by references, not by index occupancy. Within
a current inventory, a write hits a capacity bound when its name scan exceeds `name_processing_limit` or the index
exceeds the `KEY_INDEX_BYTES` capacity, naming that bound. Reference discovery
is bounded by `record_limit`; any uncertain or corrupt evidence pins candidates
instead of deleting them. Only a validated empty CI seek proof with no
reservation rules out a CI request reference. A nonempty proof pins the receipt
without reading dispatch markers or outcomes; it does not establish a run or
its result. There is no age or count lifetime rule. These settings
do not change CI-request evidence budgets, dispatch or provider reads.

A requested page is capped by both budgets and reads the writer-owned key index in
`evidence/publication-keys` as a complete receipt inventory. Its schema-6
entries carry each validated receipt's ordering instant and exact filter
fields, so one bounded fixed-path read supplies the order, filters and match
count while only that page's receipts are revalidated from bytes and checked
against the same metadata; continuations therefore reach every indexed receipt
even when a directory scan would stop early, with a wider request yielding a
budget-capped page and a real continuation cursor. Strict listings and stale,
incomplete or mismatched schema-6 inventories use the bounded scan with its
`scan_stopped` semantics.

The top-level `[publication]` section owns the local Git HEAD command timeout:

```toml
[publication]
source_commit_timeout_seconds = 5
```

`source_commit_timeout_seconds` is an integer from 1 to `TOML_INTEGER_MAX`
(9223372036854775807), default 5 seconds. Omission preserves that default;
unknown keys, booleans and non-integers are rejected. The upper bound is TOML's
signed-64-bit representation ceiling, not a runtime-performance guarantee.
The value is passed only to the local `git rev-parse --verify HEAD^{commit}`
invocation in `source_commit`, including the installer's CI-evidence source
check. Cancellation, commit validation and the 4 KiB output cap are unchanged.
This setting does not affect the external adapter's `[vcs].timeout_seconds`
(default 20 seconds; range 1–16,777,216), CI timeouts, receipt-reader budgets,
or publication dispatch behavior. The 12 KiB CI request record cap (before
outcome diagnostics or terminal seals), 4 KiB caller-supplied lineage JSON cap, and 4 KiB local Git
HEAD output cap remain separate defensive read limits, not configurable reader
budgets.

The top-level `[project_import]` section owns the local Git command bounds for
the `mizu init` git-tree import:

```toml
[project_import]
status_timeout_seconds = 30
clone_timeout_seconds = 300
local_timeout_seconds = 15
```

| Setting | Default | Effect |
|---|---:|---|
| `status_timeout_seconds` | 30 | Wall-time bound for the source-tree `git status --porcelain` check |
| `clone_timeout_seconds` | 300 | Wall-time bound for the `git clone --no-local --no-hardlinks` import |
| `local_timeout_seconds` | 15 | Per-command bound for origin removal and the three managed `git config` writes |

Each value is an integer from 1 to `TOML_INTEGER_MAX`
(9223372036854775807), with the defaults shown. The upper bound is TOML's
signed-64-bit representation ceiling, not a runtime-performance guarantee.
Omission preserves the defaults; unknown keys, booleans and non-integers are
rejected. These are operator choices about how long a host may take, so a slow
host can be given more time without changing the mechanism. A command that
stops before exit reports its stop reason, elapsed time and, for a timeout, the
configured bound; it is not reported as a dirty source tree or as an empty
import failure. A real non-zero exit keeps git's bounded diagnostic.
Cancellation, output caps and clone contents are unchanged. The settings apply
only to the local git-tree import; they do not affect the external VCS adapter,
publication Git commands, CI timeouts or the import exclusion rules.

Log reads require `branch` and preserve the existing optional `sha` behavior.
When `check` is supplied, the request also requires an exact 40/64-hex commit
SHA and selects one exact CI check name:
1–256 characters, with the same C0/DEL/C1/bidi control rejection as status
check names. It is accepted only for `log`, passed unchanged to the trusted
adapter, and rejected on every other operation. For requests with `check`,
the adapter JSON response carries top-level `check` and `sha` echoes exactly
matching the requested values; absent or mismatched echoes are refused. Mizu
consumes these transport bindings, leaving the public log output shape unchanged.
Omitting `check` preserves the legacy full-log request/response behavior,
with or without the optional SHA. Both forms retain `trust: external-untrusted`,
the same timeout/output budgets, and
read-only grants; invalid arguments fail before invocation. This adds no CI
dispatch or retry behavior and no new authority to adapter observations.

The `vcs_publish` tool input remains `{"op", "branch"}`. After checking the
recorded human approval against the captured `code_digest`, Mizu reads the
source commit from the local workspace's Git `HEAD` (not a branch-status
observation). Missing Git, an unborn/unavailable HEAD, or a non-full SHA fails
closed. The source commit is distinct from the approved content digest:
uncommitted content still needs the exact digest approval, and the adapter
must verify the tree it actually publishes.

The adapter request is
`{"op", "branch", "digest", "source_commit", "publication_id", "projection_schema", "projection_algorithm", "projection_digest"}` plus, when project.toml `[vcs.lineage_target]` is configured, `lineage_target` (`repository`, `remote`, `target_ref`, `version`) naming the expected promotion target. The adapter observes that target and may return one fresh `lineage` object alongside `published_sha`; the product compares the response repository, remote and ref to the expected values independently and binds the descriptor identity and version into the new fact (schema 2).
The source commit is 40 or 64 lowercase hex; `digest`, `publication_id` and
`projection_digest` are 64 lowercase hex. `digest` acknowledges the approved
whole-capture `code_digest`, **not** the filtered Git tree's digest. The
separate projection identity is schema 1, algorithm `mizu-public-source-v1`
(at most 128 characters), and the SHA-256 of the canonical public-source
manifest. That manifest maps each curated distribution path to its `sha256`
and `executable` fields (no capture `bytes` field), using the inventory,
private-name exclusions and suffix rules in `mizu.distribution.source_files`.

`publication_id` is the SHA-256 of Mizu's canonical JSON bytes (sorted keys,
compact UTF-8, trailing LF) for
`{"source_commit", "code_digest", "branch", "op", "projection_schema", "projection_algorithm", "projection_digest"}`.
It binds both identities and excludes run and approval identity, so retries
of the same request reuse the same ID. Before external mutation, the
operator-owned adapter must establish the whole-capture target against the
approved capture/export material, not hash the filtered Git tree and call
that `code_digest`. Independently, it must derive the curated source manifest
from the Git tree it will publish and compare it to `projection_digest`.
Unavailable capture material or either mismatch must refuse publication.
The adapter echoes `digest`, all three projection fields and `publication_id`,
and returns `published_sha`: the exact published commit, 40 or 64 lowercase
hex. Mizu checks these acknowledgements, not an independent proof that the
adapter validated the capture. An integration unable to validate the capture
must not claim it did; an echo alone establishes no exact-tree match.
Missing, mismatched, abbreviated or malformed values are refused. A later
branch head or CI result never supplies a missing publication SHA.

Durable project evidence lives outside the workspace at
`evidence/publications/<publication_id>.{intent,dispatch,receipt}.json`.
Records are create-only under a per-ID lock and bounded no-follow reads
(8 KiB each). Every new intent uses schema 3 and binds `publication_id`,
`source_commit`, `code_digest`, `branch`, `op`, all three projection fields,
`approval` (operator approval message ID), and `run` (the originating run ID).
External receipts require the projection too: schema 3 without lineage,
4 with lineage, or 5 with an exact snapshot and optional lineage. Unprojected
records are refused; see [operations](operations.md) for offline rewrite
requirements. Intent persistence must succeed before dispatch.
Immediately before starting the adapter, Mizu persists the usual run-local
unknown-outcome mutation evidence and a create-only dispatch marker containing
`publication_id`. A validated adapter response permits a create-only receipt:
the complete intent plus `published_sha`. This receipt is durable before the
run-local final observation. Successful output exposes these receipt fields,
`published: true`, the project-relative `receipt` path, run-local `evidence`
identity, and `result` (the adapter response on first dispatch; validated
identity/digest/SHA fields on replay).

A receipt replay returns the original receipt identity without invoking the
adapter, while still requiring current human approval/digest/workspace gates
and recording a fresh run-local observation. An existing intent without a
dispatch marker can safely resume with the same ID. Once a dispatch marker
exists without a receipt, all retries refuse with the unresolved publication
ID visible, including timeout, cancellation, invalid response, or receipt-write
failure. This conservative boundary may leave an intent unresolved even if a
crash occurred before the adapter started. There is no automatic retry or
reconciliation operation in this slice; do not delete a marker to retry.
The `vcs_read` listing always offers `publications` and `ci_requests` to
roles with that grant, even without workspace access. Remote reads appear
only with a visible workspace and a configured VCS command. `ci_costs`
requires a visible workspace and its own observation driver with a queue;
the host checks that route before reading any statuses. The cost report
remains available without a VCS command, with missing provider coverage.

A `vcs_read` `status` call may bind directly to a retained publication with a 64-lowercase-hex `publication_id` instead of `branch`/`sha`. Mizu validates the durable intent, dispatch marker, and receipt, then asks the adapter for that receipt's branch and exact `published_sha` plus, when that project has `[vcs.lineage_target]` configured, its `lineage_target` descriptor; branch/sha overrides are refused. The adapter may return one fresh `lineage` object alongside ordinary CI checks; the product binds and projects it exactly as in the operations lineage contract (unconfigured stays `unknown`/`unconfigured`; stored lineage with a different integer schema is refused; changed descriptors stay `unknown`/`descriptor_mismatch` without rewriting). When `sha` is requested, rows for other commits are filtered out, so an empty result stays missing evidence rather than borrowing a later head. The returned publication identity and adapter response are retained in the invoking run as external-untrusted evidence. This read does not infer a complete check predicate or terminal outcome; receipt-pinned terminal predicates are available only through a blocked work-item CI wait with a caller-declared exact check set.

`vcs_read` also accepts `{op: "ci_costs", limit?: 1..8, offset?: int}`
(default limit 8, offset 0); no other filters. Offsets must be nonnegative and
below `[ci_requests].record_limit` (0–999 with the default policy), subject to
the independent public tool schema bound. Changing this policy does not change
that schema. It requires the existing
`vcs_read` grant and visible workspace, and never publishes or requests CI.
Unlike `ci_requests` (which remains local/provider-free and accepts only `op`),
it makes one ordinary exact `status(publication_id)` read per distinct receipt
in the page, at most eight; no current-head reads, extra probes or automatic
retries. Successful status evidence references are retained in each request
projection and in the outer run-local `vcs-read` evidence. Malformed/missing
receipts, unavailable providers or malformed status produce `status: unavailable`
and null evidence for that request, without hiding its dispatch or retrying.
Cancellation uses the existing status adapter cancellation path.

The result (also exposed at top level of its evidence envelope) has
`{days, observed_wall_seconds, measure: "runner_wall_seconds", coverage: "partial",
deduplication: "page_local", namespace, namespace_conflict,
conflicting_execution_day_observations, total, offset, limit, next_offset,
truncated, scan_stopped}`. Each day has `{date, requests, observed_wall_seconds,
timed_executions, coverage: "partial"}`. Each request preserves the validated
local dispatch projection (`request_id`, `publication_id`, `sha`, `date`,
`workflows`, `runs`, `covered`, `state`) plus `status_evidence`, `status`
(`unavailable`, `publication_mismatch`, `missing_checks`, `observed`), counters
`identityless_rows`, `unmatched_rows`, `matched_rows`, `running_rows`,
`missing_duration_rows`, `state_timing_conflicts`, and `unobserved_run_ids`. Running rows have
reported state `running`/`in_progress`/`queued`/`pending`;
`state_timing_conflicts` counts running rows that also report a complete interval.
Rows without a complete interval have a missing duration, which is not estimated
from the current time.
These counters describe observations, not distinct executions.

The validated request scan is shared with `ci_requests` and uses
`[ci_requests].name_processing_limit` and `record_limit` (defaults 10,000 names
and 1,000 unique candidate records). It enumerates the directory but retains
only the bounded lexical prefix plus one overflow name, excluding the real
`seek/` directory. Only `<64 lowercase hex>.dispatch.json` and matching
`.request.json` names are admitted. Unexpected names or overflow set
`scan_stopped` and prevent quiet certification. `total`
counts validated dispatches and is only a lower bound when `scan_stopped`. Rows
are ordered by UTC dispatch date then request ID. `next_offset` is null at the
scanned end; `truncated` also flags omitted earlier rows. Pagination is
positional, not a stable snapshot cursor if new evidence arrives. Deduplication
and subtotals are page-local: **do not add pages or repeated polls as daily
totals**. There is no completeness attestation in the adapter contract, so
coverage is always partial, even on an untruncated page. No timed, attributed
execution means `observed_wall_seconds: null`; zero requires an observed
zero-duration job. This is runner wall time, not billable minutes, credits, CPU
time or savings.


### CI artifact listing and text/byte-page reads

`vcs_read` with `op="artifacts"` requests one bounded listing page for an
exact `branch` and optional exact `sha`. `limit` is an integer (not a boolean)
from 1 through 256, default 256 (`MAX_ARTIFACTS`); `offset` is not accepted.
An optional opaque `cursor` is 1–256 characters without terminal controls.
Mizu forwards `{op: "artifacts", branch, sha?, limit, cursor?}` unchanged to
the trusted adapter (adding the default limit when omitted). Every response
must contain `{branch, sha?, artifacts, next_cursor}` and echo the exact branch
and, when requested, SHA. `next_cursor` must be null at EOF or a valid opaque
cursor. The returned page is `{op, branch, sha?, artifacts, next_cursor, trust}`.
Each row has `artifact` (a relative Unix path, 1–512 characters, no empty/`.`/
`..` components, leading slash or backslash), optional nonnegative integer
`size`, and optional 64-hex `digest`; omitted row metadata normalizes to null.

Only the current page is returned. Pass its non-null `next_cursor` to continue
with the same scope; neither a short nor an empty page implies EOF, and files
omitted from a page have not been reached. Missing/wrong scope echoes, missing
or malformed fields, and rows exceeding the requested limit are `Denied`.
There is no unpaged fallback, local cursor store/index, or automatic retry.
The adapter owns cursor scope/inventory validity; refusal of stale or
changed-inventory cursors propagates. Re-observe from the first page after
such a refusal rather than treating prior pages as a complete inventory.
Cancellation, timeout and response bytes use the existing adapter invocation
bounds (`vcs.timeout_seconds`, `vcs.max_bytes`). Supporting this contract is the
operator-owned adapter's responsibility; this client API does not deploy it.
Results and retained page evidence remain `external-untrusted`.


`vcs_read` with `op="artifact"` reads one retained text file addressed by
`branch`, `artifact` and optional exact `sha`. Omit **both** `offset` and
`limit` for the existing whole-file mode; supplying exactly one is `Denied`.
To page, supply both as integers (not booleans): `offset` is a UTF-8 byte
position from 0 through 9,223,372,036,854,775,807 inclusive (the intrinsic
signed-64-bit adapter arithmetic bound). `limit` is 1 through the configured
`vcs.artifact_page_bytes` (default 65,536 bytes). The default formula is
`min(131072, max(1, vcs.max_bytes // 8))`; an explicit value may be at most
`min(131072, max(1, vcs.max_bytes // 8))`, where 131072 is the intrinsic
`MAX_FRAME // 8` ceiling for worst-case JSON escaping (one UTF-8 byte to six
characters) plus the VCS record wrapper and the Bridge success envelope. A valid
page therefore fits the Bridge frame even though artifact byte pages bypass generic
`tool_results` paging and keep their own `next_offset` contract; `vcs.max_bytes`
still caps each invocation, so a tiny invocation budget can refuse even a valid one-byte page.
The shared tool schema exposes the maximum supported page setting (2,097,152
bytes), narrowed by runtime configuration; CI-cost reads retain their
separate 1–8 request limit and 0–999 positional offset bounds. Other VCS
operations do not gain paging.

The adapter request adds `offset` and `limit` only in page mode. A paged
response has exactly these fields:

```text
{artifact, digest, content, size, offset, next_offset, page_digest}
```

Whole-file mode also accepts the established adapter shape
`{artifact, digest, content}`. Mizu derives `size`, `offset`, `next_offset`
and `page_digest` from the UTF-8 content and verifies `digest` locally before
returning it; the normalized result carries the same seven fields. Page mode
requires the full shape above, so a legacy response cannot satisfy a page
request. A shape refusal names only bounded field identifiers (at most 8
names of at most 32 lowercase characters); values and arbitrary keys are
never echoed.

- `artifact` exactly echoes the requested relative name; `content` is valid
  UTF-8 text, without replacement/repair of invalid bytes or lone surrogates.
- `size` is the total file size in UTF-8 bytes, an integer from 0 through
  9,223,372,036,854,775,807 (the signed-64-bit protocol bound). Paged mode
  has no aggregate byte or character cap below that bound: only each returned
  page is bounded. Whole-file mode alone enforces `vcs.artifact_full_read_chars`
  (524288 characters by default), still subject to the invocation byte cap.
- `offset` exactly echoes the requested byte position (0 in whole-file mode).
  The adapter must reject offsets inside a UTF-8 codepoint or beyond EOF.
  Each page ends on a codepoint boundary and is at most `limit` bytes, possibly
  shorter to avoid splitting a codepoint. If the limit cannot fit the next
  codepoint, fail closed rather than return a no-progress page.
- `next_offset` is exactly `offset + len(content.encode("utf-8"))` before
  EOF, or JSON `null` **exactly** at EOF. Empty pages are permitted only at
  EOF (including offset 0 for an empty file). Out-of-range, wrong-echo,
  no-progress and inconsistent EOF responses are `Denied`.
- `digest` is the lowercase 64-hex SHA-256 of the **whole file's raw UTF-8
  bytes**, not `fs.canonical(content)` (the `acquire` contract is unchanged).
  `page_digest` has the same format and hashes just this page's UTF-8 bytes.
  Mizu recomputes and verifies `page_digest` on every response. It also
  recomputes/verifies `digest` for whole-file reads and any page containing
  the complete file (offset 0 through EOF). **A partial page's whole-file
  digest is an adapter assertion, not a locally recomputed hash.**

Callers assemble pages by the exact returned byte offsets, keep the same
revision/name, require consistent `size` and whole-file `digest` on every
page, and verify byte size and SHA-256 after assembly. Only that final check
binds the assembled file to the reported whole-file digest. Repeat reads
are read-only and safe to retry; no automatic page fetch or assembly occurs.
A changed size/hash requires discarding the partial assembly and observing
the source again, not mixing versions. Existing adapter timeout, response
`max_bytes`, cancellation and evidence recording apply to each request;
malformed metadata, digest mismatch or adapter failure yields `Denied`, never
fallback to a whole read. These integrity checks do not authenticate source
content: results and retained evidence remain `external-untrusted`. Supporting
this response schema and codepoint-boundary rejection is the operator adapter's
responsibility; this read-side API does not modify or deploy that adapter.

`status` responses are normalized to `{op, branch, checks: [{check, state, sha, url?, run?, started_at?, completed_at?, job_seconds?, group?, namespace?, attempt?, terminal?}], trust}` (at most 1024 checks; `check` 1-256 chars, `state` 1-64 chars, `sha` 40/64 hex, `url` max 4096 chars, optional `run` 1-128 chars without newlines/NUL as the opaque adapter run identity, stable per CI run across polls; omit `run` when the adapter cannot report it, in which case wake stays sha-keyed; optional `started_at`/`completed_at` timezone-aware ISO 8601 timestamps of at most 64 chars, which carry when a check started and completed so the job time of a run is derivable from the rows without a project-specific reporter; omit them when the provider cannot report them; when both times are present the completion must not precede the start (the comparison is on the parsed instants, so the same instants in another offset are accepted), an out-of-order pair is `Denied` for the whole response rather than a silently dropped row, and a row carrying both times also carries the derived `job_seconds` (at most seven days), which the product recomputes and never takes from the provider), an optional boolean `terminal` declaring whether the adapter knows the check has concluded (`true` settles an exact CI wait on this row, `false` keeps it unresolved, and an absent value leaves the product's legacy conclusion vocabulary in charge, since `state` is opaque adapter vocabulary)); malformed shapes are `Denied`. `log`/`comments` pass through with `trust: external-untrusted`. Artifact listing pages follow the scope/cursor contract above; `artifact` responses are normalized to `{op, branch, sha?, artifact, digest, content, size, offset, next_offset, page_digest, trust}` (see the byte-page contract above; whole-file reads remain available with the configured character cap (524288 by default)). Results stay `external-untrusted`; an unconfigured adapter fails closed as today, and any role holding `vcs_read` with a visible workspace may use both ops. `proposals` responses are normalized to `{op, branch?, proposals: [{id, state, head, base, draft, mergeable?, checks?, reviews?, url?}], complete?, cursor?, trust}` (at most 256 proposals; `id` 1-128 chars, `state` `open`/`closed`/`merged`, endpoints live `{repo, ref, sha}` or explicit tombstones `{deleted: true, repo, ref}` for removed forks, `draft` bool, `mergeable` bool or unknown, CI check rows reused with each row keeping its own tested sha (rollup checks may run on a merge commit rather than the head sha, so the adapter omits rather than misattaches them), `reviews` at most 64 `{reviewer, verdict, sha}` rows (`approved`/`changes_requested`/`dismissed`, each bound to the exact revision reviewed; absent means unknown, never none), `url` max 4096 chars). The envelope may carry `complete` (bool) and an opaque `cursor` (max 256 chars) for truncated enumerations: callers resume with the cursor, observation flows on partial evidence, and safe mutation stays blocked while required evidence is unavailable. A missing or truncated row never implies terminal disposition; only a reported `state` does. Proposal observations are appended as messages to the configured `[vcs] observation_queue` by `mizu_development.vcs_responses.record_proposal_state`: its id is derived from the proposal id and rendered facts, so identical facts append nothing while changed head/base/check/state facts append a new message. The body carries facts only, never per-run log URLs. Check details use a fixed 16-KiB UTF-8 budget; oversized sets retain a failure-first bounded preview plus a deterministic SHA-256 over all normalized check name/state/SHA facts, so omitted rows still trigger revisions and can be queried through `vcs_read proposals`. Missing rows in even a complete enumeration never imply closed, merged, or any other terminal state; only an explicit validated row can revise an existing record.
The daemon's private branch-head cache also accepts optional raw `status`
response metadata `sha`, `complete`, `truncated`, `scan_stopped` and `cursor`.
It records an exact branch/revision binding only when the response names a valid
SHA, explicitly declares `complete=true` for the full available status view,
has no truncation, stopped scan or cursor, and every returned check row names
that SHA, and every check row must be terminal: when a row includes `terminal`, it must
be `true`; without it, the legacy `state` must be `success` or `failure`.
Provider-specific final states such as `skipped` can complete the view only
with `terminal=true`. Only rows whose state is `success` count as passes and
can supersede an older failure for that same check when publication order or
proven Git ancestry establishes the failed revision is older. A terminal
skipped check cannot clear its own prior failure, while any nonterminal row
keeps the whole head incomplete. An absent/false completeness marker, a row
with `terminal=false`, or an unrecognized state without explicit terminal
truth cannot establish a complete projection.
The queried branch binds the branch dimension; a returned branch echo, when
present, must match it.
Other validated rows still contribute positive cached facts, but a response
without this exact binding cannot prove that a head had no observed checks.
Unlike `ci_inventory` for receipt-backed CI waits, this binding covers only the
provider's status view; it does not attest that no queued workflow exists.
This host-only cache metadata is never exposed as a provider verdict.

The adapter's `status` reply may also include top-level `runs`, an array of at
most 1024 independent `{run_id, sha, status, conclusion}` observations. Only
host polling retains this field, not `vcs_read status`. Each unique `run_id`
is the exact opaque ID from a request outcome (1–128 characters without terminal
controls); `sha` is 40 or 64 lowercase hex characters. For `queued` and
`in_progress`, `conclusion` must be null. For `completed`, it is a nonempty
safe string of at most 64 characters; only exact `success` is successful, and
every other provider conclusion (including `cancelled`, `timed_out`, or
`skipped`) is normalized to failure. Malformed or duplicate observations deny
the response. Omission is valid for generic waits
but cannot settle request-bound waits. These external observations share the
status response byte limit, completeness requirements and polling schedule.

Status execution identity is an optional complete bundle: existing `run`
(1-128 characters), `group` (1-128 characters), `namespace` (1-256 characters),
and `attempt` (integer, not a boolean, in 1..1073741824). Text identities are
nonempty opaque strings without terminal controls (C0/DEL/C1/bidi controls).
There is no numeric, URL, owner/name or other provider syntax requirement;
values are preserved exactly, with no trimming, case folding or normalization.
`group` need not equal `run`. Supplying any of `group`, `namespace`, or
`attempt` requires the entire bundle including `run`; a partial or malformed
identity denies the whole status response. Legacy rows, with or without an
opaque `run` alone, remain valid and explicitly identityless in costs; no
identities are inferred from URLs, names, timestamps or run strings alone.
The adapter attests one fixed namespace and an execution `run` equal to the
exact `vcs_request.runs[].run_id` recorded by CI requests. This is
external-untrusted adapter evidence, not independently authenticated provenance.
Conflicting namespace attestations within a cost page refuse attribution for
that page (`namespace_conflict: true`, `namespace: null`); an absent namespace
is also null, never inferred. The provider-specific `workflow_run_id`, `job_id`,
`run_attempt`, and `repository` status fields are not accepted. Previously
retained evidence is not rewritten.

`ci_reachable` is the internal liveness query used only by held CI waits, not
a role `vcs_read` op. The host sends exactly
`{"op": "ci_reachable", "sha": <40- or 64-lowercase-hex pinned revision>}`
under the existing `timeout_seconds` and `max_bytes` bounds, once and without
retry. The adapter replies
`{"sha": <the same requested revision>, "answer": "yes"|"no"|"unknown", "reason": <string>}`;
`reason` may be omitted for `yes`/`unknown` (normalized to `""`) and is bounded
to 256 characters without newline/NUL, C0/DEL/C1 or bidi controls. A `no`
answer requires a nonempty reason. The adapter owns reachability: Mizu infers
nothing from refs, dispatch records or poll state, and only a valid `no`
answer makes a held wait liveness `impossible` with that exact reason. `yes`,
`unknown`, malformed replies and adapter or transport failures leave the wait
pending. The answer stays external-untrusted and is never served through a
role tool.

Costs join only a validated request and matching publication receipt/SHA, then
status rows with that SHA and an exact execution `run` explicitly recorded in
the validated outcome (not `group`). Unknown dispatch outcomes remain unresolved
with no joinable runs. Execution identity is the exact
`(namespace, run, group, attempt)` tuple; identical observations count once,
different runs, groups and attempts separately. Incompatible durations, SHAs
or dispatch days for one execution are excluded and counted as conflicts,
not arbitrarily selected. Check times may cross midnight: the UTC dispatch
day, not completion or polling day, owns the observation. Existing receipt,
status timing, ordinary status settlement, run-based wake semantics and evidence
validation remain in force; no second persistent cost authority, identity
inference, new configuration or external adapter change is introduced. An
adapter adopting typed cost attribution must supply the complete opaque bundle;
an adapter reporting only legacy status rows continues to settle CI normally.


The daemon polls CI only when `poll_enabled` is true, on the same `poll_interval_seconds` cadence under the same per-project lock and shared timestamps: each tick derives branches from injected refs (all when they fit `poll_max_branches`, else a rotating window tracked in poll state so every branch is covered; the configured `default_branch` when no refs exist), calls `status` once per branch with the `poll_status_timeout_seconds` per-call cap, and persists failure/success evidence before publishing any configured CI wake event. The bounded `head_coverage` map records only status responses with an explicit valid SHA and complete, nontruncated view whose rows all match that revision; `ci_head_state` compares each entry to the current branch head and treats an absent, stale or moved binding as incomplete while keeping validated positive rows. Each successful tick refreshes the shared `vcs-poll.json` `failures` map and bounded `successes` evidence map (each using the configured retention, default 128 branches x 16 checks within 2048 rows): a recorded failure is cleared only by a same-check answer that is provably newer: explicit publication ordering, or a complete exact-head pass whose bounded pairwise Git ancestry check proves the failed SHA is an ancestor. The poller never fetches for this check; missing, unrelated or unprovable history leaves red intact. A failure on a complete exact head is retained even when cached same-check ages are unknown; an unplaced rollup cannot replace an existing answer. A request this installation dispatched is followed by its exact commit until its run concludes, polled success evidence is retained for cross-poll comparison, unpolled branches are kept, and refs that vanished are pruned. Green/superseding failure facts therefore update independently of role judgements. A projected failure is annotated `nondeterministic: true` with one validated `passed_on` branch only if the retained success cache contains the same SHA/check; this is informational, does not clear the failure or change wake/gate/retry behavior, and absence of an annotation is not proof of determinism because evidence is bounded. The daemon never turns cached failures into a fixed scheduler fact: its declared queue event wakes a configured reader, and the prompt projects bounded `external_check_wake` facts only when the local cache still matches the event digest; `started.json` labels the generic admission `queue`. Aggregate detail for other subjects is available only through the opt-in `ci` section, projected by the declared `ci_summary` driver from the same poll cache, and remains readable on demand. Roles holding `vcs_request` also receive fixed read-only `ci_head_state` evidence rows (`{subject, revision, runs, requests, checks, no_head, no_evidence, may_be_incomplete}`) scoped to each configured branch's exact published head: requests are attributed by their `publication_id` to a receipt of that branch and read by one shared bounded newest-first scan across all configured heads, stopping at the earliest head publication window rather than scanning once per head; a candidate budget exhausted during validation before that window marks the row incomplete, no verdict or coverage is inferred, and those facts come from the declared `ci_head_state` observation driver and are empty when it is absent or refuses; they create no wake and no CI request. Adapter errors leave cached facts untouched. Explicit branch lists longer than `poll_max_branches` are refused. Failures become visible `ci_poll` events (`ok: false`) and never publish a snapshot; `last_poll` advances on failure too so one bad adapter cannot busy-loop.

External publication requires recorded human approval (AGENTS.md: "no external publication without recorded human approval"): an operator-written `GO <branch>` message in the configured `[vcs].approval_queue`, authored by `operator` through `mizu queue PROJECT write`, whose title and body carry the `GO <branch>` line and a `digest: <code_digest>` line for the exact workspace digest at call time. A merge approval additionally carries `target:`, `proposal:`, `sha:` and `base:` lines matching the assessed proposal endpoints. The host checks the newest 512 queue positions without recording delivery. Only due, retained, unreplaced operator messages can approve; a delayed or superseded message, role authorship, a stale digest or mismatched endpoints cannot authorize the action. A pending queue mutation blocks the lookup until recovery. `vcs_publish` requires a writable workspace and is forbidden on consultation roles. CI status uses the dedicated bounded `vcs-poll.json` cache; configured `ci_wake_queue` readers receive cache-change events, and prompts offer bounded aggregate external-check wake facts only when the event digest matches the current selected failure rows (plus opt-in `ci_summary`), never per-check failure rows. Cached CI state without a pending declared queue message is not a scheduler or dispatch admission. `vcs_read` provides current per-job details on demand. Successes clear current failures and retain bounded evidence; they do not independently wake a role. Receipt-pinned work-item CI waits deliver a terminal verdict (success, or non-success when a named check failed or was cancelled) to their holder without changing task status. External PR observations use their separate explicitly enabled proposal path.
## VCS acquire (exact-revision external content)

Proposal IDs are opaque strings of 1–128 characters without C0, DEL, C1 or
bidirectional controls. Enumeration, acquisition, approval and disposition
apply the same validation.

`vcs_read` `acquire` materializes proposal content for assessment at an explicit scope: it sends `{"op": "acquire", "id", "sha", "scope"}` where `sha` is the exact head sha from the proposal record and `scope` is `"head"` (the head commit only) or `"full"` (the base revision through the head: every proposal commit), plus an optional `base_sha` pin with `"full"` taken from the observed base endpoint. The adapter returns `{"id", "sha", "scope", "digest", "content"}` plus `"base_sha"` exactly for `"full"` scope. `head` content is immutable for the sha but omits earlier commits, so it must never be treated as the whole proposal; review and integration acquire `"full"` so the receipt binds both revisions. The product checks the `id`/`sha`/`scope` echo against the request (a pinned `base_sha` must echo back unchanged; an unpinned `"full"` binds whatever base the adapter served), and recomputes `digest` locally as sha256 over `fs.canonical(content)` instead of trusting the echo. A moved head, a moved base, a scope mismatch, or a digest mismatch is `Denied`: the caller re-observes `proposals` and retries with the fresh revision pair, so a retargeted base with an unchanged head acquires fresh content under a fresh digest rather than passing as old evidence. No branch is needed: the endpoint travels in the proposal record, so fork heads resolve by id and sha alone. Provider fetching lives in the operator adapter, which labels the immutable scope it actually serves; the generic request, validation, receipt, and retry discipline live in the product. Results stay `external-untrusted` with per-invocation `vcs-read/` evidence files named in the response `evidence` path. `acquire` mutates nothing and needs no grant; final disposition and retirement stay separate operations.

## VCS retire (branch lifecycle: classify, then retire owned only)

`classify_branch` sorts every ref into `owned` (temporary integration branches under configured `owned_prefixes`), `protected` (exact `protected_refs`, always wins), `external` (pull/fork namespaces outside local heads), `tracking` (`refs/remotes/*`), or `other` (active work of unknown ownership). Prefixes match on component boundaries (`mizu` owns `mizu/x` but not `mizu-x`). `vcs_retire` serves only `{"branch", "expected_sha"}`: it refuses without `retire_grant = true`, refuses every non-owned class (protected/external/tracking/other are preserved, and a failed call implies nothing about the remote ref), refuses early while a recorded proposal observation still openly references the branch at head or base (naming the blocking proposal ids), then sends `{"op": "retire", "branch", "expected_sha"}`. The adapter must delete only when its current head still equals `expected_sha` AND no live (non-terminal) proposal still references the branch — one atomic provider step, never a separate observe-then-delete round trip — and echo `branch`/`sha` with `deleted: true` plus `live_refs` naming the blocking proposal ids it checked (empty on success), else the call is `Denied`. Recorded observations may be stale, so the provider affirmation is the fresh authoritative check; a provider that cannot enforce the atomic check must answer `deleted: false` instead of pretending, and the limitation surfaces as a refusal, never as an unchecked delete. Tombstoned (deleted) endpoints reference nothing live, and CI records never block. The lifecycle order is integrate, then `GO`-approve, then `vcs_dispose`, then re-observe `proposals` until the terminal state is recorded, and only then `vcs_retire`; a closed-unmerged proposal is not proof its commits are disposable. Evidence lands in a per-invocation `vcs-retire/<uuid>.json` file named in the response `evidence` path, with the classification.

## VCS CI requests (exact publication)

`vcs_request` takes exactly one locator (`branch`, `publication_id` or
`snapshot_id`), 1–8 distinct workflow names, and an optional integer `attempt`
(default 1). A branch resolves to its newest recorded publication and is
re-resolved once if it moves before dispatch; a `snapshot_id` resolves through
the same checked key inventory as receipt waits, not a discovery scan. Exactly
one retained receipt across all branches must carry the snapshot code digest.
Missing, stale, incomplete or corrupt evidence cannot authorize dispatch.
Passing multiple locators, or none, is refused. The role needs `vcs_request` and the operator must declare `[drivers.ci_dispatch]` with a host-writable `observation_queue` and no `roles`; the driver is never exposed through the model-facing driver tool. The shipped `mizu_development.ci_dispatch` policy validates the provider response, while `mizu_development.ci_requests` remains the authority for durable attempts, retries and waits. Normalized per-workflow facts are appended idempotently to the declared queue for readers; they are a derived projection and never drive correctness. The kernel supplies bounded generic driver transport. A typical declaration
is:

```toml
[drivers.ci_dispatch]
command = ["/absolute/path/to/provider-adapter"]
observation_queue = "ci_dispatch_observations"
# No `roles`: only trusted host policy may invoke this operation.
```

`mizu configure` creates the queue and leaves an optional driver example
commented; the operator supplies and reviews the actual provider adapter. The
driver receives:

```json
{"op":"request_runs","publication_id":"…","sha":"…","workflows":[{"workflow":"unit","request_id":"…","attempt":1}]}
```

The SHA comes from the publication receipt, never a branch head. An attempt
key binds publication, exact SHA, sorted workflow set and attempt number.
For one workflow this is its `request_id`. For several, the set key is the
batch ID; each member's `request_id` binds its individual attempt key and
that batch ID. Before dispatch Mizu writes one create-only marker per member,
never an aggregate marker. New dispatches use the durable member ID on the wire.
`reconcile_runs` uses the same singleton request shape for already-marked
unresolved workflows and must only observe, never dispatch. Outcomes stay
keyed by `(request_id, workflow, attempt)` so siblings reconcile
independently. Both operations return `{"publication_id":…, "sha":…,
"outcomes":[…]}` with exact publication and SHA echoes. Mizu appends each
normalized per-workflow result to `ci_dispatch_observations` using a stable
message ID, so replay repairs a partial projection without duplicating it.
Unknown and later-resolved outcomes may therefore appear as distinct history
facts; the queue is readable, bounded by its configured retention, and never
authorizes retries or settles waits. Each outcome row echoes
`workflow`, `request_id` and integer `attempt` and adds one of:

- `"outcome":"run"` and `"run": {"workflow", "run_id", "head_sha", "url"}`;
  `url` is optional, `run_id` is required, and the workflow and SHA must match.
- `"outcome":"not_dispatched"` and `"reason_code":"pre_dispatch_refusal"` or
  `"provider_rejected"`. Emit this only with positive evidence that no run could
  have been created for this attempt; absence from a provider listing is not proof.
- `"outcome":"unknown"` when the provider outcome is not established.

The last two variants may include an informational `diagnostic` string, bounded by `[drivers.ci_dispatch].diagnostic_bytes`. Extra,
duplicate or malformed rows invalidate the response. A well-formed short reply
preserves validated outcomes and reports omitted workflows as `unknown`. Missing,
failed, oversized or timed-out calls leave markers unresolved. Adapter bounds
and cancellation still apply. By default, a call with any requested workflow
lacking every earlier exact attempt's durable `not_dispatched` proof cannot
start a new numbered attempt. When `vcs.ci_retry_unresolved = true`, an
explicit new attempt may follow earlier unresolved exact attempts, accepting
the risk that a delayed provider run will duplicate it. Known runs, missing
history and invalid evidence still block. Earlier markers and any later run
remain keyed to their original request ID, workflow and attempt; Mizu never
rewrites `unknown` as `not_dispatched`. When a retry follows unresolved
history, the result's `retry_after_unresolved` field (also retained in request
invocation evidence) names the new attempt and its exact unresolved
predecessor IDs. Each entry carries the new member request ID, workflow and
attempt plus the exact prior request IDs and attempt numbers. The predecessor
set is recorded while the reservation lock still protects the admission
snapshot, so later reconciliation, clock skew and reservation recovery cannot
rewrite it. This is audit context, not a rewritten outcome. This policy does
not retry automatically. It gates fresh reservations; an
exact durable pre-call reservation is already admitted and recovery completes
that intent without re-evaluating the setting. This includes **all** recorded
actions at each earlier number, even if a workflow appeared alone and in a
batch at that number. Replay prefers the exact
set; a subset must identify one covering action unambiguously. Request just the
eligible subset; other workflows are not resent. Replay after commit never
sends a dispatch and does not combine recorded and new workflows. A complete
per-publication reservation stays present while markers, index entries and run
activity are written; another batch is refused until the exact intent is
recovered or committed. A crash or write failure before commit
leaves that intent for exact replay to complete. Removing it after all evidence
is ready is the durable point of no return immediately before the provider call;
complete markers without an intent therefore replay by reconciliation only.
See [CI dispatch uncertainty](ci-acceptance.md#ci-dispatch-uncertainty-independent-of-acceptance)
for ledger and risk handling.

Under `evidence/ci-requests/`, `<request_id>.dispatch.json` stores
`request_id`, `publication_id`, `sha`, singleton `workflows`, `attempt`,
`dispatched_at` and `covered` (`[]` for none). Only grouped members carry
`batch_id` and `batch_workflows`; both are required for every member. The
complete sorted workflow set must include this member, satisfy the request
bounds and yield `batch_id` under the publication ID in the record. A
standalone record has no batch fields and its `request_id` must recompute as
the singleton key; a grouped member's `request_id` must recompute as the
member key for its `batch_id` and `batch_workflows`.

These fields are not role inputs. Fresh and recovered reservations send the
current publication ID and the exact ledger request ID (singleton or
member). Records carrying unknown fields, including fields from a superseded
record form, fail validation. Records written under a superseded publication
identity fail closed and are re-dispatched rather than translated.
Reconciliation queries the publication and ledger request ID named by the
record. Tool results and ledger references use current durable IDs.

The current records do not accept the retired `possibly_duplicate_spend` field.
The default retry policy requires every earlier numbered attempt to have a
validated `not_dispatched` outcome; `vcs.ci_retry_unresolved` can explicitly
permit an unresolved predecessor, but never changes its record or permits a
retry after a known run. Missing, unreadable or invalid history blocks it.
The pre-call journal is `seek/<publication_id>.reserve.json`.
An unresolved attempt has no terminal record. `<request_id>.request.json`
repeats the marker fields with `requested_at` instead of `dispatched_at`
and either one validated run in `runs` with no `outcome` field, or
`runs: []`, `outcome: not_dispatched`, `reason_code` and optional
`diagnostic`. Both records require explicit `attempt` and `covered`.

Before writing a run outcome the host enrolls its batch under
`seek/active/<publication_id>.<batch_id>` (JSON `null`, singleton ID for a
standalone request). These names schedule bounded exact status polling, not
proof of dispatch or completion. Under the request lock, the poller atomically
adds `terminal: {conclusion, binding}` once to each completed run outcome
(up to 128 extra bytes). `conclusion` is `success` or `failure`; `binding` is
SHA-256 of canonical `[outcome_without_terminal, conclusion]`. Provider fields
never change. The name remains for retry until the batch is settled and any
applicable snapshot-author fact is durable. Replay uses the same evidence,
without dispatch. Unexpected fields are invalid.

`seek/active-index.json` is the exact current JSON object `{"version":1}`.
Each active hint is a `seek/active/<publication_id>.<batch_id>` file containing
JSON `null`; both filename components are lowercase 64-hex IDs. These names
schedule bounded observation only and never prove request or run state. An
unsupported integer marker version is refused with found/expected versions;
malformed or extended markers are invalid, not converted. When the marker is
absent, Mizu initializes it from a bounded strict scan of current retained
request, dispatch and outcome records, enrolling each live outcome before
writing the marker. If `name_processing_limit` or `record_limit` makes that
inventory incomplete, initialization leaves the marker absent and reports the
uncertainty; it never treats the active set as empty. CI polling still checks
independently validated exact work-item wait targets and reports the
initialization error alongside any results. Increase the relevant bound if the
retained inventory must be fully enrolled.
For exact ID mapping and offline preparation
see [CI evidence before installation](operations.md#ci-evidence-before-installation).

The tool returns `outcomes` (one row per requested workflow), the known `runs`,
and a deterministic aggregate `request_id` for the submitted set. `covered`
accepts at most 16 work items (2048 canonical UTF-8 bytes for the array).
The tool returns `id`, `rev` and sorted `checks` per item. The ledger also
pins the wait kind, publication, branch and SHA on each row for independent
validation. The pinned array is bounded to 6 KiB; a long branch may require
fewer items. Both limits are checked before dispatch.
Coverage is validated before dispatch and is applied only after at least one validated run
from the request is recorded. Each covered wait requires its own complete
listed check set for success; missing checks after run completion give that
wait a terminal failure that names each absent check as a `missing`
observation, not an empty check list.

For a receipt-pinned `ci` wait, the existing exact status poll also records a
`ci_cancelled` notice when the holder subscribes to generic `wait` events in
`event_wakes` and the exact check set is not yet terminal. The
first qualifying check in normalized name order must have exactly one matching
name, the pinned SHA, `state="cancelled"` and valid `completed_at` in a
complete response. One notice per waiter revision coalesces subsequent
cancellations. The notice names the receipt,
branch, SHA and one external-untrusted check (including run if present).
The configured queue recipient receives it on `work_wait_results` (include `ci_cancelled` in the
queue's required `kind` values); other holders receive it in `wait_events`.
Terminal evidence or waiter replacement suppresses new notices. An already
queued notice remains pending until explicitly acknowledged. `ack_events`
confirms only the selected delivery. It grants no dispatch
permission and changes no work item. A complete exact set of terminal checks
(`success`, `failure` or `cancelled`) settles the wait: a cancelled check is a
finished observation of that revision, so it delivers a non-success terminal
result with its own independent delivery and token instead of leaving the wait
pending forever on a run nobody will complete.

## VCS dispose (final disposition after approved integration)

`vcs_dispose` serves `close`/`merge` (`{"op", "id", "sha", "base", "target", "branch"}`): `branch` names the integration branch holding the approved tree, `id` names the proposal, `sha` is the exact assessed head, `base` the exact assessed base, and `target` the assessed target branch. Close is routine terminal reconciliation behind `close_grant = true` alone. Merge promotes the tree behind `merge_grant = true` plus a recorded human `GO <branch>` approval for the current `code_digest` (checked before the adapter spawns), so main/release promotion without a matching approval is refused. The merge approval must additionally bind the assessed destination and proposal endpoints with body lines `target: <branch>`, `proposal: <id>`, `sha: <head>`, and `base: <base>` naming exactly the merge arguments: a digest-only approval, or one bound to another target or other proposal content, never authorizes the merge (a moved head, moved base, or retarget refuses until the operator re-observes and re-approves). Either op then sends `{"op", "id", "sha", "base", "target"}`. The adapter must act only while the proposal is still open at all three assessed endpoints (compare-and-dispose immediately before action: a moved head, a moved base, a retargeted proposal, or an externally superseded proposal refuses) and echo `id`/`sha`/`base`/`target` with the terminal state (`close` ends `closed`, `merge` ends `merged`), else the call is `Denied`. Tree-content approval stays local to the `GO` gate: the adapter contract binds endpoint identity only, never pretended content atomicity. Disposition is explicit per action: no automatic merges, no bot rules, and the main promotion flow is untouched. A failed call implies nothing about the remote proposal; reconcile by re-observing `proposals`, which revises the recorded observation on state change. Evidence lands in a per-invocation `vcs-dispose/<uuid>.json` file named in the response `evidence` path (with the approval for merges). Safe mutation stays blocked when required evidence is unavailable: tombstoned heads carry no sha to dispose, and an incomplete enumeration never implies terminal disposition.

`close_if_adopted` is an additional explicit `vcs_dispose` action, not polling and not an automatic response to observing a proposal. The role needs the `vcs_dispose` capability and both independent configuration gates must allow it: Mizu `[vcs].close_grant = true` (default false) and the operator-owned adapter's `[vcs] close_adopted = true`. The adapter gate and its behavior are operator-reported; Mizu neither edits nor independently verifies the adapter configuration. The request carries exactly `{id, head_sha, base_sha, target_repo, target_ref, target_sha}` from the operator-reported observation. A usable response echoes every pin unchanged, names predicate `changed-path-tree-entries/v1`, and has strict boolean `closed` plus a nonblank `reason` of at most 4,096 characters. No other keys are allowed except the optional paired `mismatched_paths`/`mismatched_count`: the count must be an integer (not a boolean) from 0 through 2,000, and the list may contain 0 through `min(mismatched_count, 50)` distinct nonempty paths, each at most 4,096 characters. The list can therefore be partial or empty, and a count larger than 50 permits up to 50 paths. Reason and paths must not contain terminal controls. A `closed: true` response cannot report mismatches. The full adapter response is retained in a per-invocation `vcs-dispose/<uuid>.json` file named in the response `evidence` path, and returned. Mizu permits at most one validated conditional-close adapter dispatch per work unit; later conditional-close attempts are refused before dispatch, so they cannot replace the first receipt or retry an uncertain result. Invalid local pins/grants do not consume this one-shot dispatch. A well-formed `closed: false` is a refusal receipt, not success and not a trigger for refetch, retry, or merge. Malformed or stale echoes fail closed. The predicate and adoption decision are adapter claims: Mizu validates their shape and pin binding, not whether the provider's changed-path tree comparison is correct or whether the tree is a sufficient review. This is distinct from routine `close` and merge/GO behavior, which remain unchanged.

## VCS proposal lifecycle (observe, integrate, dispose, retire)

The stages share one contract shape. Observation (`vcs_read` `proposals`/`acquire`) is read-only and revision-bound: enumerate with cursor resume, assess exact heads by `(id, sha, scope)` with digest-bound content bound to the base revision, and record observations that revise on change. Integration is workspace edits plus verification under the untouched main promotion flow. Disposition (`vcs_dispose`) resolves one proposal behind the matching per-action grant: `close` uses `close_grant`; `merge` uses `merge_grant` plus a `GO <branch>` approval; `close_if_adopted` uses `close_grant` plus the adapter's independent `[vcs] close_adopted` gate and exact proposal/target pins, returning even a valid refusal receipt. Routine close/merge act only while the proposal remains at assessed endpoints. No observation automatically closes a proposal. Retirement (`vcs_retire`) deletes one owned branch behind `retire_grant` at an exact sha, and refuses while a recorded proposal still openly references it.

Evidence is scoped per mutation: `vcs-publish/<uuid>.json`,
`vcs-dispose/<uuid>.json`, and `vcs-retire/<uuid>.json` under the run directory.
After local capability/workspace, approval, grant, branch/pin, snapshot and
adapter-request checks pass, Mizu durably writes an intent immediately before
adapter dispatch. Failure to persist it prevents dispatch; a local refusal leaves
no intent. The initial record has `evidence_id`, relative `evidence` path,
`outcome: "unknown"`, and `intent: {op, parameters}`. Parameters are bounded tool
pins only: publish branch/code digest/approval identity; retire branch/expected
sha; dispose proposal/target/integration-branch pins and, for merge, code digest
and approval identity; conditional close's six exact observed pins. No adapter
argv, credentials, approval body or unbounded external text is copied into intent.
The configured per-action grants are checked, not inferred from intent.

A validated observation atomically updates the **same** file and evidence identity,
retains `intent` unchanged, sets `outcome: "observed"`, and adds the existing
response fields (`result` or `adapter_receipt`, trust, outcome/approval fields).
The file equals the returned response. A well-formed `close_if_adopted` refusal
(`closed: false`) is an observed refusal, not success. Adapter exceptions,
cancellation, malformed/stale echoes, interrupted calls, or a failed final evidence
write leave outcome-unknown intent, not a successful mutation receipt. Atomic
writes preserve the prior intent on failure; if a failure follows replacement,
Mizu attempts to restore the unknown intent and surfaces the storage failure.
As with any evidence, continuing storage failure can prevent durable repair.
Unknown means the remote outcome is unknown, not that dispatch or mutation did
or did not happen. Intent is never deleted, automatically retried, or reconciled.
Conditional close reserves its one attempt at the validated pre-dispatch boundary,
then persists intent; even an intent-write failure does not release that reservation.
Read and materialize evidence are unchanged and do not gain mutation intent.

For existing `close`/`merge`/`retire` recovery, re-observe after a failed mutation before any fresh attempt. `close_if_adopted` is deliberately different: no refetch or retry is initiated, and a `closed: false` receipt does not invite merge. A malformed adapter echo leaves the remote state unknown; only a fresh observation or a matching receipt supports a conclusion.

## Materialize (offline-input adapter: generic host-side warming, no ecosystem logic)

Configures the operator-owned offline-input adapter. `src/mizu/materialize.py`
(`invoke`, `parse_output`, `load_source`) implements the adapter contract and
the retained-receipt validation; `src/mizu/fs.py` (`safe_write`) implements
the atomic relative writer; `src/mizu/context_role_tools.py`
(`ContextRoleToolsMixin._op_materialize`, mixed into `Context`) implements the
grant-gated `materialize` tool.

| Key | Default | Description |
|---|---|---|
| `command` | `[]` | Trusted argv executable; JSON stdin/stdout, never a shell string. Empty disables |
| `timeout_seconds` | `20` | Per-invocation deadline (1-16,777,216) |
| `max_bytes` | `524288` | Maximum adapter request/response payload, 512 KiB (1-16,777,216) |

Adapter contract: stdin is `{"spec": "..."}` (nonempty declarative description,
at most 8192 chars, opaque to the product); stdout must be
`{"content": str, "digest": 64 hex, "cache"?: str, "output"?: str}` with
`digest` equal to sha256 over `fs.canonical(content)` recomputed locally
(a mismatch is `Denied`). Content must be valid UTF-8 and at most
`max_bytes` encoded bytes. `cache` (at most 256 chars, no NUL/newlines)
names the warmed location for audit only. `output` is the adapter
policy-checked exact workspace-relative destination (at most 4096 chars, no
NUL/newlines), authorized by the host adapter against its own ops.toml
`[materialize] output_allowed` policy; it is preserved verbatim in the
invoke receipt. Cache-only/older responses may omit `output` and still
invoke successfully, but apply then fails closed. Invocation uses
`process.run` with timeout, no shell, `maximum=max_bytes`.
Trust: operator-owned host program only; never model-provided, never run in the
sandbox. Results stay `external-untrusted` until applied as ordinary workspace
edits and verified. Retry/cancellation: single invocation per call under the
configured timeout; no shell retry. Evidence: per-invocation `materialize/<uuid>.json` receipt named in the response `evidence` path, plus
the returned digest; new invoke receipts also bind `run`/`role`/`kind`. Failure: `Denied` on unconfigured adapter, bad spec,
timeout, oversize response, nonzero exit, malformed JSON, or digest mismatch.
Defaults apply when `[materialize]` is absent so existing configs keep loading.

Apply mode shares the same `materialize` grant (no new capability): the tool
accepts exactly one of `{spec}` or `{apply: {run, evidence_id}}`, validated
exclusively at runtime. Apply is writable-workspace only and takes no
caller path or content: the destination comes only from the retained
receipt, and the bytes only from the retained digest-bound `result.content`
(exact UTF-8 bytes). The retained adapter `result` must carry a
policy-checked `output` that equals the top-level string `output` in the
same retained JSON spec exactly; absent, empty, mismatched, or path-unsafe
outputs fail closed, including cache-only/older receipts with no adapter
`output`. The spec is otherwise opaque; malformed JSON, duplicate keys,
non-finite numbers, over-deep nesting, or a missing/non-string output is
`Denied`. Started records, receipts and specs all reject duplicate keys,
non-finite numbers (including numeric overflow) and over-deep nesting under
the shared `MAX_JSON_DEPTH` bound. Validation reads
`runs/<run>/started.json` (capped at 64 KiB) and
`runs/<run>/materialize/<uuid>.json` (capped at `file_bytes`) with the
existing safe bounded reads under the current project. A current receipt has
exact top-level fields `run`, `role`, `kind`, `evidence_id`, `evidence`, `spec`,
`digest`, `cache`, `trust`, and `result`; the result has exactly `content`,
`digest`, `cache`, `output`, and `trust`. Receipt and `started.json` run/role
bindings must both match. The start record never fills missing receipt fields;
older or extended receipt/result shapes and cache/trust mismatches are refused,
not migrated. The digest recomputes over `fs.canonical(content)` and matches
both top-level and result digests. A missing or empty adapter `result.output`
is refused. The output path must equal the retained
spec/result `output` exactly, must pass the existing relative-path safety
(no absolute paths, traversal, or backslashes), must not be excluded, must
already have its parent directory (no parent creation), and is written
atomically via `fs.safe_write` (POSIX `openat`/`O_NOFOLLOW` pinning,
portable resolve-and-check fallback): symlinked parents/targets, hardlinks,
and special files are refused, and failed validation never partially replaces
the destination. The apply response is a small summary plus a retained
`materialize/<uuid>.json` audit record (`kind: materialize-apply` with source
run/evidence, path, digest, bytes, trust), never the content. Apply never
verifies, commits, or publishes; normal verification and publication gates
still decide.

First use: the adapter warms host caches already mounted read-only via static
`[sandbox] mounts` (e.g. a cargo/npm cache directory) and/or returns
digest-bound text content (e.g. an updated lockfile). The product never mounts
arbitrary adapter paths and never grants network to the sandbox; dynamic
per-request mounts and image switching are explicitly out of scope. Ecosystem
logic (cargo/npm/rustup, registry allowlists, layer builds) and decisions
(grants per role, which caches, size/time limits, auto-apply vs approval,
retention) belong in operator configuration and the concrete adapter, not the
product. The `materialize` capability grants the tool; consultation roles
cannot hold it; `none`-workspace roles are refused at call time.

## Role research state (bounded current coverage, replacement only)

Each role may hold one current research record under `role-state/<role>.json`: investigated questions with conclusions, consequential unknowns, coverage/evidence references, and explicit revisit conditions. The store is a bounded generic JSON object (nesting at most 4, keys at most 64 chars, each new replacement record within `role_state_bytes`); section choice is role policy, never a hardcoded topic list. Existing records remain readable up to the supported 65,536-byte ceiling, so a record written under a higher previous bound stays current under a lowered write bound and may be compacted by a smaller replacement, while records above the ceiling stay unavailable. Updates replace the whole record under a generation compare-and-swap: first write expects generation 0, each replacement expects the generation its writer read, and stale expectations are refused so newer evidence is never overwritten. Read-compare-write runs under a per-role non-blocking lock, so overlapping writers never share a generation: the loser is refused and re-reads. The write bound covers each new full stored record (state plus envelope and authoring run token); non-finite numbers, non-JSON values, bad run tokens, and boolean generations are refused before the store is touched. Reads distinguish `absent` (never written, generation 0) from `unavailable` (unreadable or malformed, no generation): absence never reads as "nothing researched", and unavailable records refuse replacement until an operator clears the file, while atomic writes keep interrupted updates from disturbing the previous record. History lives only in run records; queue messages are never a research-memory store. Retention follows run records: current state persists until replaced, audit evidence under the existing log-retention windows. Retrieval is capability-gated: `research_read` serves the caller's own record with its generation (consultations may read), while `research` replaces the own record from a JSON `state` at the read `expected_generation` and writes `research-state.json` with the new generation and stored state as run-record audit (consultations cannot hold it, and malformed JSON is refused before the store is touched). Prompts inject the own record for capable roles in both full and resumed deltas: whole while within `role_state_prompt_bytes`, else `truncated` with generation and sizes and no partial content. Retention is configuration without a new knob: the current record is never a prune candidate and persists until replaced; run-record audit (`research-state.json` receipts) persists with the run like other receipts, and only bulky engine logs age out under the event-log windows. Normal backup/restore includes each bounded raw `role-state/<role>.json` record, including malformed records that must remain `unavailable`; per-role lock and `.new-*` temporary files are excluded, and unsafe, unrecognized, or over-bound entries refuse the operation rather than becoming `absent`.

## Writer explicit work order (bounded ordered plan, review-gated display only)

The writer may record one explicit order as a message on the `work_order` queue: ordered unique existing actionable work-item IDs (1-100, the fixed maximum work-item page size) plus a short rationale (1-1024 chars) and a semantic input generation. `WorkItems` stays authoritative for status, scope and evidence; no plan field duplicates them. `expected_rev` (0 when absent) and `expected_generation` (the unit-opening generation) are the CAS, and stale or invalid refs are refused. Full and delta prompts show `opening_generation` for `absent`, `current`, and `review_due`, and show `unavailable` if the generation cannot be computed, the queue is undeclared, or the current message is unsafe/malformed. A full fallback after a delta rendering failure uses the same captured plan. `work_order_read` reads the latest plan against those frozen inputs. The plan is display only: it does not change ready-work, admission or selection.

Plan eligibility is narrower than `ready_work`, which also surfaces waits for replanning.
An `open` item must be unheld or held by the writer; a `doing` item must be held by the writer.
Neither may have a wait. A `blocked` item must be unheld or held by the writer and have a
`due` wait other than `ci`, `publication_ci` or `proposal_merged`. Recording a plan never queries the CI adapter.

Revisions are absolute, increasing integers. The only authoritative plan is the newest message of the `work_order` queue, whose `plan` field holds one canonical record bounded to 8,192 bytes. A record is exactly `rev`, `generation`, ordered `items`, `rationale`, `actor`, `updated_at` and `run` (the authoring run's 32 lowercase hexadecimal ID); actor and run are supplied by the runtime, not the tool caller. The host must have read access and be the sole writer so all plan updates pass through the same revision check. Each plan is a direct host append without references, delay or replacement, and its revision equals the queue sequence. The shipped example also grants operator reads and retains only the newest message. Empty reads `absent`. An undeclared queue or a missing, noncanonical, malformed or invalid message reads `unavailable` and refuses writes, never an empty/current plan. Success writes the usual immutable run receipt and returns its evidence path and revision; re-read with `work_order_read` afterward. See [operations](operations.md#writer-work-order).

Under `records.lock`, a write checks the exact revision and unit-opening generation, revalidates live actionability, and appends the new plan through the queue's atomic append. The lock serializes writers, so an interrupted or refused write leaves the previous complete message current; the queue's durable intent recovery commits or discards an append, never a partial plan. A failed append is reported immediately without a receipt. Re-read before a new explicit write; stale revisions and generations remain refused.

After the plan is appended, the runtime writes a complete immutable copy of that record as `work-order-<sha256>.json` in the authoring run directory; the full SHA-256 is over the canonical receipt bytes, and the tool response names that exact path. Each revision therefore has a distinct, fixed-length receipt path; later writes in the same run do not replace earlier receipts. Each file is bounded by the same 8,192-byte record limit and follows existing run retention rather than a second plan-history retention policy. Receipts are audit evidence, not another authority or recovery source. Receipt writing follows the current-record commit: if it fails, the tool reports the error without rolling back the stored plan or retrying, so the plan may already have advanced; it retains its authoring run identity. Prompt and status projections do not add the run field.

The generation binds semantic unit-opening inputs, captured once per unit and reused for prompt projections and review: goal digest, open-work page plus a constant-size full open-inventory fingerprint of bounded scopes (including off-page items and truncated scope tails), ready-work display (without volatile ages) plus inventory signature, CI failures, and the dispatch-frozen actionable inputs (diagnostics, terminal events and structured waits including due waits). Full and resumed prompts bind the same poll cache used by the CI projections and the dispatch queue view (refreshed after role-readable driver observations). Roles without `work_order` do not read the poll cache for review. Arrivals after opening stay unreviewed until the next unit. A change in the configured actionable-input set -- including an event disappearing after acknowledgement -- is a semantic input change and may make the next unit `review_due`; there is no requirement to preserve `current` across acknowledgements and no ack-stable historical scan. The open and ready pages share one locked scan after CI reachability hints are collected. The fingerprint is folded into that scan, without retaining bodies or changing the page or ready-work signature; upgrading the generation format makes existing plans review-due. Operator `status` recomputes a fresh generation from the same sources without auto-refresh or scheduling.

## Project metadata

`projects/NAME/PROJECT.md` is the human goal. `project.toml` has `roles`,
repeatable `verify` command strings, optional `attributes`, `work_item_wait_resolution`, `published_content_change`, `published_snapshot_identity_change`, per-project `vcs`, `acceptance`, and an optional `recorded_batches` table
of operator-owned named custom batches. These are outside the workspace and
are not exposed as writable model tools. Alter them as operator while paused.

`project.toml` must be a regular file of at most 65,536 bytes, not a symlink
or hard link. Initialization checks the encoded size before publication.
Writable projects, read-only readers and restore enforce the same file bound.
Probe sponsorship binds the exact bytes used to validate role membership.

For host-side acceptance reads, `mizu.project.ProjectSettings(config, name)`
validates project settings without opening stores or building indexes. Use it with
`acceptance.effective` to select proof for a snapshot, not to retain proof.
`refresh_settings()` repeats the read and validation; on failure it clears
settings and raises `ConfigError` without retrying. A full `Project` still
initializes stores and indexes even with `read_only=True`.

For local retained completion proof, the per-project acceptance policy is:

```toml
[acceptance]
reusable_paths = []
```

`reusable_paths` defaults to empty. It accepts up to 32 unique names with the
same syntax as [staged paths](#staged-persistent-directories). It grants no
access. By default only empty-input proofs qualify when verification uses
stored directories. To accept nonempty input, list every path granted to
`verify` (for example, `reusable_paths = ["target"]`). The receipt records one
classification across the group, so partial coverage does not qualify even
if an unlisted directory was empty. Names match exactly; unused names have
no effect until granted. Replace the former boolean setting before loading:
omit it for empty-only acceptance or explicitly list the trusted names.
Unknown keys and malformed lists refuse project settings.

Emptiness is recorded from the
validated cache at execution start (absent or empty configured root directories),
not inferred from current cache state. Receipts retain the actual fingerprint
and classification as immutable provenance. Local proof selection binds the exact
code, ordered commands, execution, dependencies and pinned image independently
of later cache mutation; execution sharing/reuse still binds exact cache input.
Current unsafe/unbound inputs and corrupt evidence still fail closed. Old cache
receipts without the classification remain auditable, not promoted or migrated.
This setting applies only to local producers. [CI acceptance](ci-acceptance.md)
binds code, commands, execution, dependencies/environment and image plus the
exact workflow/check policy, adapter and published snapshot; local cache input
is not CI acceptance identity. Cache safety validation still applies. See
[check jobs](check-jobs.md) for exact lookup, diagnostics and cache lifecycle.

Verification command exit status alone does not prove semantic correctness,
particularly when the repository's tests are editable. Use independent review
and external acceptance fixtures for critical requirements.

### Observer ready-set subscription

In **config.toml**, declare which observers may wake on ready-set changes:

```toml
[queue_consumers.observer_ready]
source = "work_history"
evaluators = ["ready_set"]
roles = ["searcher", "reviewer"]
```

Use a consumer identifier distinct from queue names. Only the three keys
shown are accepted, with this immutable host source, this installed evaluator
and a nonempty list of configured role names. Each role may subscribe once.
Without a matching subscription an opening records no event baseline, so it
cannot suppress the first wake when the subscription is enabled. The host
compares the history head and published snapshot ID with the opening signature;
this neither requires `queues` nor
exposes history bodies. Only assigned non-writers with `work_items_transition`
qualify (the templates do not grant it to these roles). Read-only projects
can observe too. A failed settings refresh or disagreement on the role,
subscription or source between project and effective configuration prevents
this wake. The installed `ready_set` evaluator supplies the `ready_work`
admission label; the kernel composes it lazily without recording delivery.
`event_wakes` masks `ready_work` only for standalone `--event`.

### Work-item wait resolution

In **config.toml**, each automatic holder route needs a top-level consumer
named for its resolution queue. Both shipped templates select all four
installed evaluators:

```toml
[queue_consumers.worker_resolutions]
source = "work_history"
evaluators = ["publication_ci", "object_resolved", "code_change", "snapshot_identity"]
```

These two keys are required and exhaustive. The source must be the immutable
`work_history` queue; choose a nonempty subset of the listed wait kinds without
duplicates. Names select installed proof functions, never commands, imports or
workspace code. Omitting the consumer disables automatic preparation even if
the holder queue exists. Manual transitions, proof replay and receipt delivery
do not require a consumer. Project settings and grants can only narrow the
selection. The project and effective config must agree on the consumer, history,
holder queue and acknowledgement queue before discovery and again under lock.

In **project.toml**, `work_item_wait_resolution` selects `"reopen"` for all
holders (default), `"manual"` for none, or a list of unique assigned role
names. Only listed holders opt in; `[]` is equivalent to `"manual"`.

```toml
roles = ["worker"]
verify = ["python -m compileall -q src"]
work_item_wait_resolution = "reopen" # alternative: "manual" or ["worker"]

[published_content_change]
register = true
reopen = true
sole_writer_actionable = true

[published_snapshot_identity_change]
register = false
reopen = false
sole_writer_actionable = false
```

Omitting `published_content_change` keeps all three actions enabled for new
and existing projects. To opt out of any action, supply all three booleans
and set that flag to `false`. `published_snapshot_identity_change` is a
second opt-in subscription with the same three booleans but disabled by
default: omitting it disables new registrations and automatic reopening.
To opt in, supply all three booleans (for example all `true`). A holder's `manual` mode overrides per-kind `reopen`.
These settings never change wait truth, recorded proofs or manual transitions.

On settings load or refresh, writable projects bind the shipped
`wait_resolutions` producer only for eligible holders in `reopen` mode.
Settings-only and read-only loads skip binding; failed refreshes clear it. Admission and
dispatch invoke the bound producer before sampling queues. It checks only
the holder's own held waits. Both project and effective roles need
`work_order`, `work_items_transition`, `queues`, the queues prompt section, `queue` event
wakes and a declared resolution queue. Workspace access is not required.
Without that route preparation reads no blocked rows and no automatic
transition occurs. Read tools, status and prompt-only
projections never reopen work. Preparation snapshots only blocked rows for
that exact holder with an enabled wait kind through the host-owned
`items_ci_wait(status, wait_kind, holder)` index, so unrelated work is never
decoded. The same ID-ordered selection supplies blocked and doing CI requests
for polling and reachability, and the holder's CI and proposal requests for
receipt admission. Role-specific reachability includes unheld rows; automatic
resolution requires an exact holder. Adapter calls run after the ledger read
closes. Admission builds no open/order page. Work-order rendering captures its own
fresh page only when requested. `limits.work_items_prompt` bounds transition
attempts per preparation, not rows examined. Pending or unknown evidence
consumes no attempt. Automatic and manual transitions share
one host revision CAS and `work_history` append. Under the publication and
record locks, the shipped `wait_resolutions` policy rechecks the holder,
subscription and exact proof. Every new blocked wait registration, automatic
or manual, stores `{wait_request:{...}}` in `record`. The request contains
`id`, `rev`, `title`, `origin`, `created_at`, `updated_at`, `from`, `actor`,
original `holder`, `reason`, `blocked_since`, `scope`, `delivery`, the exact
registered `wait` and any `description` and `source_refs`. Policy restores
blocked status and transition destination, delivery schema 1 and null
completion fields without reading another slot. The expanded revision must
fit 128 KiB. Doing waits and blocks without waits remain full revisions.

An automatic result at the next ordinal references the request by the usual
predecessor ID; its canonical `record` is
`{wait_result:{request_digest,kind,evidence,resolved_at}}` (within the 521-byte
resolution allowance). `request_digest` is SHA-256 of the entire canonical
logical blocked revision, not the envelope or just its wait. A broken
link or binding fails closed.
Policy derives the held-open revision from that pair on write and replay,
using the recorded UTC time. Replay validates the recorded proof without
resampling current subscriptions. Full legacy revisions remain readable;
revision digests and notices use the full logical state. Manual transitions
cannot supply resolution proof. If notice delivery is interrupted after commit, the
host finishes it on writable project startup. Preparation failures do not
suppress other wakes. Supported resolutions are:

- `object_resolved`: `{kind:"object_resolved", subject}` with
  `{type:"work_item", id}`. It is due only on validated target history with
  status `done`/`dropped`, including exhausted-chain retirement. Registration
  refuses self-dependency, cycles and uncertain work-item traversal. Missing
  is impossible only when established; unavailable/corrupt is unknown. A stored
  wait with another object subject is refused and must be converted offline.
- `code_change`: the current published code digest differs from the stored
  `digest` (replay checks the exact recorded snapshot). `register` permits
  new waits, `reopen` permits automatic resolution and `sole_writer_actionable`
  lets a sole writer act on its own pending wait.
- `snapshot_identity`: the current published snapshot id differs from the
  stored `snapshot_id`, even when the code digest is unchanged. As with
  `code_change`, supply only the kind; the host
  captures the baseline under the publication lock.
- `publication_ci`: a retained, strict descendant of both the bound delivery
  snapshot and the pinned wait snapshot has a different code digest from both,
  with exactly one validated retained publication receipt on the wait's pinned
  branch. Existing snapshot-history/ancestry and publication-evidence bounds
  apply. List position alone is not ancestry; an unbound delivery cannot resolve.

Missing, unknown, corrupt, ambiguous, or bounded-out proof leaves the wait
pending. This does not request hosted CI, declare a CI result, finish work, or
change the target object. CI waits retain their separate receipt/result route.
Non-superseded CI waits keep their exact receipt/result route. A stale CAS is not retried. Exhausted revision chains are not retired
automatically. The manual policy does not rewrite earlier resolutions.

`queue_reply` is **manual only**. On a blocked transition supply
`{kind:"queue_reply", queue, message_id, responder}`. The actor must be the
holder with `work_items_transition`, `queues`, the queues prompt section and
a `queue` event wake. Workspace access is not required.
Use a declared queue readable by `role:*` (work readers can see readiness)
where the holder can receive replies. Name another concrete reader and writer
(`operator`, `host`, or `role:name`, never a wildcard). The 32-lowercase-hex
ID must identify the holder's own live, due message there. The host adds
`reply_target_v1:{seq,digest}` (positive queue sequence and SHA-256 of the
canonical message) to distinguish ID reuse. Do not supply this binding. A
stored `queue_reply` without it is refused.

The bounded incoming-reference index (at most 512 entries) is read without
recording delivery or exposing bodies. Only a live, due, same-queue direct
reply by that responder makes the wait due. A delayed, replaced or removed
reply does not count. A gone or changed target is `impossible` (`target_gone`);
reopen with a reason before retrying. Contention, lost grants or corrupt
evidence yield `unknown`; retry observation later. Ordinary replies already
wake the author. The holder decides how to transition or cancel the wait.

The shipped `worker_resolutions` queue in `config/config.example.toml` and
`examples/development/queues.toml` is the worker's route. Declare one per
holder, changing both the `holder` value and role principal. Its required
fields are `item`, `rev`, `holder` and `work_resolution` (canonical JSON of
the proof). Only host and the holder read it, and only the holder wakes.
Both source and `resolution_acks` require host-only writes and removals,
no expiry or count pruning. The source forbids replacement and sets
`until_ack = true`: include the offered handle or token in `finish.ack_events`.
A later transition withdraws the superseded notice and its acknowledgement;
the proof remains in history. See the [stopped upgrade](operations.md#wait-resolution-delivery-upgrade).

An automatic blocked-to-open revision clears the active wait but retains its
original holder, scope, delivery, and source references. Only that holder
can act on the held-open item or see it as role-eligible ready work; ordinary
model-authored `open` transitions still release the holder (including an
explicit held-open-to-open release without a scope change), and `open` seeds stay
unheld. The immutable `wait_resolution` member records `wait_rev`, SHA-256
`wait_digest` of the canonical prior wait,
`kind` (`due` or `superseded`), `resolved_at` (the event's UTC seconds timestamp),
and `evidence` (exact `snapshot_id`/`code_digest`, plus `publication_id` and
canonical `receipt_digest` for supersession; for object resolution, immutable
`event`, canonical `digest`, exact target `rev` and resolving `state`). The
prior wait digest binds the exact target identity. A work-item proof pins the
exact terminal history revision; older stored object proofs remain historical
evidence only.
Replay does not consult the current target decision/status or answer catalog,
so later revisions, additional answers and dropped-to-done corrections do not
revoke an earlier valid resolution. Item identity is the enclosing
revision chain. Replay validates the recorded proof, not today's moving
receipt inventory; later ambiguity never rewrites the original observation.
The field appears on that event and its current open projection, not subsequent
transitions. Resolution snapshots are durable storage roots while their history
references them.

The new field's exact maximum canonical growth is **521 bytes**, including its
leading comma (the publication proof remains the largest shape; object proofs fit within
the same allowance, including route-bounded answer IDs and a 25-byte UTC timestamp). Only work-item event reads carrying this field may use
131,593 bytes instead of 131,072; the corresponding work-item projection
allowance grows by the same 521 bytes. Ordinary events, seeds, other records,
row/page budgets, and general caps are unchanged. On platforms supporting the
existing metadata-witness cache, resolved-open projections reuse full validation
while the seed/history, consumed ancestry manifests, and exact publication
sources remain unchanged. A changed or unsafe witness forces validation again;
Windows keeps its existing exact-replay fallback.

In each operator-owned `projects/NAME/project.toml`, `[vcs.lineage_target]` (default absent) names the single expected promotion target that lineage readiness is bound to. All four keys are required with no implicit `origin`/`main`: `repository` is the 64 lowercase hex repository identity digest (non-secret, never a URL); `remote` is a safe ASCII remote name (1–256 chars, alphanumeric first, then alphanumeric, dot, underscore, slash or hyphen, with no empty, `.` or `..` path components); `target_ref` is a valid full branch ref (`refs/heads/<branch>`, branch name at most 256 characters and full ref at most 267); and `version` is the descriptor version in 1–1,073,741,824 (bump on intentional change). `publish`/`status` requests carry this descriptor when configured; adapter `lineage` observations must match its repository, remote and target ref, and durable facts bind the full descriptor (`expected_repository`/`expected_remote`/`expected_target_ref`/`expected_version`, schema 2). Missing configuration leaves readiness `unknown`/`unconfigured` without failing ordinary publish or CI; schema-1 adapter observations are accepted only as transient protocol input and must be bound to schema 2 before storage. Stored lineage with any other integer schema is refused with the found and expected versions. A changed descriptor makes prior bound observations `unknown`/`descriptor_mismatch` (receipt `stale`) without rewriting them. Shared `[vcs]` adapter settings and grants remain in the daemon config; unknown project `[vcs]` keys and a global target are rejected. Project settings are loaded when the project is opened; change them while paused. The metadata stays operator-owned; the product never gates external promotion.

Example project metadata (not daemon config):

```toml
[vcs.lineage_target]
repository = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
remote = "origin"
target_ref = "refs/heads/main"
version = 1
```

`recorded_batches` maps a lowercase batch name (the existing bounded
identifier convention, at most 63 characters) to a nonempty ordered list of
1-32 shell command strings. Each command must be nonblank, NUL-free valid
UTF-8, and at most 64 KiB (`SCRIPT_MAX`) UTF-8 bytes. At most 32 named
definitions are allowed. Malformed shapes, names, or commands fail
configuration loading with `ConfigError`. For example:

```toml
[recorded_batches]
test = ["python3 /workspace/scripts/check.py"]
```

Choose descriptive names; `check_job` `action=list` shows the names without
disclosing command text. A submitted job keeps its resolved commands; later
`recorded_batches` edits affect new submissions only, never an already-queued
job.

Thinking and effort values belong to each engine's native options. Codex custom
providers use native model_providers; Claude provider endpoints use explicit SDK
configuration. No common provider or effort allowlist is imposed. Consultation
and smoke never reuse persistent sessions.

Workspace read pagination retains at most 1024 path-to-content identities in one work unit. The first read of a path in a unit may start at any offset and establishes its pin. Later offset continuations may omit `content_id` to use that same retained identity. An explicit identity is required to demand continuity across units; a first read in another unit is a new independent read. Every page still hashes the current safe-read bytes and refuses a changed file. Reading offset zero starts a new version. Reaching the identity bound refuses a new path without evicting existing pins. Identities grant no file access and are discarded with the unit.

### Persistent direct exec (role opt-in)

`roles.<name>.persistent_exec` is a strict boolean, default `false`. `true`
requires that role's existing `exec` capability; it grants no capability by
itself. For example, add `persistent_exec = true` inside an exec-enabled role's
TOML table. All other role and sandbox defaults are unchanged.

Only direct `exec` calls use the lazily started, sequential shell owned by that
role-unit Context. Cwd, exported variables, functions and background jobs survive
normal calls (including nonzero exits). The configured `sandbox.entrypoint` and
`entrypoint_args` must support POSIX shell `-s`, `eval`, assignments and `printf`;
this is a pipe protocol, not a terminal emulator. Shell options, traps, stdin
consumption or redirections that prevent completion can invalidate a session.
The fixed sandbox security floor, configured runtime, mounts, network policy,
resource limits and per-call time/output bounds remain effective. Output from
background jobs may appear in a later call; idle background output is bounded,
and overflow invalidates the session at the next call.

Each cooperative command returns an explicit `exit_code` and `reason`, with a
per-call `commands/<id>.json` evidence record (environment key names only, no
credential injection). Completion frames on stdout/stderr are best-effort, **not
authentication against code in the same shell**: a deliberately self-spoofing
command can falsify its status. **Exec output is not acceptance evidence.**
Missing/malformed completion, shell death, timeout, cancellation, output overflow,
uncertain/partial delivery or failure to persist command evidence removes the
container and reports `state_lost`,
`execution_may_be_partial` and a status note. Commands are never replayed; the
next direct call starts a new shell. Cleanup failure poisons the Context and
refuses further execution/publication until operator recovery.

The shell is closed before verification/check handoffs, workspace snapshot
capture/publication, delegation/consultation handoffs and unit teardown (also on
failure). An asynchronous loan closes the caller's shell before reserving
its workspace. If a synchronous delegate cannot remove its shell, that
cleanup failure also prevents the caller from sealing or lending the tree
again. Shell state never spans units or model conversation sessions. Verification
and check jobs always use fresh, independent, stateless one-shot contexts for
each command; `Sandbox.execute()` and experiments remain one-shot regardless of
the role option. Read-only exec routed through `check_job` stays on that existing
frozen-input route, not in a persistent session.

## Optional project CI acceptance equivalence

`project.toml` may contain an operator-owned `[ci_acceptance]` schema-1 policy.
It is absent/disabled by default; no shipped policy is activated. It binds a
versioned complete command/coverage/environment mapping to the exact local
acceptance-scope digest and one authenticated workflow definition. Only the
configured trusted VCS adapter can establish the independent run-attempt facts.
See [trusted CI acceptance](ci-acceptance.md) for all fields, bounds, review gate
and the operator-only retention command. `vcs_read` remains read-only; green
status and ordinary CI waits do not establish equivalence.

## Work-item reminders

For clock reminders, declare a `<holder>_reminders` queue per holder as in
[worker_reminders](../examples/development/policies/messages.md#worker_reminders).
Use `independent_delivery = true` so each delayed message can wake its reader
when due. Translate [active deadlines](operations.md#work-history-queue-current-only)
externally and clear the retired wait before installation; current readers
refuse a stored deadline.
