# Development userland (example)

This directory expresses communication for a development deployment as queue
declarations and role policy text on the kernel
([docs/kernel.md](../../docs/kernel.md)). It is an example: a deployment
includes it from its own configuration and changes it freely. The kernel reads
nothing here specially.

- `queues.toml` declares `proposals` (knowledge and ideas for the
  product), `questions` (threads: what only the operator can settle, and the
  operator's answers referring to it), `notices` (operator and host facts for
  the roles), `work` (stage-3 work messages: items, transitions, waits,
  completions and conversion seals), `work_lineage` (direct continuation
  edges for work closed as `continued`), `work_wait_results` (receipt-bound
  CI/publication/proposal outcomes that refer to exact wait events),
  `work_wait_result_acks` (explicit acknowledgements of exact wait results),
  `work_catalog` (advisory active candidates),
  `work_catalog_activations` (durable requests for interrupted activation
  recovery), `work_catalog_activation_aborts` (receipts
  for abandoned partial attempts), and `work_catalog_retirements` (retirement
  receipts for removed candidates). Before cutover the catalog and wait-result
  queues are for preparation and verification only, not live decisions.
  `work_wait_results.py` has an unwired queue-only fixture producer,
  `admit_receipt_wait`, that discovers the current wait by replaying indexed
  `work` messages and checks VCS facts against an exact publication receipt
  and an immutable fixture source record. `schedule_receipt_waits` applies it
  to current waits on verified active catalog candidates using an injected
  fixture reader. Neither helper uses the dedicated work store. The advisory
  catalog does not prove global coverage; the pass remains pre-cutover
  scheduling evidence only. An end-to-end fixture converts store-backed waits
  of all three kinds and schedules results that refer directly to each exact
  wait event. Replay exposes the exact seal only when it directly seals the
  current tail; the internal append guard compares that bounded same-queue
  referrer set under the queue lock, permitting the validated seal but refusing
  any additional same-queue referrer. The fixture also inserts a concurrent advancing
  transition and proves no stale result is appended. Source disposition remains
  separate: a copied result receipts its exact immutable source, while a
  verified superseded source may be receipted without producing a result.
  Results remain undelivered/unacknowledged and the dedicated work status
  unchanged in the successful fixture. These checks do not establish global
  catalog coverage or runtime readiness. Live `ci_waits.poll` and
  `poll_proposals` still route observations through `Project.work_items`; neither
  is wired to this fixture scheduler. Keep that authority until cutover
  separately verifies queue-authoritative discovery, result delivery, status
  resolution and all other gates.
  For legacy deliveries, `append_current_observation`
  only prepares a result; `mirror_current_observation` receipts the exact
  source after verifying the stored copy or proving from replay that its exact
  wait was superseded.
  Either source receipt exposes later sources on the next delivery page;
  neither is a worker acknowledgement of a declared result. Superseded sources
  produce no result or wake, and neither helper changes work state. The
  preparation-only replay proof accepts a terminal result on the exact current
  wait when a worker writes a resolution transition referencing that result;
  the live writer now emits that same transition for an inline blocked wait.
  A worker that resolves a wait writes its transition first, with compact
  `{result_id, observed_at, detail}` evidence and refs to the exact wait and
  result, then includes the result's ack token in finish. The host helper
  removes the result body and live index before the ack, even when work refers
  to it; `removal_binding` leaves a bounded binding to the original host author,
  canonical body/refs digests, and exact `deliver_at` (null for an immediate
  result) on the tombstone. Replay requires a delayed result's `deliver_at` to
  precede the resolution event time, so removal before delivery cannot make it
  valid later. If ack processing wins first, the result is consumed
  and a later work reference is refused; ack alone still never changes status.
  The example reader exhausts a non-consuming query for the exact replayed wait
  event, never an older result for a newer wait; only a matching `message_read`
  supplies an ack token. Delivery does not acknowledge the result or change
  item status.
  At cutover, outside-fact waits stay
  visible; `proposals` and `notices` wake the worker instead of a chosen date
  hiding the work. The `work` queue
  uses `retain_days = 0` so messages do not age out; `rev` is bounded to
  1-256 in both shipped declarations, preserving the current lifecycle ceiling.
  The `work` queue declares `generic_write = false`, so generic `queue_write`
  to `work` is refused; native work tools remain the current authority and
  the opt-in `work_action` rehearsal does not switch authority.
  Live `work_lineage` edges have no age expiry and allow only host/operator
  removal. Each edge's kernel refs pin its exact endpoint work events, keeping
  a removed-edge tombstone visible while those endpoint identities remain;
  worker readers fail closed during that interval. Cleanup additionally waits
  for the normal operation-retention interval from removal (30 days by
  default, configurable per queue) to elapse; endpoint retirement does not
  restart that interval. Before
  cutover, only the host or operator can remove conversion evidence,
  and only when no conversion proof or cutover depends on it. This remains a
  projection until the work-item lifecycle cutover.
- `work_lineage.py` validates worker-authored edges and projects one indexed
  page of direct predecessors or successors by item id. Its `source_event`
  index also verifies continuation existence without scanning sibling edges.
  The work reader verifies every returned edge against exact state events; the
  edge reader does not write edges or change runtime authority.
- `work_catalog.py` plans creation and reopen in chunk → candidate → work
  order. Every activation must use checked `activation_writes` before writing,
  and the worker serializes the protocol per item. Chunk ids bind candidate,
  work event and part; each chunk carries attempt metadata and bounded Base64
  (at most eight 192-KiB chunks). `recover_activation` reconstructs exact
  retries from complete intents and permits normal chunk cleanup only after
  proving the exact work event. With unwritten chunks and lost context, use
  `abort_activation`: it validates metadata, candidate absence and the work
  thread, then plans a worker-authored receipt for the whole attempt. A fresh
  read of the exact live receipt gates removal of the remaining matching
  chunks; a fresh exhausted read with no live chunks gates receipt removal.
  Recovery resumes that cleanup after interruption without the old request.
  Use a new work event id after abort, even when a reopen retains the same
  candidate generation. Never continue a saved write from an aborted attempt.
  Live chunks and abort receipts have no age expiry; explicit removals retain
  30-day operation tombstones. The planner refuses the old attempt while its
  abort receipt or tombstone exists. Active discovery uses live `kind` and `item`
  scopes so finished cleanup does not consume its page budget. Planning,
  recovery, abort and inspection point-read deterministic abort receipt and
  missing chunk ids via trusted `message_lookup`. Retained worker removals are
  distinct from unwritten ids; neither check scans candidate or event history.
  See [message policy](policies/messages.md#work_catalog)
  for exact schemas and retry rules.

  Discovery uses bounded indexed metadata queries (64 pages of up to 64 rows
  per lookup by default), never chunk payloads. It keeps verified candidates
  visible alongside `missing_work`, `missing_candidate` and `abort_cleanup`
  gaps; a completed abort is not a gap. It fails closed on malformed,
  conflicting or unexhausted evidence and never writes. Validated terminal
  candidates are listed separately for worker removal.
  In the default audit projection a surviving candidate tombstone requires
  exactly one live `work_catalog_retirements` receipt justifying that candidate
  generation. An inline terminal transition is a completion only when replay
  admits it: a done transition carries proof, a dropped transition is the live
  worker's own drop (or carries proof), and a marked wait resolution is not a
  completion. `retirement_write` freshly
  validates one stale candidate and plans its stable receipt, which must be
  written exactly before `queue_remove` (retry the exact id, body and refs on
  uncertainty); remove only after the exact live receipt is returned, not a
  bodyless retry receipt. The queue declares `retain_days = 31` with
  `expire_unread = true`, so wildcard readers do not prevent expiry. Its
  `expire_with_ref_targets = ["work_catalog"]` holds proof until the candidate
  tombstone can retire under its own operation retention, with no other
  referrer. Expiry then releases the refs and retires the tombstone together.
  On the first audit across that boundary, an empty proof lookup triggers
  one fresh bounded indexed recheck of the exact candidate id. If it still
  appears, the listing fails closed, as it does on invalid proof or an
  exceeded page bound. A burst of live candidates or still-retained receipts can
  exceed that bound; audit then fails closed. Active candidates never expire
  by age.
  For cutover preparation only, `existing_candidate_write` plans or reuses
  one exact candidate request for an already-active replayable thread; it
  does not verify source/queue equality, write the candidate or prove coverage.
  For coverage against the authoritative source, use the conversion gate's
  `--catalog-coverage` mode. The catalog alone cannot prove completeness and
  is never evidence of lifecycle state or readiness.
- `policies/messages.md` says what a message in each queue means and what its
  reader does with it. Compose the current sections into relevant role
  policies. The `work` queue is a projection until the stage-3 work-item
  lifecycle cutover; `work_lineage` and the four catalog queues remain
  evidence or advisory indexes, never lifecycle authority.
   The live work-item authority is the durable `queues/work_history` queue
   (exact `[queues.work_history]` declaration in `config/config.example.toml`
   and `queues.toml`: host-only, `retain_days = 0`, no replacement; schema
   `item`/`ordinal`/`record` plus optional [typed event fields](../../docs/configuration.md),
   here `status`). A leftover `work-items/` directory is refused;
   migrate it stopped with `migrate_history.py` (see `docs/operations.md`):
   pause, back up with the previous release, stop writers, install the exact
   queue declaration, remove `history_temporaries`, migrate legacy reminders, then preview and `--apply`
   (`--max-records` default 100000; needs `locks/records.lock`; refuses
   temporaries). Direct seeds use `work_items_create` (`title`,
   `idempotency_key`, opaque `origin`); `imported` ordinal-1 records are
   host-written history produced only by that migration.
- `convert_work.py` is an operator-run, userland-only procedure with two
  mutually exclusive modes. Inventory mode (`PROJECT [--limit N] [--closed N]`)
  pages through every open and closed work item before appending deterministic
  `work` messages. `--limit` and `--closed` are per-page sizes (1–100; defaults
  25 and 10), not inventory caps. Keep both the source and the work queue
  quiesced through conversion. Use the development `work` declaration. Inventory
  text fields are previews, and `created_at` is copied from the source row only
  when present (the closed CLI inventory omits it). Inventory uses a non-consuming,
  indexed host `queue_query` (at most 64 pages per item) to find every older host-authored
  v1/v2 inventory projection and v1–v5 archival chain event or seal that replay
  could select. The v2 id binds the body and exact ordered `refs` list. Those
  refs keep a removed projection's tombstone visible while any older candidate
  identity survives. Incomplete coverage or more candidates than the
  queue can reference fails closed before appending. An unchanged projection
  that already links all other candidates is reused. **Re-run inventory
  conversion once on existing projects with v1-only inventory:** those rows
  stay archival and do not provide a replay view on their own. Before removing
  a preexisting v2 projection, inspect the `--dry-run` plan and run conversion
  normally while the old row is still live; the plan must have a new id and refs
  containing that row and every older replayable candidate. The new bridge keeps
  those tombstones visible. If the plan reuses the old id or exceeds the refs
  bound, keep the existing row: removing it first can expose older state after
  its tombstone expires. This does not replace chain conversion or change
  authority. Stage 3 is not complete: `queues/work_history` stays the live
  authority and the `work` queue stays a projection. Chain mode (`--project-root DIR
  --item wi_<32hex>`) replays one legacy stopped item's creation record, numbered
  revisions and optional retirement sidecar into declared `item`, `transition`,
  `wait` and `completion` messages,
  carrying full text with no previews or skipped declared fields, including the
  item's provenance as a canonical-JSON `origin`. Before reading the chain or
  writing queue messages, it requires DIR to resolve to the project selected
  by `MIZU_CONFIG` (or the platform default), preventing same-name config
  mismatches. All new chains use v5 identities and carry the source `created_at`
  only on the seed. Prior v1–v4 chains remain replayable and are not rewritten;
  timestamps missing from them stay absent. Events link to their predecessor.
  Smoke refs stay on item/transition events or in canonical wait payloads and
  must be unique exact 32-hex IDs, with at most 64 per field.
  `work_smoke_refs.collect_refs()` is a pure pre-cutover projection over an
  exhausted, global (`item=None`) `work_catalog.project_catalog` result; it
  checks the explicit `item_filter` marker before pinning item and wait refs
  for active work, charges each occurrence against a shared caller budget, and
  requires caller-supplied complete pair manifests. Filtered or incomplete
  catalogs, bad refs, missing pairs, or budget overflow refuse; this helper is
  not wired into runtime retention or an authority switch.
  Run `python3 examples/development/verify_work_conversion.py --project-root DIR --smoke-parity [--pages N] [--history-pages H]`
  before cutover on the quiesced managed project selected by `MIZU_CONFIG`.
  This separate check exhausts indexed catalog evidence (1–64 pages per
  index, default 64; normal exact thread bounds), rejects stale or incomplete
  candidates and compares every native live ID, even unpinned ones. Item and
  wait pin sets must match independently. It validates published pairs and
  native records under configured smoke metadata/report budgets; each side
  gets the configured reference budget. Exit 0 prints JSON with `project`,
  `checked` (live items), `pins` (distinct IDs) and `smoke_parity: true`.
  Busy locks, missing pairs, exceeded bounds or differences refuse (exit 1);
  correct the cause and rerun from scratch.

  The gate excludes smoke expiry with the apply lock, snapshots pair names
  under the shared gate, then takes lifecycle, work-action, publication and
  records and queue locks in order. Both parity and staged GC below read the
  catalog and work queue under one queue lock per project. The item index
  needs known IDs, so it cannot establish coverage. These scans (not writes)
  also replay work from sequence 1 through the published head, requiring the
  catalog to reproduce every live view exactly, including seeds and reopens.
  In all verification modes and the isolated ownership command, `--pages N`
  bounds each catalog index (1–64, default 64). `--history-pages H` overrides
  only the global work budget (default N). H must be positive; H × 512 must
  fit `sys.maxsize` and H × 512 + 1 the signed 64-bit query integer range.
  Each budget page allows 512 work positions and up to 512 query pages of at
  most 64 rows each (default maximum 32,768 positions per project). Closed
  history counts toward this bound but needs no active candidate. Gaps,
  pruning, delayed bodies, pending intents, unprojected items and unsealed
  conversion tails refuse the scan. Reads do not recover, expire or deliver
  messages; locks, cursor state and derived query indexes may be created.
  This does not compare native history; also run `--catalog-coverage` before
  handoff. Neither check changes retention authority.

  **Ownership rehearsal — isolated fixtures only. Never run on live data.**
  The [host-only grant](../../docs/configuration.md#smoke-ownership-commands)
  runs `smoke_ownership.py` with isolated Python (`-I -S`) from a trusted
  source tree for manual and automatic scans. It reloads the supplied config,
  checks the configured project name and canonical root, requires the example
  work, open request/result, wait result/ack and four catalog declarations
  exactly, and calls `verify_work_conversion.smoke_owner_provider`. Append
  e.g. `"--history-pages", "128"` to the configured command argv for up to
  65,536 positions. Budget for full replay memory and lock time; indexed
  threads are checked independently, sharing only snapshot binding reads. A single bounded reply must fit all owners; contention
  or overflow fails the invocation. No role can invoke it through this grant.
  For retention, only a fixture root with `smoke-ownership.json` containing exactly
  `{"version":1,"provider":"catalog"}` selects the catalog grant. Only an
  absent file selects native enumeration. Marker reads share the metadata
  budget (128 KiB per record); unsafe, malformed or unsupported markers
  refuse the sweep. Backups preserve the marker. Marked restores require
  `--smoke-provider catalog` and the matching local grant even without native
  pins. The same isolated program scans the supplied restore stage, not the
  destination, with fresh queue indexes. Preflight and restore both require
  the live pins to exist in the target installation; backups omit shared pairs.
  <a id="ownership-handoff"></a>
  **Smoke handoff (isolated development only):** Stop all writers, runners
  and sweeps. Keep the project paused and unarmed and the config stable.
  Finish native recovery before proceeding.
  Use `queues.toml` as shipped for host conversion, `--catalog-coverage` and
  `--smoke-parity`. Install the trusted ownership command above. Then edit
  `[queues.work]` and add `replace` (its implicit default grants the author):

  ```toml
  write = ["role:worker"]
  generic_write = false
  remove = []
  replace = []
  ```

  Leave the rest of the declaration unchanged. In that same `MIZU_CONFIG`, run:

  ```sh
  python3 examples/development/verify_work_conversion.py --project-root DIR --activate-smoke catalog
  ```

  The name must select a configured grant. The isolated command accepts either
  exact work policy on unmarked roots; activation requires the worker-only ACL
  even there. The gate holds the expiry, lifecycle, control and project
  quiescence locks (including records), invokes the command outside the shared
  machine gate, then takes work-action, publication and queue locks through
  exclusive atomic marker creation. It compares the command's live IDs and
  separate item/wait pin sets with both locked retained replay and native
  ownership, validating pairs and charging each source its own ref budget.
  Gate page options above do not override the command's own argv bounds.
  Success adds `smoke_provider` to the parity JSON. On refusal (exit 1) or
  interruption keep everything stopped: the marker may already be visible.
  Retry the same command; a matching marker requires full revalidation and
  directory sync where supported. Unsafe, invalid or conflicting markers
  refuse; never remove one to retry. No automatic rollback.

  This transfers **smoke retention only**, not work history, scheduling or
  runtime writers. Native work freezes, including wait resolution, retirement
  and temporary recovery. Native-only pins become invisible to retention.
  Do not deploy this rehearsal. Reload fixture processes before further tests.
  `test_activate_smoke` rehearses CLI activation, an installed driver claim and
  retention through the configured ownership command in an isolated fixture.
  The ownership command (including staged restore) and `work_action`
  refuse other work declarations on marked roots. Historical host events still
  replay. `convert_work.py` refuses new appends there; the ACL denies both
  operator and `--host` CLI writes. Only use `work_action` for new events.
  Operators can request an open through the worker, not write it directly.
  Retention apply really deletes pairs.

  ACLs are config-wide, not marker-driven in the kernel. Every config accessing
  the same data must agree; isolate conversion from marked installations.
  A stale CLI config or trusted code calling the queue directly as worker can
  bypass coordination. Neither driver can police those callers.

  For each catalog root it reads the retained catalog with the parity bounds above,
  holding work-action, publication and queue locks without waiting to acquire
  them (apply already holds lifecycle and records locks). Preview is advisory
  and may create locks and query indexes. Queue reads have their own bounds,
  not the native metadata byte counter. GC validates each live owner's item
  and wait lists against complete pairs and charges every occurrence across
  projects. Busy locks or incomplete, stale or invalid evidence refuse the
  scan; apply attempts pending rollback. Resolve contention or repair evidence
  before retrying; interrupted pending admissions recover on the next apply.
- `work_ready.py` is an advisory, preparation-only projection; it does not
  change lifecycle authority or work-item status.
  ### Work-ready projection contract

  The projection requires a global unfiltered
  catalog (`item_filter` must be `None`); active work-item IDs and catalog
  candidate IDs must each be unique, with duplicates rejected via
  `ConversionError` before readiness observations. Missing or invalid required
  budget/configuration raises `ConversionError` and never implies pending.
  Exact injected lookups are `queue_query`, `snapshot_lookup`, `message_lookup`,
  `ci_status_lookup`, `publication_ci_status_lookup` (branch from
  `publication_ci_branch`), and `proposal_merged_status_lookup`; outside-fact
  queue indexes come from the caller-supplied `queue_declarations` mapping,
  doing capacity from the caller-supplied `capacity_limit`, and sole-writer
  code-change behavior from the optional validated `writer_roles` set of
  project role names (for example, the configured wait-writer roles). Without
  `writer_roles`, no sole-writer inference is made. `capacity_in_use`
  counts role-held doing items in the supplied `active` catalog;
  `capacity_scope` labels that subset, not a source-wide capacity proof.
  `capacity_wait_outcomes` separately counts `pending` and `unsupported` waits
  among role-held doing waiters in that catalog. It distinguishes slots held
  by unready waits from other in-use slots, but is not the store-backed
  `held_pending_waits` result or a source-wide/runtime parity claim.
  `work_ready.py`
  projects the globally catalogued no-wait cohort (role-visible open work
  and held doing work) plus a bounded, preparation-only `object_resolved`
  slice, a preparation-only exact `code_change` slice, a bounded,
  preparation-only exact `outside_fact` slice, a preparation-only
  `deadline` slice, a bounded preparation-only exact `ci` slice, a bounded
  preparation-only exact/strict-descendant `publication_ci` slice, and a bounded preparation-only
  exact `proposal_merged` slice,
  preserving role
  visibility, doing capacity and bounded role-bound cursors. A cursor generated
  for one role is refused when presented for another, rather than silently
  skipping that role's earlier candidates. A
  visible blocked or held-doing waiter with an exact `object_resolved`
  work-item subject is revalidated through a readiness-specific exact replay;
  optional schema-supported `smoke_refs` are validated and preserved but do not
  alter target evaluation. Waiter and each chained target replay use
  `work_view.project_thread` with injected trusted, authorized,
  non-consuming `queue_query`, `snapshot_lookup` and `message_lookup`: only
  current `blocked` and held `doing` object waits contribute edges. Each target is
  read once, and the caller-supplied `object_wait_chain_limit` bounds target
  hops including the first (development policy value 64; no default is
  invented). Only a validated terminal `done`/`dropped` direct target is due
  and included preserving the recorded `blocked`/`doing` status; a chain ending
  at a validated active target with no further
  work-item edge, or at a later terminal target after confirming no cycle, is
  known pending and excluded; a cycle (including
  back to the waiter), an absent, malformed, unavailable or ambiguous replay,
  or needing another hop beyond the bound is unsupported and excluded with
  `coverage_complete=false`. A self-referential target is unsupported before
  replay, consistent with the registration rule against self-dependencies;
  looking up the waiter as its own target cannot prove pending. This mirrors
  `check_object_wait_registration(max_hops=...)` without re-reading threads,
  and each waiter still charges exactly one `replay_budget` unit regardless of
  chain length. Exact
  `work_lineage.body.source_event` reads are allowed only to validate continued
  target history; `continued` remains active and never makes a wait due. A
  visible blocked or held-doing waiter with an exact `code_change` wait is
  decided only by an exact snapshot comparison that never touches the queue:
  the recorded baseline `wait.digest` and the explicit caller-supplied
  `current_snapshot_id` must both be 64-hex digests, and the already injected
  trusted `snapshot_lookup` is asked for exactly that snapshot id (never local
  files, environment or wall-clock). The stored wait must match the exact
  validated `code_change` shape (optional `smoke_refs` must also validate), so
  extra or malformed fields exclude the candidate with incomplete coverage.
  The binding is accepted only when the returned record's `id` equals the
  requested id and its `code_digest` is a valid 64-hex digest. A different
  digest proves changed code and includes as due, preserving the recorded
  `blocked`/`doing` status and wait. An equal digest proves pending and
  normally excludes the waiter without coverage loss. For a **blocked** waiter
  only, when `writer_roles` contains exactly its holder's project role name,
  there is no independent writer to release that wait: the projection instead
  includes the recorded blocked row with its wait, still subject to
  doing capacity. This does not apply to held-doing waiters; omitting
  `writer_roles` never infers sole-writer status. `wait_outcomes.pending`
  continues to count the recorded waiter. Missing, malformed, unavailable,
  mismatched or untrusted binding evidence excludes with
  `coverage_complete=false`. A visible blocked or held-doing waiter with an
  validated `outside_fact` wait is decided only by
  `work_outside_fact_liveness.observe_outside_fact_wait` with the injected
  trusted, authorized, non-consuming `queue_query` and the caller-supplied
  queue declarations: only the wait-named queue's declared
  `body.outside_fact_digest` index is queried for the SHA-256 of the exact
  UTF-8 `observation`, the stored digest and verbatim `body.body` text must
  both match, and the author must be `host` or `operator`. Only exactly one
  due live match is due and included preserving the recorded `blocked`/`doing`
  status and wait; unknown, no match, missing or malformed index/digest,
  duplicate/ambiguous, removed/pending, or unavailable evidence excludes with
  `coverage_complete=false`, never inferring source-wide absence or turning
  unknown into pending/due, and spending no `replay_budget`. A visible blocked
  or held-doing waiter with a validated `deadline` wait is decided only by an
  explicit timezone-aware `current_time` instant that is validated and parsed
  once with the existing trusted instant parser (never wall-clock, time, or
  environment) and spends no budget or queue queries: the stored wait must
  equal its validated form (optional `smoke_refs` must also validate), `now >=
  wait.at` is due and included preserving the recorded `blocked`/`doing`
  status and wait, while a valid future deadline is pending and excluded
  without coverage loss. Missing, malformed, or unavailable `current_time` or
  wait evidence excludes with `coverage_complete=false` while known no-wait
  results are kept. A visible blocked or held-doing waiter with a validated
  `ci` wait is decided only by an injected trusted, authorized, non-consuming
  exact CI status lookup for that wait's `publication_id` (never direct
  VCS/network calls or CI dispatch): the stored wait must equal its validated
  normalized form (`kind`, `publication_id`, `branch`, `sha` and sorted
  `checks`, with optional `smoke_refs` also validated), and the returned
  evidence must include a nested `publication` receipt with matching
  `publication_id`, `branch` and `published_sha` plus a valid `code_digest`;
  the status `branch`/`sha` must also match the wait. A complete status view
  explicitly carries `complete=true`, `truncated=false`, `scan_stopped=false`
  and `cursor=null` (missing completeness fields are unknown). Checks are
  parsed and assessed with the established `mizu.ci_waits` terminal semantics:
  one exact row per named check, all at the pinned SHA, with complete status
  coverage. The injected lookup returns this normalized receipt/status envelope
  for the exact `publication_id`; it is trusted, authorized and non-consuming.
  All terminal `success`/`failure` rows mean due and include the candidate
  preserving the recorded `blocked`/`doing` status and wait, while a complete
  exact set with recognized nonterminal rows is pending and excluded without
  coverage loss. Missing, duplicated, wrong-SHA, malformed, incomplete,
  mismatched or unavailable evidence excludes with `coverage_complete=false`,
  spending no `replay_budget` or `outside_fact_budget`. A visible blocked or
  held-doing `publication_ci` wait uses a separate injected trusted, authorized,
  non-consuming exact snapshot/publication/status observer; it never calls VCS,
  dispatches CI, queries queues or changes work status. The wait must have only
  `kind`, `snapshot_id`, `code_digest`, `branch`, sorted `checks`, and optional
  validated `smoke_refs`. Its lookup request binds snapshot/digest, configured
  branch, item id/revision/holder, the canonical wait digest, and the explicit
  strict-boolean `ci_wait_descendants` policy (never a silent exact-only default),
  plus the explicit positive `publication_ci_descendant_budget` bound when
  `ci_wait_descendants` is true.
  The exact response
  envelope has exactly `snapshot`, `publication_state`, `receipt_matches`,
  `publication`, `status`, `publication_outcome`, `complete`, `truncated`,
  `scan_stopped` and `cursor` when `ci_wait_descendants` is false, with no
  descendant section accepted; when true it carries exactly those exact fields
  plus a separate bounded `descendants` observation. Receipt-pinned `ci` semantics
  never change; the snapshot object is exactly `{id, code_digest}`.
  `receipt_matches` is the exhaustive count of immutable receipts matching the
  exact snapshot/digest/branch tuple; a count of one returns that unique receipt.
  Complete views require `complete=true`, `truncated=false`, `scan_stopped=false`,
  `cursor=null`. When `ci_wait_descendants` is true the same request also carries
  `publication_ci_descendant_budget`, and the bounded `descendants` observation
  holds at most that many candidates. The observer must honor the bound while
  enumerating descendants, and the projection enforces `len(candidates)` before
  per-candidate validation; over-budget or missing-bound evidence is unsupported
  and never proves pending, while a verified exact terminal result stays due.
  Only explicit `awaiting_review` or `approved_queued` with zero receipts and
  null receipt/status/outcome is pending; a missing receipt or unknown state is
  unsupported. `published` requires
  one receipt exactly matching branch, snapshot and digest and complete check
  status with exactly `branch`, `sha`, complete-view fields and `checks` at its
  pinned SHA. A host outcome is represented by null `publication_state`, zero
  receipts, null receipt/status and the exact host record; refusal/supersession is due only
  when tied to the current item
  revision, holder, wait digest and snapshot. The
  exact host outcome carries `kind`, `trust`, work-item id/revision/holder,
  snapshot/code/wait digests, source-record id/digest, outcome payload and
  `observed_at`; refusal contains a reason, while supersession contains a
  replacement snapshot/digest. The trusted observer authenticates and validates
  that host record and replacement ancestry. Every absent, ambiguous, malformed,
  incomplete, mismatched or unavailable record is
  unsupported. Terminal `success`/`failure` rows are due; a complete exact set of
  nonterminal rows is pending. When `ci_wait_descendants` is false that exact-only
  contract is preserved and any descendant section is rejected: descendant evidence
  never makes a waiter due or pending. When true the `descendants` section is a
  bounded strict-descendant observation from the same trusted, authorized,
  non-consuming observer, with no VCS/network call, dispatch, status mutation,
  acknowledgement, or cutover. It binds `work_item`/`rev`/`holder`,
  `snapshot_id`/`code_digest`/`branch`, the canonical `wait_digest`, and
  `ci_wait_descendants=true`, and it explicitly reports its own
  `complete`/`truncated`/`scan_stopped`/`cursor` coverage plus a strictly increasing
  snapshot id ordered `candidates` list (history order is never ancestry). Each
  candidate carries exactly `snapshot` (strictly different from the original), a
  strictly positive `ancestry_distance`, an `ancestry_proof` digest from the
  observer's proof of the exact original-to-descendant relation (history order is
  never ancestry), `receipt_matches=1` with that descendant snapshot/digest and the
  configured branch (the receipt carries mandatory `snapshot_id` equal to the
  candidate snapshot id), and a complete `status` object at the receipt SHA validated
  with the same `mizu.ci_waits` terminal semantics. Every binding and check row is
  validated; duplicates, out-of-order ids, wrong-SHA rows, or any missing, ambiguous,
  malformed, incomplete, mismatched, unavailable, over-budget, or missing-bound
  descendant evidence is unsupported. A verified exact terminal result is
  independently sufficient due even when descendant coverage is absent, invalid,
  or over-budget, and a fully verified strict-descendant terminal
  candidate is due even when the exact pin's state/status is unknown, provided the
  descendant section's own bindings, proof, receipt, and checks validate within the
  caller-supplied `publication_ci_descendant_budget`. Exact pending
  alone is never pending when descendants are enabled: pending needs the complete
  descendant view to prove no terminal candidate (a complete empty view or all complete
  nonterminal views); missing, invalid-bound, over-budget, or incomplete descendant
  data never justifies pending. An exact `approved_queued` pin with missing descendant
  coverage is unsupported, not pending. The explicit positive
  `publication_ci_descendant_budget` bounds `len(descendants.candidates)` per observation
  and is carried in the exact lookup request when descendants are enabled. Its explicit
  `publication_ci_budget` is independent
  of `replay_budget`, `outside_fact_budget` and `ci_budget`; visible candidates
  matching visible candidates consume one unit in output order (one call per valid
  visible waiter, candidate ordering/pagination/capacity preserved); branch mismatches
  are unsupported without lookup and invisible candidates consume none. The
  observer bounds its own receipt/status scans and is called at most once per
  candidate per invocation. Reads are synchronous and non-consuming with no
  durable request/cancellation state; retry starts a fresh observation that may
  see newer evidence. Exceptions or incomplete responses are unsupported.
  A visible blocked or held-doing `proposal_merged` wait has its own
  preparation-only exact proposal observation; no VCS call, proposal mutation,
  queue delivery, status change, or acknowledgement occurs. Its stored form is
  exactly `kind`, `publication_id`, `proposal_id`, pinned `head`/`base`, and
  optional validated `smoke_refs`. The trusted, authorized, non-consuming
  `proposal_merged_status_lookup` normally receives exactly `work_item`, `rev`, `holder`,
  `wait_digest`, `publication_id`, `proposal_id`, `head` and `base`. Its response
  has exactly `work_item`, `rev`, `holder`, `wait_digest`, `observation_id`,
  `proposal`, `merge_record`, `complete`, `truncated`, `scan_stopped` and
  `cursor`; it must bind the current item revision/holder and canonical wait
  digest to a 32-hex observation id and a complete exact current proposal view.
  The proposal view is exactly `{id, state, head, base}` with the pinned id and
  endpoints. The lookup revalidates the current stored item and immutable
  publication receipt, then reads the current complete proposal inventory and
  observation without delivery. `merge_record=null` is valid only when
  `proposal_waits.merge_record` reports clean absence; corruption or unavailable
  evidence must be unsupported, not treated as absence. Only complete
  `open`/`closed` state with that clean absence and no merge reference proves
  pending. In a local rehearsal report with a replayed catalog tail the
  lookup additionally receives `wait_event` and may return `merge_ref`
  (the exact `pin_merge` body below); only this route allows a matching
  `merged` observation to be due without a native record. When present,
  `merge_record` must be exactly
  `{envelope, record_digest}` and the host envelope is the current
  shared record used by `proposal_waits.evidence`: `schema=1`, id `proposal-wait:<item>:<rev>`,
  kind `proposal.wait`, writer `host.vcs`, exact subject and payload binding
  item/revision/holder/wait, `state=merged`, and a digest matching canonical
  envelope bytes. The payload retains `trust=external-untrusted`; host record
  integrity does not upgrade the VCS fact. Acknowledgement settles delivery
  only, so it does not erase this current merge fact; this projection never
  delivers or acknowledges. Missing, ambiguous, incomplete, malformed,
  mismatched or unavailable evidence is unsupported, never inferred pending or
  due. The explicit positive `proposal_merged_budget` is independent of every
  other wait budget and charges one call per valid visible waiter in candidate
  order. Other unsupported wait kinds are never promoted from missing evidence. For
  `done` targets, the replay validates recorded terminal structure and
  proof-bundle format, not retained snapshot acceptance or CI; the dedicated
  store remains authoritative.
  The caller supplies an explicit positive `replay_budget` (one unit per
  relevant object waiter, regardless of chain length) and an explicit positive
  `object_wait_chain_limit` (at most that many target hops including the first)
  when object waits are present; missing or invalid budgets reject the call.
  After `replay_budget` exhaustion the remaining relevant object waits are
  unsupported while known no-wait results are kept. A chain that needs another
  hop beyond `object_wait_chain_limit`, that cycles, or that hits
  missing/malformed/unavailable evidence is unsupported even when budget
  remains. `code_change` candidates
  never consume `replay_budget` or queue queries, and no snapshot lookup runs
  when no role-visible blocked or held-doing `code_change` waiter exists.
  `deadline` candidates likewise never consume budget or queue queries and are
  decided only by the explicit `current_time` instant.
  The caller separately supplies an explicit positive `outside_fact_budget`
  (one unit per supported-queue observation attempt) when supported
  outside-fact waits are present; missing budget, queue query or declarations
  then rejects the projection call rather than proving pending. Unsupported or
  unconfigured queue declarations (a queue lacking the required `body` string,
  digest field, or `outside_fact_digest` index) perform no queue query and
  spend no budget but still leave coverage incomplete. When a supplied
  declaration mapping shows no supported waiter, no budget or queue query is
  required; a missing mapping remains invalid configuration for a syntactically
  valid outside-fact wait. After exhaustion, remaining outside-fact waits are
  unsupported while known no-wait results are kept. `outside_fact_budget`
  never pays for object-wait replay and `replay_budget` never pays for
  outside-fact queries. The caller separately supplies an explicit positive
  `ci_budget` (one unit per visible valid `ci` candidate) when `ci` waits are
  present, with a callable `ci_status_lookup`; no lookup runs when no
  role-visible blocked or held-doing `ci` waiter exists, and no budget pays
  for another kind's work. Each budget is spent in the
  same status, normalized UTC-microsecond creation-time and item-id order as
  returned rows, independent of catalog enumeration; lower-priority waits are
  the first left unsupported when the budget runs out. Invisible items never
  consume budget or queries. `total` counts only proven eligible rows after
  role and capacity filters; `overflow_count` and `truncated` page that proven
  subset. When `coverage_complete=false`, an exhausted cursor does not establish
  a complete ready-candidate count because unsupported waits are excluded.
  Increase `replay_budget`, `outside_fact_budget`, `ci_budget`,
  `publication_ci_budget` or `proposal_merged_budget` on a later call to evaluate
  more lower-priority waits of those kinds. Increasing
  `publication_ci_descendant_budget` allows more descendant candidates per
  observation. Missing or invalid evidence remains unsupported regardless of budget.
  `deadline` waits need no budget: a later call with a valid `current_time`
  re-evaluates them without extra budget.
  The catalog, exact queue replays and injected snapshot/publication/status
  observations are not one atomic snapshot; concurrent changes can stale the
  projection, so rerun before any separate action. When
  available, `created_at` orders candidates by status, normalized UTC
  microseconds, then item ID, matching store ordering for the timestamped
  cohort. Legacy candidates without a timestamp remain after known timestamps
  of the same status, ordered by item ID; `ordering_fallback_count`,
  `ordering_complete`, and each row's `ordering_fallback` expose that fallback.
  The catalog exposes `created_at` through its replayed `view` when known: host
  conversion copies the source time, while a native worker seed uses
  authenticated kernel `at` metadata, not a worker body claim. Replay requires
  timezone-aware ISO timestamps and never takes a new timestamp from a
  transition. The projection reports
  `ordering_basis="status_created_at_item_id_v1"` when complete and
  `status_created_at_item_id_legacy_id_fallback_v1` when fallback is needed;
  `runtime_parity=false` remains because this projection does not
  replace full runtime readiness and performs no `reopen`/`manual` transition.
  Pending non-due waits stay out of the ready `items`. `wait_outcomes` separately
  counts `due`, `pending`, and `unsupported` waits among role-visible,
  wait-bearing candidates across the supplied catalog (not just the returned
  page); a due count means the condition is proven, not that capacity or
  pagination selected the row. `unsupported_count` equals the summary's
  `unsupported` count. `capacity_wait_outcomes` restricts pending and
  unsupported counts to role-held doing waiters in the supplied catalog;
  due doing waits remain represented in ready items. Unsupported or unreadable
  waits set `coverage_complete` false; pending evidence does not. The summary
  is not a `Project.status()`
  `blocked_work` replacement: it covers only the supplied candidate catalog
  after role visibility, and `source_coverage_proved` remains false because the
  advisory catalog does not prove source-wide inventory coverage. The projection
  is pure: it performs no
  writes, reconciliation, status changes,
  delivery, acknowledgement, wake or runtime wiring. For
  an existing blocked work-item wait, the separate
  [object-wait diagnostic](policies/messages.md#current-object-wait-diagnosis)
  observes a validated target without checking registration cycles, proving a
  resolution, or adding it to readiness. An empty target index means unknown,
  not absence from the dedicated store. For a terminal target, the separate
  [resolution planner](policies/messages.md#current-object-wait-diagnosis)
  builds a proposed worker transition without appending it. These projections
  are advisory pre-cutover evidence only. A validated source `wait_resolution`
  becomes a `reason="mizu:wait-resolution-v1"`
  transition with a canonical `proof_bundle`
  carrying `wait_rev`, `wait_digest` and `evidence`; replay verifies the binding
  to the preceding wait, but does not independently re-evaluate the source fact.
  Only after every event is appended, the converter adds a deterministic
  `chain-seal` whose canonical manifest commits to the ordered
  event ids, bodies, refs, count and final id. Versions 2 and 3 bind audited
  reopen markers when present. For ordinary `done` and `dropped` tails the
  host converter emits version 3, binding `native_digest` (SHA-256 of the
  complete canonical native terminal record, including the final newline)
  alongside the events. Retirement sidecars lack this binding. The
  reader validates that manifest before preferring the newest complete converted
  chain over older chain, inventory or v1 projections. An unsealed prefix leaves
  the previous complete view in use (or fails closed if no earlier view exists).
  The seal uses the existing `kind=transition` and `reason="chain-seal-v1"`
  fields, so seal metadata needs no schema field. After a sealed chain,
  ordinary live events must reference the current tail;
  the first links to the final converted event, never the seal. Forks and
  malformed same-item links fail closed. After cutover, new facts use the selected
  converted chain identity; prior fact references are not rewritten.
  A completion carries the canonical-JSON `proof_bundle` string beside its
  `proof` digest, so the
  attested evidence stays inspectable after the store is retired. The bundle
  is bounded by the durable work-item event ceiling (131593 bytes), not by
  the 65536-byte completion-evidence object ceiling it contains, so a
  maximum-size valid attestation still converts and replays. Both modes
  use caller ids chosen for idempotent retries, change no runtime authority
  and are not product commands. `--dry-run` prints planned messages without
  appending; mixing the two modes' options fails closed.
- **Native delivery upgrade.** Before opening an upgraded project, follow the
  [stopped migration](../../docs/operations.md#native-delivery-upgrade).
  Migrate reminders before importing history. Native delivery now records only
  `snapshot_id`, `code_digest` and `binding_rev`. Queue bindings and proof
  bundles keep `scope_digest` as a fourth field for audit, not authorization.
- **Native work reminders.** Replace work-item deadline waits with delayed
  messages on each holder's `<holder>_reminders` queue (see
  [worker_reminders](policies/messages.md#worker_reminders)). Stored deadlines
  are inert history, not timers. A blocked item may have no wait and stays
  visible for replanning. The deadline slices in `work_ready.py`, `work_action`
  and related queue helpers are non-authoritative rehearsals only.

  Pause the project and stop all writers through verification. Lock probes
  detect contention, not a running installation. Preview by default:

  ```sh
  python3 examples/development/migrate_reminders.py --config config.toml --project-root DATA/projects/NAME
  ```

  Repeat with `--apply`. For each current doing or blocked deadline the host
  appends and verifies the reminder before clearing the wait at the same
  revision. `deliver_at` preserves `at` verbatim, including its offset. The
  item keeps its smoke pins, followed by any new `wait.smoke_refs` in order.
  Every affected holder must stay assigned, keep the `queues` grant, and keep
  its `<holder>_reminders` queue waking it (keep the `queues` prompt section
  included); preview and apply both refuse before any append or tail rewrite
  when the reminder could not wake its holder. Malformed pins or a union
  over 64 distinct IDs stop migration before any reminder append or tail
  rewrite; resolve the pin conflict before retrying.
  After interruption rerun unchanged: message IDs are idempotent and the legacy
  tail is replaced atomically. Run before `migrate_history.py`: history
  preview and apply refuse while a current doing/blocked deadline remains,
  pointing back to this step, and never count retired or superseded history.
- `work_action.toml` is an **opt-in rehearsal in a disposable deployment**,
  not a cutover. Never mix its real queue writes (and possible wakes) with
  operational data or conversion. Native work tools remain authoritative;
  the driver writes rehearsal queues and local checkpoints, not the native work store.
  `reopen` exists on marked/unmarked development queues under the same
  operator gates as native `work_items.reopen`; native tools stay authoritative
  until cutover.
  The operator installs a reviewed immutable release outside all workspaces,
  preserving sibling `src/` and `examples/development/`, copies the fragment
  into host configuration with absolute paths to trusted Python and the
  installed script (`-I -S`, no cwd/project imports), grants `driver_tools`
  to `worker` and uses the `queues.toml` work and four `work_catalog*`
  declarations here. The fragment declares `work_merge_refs` and `work_ci_refs`
  for rehearsal only. For proposal and CI waits respectively, `ready` requires
  worker read access to the corresponding immutable, retained, non-waking
  reference queue (including CI receipt retention). A missing declaration,
  denied read or invalid policy makes the wait unknown even with native
  evidence: an unreadable queue cannot rule out a conflicting pin.
  All actions require `retain_days = 0` on `work`.
  Discover, ready, reconcile, create, reopen, done and dropped also require it on all four catalog
  queues except `work_catalog_retirements`, where age expiry is allowed only
  with `expire_with_ref_targets = ["work_catalog"]` to protect retirement
  proof. `retain_last` is never allowed on these queues. No shipped
  configuration includes this fragment.

  Call `mizu_driver_work_action` via `driver_call` only. The script trusts the
  host, not a standalone caller, to supply context and enforce the 15-second
  timeout and `max_bytes` separately on request and response. The example
  uses 128 KiB: a read can combine description, scope and reason from
  separate calls (up to 72,000 JSON bytes at six per character), plus
  metadata and selectors. A done request can carry 65,536 canonical bytes
  of evidence plus a 24,000-byte escaped reason and host context. Smaller
  envelopes can reject otherwise valid calls. The script rechecks worker,
  configured project root, work schema, item index and `generic_write=false`.
  QueueStore checks role ACLs. A project lock serializes driver replay and append. `project_thread`
  reads the exact indexed item (up to 513 pages). Ordinary worker-authored
  open/doing histories support inline blocks and held doing wait overlays.
  Closed done tails qualify for audited completion reopen under its operator
  gates; other closed tails qualify only for inspection, dependency proof
  and the retries below.

  In isolated handoff rehearsals only, a manually written valid ownership
  marker naming a configured provider permits `read` on unheld open
  and worker-held blocked or doing imports. The selected thread must start with exactly one host v5
  `chain_plan` generation and its matching seal, without other archival rows.
  The first write requires one verified active candidate matching the same
  view and tail in the scoped catalog. A verified `open_request` can reopen
  a blocked import. Unheld open and worker-held doing imports without waits
  accept `doing`. Without a wait, worker-held doing imports also accept
  `bind` or, if already bound, direct verified-snapshot `done` without
  inline attestation. For worker-held `doing` waits of any canonical
  kind or worker-held `blocked` deadline or `code_change` waits (pending
  or due), resume manually with `doing` at unchanged scope. Pin `expected_event`
  to the split wait, not its same-revision transition. This clears the wait
  without claiming resolution. Blocked resumes require a free doing slot;
  blocked `code_change` also requires a nonblank, nonreserved reason.
  To release worker-held `doing` or `blocked` without asserting resolution,
  use `open` with a nonblank, nonreserved reason at unchanged scope. Pin the
  split wait if present, otherwise the exact `doing` tail. Release clears
  the holder and wait, preserves delivery and needs no free doing slot.
  To drop an unheld open or worker-held `doing` or `blocked` import directly,
  use `dropped` with a nonblank, nonreserved reason and `expected_event`
  naming the split wait if present, otherwise the converted tail (not its
  seal). Drop clears holder and wait, preserves scope and delivery, inherits
  smoke IDs unless replaced, and retires the catalog. At the revision ceiling
  it writes a same-revision completion without replacing smoke IDs.
  For worker-held blocked `code_change`, `object_resolved` or delivered
  `publication_ci` imports, use `resolve` with the blocked `expected_rev` and
  the split wait’s `expected_event`. Code changes require a published snapshot
  with a different code digest. Object waits require a replayed terminal
  target. For delivered `publication_ci`, append and replay bind the host
  wait to the same-revision blocked transition carrying delivery and require
  the same publisher supersession and replacement receipt as live blocks.
  No CI result is inferred. For objects, only the direct dependency
  may include a sealed v5 prefix. Only a direct terminal dependency may have
  two seals: one legacy seal immediately followed in its thread by a version-3
  seal from a rerun. Both must validate against the same events and agree on
  tail, count and reopen metadata. A nonterminal prefix requires an authenticated
  live continuation; a terminal seal permits no continuation. Directly sealed
  `done` requires completion from `doing` or `blocked` with a matching delivery
  and retained passing snapshot on resolution and replay.
  An exact retry at `open` returns the same event; claim it with `doing` and
  continue normally.
  A converted automatic `code_change` or `object_resolved` reopen retains
  its holder. Only a worker-held `open` of this kind accepts `doing` at
  unchanged scope with a free slot. Pin `expected_event` to the reopen
  transition, including on retry. The action checks the exact blocked wait and
  source proof on claim and replay: the retained changed snapshot for code,
  or the exact directly sealed v5 target for objects. Its version-3 manifest
  must match the original native proof by item, revision, status and digest;
  `done` also requires the same trusted passing completion as live resolution.
  Only the version-3 seal proves the native record. Legacy seals alone remain
  readable but cannot authorize this claim. There is no native-ledger fallback.
  Live resolutions still use queue projection digests.
  Updating held work uses its existing slot and carries the delivery
  binding. The write references the converted tail and requires
  its seal to be the only work referrer under the append lock. Terminal retries
  match the current completion and repair catalog retirement. `doing` and `bind` retries
  compare the complete transition reconstructed from that prefix, even after
  a successor. Other dependency threads remain live-only. Writing the marker does
  not run the activation gate or transfer authority.

  A new `doing` claim (including a return from `blocked`) must fit the
  worker role-policy `work_limit.toml` (`max_doing`, default 1 when absent).
  Each worker-held `doing` item occupies one slot even with a pending or due
  wait. Blocked items retain their holder but use no slot. The native
  `work_history` writer leaves this limit to role policy. The `work_action`
  driver enforces it under the writer lock. Same-holder doing edits, held-wait
  retries and releases need no new slot or global scan.

  Under the same writer lock, admission follows contiguous `work` changes,
  not the advisory catalog: even uncatalogued and converted holdings count.
  It replays the complete indexed threads of changed items and their required
  evidence at the pinned fence, checking scanned events against the index.
  Each attempt processes one page (`admission_rows` in `work_policy.toml`,
  default 32, range 1–64; byte limits may shorten it). On “Work admission
  catching up” (the example enables 128 diagnostic bytes), retry the same
  claim. A resumed window also checks for newer
  appends before admitting. No partial window authorizes a claim.

  The driver atomically checkpoints only committed evidence **before** append:
  project-root `work-admission.json` holds the worker's occupying item IDs,
  change cursor (generation, watermark and any pending continuation), format
  version and SHA-256 checksum. `admission_bytes` defaults to 1048576 for this
  file, independent of history length. The checksum detects damage, not forgery;
  keep the project root host-only. Interruption leaves the previous or new
  checkpoint; inspect the item before retrying an uncertain append. Missing
  checkpoints rebuild page by page. Corruption, generation changes, gaps,
  removals, replacements, missing projections and failed replay refuse admission.
  After checking the source, or when changing page size or replay semantics,
  stop writers and discard the checkpoint to rebuild. Do not run imports or
  direct mutations alongside the driver; only cooperating writers serialize.

  `discover` and `ready` take only optional `limit` and `cursor`. Both
  require worker read access to work
  and all four catalog queues, not write or removal grants. Neither records
  delivery nor repairs entries. Each full projection exhausts the live `kind` indexes
  for candidates, activation intents and aborts (64 rows per catalog query
  page, at most 64 pages per indexed query). Install the matching `queues.toml`;
  retry busy reads during bounded index backfill. Closed candidates awaiting
  removal remain visible even after receipt creation. Removed candidates do
  not consume this budget; use default `work_catalog.project_catalog` to audit
  their retirement proofs. Malformed or unexhausted evidence,
  denied access and timeouts fail the call, not an empty result.

  For `discover`, `scope="catalog_only"` means uncatalogued work can be invisible even with
  zero gaps. `rows` list `item` IDs by `kind`: `active` (including blocked
  and waiting, **not** a readiness decision), `stale` (closed), then
  `incomplete` (activation gap with `reason`: `missing_candidate`,
  `missing_work` or `abort_cleanup`). `stale_count` and `gap_count` cover
  the whole observed catalog, not just the page. Use `read` for current
  details and action eligibility checks; discovery does not guarantee either.

  `ready` (`scope="catalog_advisory"`) is not admission, a wake or a
  transition. `source_coverage_proved` is always false. Any catalog gap
  suppresses selection: `coverage_complete=false`, empty rows, `gap_count`
  and `stale_count` only for counts. Inspect `discover` before retrying.
  Otherwise `work_ready.project_ready(local_report=True)` collects the full
  bounded local selection for driver paging, not projection keyset paging.
  `capacity_in_use` counts worker-held doing items including waits;
  `capacity_limit` reads the worker role-policy `work_limit.toml` (`max_doing`, default 1).
  `rows` give `item`, projected `status` and `kind`:

  - `ready`: open if capacity remains, or held doing without a wait.
    A sole project writer's unchanged blocked code wait may project as
    open while its wait still counts as pending. Use `read` for actual state.
  - `due`: host-clock deadline, changed published code digest, terminal
    direct dependency, recorded CI or publisher outcome, exact proposal merge,
    or single indexed,
    readable, exact live host/operator fact match (a candidate, not proof of truth).
  - `unknown` follows selected rows. Missing or ambiguous evidence, exhausted
    budgets and missing grants are not pending. `work_policy.toml` sets independent
    per-call object, fact, proposal and CI waiter budgets (64 each) and the
    object chain hop limit (64).

  With worker `vcs_read`, both CI kinds share `ready_ci_budget` attempts.
  `ready` revalidates local terminal results against the exact item, revision,
  native `worker` holder, wait digest, receipt, SHA and checks. Success and
  failure both mean due, not acceptance. Publication waits require the current
  CI branch and pinned snapshot binding. CI results require a unique matching
  publication; proven strict descendants qualify only with `ci_wait_descendants`.
  An exact wake-enabled `publication_wait` publisher record can instead prove
  refusal or supersession with a validated replacement. Conflicting sources,
  stale results or a receipt alone leave the wait unknown. `ready` never
  contacts the adapter; native polling does not enroll queue-only waits.

  `ci_result` takes `item`, `expected_rev`, `expected_event` from `read`
  for a current worker-held blocked or doing CI wait. Requires `vcs_read`
  and read grants on `work` and `work_ci_refs`. It repeats the local `ready`
  evidence check for that event only; missing, conflicting or stale evidence
  fails closed. Retry freely: no adapter, dispatch, pin, transition or ack.
  CI `outcome` (`success` or `failure`) includes `publication_id`, receipt
  `sha`, `snapshot_relation` (exact or strict_descendant) and `checks`
  (1–64 external, untrusted `check`/`state` pairs). Publisher outcomes
  carry `source_digest` instead: `superseded` gives `replacement_snapshot`,
  `refused` gives `reason` (first 4000 characters) and `reason_truncated`.

  `pin_ci` takes only `item`, `expected_rev`, `expected_event` from `read`
  for a current worker-held blocked or doing CI wait. Requires `vcs_read`
  and worker read/write grants on `work` and `work_ci_refs`. It reuses an
  exact native terminal result or existing pin. Otherwise it makes one
  configured VCS `status` read by receipt branch and SHA, outside the action
  and publication locks. Branch caches and ordinary tool logs can be capped
  or filtered and are not evidence. Like native polling, it preserves all
  status rows, rejects explicit partial or mismatched metadata, and requires
  exactly one success or failure at that SHA per requested name. No CI
  dispatch, descendant selection, native writes, delivery or acknowledgement.

  After any adapter read the driver replays the tail and publication under
  lock before appending. The immutable, non-waking queue uses the `pin_merge`
  ID rule below with `work_ci_refs` instead. The sole ref is the wait event;
  `{wait_event, wait_digest, publication_id, code_digest, checks}` retains
  the receipt via `publication_refs` and stores canonical terminal rows
  (JSON string, at most 65536 characters). The work event retains the snapshot
  for publication waits. Success returns unchanged `item`, `rev`, `status`,
  `event`. Retry while current: committed pins need no adapter call; concurrent
  or interrupted attempts before commit can repeat a read. Adapter byte and
  timeout limits and the outer driver timeout apply. Incomplete observations
  fail without a pin. `ready` rechecks the exact binding and rows locally,
  including agreement with any native evidence; conflicts mean unknown.
  Pins record external-untrusted observations, not current remote freshness.

  With worker `vcs_read` and read access to the configured observation queue,
  `ready` checks the publication receipt and latest complete host inventory
  locally, not remote freshness. Only an exact, live host message marked
  complete with matching proposal ID and both pinned endpoints qualifies.
  Open/closed without merge evidence is pending. Merged needs either a
  retained `pin_merge` reference or the existing host record for this item,
  revision, holder (native `worker` for queue `role:worker`) and full wait.
  The original envelope and digest are checked without translation even
  when a reference exists. Missing grants, lost or conflicting evidence
  or a merged message alone mean unknown. Native polling still targets
  native items; rehearsal never polls, delivers or acknowledges.

  `pin_merge` takes only `item`, `expected_rev` and `expected_event` from
  `read` for a current worker-held blocked or doing `proposal_merged` wait.
  The event must be the exact tail, not the doing transition underneath a
  same-revision wait. With worker work access, `vcs_read`, observation read
  and `work_merge_refs` read/write, the driver checks the publication,
  latest complete merged host observation and both endpoints as above.
  It appends one **worker** pointer, never a host result. Its ID is the first
  32 hex digits of SHA-256 of canonical JSON `["work_merge_refs", event]`;
  body `{wait_event, wait_digest, observation_id}` binds the canonical wait
  digest and refs `[wait_event, observation_id]` retain the exact sources.
  Like work history, pointers do not age out. No generic writes, replacement,
  removal, wake, acknowledgement or native state change. Success returns
  unchanged `item`, `rev`, `status`, `event`; after interruption retry the
  same request while current. Conflicts fail rather than overwrite. Reads
  are not atomic with polling. Both `ready` and retries check the pointer
  against its original host message and require that message and the latest
  complete inventory observation to attest the same merged proposal and
  pinned endpoints. Changed checks or reviews may change the latest message
  ID without invalidating or rewriting the pointer. Missing or conflicting
  sources make readiness unknown and prevent a successful retry. A due
  result is advisory; the VCS fact remains external-untrusted.

  `ready_count` includes due rows. `pending_count` counts known pending
  waits, not normally listed. `unknown_count` above zero means
  `coverage_complete=false`; completeness concerns only visible catalog
  waits, not page size, source coverage or action eligibility.

  Optional `limit` (1–256, default 256) bounds output rows, not replay;
  pages shrink to fit the driver byte budget. The first page always projects
  the live catalog. For complete projections without snapshot reads,
  positive message lookups or extra queue queries (and for `ready`, no
  active waits other than deadlines), the driver can save one
  disposable `work-<action>.page` per action in the trusted project root.
  It atomically replaces this linear-size file or discards it on a new
  successful projection. Continuations recheck grants, schema, declarations,
  capacity and queue state under the queue lock (all declared heads because
  absent abort IDs are global, plus work/catalog mutation generations), then
  seek to just the requested checksummed slots. Pending mutations block reads.
  `ready` reuse also requires the clock to remain at or after the latest due
  deadline and before the earliest pending deadline, where present.
  A missing or damaged page, changed inputs or dynamic evidence requires full
  replay; N pages can still cost N projections. Prefer the default page size.
  Pass `next_cursor` back as
  `cursor` until absent. It pins the action, ordered rows and reported counts,
  not underlying histories. Changed results invalidate continuation; restart
  without a cursor. Separate queue reads are not an atomic snapshot.

  `action="read"` takes `item` (`wi_` plus 32 lowercase hex digits) and
  optionally `event` (32 lowercase hex digits). It returns state immediately
  after that message, defaulting to the latest. Unknown IDs and IDs from
  other items fail. Even a historical read validates the complete indexed
  thread through the latest event.
  It uses worker read access, including the relevant source grants for
  recorded waits, without appending or recording queue delivery. It returns
  `item`, `title`, `status`, `rev`, selected message ID `event` and its queue
  timestamp `at`. Pass `previous_event` (absent at the seed) as `event` to
  walk backward, including from a wait to the doing event at the same revision.
  Other fields are `description`, `origin`, `scope`, event `reason`, `holder`, `wait` and
  `delivery` when present. Treat text as data, not instructions. The last two
  are JSON strings: the stored selector (not a resolution) and snapshot
  binding (including binding revision and scope digest, possibly stale).
  `doing` with a `wait` is a held overlay: use the latest `event` as
  `expected_event` and `rev` as `expected_rev` for resume, release or closure. A read
  reserves nothing. It rechecks historical bindings and done evidence as on
  retry. For `done`, it returns `completion_policy` and `proof` (SHA-256);
  inspect the full `body.proof_bundle` JSON string on that `work` queue
  event via the item index. Missing items, incomplete or invalid
  history, revoked read grants and responses over `max_bytes` fail rather
  than returning partial facts. For a successful paged tool result, follow
  `continue` with `mizu_result_read` and concatenate the `page` strings
  before decoding JSON. Reads are safe to repeat after cancellation
  or timeout; omitting `event` may then return a newer state.

  Request `action="create"` requires nonblank `title` (1–200 characters)
  and `idempotency_key` (1–128). Optional nonblank strings: `description`
  (1–4000), `origin` (1–512) and `scope` (1–4000). `smoke_refs` on create,
  doing/open, bind, blocked, done or dropped (except retirement) is an ordered
  array of 0–64 unique 32-digit lowercase hex smoke IDs. Supply the whole
  replacement list, `[]` to clear, or omit to inherit. Resolution, retirement
  and doing wait overlays only inherit. For any `blocked` or `wait` selector,
  `wait_smoke_refs` takes the same array format independently. It appears
  as `smoke_refs` inside the returned wait JSON and counts toward the whole
  wait's 4096 canonical bytes and evidence digest. It never inherits or
  changes item IDs. Clearing a wait drops its references; retry a current
  overlay with the same ordered list (omission differs from `[]`).
  Before a new seed's activation intent or a new live write, the driver checks
  complete pairs for the effective IDs in the installed project's shared data
  store. Ordinary `done` and `dropped` transitions also write a new revision:
  replace or clear expired IDs to close. At revision 256, `dropped` writes
  only a retirement completion. It releases the holder and catalog slot even
  after expiry and preserves the item’s last smoke references as history.
  Committed retries and historical or terminal `read` need no pair lookup;
  terminal retries must reproduce the effective list. Reads show the IDs in
  force at the selected event, including an explicit empty list.
  On unmarked roots native smoke collection scans native work items and waits,
  not this queue. Only in an [isolated handoff fixture](#ownership-handoff)
  does the marked catalog protect these references from collection. The writer
  test checks pin release with an in-process provider; the staged retention
  test exercises the configured host command. Neither supports deployment on
  live data. For new references
  (including inherited item and independent wait IDs) the driver holds the
  project record lock from pair validation through the work append, including
  seed and reopen activation intents. This lock nests inside the work-action and
  publication locks; no remote lookup runs under it. A pair already in
  quarantine fails validation. Admission can still move a checked pair, but
  a concurrent retention scan of this project refuses while the writer holds
  the lock. Once released, even an active item's pair can expire immediately;
  validation does not guarantee availability at commit or on return.

  `action="doing"` or
  `"open"` requires `item` (`wi_` plus 32 lowercase hex digits) and
  `expected_rev` (1–255). It accepts `scope` and nonblank `reason` (1–4000).
  Omitted scope preserves the current value. A scope edit needs no reason;
  a change to the item references alone also suffices for a
  same-status transition, as does clearing a doing wait. Other seed content
  is preserved.

  Create and reopen share the ordered activation protocol. Create uses
  `seed_request`; `reopen` takes `item`, the done `expected_rev` and a
  nonblank `reason`, inherits smoke IDs and first finishes any interrupted
  retirement of the old candidate. Under the action lock, `activation_writes`
  checks the exact request (including the original seed ID for reopen). The
  driver writes intent chunks, compares the complete `recover_activation`
  plan, writes the candidate and only then commits the work event. A successor
  `doing` therefore remains discoverable even if cleanup is interrupted.

  Retry the identical action. Before commit, authorization and smoke pairs
  are checked again and matching partial chunks are filled in. After commit,
  retry against the same tail to finish cleanup without restarting activation.
  An exact create retry can also index an older uncatalogued active seed;
  it never reopens closed work. `done` and `dropped` finish outstanding
  committed chunk cleanup before writing a checked retirement receipt and
  removing the stale candidate. Retry the exact close after interruption.
  Cleanup uses `recover_activation(committed_only=True)`: it can restore a
  verified candidate and remove its chunks, never execute saved work or an
  abort. Keep other writers and removers off these queues: the lock serializes
  driver calls, not generic queue tools.

  These actions check only the selected item’s bounded evidence. They require
  catalog schemas, indexes and worker read grants. Activation needs candidate
  and intent writes, cleanup needs intent removal, and retirement needs receipt
  write and candidate removal. Ordinary transitions and exact reads need no
  catalog access.

  From held `doing`, `action="bind"` takes only `item`, exact `expected_rev`,
  `snapshot_id` (64 lowercase hex digits) and optional `reason`, `smoke_refs`
  and `expected_event` for predecessor pinning. It appends a `doing` revision
  without changing scope. The driver validates the selected
  manifest and derives the code digest. Refresh with a different snapshot, not the same one. A scope
  change carries the old binding as history; no new binding is required.
  This neither verifies code nor completes work.

  The publication lock covers replay through append. Each new selection,
  including a refresh, must be in the active published history. A loose
  manifest or an older history generation is insufficient. Replay trusts
  that this check ran at bind time: use this driver as the **only trusted
  writer** to `work` and keep `generic_write=false`. Replay checks each
  exact manifest and code digest, including superseded bindings and
  dependency histories. History rotation alone does not block refresh.
  The installed driver requires `snapshot_refs = ["snapshot", "delivery.snapshot_id", "wait.snapshot_id?", "kind=wait:body.snapshot_id?"]`
  on `work` for all actions. Keep all four paths configured: each retained
  event pins its cited manifests and their objects through history rotation,
  including superseded deliveries. This cannot restore an already missing
  manifest. Missing or invalid manifests stop replay before append and block GC.

  From held `doing` or `blocked`, `action="done"` takes `item`, exact `expected_rev`,
  optional `reason` and exactly the source selected for `worker` by
  `[completion_evidence]` (including its `by_role` override):

  - `holder_attestation_v1`: `evidence` is a finite JSON object with a
    nonblank `statement`, e.g. `{"statement":"Reviewed the release notes"}`.
    Attachments share `maximum_evidence_bytes` (default 8192 canonical bytes
    including final newline), depth 32 and driver request limits. The holder's
    claim is not verification. No `snapshot_id` is accepted or binding needed;
    any inherited delivery remains history, never proof.
  - `verified_snapshot_v1` (default): `snapshot_id` must match the binding
    on the item, not necessarily the current publication. No
    caller verdict or evidence is accepted. The transition records passing
    digest-matched verification from the exact manifest, otherwise effective
    retained acceptance under current project settings. Missing proof fails
    closed. This runs no checks. The fallback uses Project's bounded read-only
    settings loader without constructing native stores (even the read-only
    constructor can rebuild work indexes). Acceptance selection can take locks,
    fingerprint configured inputs and refresh `check-inputs.json` under the
    driver timeout. Replay checks the recorded proof against immutable facts,
    including the exact retained receipt, scope digest and applicable CI
    publication binding, not today's selection. Every durable CI acceptance
    object pins its backing publication independently of snapshot rotation or
    queue retention, since acceptance audit also needs it.

  To correct `dropped` to `done`, the acting worker uses the same `done`
  request with the exact dropped revision and a **required nonblank reason**.
  Attestation uses the same configured limits. Verified correction requires
  the existing binding and independently retained acceptance
  selected under current settings, even if the snapshot passes on its own.
  Correction appends one revision without reopening or claiming the item.
  Read the original drop by event ID. A retirement receipt naming that drop
  remains valid; correction finishes interrupted retirement without creating
  another candidate or duplicating a receipt.

  From held `doing`, `action="blocked"` and `action="wait"` require `item`,
  `expected_rev` and
  exactly one of the following, with optional `reason` but no `scope`:

  - `deadline`: timezone-aware ISO timestamp, up to 64 characters, e.g.
    `2040-01-01T09:00:00+09:00` (fraction discarded, offset retained).
  - `queue` **and** `observation`: register `outside_fact` for an exact
    nonblank string (no NUL, ≤4096 characters, complete canonical wait
    ≤4096 UTF-8 bytes). Whitespace is significant. Name a configured queue
    (1–63 characters), e.g. `notices`. Registration and every selected
    history replay, including cleared waits and dependency hops, require
    worker read access, a `host` or `operator` writer, a string `body`
    accepting that text and an indexed `outside_fact_digest` digest field.
    Mixed-writer queues such as `proposals` qualify, but role messages
    cannot establish a fact. Registration neither accepts evidence nor reads
    source messages; the selector alone says nothing about availability.
  - `code_change=true`: the driver reads the current published snapshot at
    action time and records its validated `code_digest` as the wait's `digest`.
    No caller-supplied baseline, run input or workspace content is used.
    Missing or invalid publication data fails before append. Replay uses
    the recorded digest without rereading the publication.
  - `publication_id` **and** `checks`: select a completed local publication
    receipt by its 64 lowercase hex ID (see `vcs_read` op `publications`).
    Requires worker `vcs_read` in addition to driver and queue grants.
    The driver records `kind="ci"` with branch and SHA derived only from
    the validated receipt. Supply 1–64 unique exact check names, each 1–256
    characters without terminal controls (canonical list ≤2048 UTF-8 bytes;
    complete wait ≤4096 bytes). Order is normalized, including on retry.
    No adapter call, polling, CI dispatch or result is implied.

    Every replay, including dependency histories and cleared waits, requires
    the grant and revalidates the receipt and stored binding. Keep
    `publication_refs = ["publication_id", "wait.publication_id", "kind=wait:body.publication_id"]`
    on `work` for **all** writers, including the external publication CLI. The
    installed driver requires all three paths and the optional digest field
    `publication_id` on the work schema. Resolution and wait messages
    pin exact receipts until their bodies are removed. Size `[publication_evidence]`
    for retained history; incomplete discovery skips retirement. This cannot
    recover evidence lost before enabling the declarations. Missing, retired,
    invalid or conflicting evidence stops replay before append, even for
    resume or retry; there is no branch-head fallback.
  - `publication_id` **and** `proposal_id` (1–128 characters without terminal
    controls): register `proposal_merged` with the same receipt, retention and
    `vcs_read` requirements as `ci`. Registration also requires worker read
    access to `vcs.observation_queue`. `proposal_waits.normalize` pins head
    and base (repo, ref, SHA) from the latest complete local host observation
    for that ID. Missing or invalid evidence or a head branch/SHA different
    from the receipt fails before append. No caller endpoints, adapter calls,
    polls or VCS mutations. Replay, including cleared waits, dependencies and
    held retries, validates stored pins against the receipt without consulting
    changing observations. Registration does not establish a merge.
  - `snapshot_id` **and** `checks`: register `publication_ci` before a receipt
    exists. Use the same snapshot selection as `bind` and the same exact
    check bounds and `vcs_read` grant as `ci`. Under the publication lock the
    driver pins the manifest's code digest and configured nonempty
    `vcs.ci_branch`; it accepts neither from the caller. No receipt lookup,
    status inference, polling or dispatch occurs. Replay (including cleared
    waits and dependencies) rechecks grants and exact manifests against the
    stored digests. Rotating history or changing the configured branch does
    not retarget a held retry. Both inline and held events pin snapshots
    until their bodies are removed. Keep both reference lists on all writers
    and GC processes. The `?` marks optional snapshot members because other
    waits may cite a receipt or neither resource.
  - `target_item`: another live item ID in the same format as `item`.
    The writer records `object_resolved` with a `work_item` subject. Under
    the same project lock it replays exact indexed histories along active
    dependency edges (current `blocked` and held `doing` object waits),
    up to `object_wait_chain_limit` in the installed
    `work_policy.toml` (64 targets including the first). Missing, closed,
    unsupported or unreadable targets, self references, cycles and overlong
    paths fail before append.

  `blocked` advances the revision and records the wait inline. `wait` adds
  one event at the **same revision**, retaining `doing`, holder, scope and
  delivery. While that event is current, retrying the same normalized wait
  and effective reason returns its receipt without refreshing the baseline
  or rechecking target availability. A different wait conflicts.

  `action="resolve"` takes only `item`, `expected_rev` and `expected_event`
  from the current blocked receipt. It requires worker read/write access to
  `work` and effective `reopen` mode for `worker` (default).
  The driver replays the held block under the action and publication locks
  and derives evidence itself: a validated terminal target (`done` or
  `dropped`), a changed published code digest, publisher supersession as
  described below, or one matching due live host/operator outside fact.
  It appends one proof-bearing `open` revision,
  preserving holder, scope and delivery. The event references the block and
  any outside message; `snapshot` pins a changed manifest for replay. Keep
  source messages and grants available. Missing or ambiguous evidence, stale
  pins, doing overlays, deadlines, CI results and proposal waits are refused.

  For blocked `publication_ci`, resolution requires a delivery binding,
  worker `vcs_read` and `work_ci_refs` read access, the configured CI branch,
  and a wake-enabled publisher `superseded` record for the exact wait snapshot.
  The replacement must have a unique local publication receipt on that branch,
  descend strictly from **both** the wait and delivery snapshots and change
  code relative to both. Refusal, conflicting terminal observations or incomplete
  proof cannot resolve. The transition clears the wait, not the delivery;
  it retains the replacement manifest and receipt independently of rolling
  history. Replay rechecks the source, grants, ancestry and receipt. No host
  result, acknowledgement, native transition or CI request is written.

  Retry the same request while that resolution remains current to recover
  its receipt without selecting new evidence. `manual` refuses `resolve`,
  including retries, but does not restrict ordinary transitions.

  `action="reconcile"` takes an optional `target_item` hint and no other fields. Under the action and
  publication locks, one pulse selects from the bounded live catalog: with a hint, the first
  worker-held `blocked` `object_resolved` waiter whose subject exactly matches that item; without a
  hint, only the first worker-held `blocked` `code_change` waiter whose baseline differs
  from the current trusted publication. Selection reads only the catalog and never traverses targets.
  Incomplete coverage fails the call; code-change selection also needs a current publication. No match
  returns `outcome="missing"`; a match under `manual` returns `outcome="refused"`. Both include
  `scope="catalog_only"`, `stale_count` and `gap_count` (zero), not a claim about uncatalogued work.
  Otherwise the driver replaces the request with the pinned `resolve` (`item`, `expected_rev`,
  `expected_event`) and runs ordinary `resolve`, including all admission, live-reader and trusted
  target checks. A nonterminal target fails closed without appending. Success returns
  `outcome="opened"`, `item`, `rev`, `status="open"` and `event`; the worker retains the hold. **Each
  retry is a new pulse** and can open a different item. After interruption inspect the catalog and exact
  threads before retrying. Neither `discover` nor `ready` triggers a pulse.

  In isolated rehearsals, after local `snapshots.publish` the trusted host
  can call `work_publication_pulse.publication_pulse(context, prior_snapshot)`
  with its live worker context and the previous validated snapshot. Unchanged
  code returns `same-code` without a driver call. A change hints `work_action`
  to `reconcile` once via `driver_call`; the driver rechecks current code
  under lock. No VCS publication, polling or scheduler hook is required.

  No wait schedules a wake. Explicit `doing` (resume) or `open` (release)
  advances the revision and clears the wait without claiming resolution.
  The worker may also close held `doing` or `blocked` work directly with
  `done` or `dropped`, clearing the wait without proving resolution or
  taking another slot. Read the predecessor by event ID to inspect the wait.
  All four actions accept `expected_event` (the predecessor's 32-hex `event`).
  It must match if supplied and **is required** for a doing wait, including
  `done` and `dropped` retries: use the original wait event, not the terminal
  receipt. The revision alone cannot distinguish a doing wait from its parent.
  From `doing`, `blocked` or `open`, `action="dropped"` requires `item`, the exact
  `expected_rev` and a nonblank `reason` with the same bounds. It accepts no
  `scope` and preserves scope and seed content. Through `expected_rev=255`
  it appends one transition, including a normal drop into revision 256.
  At `expected_rev=256` only `dropped` can change the work thread: it appends
  a completion at the same revision, trimming the reason for storage and retry
  comparison. Pin `expected_event` for doing waits and direct sealed drops. Neither kind of final-revision
  drop can be corrected. Reads, discovery and separate evidence operations
  (`pin_ci`, `pin_merge`, `ci_result`) remain subject to their usual checks.
  `chain-seal-v1` and
  `mizu:wait-resolution-v1` are reserved for protocol events. No other fields. The receipt
  `{item, rev, status, event}` identifies the committed queue message, not
  proof of current state. Exact create retries return the seed receipt
  even after drop or completion; changed content (including omitted seed
  fields) conflicts. Exact `done` retries with the original predecessor
  revision, reason and snapshot or identical canonical evidence (including
  JSON types) return the committed receipt even after policy, byte budget
  or acceptance index changes. While the drop is current, exact `dropped` retries require
  the original predecessor revision, reason and any required event pin.
  Other stale transitions fail. Invalid requests and replay failures are denied. Failure, timeout
  or cancellation is not rollback: inspect the exact queue thread before
  retrying; never advance the expected revision blindly.
- `work_writer.py` is the first live-writer slice over `queues/work_history`. `append_seed(queue, schema,
  actor=..., idempotency_key=..., title=..., ...)` validates a new seed with
  the converter's rules, derives the same actor-scoped item identity as the
  store, omits the host-only `created_at` field from the live event, and
  appends the `item` message idempotently. An exact retry returns the
  committed queue timestamp; origins are strings; nonempty smoke refs require
  `root=` and retained pairs. `append_transition(...,
  previous=..., previous_event_id=..., expected_rev=..., status=..., ...)`
  appends one nonterminal doing/open transition from the replayed predecessor,
  references that exact live event, uses the converter's body rules, and
  preserves any delivery binding the item already carries. A blocked
  predecessor may reopen or resume this way; the new transition clears its
  wait and carries no proof bundle, so a claimed resolution uses
  `append_resolution` instead.
  `append_binding(...)` appends one doing-to-doing retained-snapshot delivery
  from a trusted `{id, code_digest}` projection. Queue bindings record
  the scope hash at binding (null for absent scope), even after later edits.
  A replacement must name a different snapshot. The
  exact holder, trusted snapshot lookup and live predecessor are required;
  retaining and publishing the snapshot stays the store's authority until
  cutover.
  Exact retries of every live append return the committed queue timestamp;
  transition and blocked reasons follow the store's nonblank 4000-character
  rule. `append_wait(...)` accepts a deadline, a code-change digest trusted as
  a projection of the published baseline, an `object_resolved` wait whose
  subject is an exact work-item identity, an `outside_fact` wait naming its
  queue and exact observation, a `ci`/`publication_ci` wait carrying its
  trusted receipt/snapshot projection and normalized check set, or a
  `proposal_merged` wait carrying its trusted publication and exact head/base
  endpoints. It appends one same-revision locally
  observable wait overlay on a doing item held by the caller, using the same
  exact predecessor binding. `append_blocked(...)` appends one doing-to-blocked
  transition carrying any of those waits in that same message, so the revision
  and its wait cannot be split. `append_resolution(...)` turns one inline
  blocked code-change, object, outside-fact or receipt-routed wait into a
  single open transition carrying the exact proof bundle. Code-change evidence
  is a changed snapshot fact; object evidence is the replayed terminal digest
  of the queue's target projection, not the store record digest; outside-fact
  evidence names the exact message in the waited queue and is appended as the
  second reference; receipt evidence is `{result_id, observed_at, detail}`,
  with the result id appended as the second reference. The reader verifies
  the source; result production/source truth and retained acceptance/publication
  stay the store's authority. The writer validates cross-item target history and cycles
  through a caller-supplied trusted exact work-history query; without it object
  waits fail closed, and an object wait cannot target its own item.
  `append_completion(..., evidence=...)` appends one done transition carrying
  a holder-attestation proof bundle; `append_completion(..., snapshot=...)`
  does the same for a verified snapshot, requiring a prior live delivery
  binding, a trusted `{id, code_digest, verification}` projection and a
  caller-supplied trusted exact snapshot lookup that confirms the snapshot id
  and code digest. For an embedded snapshot verification, the completion must
  match that retained verification exactly; a differing or absent verification
  fails closed. Retained acceptance receipts and publication stay the store's
  authority. The
  canonical proof bundle travels in that one message, so no separate completion
  can be lost. `append_drop(...)` appends one dropped transition whose reason is
  the whole retirement; the reader treats a worker-authored dropped transition
  as its own completion, while an archived host chain still requires the
  archive's separate completion message. `append_retirement(...)` appends the
  terminal completion at the revision ceiling without adding a revision; it
  follows a doing wait overlay when one is present, since that overlay is the
  last event. The store sidecar keeps chain-hash and CI-cleanup authority until
  cutover. The
  writer validates evidence, delivery shape, snapshot existence/code digest,
  embedded snapshot verification and completion-specific receipt bindings.
  For retained acceptance, live callers must supply the authoritative
  `mizu.acceptance.get(project.root, receipt_id)` lookup (or an equivalent
  publication-validated reader); the writer trusts it to validate receipt
  schema and the schema-2 CI publication binding rather than duplicating that
  proof logic. Other wait kinds remain store-backed. The reader
  applies inline proof, a live
  dropped transition, and the archive's transition plus separate completion
  message; the converter still writes the archive pair. It is not wired into
  runtime.
- `work_view.py` is the operator-run proof reader for those messages:
  `python3 examples/development/work_view.py PROJECT [--pages N] [--status STATE]`,
  `python3 examples/development/work_view.py PROJECT --catalog [--pages N] [--item wi_<32hex>]`,
  `python3 examples/development/work_view.py PROJECT --catalog-summary [--pages N] [--item wi_<32hex>]`,
  `python3 examples/development/work_view.py PROJECT --item wi_<32hex> [--deliveries [--deliveries-for PRINCIPAL | --delivery-audit]]`,
  `python3 examples/development/work_view.py PROJECT --global-delivery-audit [--pages N] [--summary-only]`,
  `python3 examples/development/work_view.py PROJECT [--pages N] --inventory-summary`,
  `python3 examples/development/work_view.py PROJECT --item wi_<32hex> --thread-audit`,
  `python3 examples/development/work_view.py PROJECT --item wi_<32hex> --object-wait-liveness`,
  `python3 examples/development/work_view.py PROJECT --item wi_<32hex> --object-wait-resolution-plan`,
  `python3 examples/development/work_view.py PROJECT --item wi_<32hex> --outside-fact-liveness`,
  `python3 examples/development/work_view.py PROJECT --item wi_<32hex> --outside-fact-resolution-plan`,
  `python3 examples/development/work_view.py PROJECT --item wi_<32hex> --code-change-resolution-plan --current-snapshot SNAPSHOT_ID`,
  `python3 examples/development/work_view.py PROJECT --item wi_<32hex> --wait-results`,
  `python3 examples/development/work_view.py PROJECT --item wi_<32hex> --open-requests [--pages N]`,
  `python3 examples/development/work_view.py PROJECT --open-request-result REQUEST_ID`, or
  `python3 examples/development/work_view.py PROJECT --changes [--change-cursor TOKEN] [--limit N]`.
  `--current-snapshot`, `--open-request-result`, `--deliveries-for`, `--change-cursor`,
  and `--limit` each accept one exact selector value; repeated occurrences are rejected
  before project or queue access.
  The default global and `--status` views return rows from the bounded full-history
  replay with `coverage: replayed_work_items_only`,
  `source_coverage_proved: false`, and `replay_page_budget` (the requested
  `--pages` bound, not pages consumed; default 64); `--status` filters after
  replay and does not turn the scan into an indexed query or prove store-wide
  coverage.
  `--catalog` uses bounded indexed candidate and activation queries to report
  validated `active`, `stale` and `incomplete` catalog evidence without a global
  `work` scan. Each indexed query is consistently paged/bounded, but separate
  catalog, activation, and exact work-thread observations are not one atomic
  snapshot and can span concurrent changes; counts/evidence can become stale or
  omit a newly completed candidate, so rerun before acting. Its
  `coverage_incomplete` field reports discovered catalog gaps, not source-wide
  inventory coverage, and the top-level `source_coverage_proved` is always
  `false`. With `--catalog --item`, the same checks use the exact item index
  and return only that item's candidate evidence; absence is not proof the item
  is absent from the source or queue. Both catalog
  modes accept at most one `--item`; repeated selectors are rejected before project
  or queue access. The same rule applies to `--wait-results`, `--open-requests`,
  `--thread-audit`, object/outside-fact liveness and resolution, code-change resolution,
  and selected-thread delivery views. For the separate source-bound check on a quiesced
  project, run
  `python3 examples/development/verify_work_conversion.py --project-root DIR --catalog-coverage`.
  `--catalog-summary` reuses the same bounded indexed evidence and validation as
  `--catalog` but returns only a compact `catalog_summary` with the same
  `catalog_scope`/`item_filter` markers,
  `active_count`/`stale_count`/`incomplete_count`, sorted
  `incomplete_reasons` counts, `page_limit` (the per-query `--pages` bound),
  `coverage_incomplete`, and `source_coverage_proved: false`. Counts are
  catalog candidate records, not unique work items; the summary carries no
  per-candidate facts and never proves source-queue completeness. Like
  `--catalog`, it is not one atomic snapshot; rerun before acting. With
  `--catalog-summary --item`, the same item-index filtering applies; absence still
  proves nothing about the source or queue.
  `--pages` defaults to 64 for full-history views; the default, `--status` and
  `--inventory-summary` views accept larger explicit positive budgets while `--pages` × 512 fits the
  cursor-loop integer range. Catalog, `--catalog-summary` and `--global-delivery-audit` remain
  limited to 1-64. Each full-history budget page covers up to 512 work rows,
  read through at most 512 non-consuming `query_queue` pages of up to 64 rows
  and subject to its 256 KiB response-byte limit; catalog uses the budget for
  each index query. `--status` selects one current lifecycle state
  (`open`, `doing`, `blocked`, `done`, `dropped`, or `continued`) from the
  fully replayed output and cannot be combined with `--item`, `--catalog` or `--catalog-summary`.
  It reduces output only: the reader still validates the complete bounded
  history before filtering and still refuses history beyond the page limit.
  Full-history and `--status` views never record queue deliveries or change
  work state.
  `--item` alone is a read-only, exact indexed query for one work thread and cannot be
  combined with `--pages`; with `--catalog` or `--catalog-summary`, it filters catalog evidence and
  `--pages` bounds those indexed queries. Item mode returns `{"project": ..., "thread": ...}`; `thread` is
  `null` when a complete indexed query finds no queue thread. Exact thread replay
  (including catalog validation and `project_query_pages`) allows up to 513
  pages: one per state and companion for 256 revisions, plus retirement at
  the last revision. The 256 KiB response limit can split a valid history
  across more than 64 pages. An unexhausted thread fails closed. Transitive
  object-resolution dependencies may span up to 64 distinct additional
  threads per replay, each with the same 513-page bound. They share 577 pages,
  including one reserved per dropped dependency below the revision ceiling
  for a correction to done. Audited reopens or new dependencies may require
  reassessing whether the proof fits. Item mode does not scan all
  work messages or record queue deliveries. Add `--deliveries` to also report
  the operator's own delivery booleans for exact selected replay events, with
  explicit actor and coverage labels; it preserves the thread output. This is a
  bounded, non-consuming diagnostic, not evidence of other principals' activity,
  status or any acknowledgement. Add `--deliveries-for PRINCIPAL` together with
  `--deliveries` to report that named target's facts for the same exact thread
  instead: the operator-only audit is authorized only by the exact `work`
  queue's configured `delivery_audit` mapping for `operator` (both requester
  and target need queue `read`), uses the same bounded non-consuming
  metadata-only exact id/seq `deliveries`-relation lookups anchored to the
  selected item, and refuses the whole output with no JSON when the target is
  unauthorized, unreadable, or otherwise unavailable (never inferred as
  undelivered). The audited output adds explicit `target` and `authorization`
  labels; without it no cross-principal visibility occurs. Instead,
  `--delivery-audit` together with `--deliveries` reports the operator's own
  events and every target configured for `operator` in the exact queue's
  `delivery_audit` policy. It preflights all targets' read grants and refuses
  the whole report if any target is unavailable; output coverage is only the
  selected thread and those configured targets, not source-wide delivery or
  acknowledgement evidence. The list may be empty, meaning no cross-principal
  targets are configured, not that no deliveries occurred. The two audit
  options cannot be combined.
  `--global-delivery-audit` is an operator-only global mode over the complete
  bounded full-history replay (`--pages` bounds the same `read_global_messages`
  history as the default global view). It replays that history in `seq` order
  with the same validation as the global view, then reports exact per-event
  delivery facts for the operator plus every configured authorized
  `delivery_audit` target for that same replayed history. Output keeps the
  replayed `items` alongside `global_deliveries` (`actor`, `authorization`,
  `coverage: replayed_history_events_only`, `source_coverage_proved: false`,
  `replay_page_budget`, `replay_event_count`, per-event `events` in global `seq`
  order as `{item, id, delivered}`, and per-target `targets` in the same
  order; `replay_page_budget` is the requested `--pages` bound, not pages
  consumed). It runs one complete non-consuming `deliveries`-relation scan for
  each `exists`/`not_exists` partition and principal, without per-chunk `seq`
  filters. Each scan has a page bound of `ceil(2*history_rows/64)`, derived from
  the exact raw history size: each history row costs at most one outer row plus
  one delivery lookup against the 64-row examined limit, and metadata-only
  results stay below the response byte cap. Both partitions must match the
  complete raw history, including validated seal rows; output projects only
  selected replay events. Coverage is only those replayed history events and
  configured targets; it does not prove source-wide delivery or acknowledgement
  coverage, and no output claims acknowledgement. An empty target list means no
  cross-principal targets are configured. Every target is preflighted for queue
  `read` before any fact is reported. The whole report is refused, with no JSON,
  for any unauthorized, unreadable, malformed or otherwise unavailable target,
  or for incomplete, ambiguous, mismatched or unavailable delivery evidence.
  Reads are non-consuming and not one atomic snapshot; rerun before acting.
  This mode cannot be combined with `--item`, `--catalog`, `--status`,
  `--deliveries` (including `--deliveries-for` or `--delivery-audit`),
  `--thread-audit` or any wait/result/request mode. `--summary-only` is valid
  only alongside `--global-delivery-audit`: it reuses the same bounded
  full-history replay and per-principal delivery validation, then omits
  `items` and all per-event `events` arrays and returns only
  `global_delivery_summary` (`actor`, `authorization`,
  `coverage: replayed_history_events_only`, `source_coverage_proved: false`,
  `replay_page_budget`, `replay_event_count`, actor
  `delivered_count`/`not_delivered_count`, and a configured-order `targets`
  list with each target's name and matching counts). Counts agree exactly with
  the detailed report; the summary claims no acknowledgement.
  `--inventory-summary` is a separate operator-only mode over the same complete
  bounded full-history replay and validation as the default full-history view;
  its explicit `--pages` budget may exceed 64. It reuses that replay exactly,
  then omits `items` and all per-event arrays and returns only `inventory_summary`
  (`coverage: replayed_work_items_only`, `source_coverage_proved: false`,
  `replay_page_budget` as the requested `--pages` bound, `item_count`, and
  `status_counts` with one entry for every declared status, including zero counts).
  Counts agree exactly with the detailed view. The summary carries no per-event
  facts and claims no acknowledgement or delivery. Only `--pages` may be combined
  with it; `--status` and every other view flag are refused. Reads are
  non-consuming and not one atomic snapshot; rerun before acting.
  `--changes` is a read-only pre-cutover advisory page-local incremental view:
  `python3 examples/development/work_view.py PROJECT --changes [--change-cursor TOKEN] [--limit N]`.
  Each response scans one bounded global `work` page (`seq > after`,
  `seq <= INTEGER_LIMIT`, `limit` rows, 1-64, default 25) under a fixed fence;
  in-progress pages resume through the native continuation. The versioned outer
  cursor carries the watermark, fence, content generation, pinned view time,
  last sequence, continuation and limit. Completed checkpoints retain their
  generation, so retroactive changes between polls refuse; even a full resync
  cannot recover expired queue gaps. Each row is checked with a bounded exact
  `body.item` scope probe and emitted only if it is the latest event in the
  window. Selected threads and work-queue dependencies replay through the same
  fence and original visibility time; rows that become due later fail closed.
  Other queue facts used in replay are not one atomic cross-queue snapshot.
  Items contain only the validated current projection, item id and latest seq
  (plus a direct seal when present), including terminal states. `has_more`
  follows sequence pagination even when a page coalesces to no items;
  `window_complete` marks the end of the pinned window; this view never
  computes or reports a total. Work-message queue replacements are not yet
  projected: any selected `replaces` or `replaced_by` fact refuses the whole
  page rather than reporting superseded state as current. Appends above the
  fence belong to the next poll; identical
  in-progress cursors return identical pages; resume with the same `--limit`.
  The outer cursor is advisory and unauthenticated. Malformed or
  generation-stale cursors fail closed, but a manually altered completed
  checkpoint may select a different watermark; reuse emitted tokens verbatim
  and never treat them as proof of source coverage. Coverage is page-local only with
  `coverage: bounded_window_page_only`, `source_coverage_proved: false`, and
  `store_authoritative: true`. The store-backed `mizu work-items --changes`
  scan remains authoritative; no parity or cutover is claimed. This mode cannot
  be combined with another view flag or `--pages`.
  `--thread-audit` requires one `--item` and excludes other view modes. It
  returns a body-free `thread_audit` summary containing current revision/status,
  event count and exact event ids/sequences/refs/kind/revision/status, plus the
  direct seal id when present. Its `coverage` is `selected_thread_only` and
  `source_coverage_proved` is always `false`; a missing exact indexed thread is
  not proof of source-wide absence. Its bounded reads are not an atomic snapshot
  across work and lineage queues; rerun before acting on the report. The mode is
  read-only and non-consuming; it does not report deliveries or
  acknowledgements, repair history, or change lifecycle state.
  `--open-requests` requires one `--item` and queries only the declared exact
  `work_open_requests.body.item` index. It exhausts a stable, non-consuming
  query (64 rows per page); `--pages` bounds the scan, defaults to 64, and is
  capped at 64 for this mode. Each indexed row must be a live,
  authenticated operator request for that exact item and due at the query's
  stable `view_at`: `deliver_at` may be absent or at/before `view_at`. A scheduled
  request whose deadline has passed is listed; a request not yet due refuses
  the entire report. Wait until its `deliver_at` time and rerun; do not remove
  or resubmit it. The view reports exact
  request ids, creation sequence/time, expected revision and reason, plus each
  deterministic result id and any live result bound to that request. It also
  reports `thread_found` and the current `{rev, status}` from that exact replayed
  thread when present; false/null means no thread was observed in that read, not
  source absence. When a thread is present, refusal results carrying
  `observed_rev` must name a revision in its history; `nonblocked` must match a
  nonblocked status at that historical revision. Valid historical refusals
  remain valid after later revisions advance the thread. When no thread is
  found, `result_state: live` means a live request-bound result was observed;
  its refusal outcome and `observed_rev` are not verified against history. The
  `missing` refusal outcome
  and an exact-index miss do not prove historical or source absence. A missing
  live result remains only
  `result_state: not_present_at_read`; current state does not establish whether
  a separate result was written. Coverage is `exact_item_request_index_only`
  with `source_coverage_proved: false`; removed,
  delayed, malformed, mismatched or unexhausted evidence refuses all JSON.
  Request-index, result and work-thread observations are non-consuming but not
  atomic; rerun before acting. The mode does not post, acknowledge, remove, or
  resolve requests or change work state.
  `--open-request-result REQUEST_ID` reads one exact live operator request and
  its deterministic result id, replaying only the request's exact work thread.
  It validates the live result's exact request binding. When the replayed
  thread is present, a refusal carrying `observed_rev` must point to a revision
  in that history, and `nonblocked` must match a nonblocked status there; a
  later advance does not invalidate a valid historical refusal. If no thread
  is found, `result_state: live` means a live request-bound result was observed;
  its refusal outcome and `observed_rev` are not verified against history. The
  `missing` refusal outcome,
  `thread_found: false`, and an exact-index miss do not prove historical or
  source-wide absence. When no live result is found, `result_state` is
  `not_present_at_read`, not a pending
  or absence conclusion. The compact summary reports request item/revision, current
  thread revision/status when present, and exact coverage labels with
  `source_coverage_proved: false`. Reads across work, request and result queues
  are non-consuming but not atomic; rerun before acting. Missing/removed
  requests or removed/malformed results fail closed with no JSON. This mode
  cannot be combined with other view modes and does not post, acknowledge,
  remove, or resolve requests.
  `--object-wait-liveness` requires the blocked waiter's `--item` and excludes
  `--catalog`, `--status`, `--deliveries`, `--pages`, `--object-wait-resolution-plan`,
  `--outside-fact-liveness`, and `--outside-fact-resolution-plan`. It returns only
  `{"project": ..., "object_wait_liveness": {"status": ..., "reason": ...}}`:
  `due` (`target_terminal`), `pending` (`target_active`), or `unknown`
  (`target_thread_absent`) when the exact target index is empty, which is not
  proof of source absence. Both threads use bounded, non-consuming exact index
  reads. Invalid or unavailable evidence exits 1 with no JSON; retry the whole
  command. The reads are not atomic and the result is not a resolution proof.
  `--object-wait-resolution-plan` requires the blocked waiter's `--item` and
  excludes `--catalog`, `--status`, `--deliveries`, `--pages`,
  `--object-wait-liveness`, `--outside-fact-liveness`, `--outside-fact-resolution-plan`, and `--code-change-resolution-plan`. It uses the same bounded, non-consuming exact index
  reads and returns `project`, the worker’s effective `work_item_wait_resolution`,
  and `object_wait_resolution_plan` only when replay validates the blocked
  object wait and terminal target, the current holder is `role:worker`, and the
  selected tail is appendable. Native worker-authored live tails and directly
  sealed converted tails are appendable only for a `role:worker` holder; a
  non-worker holder is refused even when its archival tail is sealed. Unsealed
  host-authored archival history is also refused before JSON output.
  `--object-wait-liveness` remains independent and may report a
  terminal target without claiming appendability. The policy is read from
  the project's validated settings (default `reopen`); `manual` leaves
  automatic reconciliation read-only and requires explicit holder action. The
  displayed plan is still only
  a no-write candidate: it does not resolve the wait or prove that anything was
  appended or changed status. On refusal it exits 1 with no JSON; rerun from the waiter.
  `--outside-fact-liveness` requires the blocked waiter's `--item` and excludes
  `--catalog`, `--status`, `--deliveries`, `--pages`, `--object-wait-liveness`,
  `--object-wait-resolution-plan`, `--outside-fact-resolution-plan`, and `--code-change-resolution-plan`. It replays that one waiter through the
  exact `work` item index, then queries only the wait's named queue through its
  exact `body.outside_fact_digest` index for the SHA-256 digest of the exact
  UTF-8 `observation`. A queue is supported only when the project declares a
  string `body` field and indexes the digest field; the shipped `proposals` and
  `notices` declarations opt in. Other queues report `unknown`
  (`unsupported_queue`) without scanning. To make a message
  discoverable, store `outside_fact_digest` alongside `body` as the 64-hex
  SHA-256 of the exact UTF-8 `body` text (for example
  `python3 -c "import hashlib,sys; print(hashlib.sha256(sys.argv[1].encode('utf-8')).hexdigest())" "text"`);
  the digest keeps the index fixed-size (indexing raw `body` would cost
  733,184 extra bytes for 20 repeated 16-KiB bodies) and is optional. It
  returns only
  `{"project": ..., "outside_fact_liveness": {"status": ..., "reason": ...}}`,
  plus `candidate` only when `due`: `due` (`single_due_match`) names the exact
  message id when exactly one due live `host`/`operator` message matches both
  the digest and the verbatim body, while
  `unknown` covers `no_live_match` (no match, delayed/pending, removed,
  missing or mismatched digest, body mismatch, role-authored only, or empty
  index), `ambiguous_match`, and
  `unsupported_queue`. `unknown` never proves the source lacks the fact,
  including when the digest is absent. Both
  reads are bounded (64 pages of up to 64 rows), non-consuming, and not atomic
  across queues; the candidate is diagnostic only, not truth or a resolution
  proof. Invalid or unavailable evidence (including an unreadable observation
  query) exits 1 with no JSON; rerun from the
  waiter.
  `--outside-fact-resolution-plan` requires the blocked waiter's `--item` and
  excludes `--catalog`, `--status`, `--deliveries`, `--pages`,
  `--object-wait-liveness`, `--object-wait-resolution-plan`,
  `--outside-fact-liveness`, and `--code-change-resolution-plan` (--current-snapshot only with the code-change mode). It replays that one waiter through the exact `work`
  item index, then requires the same currently matching single due live
  `host`/`operator` candidate from the wait's named declaration-backed
  `body.outside_fact_digest` index used by `--outside-fact-liveness`. It returns
  `project`, the worker’s effective `work_item_wait_resolution`, and
  `outside_fact_resolution_plan`: the no-write `mizu:wait-resolution-v1` append
  arguments with status `open`, the `role:worker` holder and scope, the wait revision
  and canonical wait digest, evidence `{queue, message_id}`, the proof digest and bundle,
  and refs `[current wait-event id, candidate id]`. Under `manual` it still prints the
  no-write candidate; policy prevents automatic reconciliation, not explicit holder
  action. It refuses when liveness is `unknown`, the match is absent, ambiguous,
  delayed, removed, unsupported or malformed, or the waiter is not a blocked wait
  held by `role:worker` with an appendable tail; on refusal it exits 1 with no JSON
  and reruns from the waiter.
  The plan is neither external truth nor proof until appended by an authorized writer
  and queue-replayed; it does not append, resolve the wait, or prove a status change.
  `--code-change-resolution-plan` requires the blocked waiter's `--item` with an explicitly
  selected `--current-snapshot` snapshot id and excludes `--catalog`, `--status`,
  `--deliveries`, `--pages`, `--object-wait-liveness`, `--object-wait-resolution-plan`,
  `--outside-fact-liveness`, `--outside-fact-resolution-plan`, and `--wait-results`. The
  selected snapshot id is checked against the current published snapshot. It
  replays that one waiter through the exact `work` item index, then binds the
  snapshot through the trusted,
  authorized, non-consuming snapshot lookup and requires its
  `code_digest` to differ from the wait baseline. It returns `project`,
  the worker’s effective `work_item_wait_resolution`, and `code_change_resolution_plan`:
  the no-write `mizu:wait-resolution-v1` append arguments with status `open`, the current
  `role:worker` holder and scope, the wait revision and canonical wait digest, evidence
  `{snapshot_id, code_digest}`, the proof digest and bundle, and refs `[current wait-event
  id]`. Under `manual` it still prints the no-write candidate; policy prevents automatic
  reconciliation, not explicit holder action. It refuses when the waiter is absent,
  non-blocked, not held by `role:worker`, or without an exact `code_change` wait, the
  tail is unappendable, the selected snapshot is malformed, missing, mismatched or
  unavailable, or its digest
  equals the baseline (pending, not due); on refusal it exits 1 with no JSON and reruns
  from the waiter. The current-pointer check, waiter replay, and snapshot binding are
  separate bounded observations, not one atomic snapshot: a publication or waiter update
  can race with the command, so the candidate may be stale by return. Rerun from the latest
  waiter and current snapshot before acting. The plan is neither external truth nor proof
  until appended by an authorized writer and queue-replayed; it does not append, resolve the
  wait, or prove a status change.
  `--wait-results` requires exactly one held waiter `--item` and excludes
  `--catalog`,
  `--status`, `--deliveries`, `--pages`, `--object-wait-liveness`,
  `--object-wait-resolution-plan`, `--outside-fact-liveness`,
  `--outside-fact-resolution-plan`, and `--code-change-resolution-plan` (--current-snapshot
  only with the code-change mode). It replays that one waiter through the exact `work`
  item index, requires a current held `blocked` or `doing` wait whose parsed kind is
  `ci`, `publication_ci`, or `proposal_merged` with holder `role:worker`, then queries
  only `work_wait_results` through its exact `body.wait_event` index for the current
  wait-event id. Pages are bounded (16 rows, 16 pages), exhaustive, stable-view, and
  non-consuming; each candidate is checked with `work_wait_results.validate_result`
  against the exact replayed wait event and holder, and duplicate result kinds are
  refused. Each current candidate is then checked for a live acknowledgement by
  querying only `work_wait_result_acks` through its exact `body.source_id` index for
  that candidate id. Those pages are bounded (at most 16 rows in at most 16 pages per
  candidate), exhaustive, stable-view, and non-consuming and include removed rows;
  each live row is checked as host-authored with the exact acknowledgement schema,
  `source_queue` `work_wait_results`, `source_id` equal to the candidate id, `refs`
  exactly `[candidate id]`, a valid timezone-aware `at`, no delayed `deliver_at`,
  source and refs digests against the exact candidate body
  and refs, the computed `mizu.message_acks.Source(..., ACK_QUEUE).token('worker')`,
  row id equal to `token[:32]`, and principal `role:worker`. Removed, malformed,
  duplicate, unexhausted, or inconsistent acknowledgement evidence exits 1 with no
  JSON. It never calls `message_read` (which would record a delivery) and never
  writes, removes, acknowledges, wakes, or changes status, readiness, runtime, store,
  or authority. It returns only `project` and `wait_results` with the current
  `wait_event`, `wait_kind`, `holder`, live `candidates` (each `{id, kind, observed_at,
  source_digest, detail, acknowledgement}`, possibly empty),
  `coverage` `exact_current_wait_event_only`, explicit false `*_proved` labels for
  source truth, delivery, resolution, and historical coverage, and aggregate
  `acknowledgement_proved`. Each `acknowledgement` is
  `{status: live_receipt, receipt, principal}` with the exact receipt id and principal,
  or `{status: no_live_receipt_observed}` when no live receipt is observed; the latter
  is only the absence of a live receipt in this view, never proof of historical
  non-acknowledgement. Aggregate `acknowledgement_proved` is true only when there is
  at least one candidate and every current candidate has a verified live receipt;
  false otherwise, and false never proves non-acknowledgement. Candidate details are
  diagnostic only: not source truth, result delivery, work resolution, or
  historical/source coverage. Only a per-candidate `live_receipt` proves that
  exact candidate's acknowledgement; `no_live_receipt_observed` and a false
  aggregate never prove non-acknowledgement. Invalid or unavailable evidence exits 1 with no JSON;
  rerun from the waiter. The `operator` read grants on `work_wait_results` and
  `work_wait_result_acks` support this inspection; this diagnostic uses only
  non-consuming `queue_query` through those exact indexes, while other queue/message
  reads still record delivery. `host` remains the sole appender; the existing separate
  `operator` removal grants are unchanged and unused by this diagnostic. The work,
  result, and acknowledgement queue reads are not one atomic snapshot; a concurrent
  waiter change can stale candidates, so rerun before any separate action.
  Neither mode writes queues, consumes deliveries, or changes
  status, wakes, readiness, or runtime authority.
  The full-history mode pages the
  `work` queue through the non-consuming public `query_queue` interface with
  one stable `view_at` and a coherent cursor chain (at most 512 query pages of
  up to 64 rows per 512-row budget page, subject to the 256 KiB response limit),
  validates each kernel row,
  authenticated author and declared body, then replays them in `seq` order
  into deterministic JSON sorted by item id. It never calls `queue read`,
  so it records no delivery facts and changes no work state.
  It accepts host-authored deterministic conversion rows and worker-authored
  live rows; scoped role queries must select `author`. Only a v2 inventory id
  matching its body and refs can provide an inventory view. This proof reader
  still does not replace the store-backed paged inventory, complete source-wide
  event-delivery/acknowledgement summaries, or the audit/repair interface.
  In lifecycle chains,
  waits are allowed only on blocked or doing revisions and at most once per
  revision; a blocked transition carries its wait either in the same message's
  `wait` field or in the immediate same-revision wait message produced by
  archive conversion, and a blocked seed or transition without one fails
  closed; a doing wait is optional. A live worker may revise title,
  and description only while both revisions are nonterminal. Scope edits
  do not require a reason or invalidate a binding. The `work_revisions.py`
  planner builds one worker scope-change append for a fully replayed, unheld
  open item and carries any existing `smoke_refs` pins through that revision.
  It refuses an unsealed host-authored archival tail before append,
  because extending it would make the thread unreplayable; native worker-authored
  live histories and converted histories whose seal directly covers the current
  tail remain eligible.
  Callers must serialize per item, obtain the thread through
  `work_view.project_thread`, and retry the exact id/body/refs. Its ordinary
  reason cannot be the reserved `mizu:wait-resolution-v1` or `chain-seal-v1`
  token; those require evidence-bearing protocol events. The separate operator
  open-request path preserves supplied reason text verbatim. The planner performs
  no queue or store I/O and does not authorize live writes before cutover.
  `work_transitions.py` owns the shared event-body builder also used by the
  operator open-request planner; it inherits current `smoke_refs` pins unless
  an explicit replacement (including `[]`) is supplied. A worker closes as
  `continued` with unchanged scope and content, an immediate proof-free receipt,
  and an outgoing edge naming the exact transition. The separate `project_by_id` lineage reader retains a shared
  dependency budget of 64 pages by default; overflow refuses.
  Continued work cannot reopen or satisfy `object_resolved`.
  The userland `project_by_id` helper returns the item and one validated
  incoming or outgoing page using only indexed queries. See the
  [work lineage protocol](policies/messages.md#work_lineage). Replay checks the
  completion format on inline live `done` transitions and on archival `done`
  receipts: `verified_snapshot_v1` is the default when policy is
  omitted and forbids non-null inline evidence; `holder_attestation_v1`
  requires a finite JSON object with a nonblank `statement`, depth at most 32
  and canonical size at most 65,536 bytes for the evidence object alone.
  Unknown policies and completion policy/evidence fields on non-done receipts
  are refused. Replay does not check role policy selection, retained snapshot
  receipts or CI for completion. Explicit cursors include rows already
  delivered to the host: reads record delivery facts but do not change
  work-item authority. A final page still reporting `more` is refused.
- `submit_work_open_request.py` is a separate operator-run, userland-only way to
  submit one blocked-to-open request without touching the dedicated work-item
  store:
  `python3 examples/development/submit_work_open_request.py PROJECT --item WI_ID
  --expected-rev N --reason TEXT --request-id REQUEST_ID` (`--id` aliases
  `--request-id`). It follows `convert_work.py`'s project-loading convention
  (`MIZU_CONFIG` or the platform default, with the project root bound to the
  configured root) and reuses `work_open_requests.request_body`/
  `check_request_id` for schema validation (`--expected-rev` is 1-255,
  `--reason` is 1-4000 nonblank characters, and the explicit id is 32 lowercase
  hex). It appends exactly one message to the configured `work_open_requests`
  queue as `operator`, with no refs, never reads or writes `work` or
  `work_open_results`, and prints a JSON object containing only `project`,
  `queue`, `request_id`, and `submitted: true`; this confirms submission, not
  reopening. The explicit 32-hex id makes retries byte-identical; the same
  id with different content is refused without writing. This does not replace
  the store-backed `mizu work-items open` command or change queue/runtime
  authority. The worker-only `work_action` accepts `action: open_request`
  with only `request_id`. Under the action locks it reads the exact due operator
  request and deterministic result slot and replays the indexed item. Invalid,
  removed, unavailable or not-yet-due records stop processing. Only a matching
  blocked revision opens, retaining and checking inherited smoke pins before
  append. The worker then writes the `opened` receipt; `missing`, `stale`,
  `nonblocked` and `exhausted` write only a refusal. Retry the same ID after
  interruption: replay recovers a missing receipt even after successors and
  returns an existing outcome without repeating the transition. Inspect with
  `python3 examples/development/work_view.py PROJECT --open-request-result REQUEST_ID`.
- `verify_work_conversion.py` is the operator-run pre-cutover gate:
  `python3 examples/development/verify_work_conversion.py --project-root DIR [--pages N] [--history-pages H] [--catalog-coverage]`.
  It requires DIR to resolve to the same managed project selected by the CLI
  configuration. It requires a complete, consistent source index audit (or
  proven empty source) and exhausts both open and closed cursors, at most 100
  rows per page, on the quiesced source. Work history is read through the
  non-consuming queue-query interface (up to 512 rows per `--history-pages` budget
  page); optional catalog checks use the same non-consuming interface. Neither
  path records delivery facts. The gate does not append work messages or mutate
  the source store. It replays each stored chain into the same declared current
  view as the queue, requires
  every current-generation (v5) event and final seal with matching ids, bodies and
  predecessor refs, and compares both views as exact canonical JSON restricted
  to the inventoried ids. Inconsistent or lost pages, duplicate or malformed
  ids, missing chains, malformed rows, extra queue items and mismatches all
  fail closed; success prints only
  `{"project": name, "checked": N, "matched": true}`. Non-retirement chain
  completions carry a canonical
  `proof` digest of the verified completion evidence and the matching canonical
  `proof_bundle`, which the gate compares, so `matched: true` also confirms
  that the queue completion proof and bundle equal the store's; replay rehashes
  the bundle to bind it to the digest.

  `--catalog-coverage` additionally requires the declared `work` and catalog
  queues with their indexes and operator read grants. Quiesce the source,
  work and catalog evidence throughout audit and replay: these reads do not
  form a transaction. The gate exhausts the global `kind=active` catalog
  index and validates catalog evidence with `project_catalog`. It requires
  exactly one valid live candidate per active source item (`open`, `doing`
  or `blocked`) and compares each full indexed work view to the source replay.
  Missing, extra, stale or duplicate candidates, incomplete evidence and
  unexhausted pages cause exit 1. A tombstone cannot count as coverage and a
  surviving tombstone without valid retirement proof is refused.
  `--pages` bounds each catalog index read to 1–64 pages of up to 64 rows
  (default 64). `--history-pages` defaults to that count but may be larger
  (512 work rows per page); exact work-thread reads retain their own bounds. Success in
  this mode adds `"catalog_coverage": true` to the usual result. Coverage
  reads do not record deliveries; normal kernel read housekeeping still
  applies. The gate writes no work items or queue messages and performs no
  cutover: the dedicated store stays authoritative and the catalog advisory.

  `--catalog-status` requires complete retained replay and matching indexed
  coverage within the page budgets, with or without a smoke marker. It reports
  active and wait totals and the first 100 active IDs in lexical order with
  revision, holder, status, wait kind, `liveness` and `liveness_reason`.
  `liveness_counts` covers all waits, including overflow (`none` excluded).
  Deadlines, published code changes and retained targets can be `due`
  or `pending`. A missing target is `unknown` (`target_absent_from_catalog`):
  it may still be active in native work. A retained terminal target is `due`
  even if evidence for another wait is missing.
  Outside-fact checks use `ready_fact_budget` in catalog
  order (unsupported queues cost nothing). Only one visible, verbatim
  host/operator match on the declared digest index is `due`; no match,
  ambiguity, exhausted budget, unsupported waits or unavailable evidence
  yield `unknown`, making `evidence_complete` false despite `inventory_complete`.
  This non-consuming diagnostic is not parity or scheduling; native work
  stays authoritative. On contention retry the whole command.
- `outcomes.toml` declares which finish outcomes have each positive progress
  effect (daemon self-admission, no-progress policy, writer continuation,
  idle diagnostic and wait-style ready-work acceptance). It is stage-4
  userland: the runtime reads these names from configuration, not source.
- `observation_queues.toml` declares `vcs_observations`, `ci_observations`,
  `ci_head_state_observations` and `ci_summary_observations`: bounded queues to
  which observation drivers
  append what they find. Their bodies are opaque plain objects; the schemas
  enforce bounds and required fields only. It is stage-5 userland. A config
  written by `mizu configure` already declares the three CI queues, so including
  this fragment there would duplicate those keys.
- `observation_drivers.toml` declares the illustrative `ci_costs`,
  `ci_head_state` and `ci_summary` drivers in `drivers/`. Including them switches
  the `vcs_read ci_costs` join, the fixed `ci_head_state` rows and the opt-in
  `ci_summary` aggregates to those operator-owned programs through the generic
  host seam; without them the op fails closed and those prompt facts are empty.
  A config written by `mizu configure`
  already carries working declarations with absolute, CWD-independent commands
  pointing at durable copies of the programs in the config dir, so including
  this fragment there would duplicate the keys. A manually authored or migrated
  config must copy each reviewed program into a durable location that survives
  upgrades (the config dir) and declare an absolute argv of its Python
  interpreter and that copy, as `mizu configure` generates; the relative argv
  here is illustrative only, not a usable deployment command.
- `policies/observations.md` says what an observation in each queue means, who
  reads it and what the reader does. Compose it into the role policies of the
  roles that read those queues.

`work` is only the stage-3 message form. The dedicated work-item store stays
authoritative until cutover; declaring the queue changes no runtime authority.

Declaring the observation queues changes no runtime authority on its own. The
separate driver declarations do switch the CI cost computation, the fixed
head-state rows and the opt-in aggregate prompt facts to operator-owned
programs; their dedicated kernel modules are gone. The remaining dedicated version-control and CI code stays authoritative
until later cutover and deletion slices. Only the example driver commands are
shipped here; a deployment supplies its own.

Roles reach the queues with the `queues` capability and the `queue_*` and
`message_*` tools. The operator and host tooling use
`mizu queue PROJECT write|read|ack|message|refs` (see
[docs/operations.md](../../docs/operations.md)). Which queues wake which
roles is the `wake` list of each declaration; a reply also wakes the author of
the message it refers to.

To use it in a manually authored config, include the files and add the policy
part. A config created by `mizu configure` already declares the core queues,
`[work_tools]`, queue consumers and CI observation queues and drivers. Replace overlapping
declarations rather than including them twice (duplicate keys are errors).

```toml
include = ["../examples/development/queues.toml", "../examples/development/outcomes.toml",
          "../examples/development/observation_queues.toml",
          "../examples/development/observation_drivers.toml"]

[roles.worker]
policy = ["policies/shared.md", "policies/worker.md",
             "../examples/development/policies/messages.md",
             "../examples/development/policies/observations.md"]
capabilities = [..., "queues"]
```

The declarations name `role:worker` and `role:auditor`; rename them to the
roles of the deployment.

In `queues.toml`, adapt the [observer subscription](../../docs/configuration.md#observer-ready-set-subscription)
to your configured roles or omit it to disable ready-set wakes.

For automatic wait resolution, keep `[queue_consumers.worker_resolutions]`
from `queues.toml` alongside the holder and acknowledgement queues. Its
[installed evaluators](../../docs/configuration.md#work-item-wait-resolution)
are the deployment's maximum selection; omit the consumer for delivery only.
Copy `work_item_wait_resolution` and `published_content_change` from [`work_policy.toml`](work_policy.toml)
into `project.toml`. Choose `"reopen"` (default), `"manual"` for explicit holder
transitions, or a list of unique assigned roles to enable reopening only for
those holders (`[]` enables none). Omit `published_content_change` to keep
the all-true default (registration, reopening and sole-writer actionability
enabled); set any flag to `false` to opt out.
The remaining settings in that file are userland policy, not `project.toml` settings.

Terminal delivery is a native queue fan-out, not a role setting.
[`work_notices.toml`](work_notices.toml) declares the opt-in `worker_terminals`
queue (host-only writes, `retain_days = 0`, `until_ack` with the durable
`terminal_acks` queue) with the five required fields (`item`, `rev`,
`work_terminal` for `done`/`dropped`, `creator` filtered to `worker` here,
`detail` carrying the canonical closed-row JSON); rename the roles for the
deployment. [`work_receipts.py`](work_receipts.py) backfills those queues on a
stopped project (`--config CONFIG --project-root DATA/projects/NAME`, preview
then `--apply`, retry unchanged, legacy receipts kept as
`work-item-receipts.backup`) and reports live per-role/per-queue receipts with
`--report` (add `--item ID` for one chain). See [terminal work
notices](../../docs/configuration.md#terminal-work-notices) and the
[upgrade](../../docs/configuration.md#terminal-notice-upgrade) (after the scope
and reminder conversions). Use `--resolutions` separately for the
[holder queue upgrade](../../docs/operations.md#wait-resolution-delivery-upgrade).
