# Development userland (example)

This directory expresses communication for a development deployment as queue
declarations and role policy text on the kernel
([docs/kernel.md](../../docs/kernel.md)). It is an example: a deployment
includes it from its own configuration and changes it freely. The kernel reads
nothing here specially.

- To preserve `target` between queued checks, exclude it from snapshots and
  include [persistent.toml](persistent.toml). Omit the experiment rule to
  keep the group private to verification. See [staging](../../docs/configuration.md#staged-persistent-directories).
- For a file-only implementation child, enable `[roles.implementer]` and
  `child_defaults.delegate` in the [example config](../../config/config.example.toml).
  Add `delegate` and `delegate_join` to the worker's capabilities. For example,
  call `mizu_child` with `{"mode":"delegate","request":"Update the CLI help text to match the new option names.","async_mode":true}`.
  Use `mizu_delegate_join` with the returned job ID to confirm handback before
  reviewing the edits and verifying them. A failed child can leave edits too.
  Omit `delegate_join` and `async_mode` for synchronous calls only.
- To keep answers across units, independently enable `[queues.timeline]` and
  `child_queue = "timeline"` on the worker in that example. The queue does not
  wake the worker. It may contain sensitive input quoted in answers; keep its
  readers restricted. These [observations](../../docs/kernel.md#unit-observations)
  are best effort and never replace a join.

- `queues.toml` declares `proposals` (product knowledge and ideas), `questions`
  (operator decisions and their answers), `notices` (operator and host facts),
  `work_history` (work-item history), `work_order`, `worker_reminders`,
  `worker_resolutions`
  with `resolution_acks`, and `work_wait_results` with `work_wait_result_acks`
  (receipt-backed CI, publication and proposal wait results). Queue roles and fields are
  deployment policy; the kernel assigns no meaning to these names.

  After CI and proposal polling, `daemon_runtime` produces worker results
  directly from the exact current native-history wait and validated host
  evidence: publication receipts, terminal CI evidence, declared publisher
  outcomes, or complete pinned proposal observations. It rechecks the wait
  revision, holder and digest before appending a deterministic, wait-referencing
  result; an already-pending result is an exact no-op and stale waits are not
  retargeted. For proposal merges, the poll retains an exact per-wait source
  record so a later poll cannot erase a result before append; the host producer
  reads it internally, never through worker delivery. Other holders keep their
  configured SharedRecords route, while the worker receives receipt-backed
  results only through this declared queue.

  `work_wait_results` is host-written, worker-readable and `until_ack`. A
  handled message's exact ack token belongs in `finish.ack_events`; otherwise
  it remains pending for redelivery. Durable host settlement checks the frozen
  body/refs binding and exact historical wait, then removes both the result and
  its acknowledgement receipt. This acknowledges only the queue result, never
  a work-item transition. A worker that resolves a wait still writes the
  required work transition with evidence referencing the exact wait/result;
  delivery and acknowledgement alone do not change status.

- `policies/messages.md` says what a message in each queue means and what its
  reader does with it. Compose the current sections into relevant role
  policies.
- The live work-item authority is the durable `queues/work_history` queue
   (exact `[queues.work_history]` declaration in `config/config.example.toml`
   and `queues.toml`: host-only, `retain_days = 0`, no replacement; schema
   `item`/`ordinal`/`record` plus optional [typed event fields](../../docs/configuration.md),
   here `status`). A leftover `work-items/` directory is ignored: rewrite
   old history externally before installation while writers are stopped.
   Direct seeds use `work_items_create` (`title`,
   `idempotency_key`, opaque `origin`); `imported` ordinal-1 records are
   host-written history installed with the translated queue.
- **Native delivery upgrade.** Before opening an upgraded project, follow the
  [stopped upgrade](../../docs/operations.md#work-history-queue-current-only). Native delivery now records only
  `snapshot_id`, `code_digest` and `binding_rev`.
- **Native work reminders.** Use delayed messages on `<holder>_reminders`
  (see [worker_reminders](policies/messages.md#worker_reminders)).
  Reminders are not work waits or timers.
- `outcomes.toml` declares which finish outcomes have each positive progress
  effect (daemon self-admission, no-progress policy, writer continuation,
  idle diagnostic and writer wait deadlines). It is stage-4
  userland: the runtime reads these names from configuration, not source.
- `observation_queues.toml` declares
  `ci_wake_observations`, `ci_observations`, `ci_dispatch_observations`,
  `ci_head_state_observations` and `ci_summary_observations`: bounded queues
  for driver projections and generic wake facts. Their bodies are opaque plain
  objects; schemas enforce bounds and required fields only. It is stage-5
  userland. A config written by `mizu configure` already declares these CI
  queues, so including this fragment there would duplicate those keys.
- `observation_drivers.toml` declares the illustrative `ci_costs`,
  `ci_head_state` and `ci_summary` drivers in `drivers/`. Including them switches
  the `vcs_read ci_costs` join, the fixed `ci_head_state` rows (including
  bounded exact-head check results) and the opt-in
  `ci_summary` aggregates to those operator-owned programs through the generic
  host seam; without them the op fails closed and those prompt facts are empty.
  The optional host-only `ci_dispatch` driver sends exact CI requests through
  that same bounded mechanism; `CiRequests` remains authoritative and the
  outcome queue is only an idempotent read projection.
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

Declaring the observation queues changes no runtime authority on its own. The
separate driver declarations switch the CI cost computation, fixed head-state
rows and opt-in aggregate prompt facts to operator-owned programs. The optional
host-only `ci_dispatch` declaration routes exact provider calls through the
generic driver mechanism, while the development ledger retains sole authority
for attempt and wait decisions. Other dedicated version-control and CI code
stays authoritative until its own cutover and deletion slices. Only the
example observation driver commands are shipped here; a deployment supplies
its own provider adapter.

Roles reach the queues with the `queues` capability and the `queue_*` and
`message_*` tools. The operator and host tooling use
`mizu queue PROJECT write|read|ack|message|refs` (see
[docs/operations.md](../../docs/operations.md)). Which queues wake which
roles is the `wake` list of each declaration; a reply also wakes the author of
the message it refers to.

To use it in a manually authored config, include the files and add the policy
part. A config created by `mizu configure` already declares the core queues,
`[work_tools]`, queue consumers, CI observation queues and observation drivers;
its optional `ci_dispatch` driver example stays commented until configured.
Replace overlapping declarations rather than including them twice (duplicate
keys are errors).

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
In `project.toml`, set `work_item_wait_resolution` to `"reopen"` (default),
`"manual"` for explicit holder
transitions, or a list of unique assigned roles to enable reopening only for
those holders (`[]` enables none). Omit `published_content_change` to keep
the all-true default (registration, reopening and sole-writer actionability
enabled); set any flag to `false` to opt out.

Terminal delivery is a native queue fan-out, not a role setting.
[`work_notices.toml`](work_notices.toml) declares the opt-in `worker_terminals`
queue (host-only writes, `retain_days = 0`, `until_ack` with the durable
`terminal_acks` queue) with the five required fields (`item`, `rev`,
`work_terminal` for `done`/`dropped`, `creator` filtered to `worker` here,
`detail` carrying the canonical closed-row JSON); rename the roles for the
deployment. [`work_receipts.py`](work_receipts.py) builds those queues from current
heads on a stopped project (`--config CONFIG --project-root DATA/projects/NAME`,
preview then `--apply`, retry unchanged, no acknowledgement inherited) and reports
live per-role/per-queue receipts with `--report` (add `--item ID` for one chain).
Preserve [retired receipt evidence](../../docs/operations.md#notice-receipt-retirement) separately.
See [terminal work notices](../../docs/configuration.md#terminal-work-notices) and the
[upgrade](../../docs/configuration.md#terminal-notice-upgrade) (after the scope
and reminder conversions). Use `--resolutions` separately for the
[holder queue upgrade](../../docs/operations.md#wait-resolution-delivery-upgrade).

## Upgrading persistent storage

Drain outstanding jobs and stop the old runners and daemons before changing
configuration. Replace the sandbox cache list with the persistent declaration
above, keeping only paths excluded from snapshots. For each project, confirm
that its old `check-cache/` contains only disposable artifacts, then remove
that directory including obsolete execution keys. Do not copy old keys into
`staged/`: the new identity includes the declaration, and the runner never
scans for unreferenced siblings.

With services still stopped, for each retained terminal experiment under
`check-jobs/<id>/`, rename the top-level `scratch_paths` field in `job.json`
to `staged_paths` without changing its value. Skip records without that field;
stop on a collision or unfinished job. Use atomic replacement. The index
rebuilds on upgrade. Leave command records, results and acceptance evidence
alone. Recompute pinned acceptance scopes and run fresh checks after restart;
the first staged job populates the new storage.
