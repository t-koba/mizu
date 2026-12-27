# Child authority configuration binding (no runner)

`engine_config.child_authority_digest` is a pure configuration-binding helper
returning only a SHA-256 string (64 lowercase hex characters). The private
admitted-parent reservation retains that digest in the immutable queued job.
Synchronous delegation uses the same role/profile resolver and remains
synchronous by default.

Calling `mizu_child` with `mode="delegate"` and `async_mode=true` starts one in-process
child under that reservation. A new launch needs an additional `parallel_runs`
slot and the child role lock. Contention returns `Busy` without queuing,
reserving the tree or consuming the one start. Looking up a prior launch
requires neither resource. A successful start returns a durable job id with the child's
`run` identity promptly. Its narrow companion `mizu_delegate_join` accepts only
that exact id: while the child holds the tree it reports `status=running` and
the same `run` when the live reservation is available, then returns the sealed
child record (already carrying `run`) unchanged after terminal execution and
handback. Both tools require the
`delegate` and `delegate_join` capabilities; the child role has neither. There
is no external runner, fan-out or second concurrent child in live mode.
[Isolated drafts](configuration.md#isolated-edit-drafts) use separate copies
and a synchronous join, not the live reservation.

## Reservation and retry contract

Under the parent's dispatch mutex and original admission-held workspace lease,
`Engine._reserve_delegation` resolves the child's own role, inherits the caller's
workspace mode, ensures `finish` and removes `check_job` and `consult` from
child tools. Only synchronous delegation accepts a role configured with
`consult`; it cannot lend the caller's slot onward. The effective role
has no scheduler outcomes: `finish` seals only the answer. This restriction is
part of the authority digest. Only explicitly classified child grants are eligible. The in-process runner
allows the observation subset and explicit `edit`, without feed updates, native tools, persistent
execution or MCP servers. Admission checks this before spending the one-start
lease. Launch rechecks it and uses the exact role returned by the resolver;
only the request is stored. Selectors use
the same trusted config-only preview mechanism as synchronous delegation,
without consuming routing; waiting, unknown profiles or
unreadable effective inputs fail closed. The queued path resolves against
the exact pinned source manifest, while synchronous delegation uses
the caller’s admitted publication; the unpublished capture stays
the child's input snapshot only.
An optional requested profile is an assertion, not an override: it must match the
resolved role/selector. Admission and recovery share the private, read-only
`Engine._resolve_delegation_request(project, owner, request)` path. Recovery takes
the trusted job owner and immutable **digest-bearing resolved** request, not a
Context or lease. It loads and validates the exact `source_snapshot` manifest,
resolves the child role/profile and current effective inputs, and compares the
complete recomputed request with the saved one. It never uses the current
snapshot pointer or treats the saved hash as proof, and never infers authority
from either. Missing or changed inputs refuse without modifying the store or
starting a driver/runner.
Selector state or config drift that changes resolution also refuses.

The target must explicitly accept `delegate` in `child_modes` at admission
and recovery. Removing the mode prevents fresh execution even if the role's
tools are unchanged. Reading an already sealed result is an owner operation,
not another invocation of the target.

The goal comes from that manifest, workspace from the project, and accounting
role from the owner's current trusted configuration. The owner must retain the
`delegate` and `delegate_join` grants; a missing or revoked grant refuses before any store mutation,
including retry lookup, initial reservation, recovery and result lookup.
Every child invocation and join checks the enabled caller’s configured grants
and those of the effective turn. Neither can restore a grant missing from the
other. The owner name and workspace mode must agree. Admission additionally
checks that its actual parent goal/workspace/shared-spend authority reproduces
this binding; an unreconstructible invocation refuses before reservation. No raw
projection or extra schema field is retained. Dynamic spend counters are not
recovery authority and are not reconstructed by this configuration resolver.

The private schema-v5 request is `{role, task, profile, source_snapshot,
authority_digest}` with a resolved profile and digest. The resolved profile
and digest are part of the exact request
fingerprint committed atomically with the queued reservation. Only the digest,
not its configuration projection, is retained. The 128 KiB request includes the digest and is
cleared at handback. Only the latest result (up to 128 KiB) is retained.
A prelaunch failure after directory creation is re-raised to the caller.
After proven handback, an exact retry returns the reserved child identity
and interrupted status with the same 2,048-byte diagnostic preview as an
executed child. No result observation or run cleanup precedes handback.
The parent gate remains only
`{id, owner, status, request: {source_snapshot}}`: no task, token or authority
digest. Re-resolution occurs on each admitted retry; only the same resolved
request/key is accepted, including after an uncertain commit acknowledgement.
Changed or unavailable authority never clears a durable reservation. Inspect or
retry the exact retained request under workspace exclusion; never reset the store.

Coordinator keys retain terminal tombstones for exact retry. Engine keys
`[parent_run, request_key]` can only be created under that run's one-start
workspace lease. A fresh context can look up a retained key but cannot create
one for a different run. Selector re-admission of the same run renews only an
unused lease. After an attempt, a retained answer can still be read, but a
missing key cannot authorize a new launch after re-admission. The next terminal
handback therefore removes the prior Engine job with its result. `runner_bind`
and `runner_started` refuse missing or mismatched authority. A future runner
integration must use the shared resolver to supply a freshly resolved matching
`authority_digest`, **not copy the saved hash**; the store itself does no
resolution or launch and never infers authority from the current snapshot or
saved hash. Saved resource identities and provisioning intents (with an
explicit nullable `podman_pin`) remain recovery evidence, not permission to
replay; uncertain cleanup retains the hold. In-process claim, execution report
(including launch failure) and handback each require the exact run and no
external intent or binding under the ledger lock. Local teardown cannot clear
an external reservation. Before launch the host records the fresh run directory’s
path, device and inode in memory. Handback requires the same identity at the
ledger’s run path, not just a directory with the right name.
Handback checks driver exit and pipe reader shutdown
separately from group membership. On POSIX it requires the spawned process
group to be absent. On Windows the host terminates any remaining members of
the private Job Object and checks its active process count before closing the
handle. A missing or incomplete observation, including a teardown timeout,
keeps the reservation held. Neither check proves that an escaped process or
an external container is gone. Earlier ledger versions remain
refused without modification, as before. Neither
a matching digest nor a synthetic fixture's bind/claim closes the gaps below.

## Input contract

The trusted caller supplies already resolved inputs; the admitted-parent
handoff resolves these outside the pure helper. Never pass the session/conversation identity projection:
Pi and pi-durable intentionally omit live authority from those identities.

| Input | Source and binding |
| --- | --- |
| `config`, `role` | Validated configuration and **post-delegation** role, after workspace inheritance and capability filtering. All role fields are bound, including capabilities, native engine tools, attributes and role overrides. Policy paths are bound as names, not read here. |
| `spend_role` | Actual accounting authority (currently the parent for synchronous children). Effective request/tool/wrap-up allowances are resolved using existing role-limit primitives, not assumed to be the child's. The child's wall deadline and all configured limit fields are also bound. Dynamic counters/ledger balances are not frozen by this digest. |
| `settings` | Full selected `effective(config, role, profile)` result: engine/provider/model/session, all options (including live effort/cache settings), reviewed resources, MCP declarations, engine tools and native-content hashes. Missing or unknown top-level fields and inconsistent engine tools refuse. |
| `policy`, `goal_digest` | Current composed `role_policy_text(role)` and the pinned charter's SHA-256. These must be the inputs actually offered to the child. |
| `workspace` | Actual workspace path, in addition to the role's workspace mode. |
| `adapter_identity`, `local_settings` | Resolved `adapter_digest(engine)` and `local_settings_digest(config, engine)`. The configured command argv and agent directory are also bound. Do not supply credential-file contents. |

All sandbox fields are bound, including runtime command/storage settings, image,
namespace helper, cgroup policy, resource limits, mounts, network and configured
environment values. Tool policy binds web, VCS, materialization, exclusions
and queue declarations. Configuration
origin, data directory and configured/resolved budget timezone are also bound. Entire
role/limit/sandbox records are included conservatively: changes to unrelated
fields may also invalidate the digest. This is not a compatibility/session key.

Only JSON-serializable resolved configuration is accepted (plus the explicitly
converted role-policy/workspace/agent paths). Canonical input larger than 1 MiB,
invalid digest strings, missing inputs and serialization failures raise a generic
`ConfigError`, without input values or an exposed exception chain. Nothing is
logged or written. Configured option/MCP/environment values participate only in
the in-memory final hash; never retain the projection, intermediate hashes of
individual secret values, or raw arguments in diagnostics. A digest is not
credential encryption or proof of a remote authorization scope.

## Remaining launch-binding gaps

The queued digest binds configuration, not every mutable dependency or external
grant. Before any runner integration, the caller must establish the exact
resolved inputs used at launch and close these gaps, or refuse launch:

- Command argv and the adapter source digest do not pin the executable selected
  by `PATH`, installed SDK/runtime dependencies, or inherited environment/home
  configuration. `process.environment` currently resolves host values at spawn;
  MCP `env_vars` declarations bind names, not their later ambient resolution.
- The configured agent-directory path is bound, but its arbitrary contents are
  not. The existing local-settings digest covers only `models.json` for Pi and
  pi-durable (and does not hash credential files); any other adapter-discovered settings,
  extensions, or tool-policy content there must be explicitly content-bound or
  rejected before launch.
- An image name/tag and mount source names do not pin image/mount content.
  The single-mode seccomp file next to the runtime executable is another
  externally resolved dependency, not covered by sandbox field names.
- Credential files and ambient authentication are intentionally not read or
  hashed here. Credential-backed provider/MCP permissions and remote endpoint
  behavior can change without a configured declaration changing.
- Resolution is not atomic with launch: policy/resource/native-content/local
  model files and configuration must not be re-read as different inputs after
  comparison. The shared spend ledger and admitted lease handoff are prerequisites, not
  concurrent model-slot admission or launch ownership; a matching digest proves
  neither. Durable process/container descendant quiescence remains unintegrated.

These are explicit integration prerequisites, not claims of complete effective
runtime authority, process/container quiescence, or pilot readiness. The focused
tests use synthetic values and local reviewed-content fixtures only.
