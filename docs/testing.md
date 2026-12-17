# Testing and acceptance

## Layered evidence

| Layer | Command | Proves | Does not prove |
|---|---|---|---|
| Offline core | `python3 scripts/check.py` | Files, locks, budgets, failure paths, JSONL, grants, MCP, escaped reports, bounded process behavior | Real Pi/provider/container behavior |
| Installer | `./scripts/test-install.sh` | Core staging, spaces, idempotence, manifests, CLI import/export/report/backup/restore | npm registry/install or model execution |
| Dependency install | `./scripts/setup.sh` | Locked Pi dependency install and staged release verification | Live credentials or isolation |
| Installed SDK / mock provider | `node scripts/check-pi-sdk.mjs` and `python3 scripts/check-model-adapters.py --help` | Current public SDK, runtime metering, managed bridge/MCP, Codex/Claude resume and usage deltas | Paid inference or OCI isolation |
| Real isolation | `mizu doctor --sandbox` | Actual rootless command boundary on that host | VM-grade isolation or kernel security audit |
| Live protocol (pi) | `mizu smoke --live` (exact-path `probe.txt` goal plus fixed probe policy, fixed 4-request / 5-tool / 120 s cap) | Exact model selection, trusted extension handshake, admission hook, read + finish + settled | Research quality, all providers, large codebases |
| Live protocol (codex/claude) | `mizu smoke --live` with an `engine = "codex"`/`"claude"` profile | Trusted argv, isolated home/config, required MCP bridge, budget admission, finish round trip, no side effects | Host-tool absence (configuration, not proof), all models, quotas |
| Real work unit | Demo `run` with verification | Write, command execution, verification and publication together | Long-term reliability |
| Soak | Operator-observed 24-hour deployment | Behavior over the tested workload/window | General availability SLA |

`tests/fake_pi.py` and fake runners in `tests/test_drivers.py` are contract test doubles, not production fallbacks. Tests verify argv construction, stdio MCP framing (`mizu.mcp_proxy`), and error handling without contacting live endpoints. Node tests use a local Unix socket with a simulated extension registry.

Local acceptance for a work unit runs the configured acceptance commands
against the exact code digest. When that command is a syntax check such as
`python3 -m compileall`, it proves that the tree parses but never executes a
changed test. A change that touches tests therefore needs its focused test
module or class run against the same digest, from `tests/` with
`PYTHONPATH=../src`; CI remains the full-suite evidence. Compilation alone is
not test evidence, and a passing local acceptance record does not substitute
for the changed test's execution.

## Development work-history contracts

The example work deployment supports current live work-event threads only;
inventory projections, converted archives and chain seals are operator-owned
historical data, not runtime formats. The focused contract suites are:

| Contract | Tests |
|---|---|
| Kernel work-item transitions, scopes, completion and resolution | `tests/test_work_items.py`, `tests/test_work_item_transitions.py`, `tests/test_work_item_scope.py`, `tests/test_work_item_resolution.py`, `tests/test_work_lineage.py` |
| Current seed/transition/completion identities, delivery binding, proofs and replay | `tests/test_work_view.py`, `tests/test_work_writer.py`, `examples/development/tests/test_work_delivery_binding.py` |
| Scope revisions, operator-open transitions and bounded changed-thread views | `tests/test_work_revisions.py`, `tests/test_work_open_requests.py`, `examples/development/tests/test_work_view_changes.py` |
| Declared queue grants, work policy, action outcomes and holder completion | `tests/test_shipped_queue_declarations.py`, `tests/test_config_limits.py`, `examples/development/tests/test_work_action.py` |
| Role-visible ready-work projection, due-wait visibility, coverage and capacity | `tests/test_work_ready.py`, `tests/test_work_ready_ci.py`, `tests/test_work_ready_object.py`, `tests/test_work_ready_code_change.py`, `tests/test_work_ready_outside_fact.py` |
| Wait registration, object/code/outside-fact resolution and result/ack replay | `examples/development/tests/test_work_object_waits.py`, `examples/development/tests/test_work_code_change_resolutions.py`, `examples/development/tests/test_work_outside_fact_liveness.py`, `examples/development/tests/test_work_outside_fact_resolutions.py`, `examples/development/tests/test_work_wait_result_views.py`, `examples/development/tests/test_stage3_wait_result_integration.py` |
| Retained catalog coverage, retirement and no-consumption guarantees | `tests/test_work_catalog.py`, `tests/test_work_retained.py`, `examples/development/tests/test_work_wait_result_views.py`, `examples/development/tests/test_stage3_wait_result_integration.py` |
| Offline check-job input bounds, batches, result lifecycle and notification steering | `docs/check-jobs.md`; `tests/test_check_jobs.py`, `tests/test_check_batches.py`, `tests/test_check_job_index.py`, `tests/test_check_named_batches.py`, `tests/test_check_job_steer.py` |
| CI request/run/SHA identity, terminal conclusions and per-waiter check coverage | `docs/ci-acceptance.md`; `tests/test_ci_requests.py`, `tests/test_ci_waits.py`, `tests/test_ci_wait_shared.py`, `tests/test_ci_wait_unreachable.py`, `tests/test_ci_acceptance.py` |

The work-history suites above cover only live declared work threads. Inventory
projections, converted archives, chain seals and unversioned delivery projections
are not runtime formats; rewrite retained instances externally before restart.

## Test-suite maintenance measurements

Counts cover tracked `test_*.py` modules under `tests/` and
`examples/development/tests/`. Lines are source lines; functions are AST
definitions named `test*`, not runner-expanded cases. The audit-start tree
(`87a1f37b`, 2026-12-14) and its current implementation tree
(`f67954f8`, 2026-12-17) both contain 353 modules: the footprint moved from
163,952 to 154,065 lines and from 6,771 to 6,525 test-function definitions
(−9,887 lines; −246 definitions). This net includes added tests for new
contracts as well as cleanup. The surviving contract map above is the maintained inventory; removed-format
literals and duplicate behavior tests are not kept as compatibility coverage.

There is no retained full-CI run for the audit-start SHA. Two recorded complete
16-check runs are `49967864932` on `d2c56213` (29m32s elapsed) and `50008947651`
on `518315c2` (17m13s elapsed), measured from earliest job start to latest
completion. They cover different trees and runner windows, so the elapsed
difference is observational, not attributable to test edits; neither measures
the `f67954f8` tree.

## Offline test execution (Linux / macOS / Windows)

`make test` and `make check` both run the complete offline acceptance gate in
`scripts/check.py`. This is the required full offline validation; neither target
is a shortened test subset. `make test-quick` runs only the historical Python unittest discovery and bridge
Node test (`python3 -m unittest discover -s tests -q` and `node --test
tests/bridge.test.mjs`). The root `tests/test_stage3_wait_result_integration.py` and
`tests/test_work_object_waits.py` wrappers keep that raw discovery useful for fast feedback.
It is a quick subset for development feedback, not
acceptance, and passing it does not establish that the offline gate passed.

```sh
make test
make check
make test-quick
python3 scripts/check.py --report private-validation/offline.json
```

On Linux:

```sh
./scripts/test-install.sh
```

`scripts/check.py` writes a versioned offline receipt (`report_version`,
`mizu_version`, `source_sha256` over contents plus executable bits, exact
`python`/`os`, exact `node_version`, canonical sorted `allowed_not_run` from
the CLI, functional `bash_available`, `ok`, and the full `checks` array). The
source digest is captured before validation and compared again after all checks;
`source-manifest-stable` must pass, otherwise the report fails. JavaScript
syntax check names include source-relative paths to avoid basename collisions.

The gate's complete stdout is bounded by bytes, not by the number of checks.
Progress output (step headings, relay text, tail output and notices) shares a
96 KiB budget. The printed receipt uses at most 16 KiB, and the tail-visible
failure summary (including its heading, names, exit codes, details and omission
notice) uses at most 8 KiB. These budgets plus fixed notices stay below the
harness's default `limits.output_bytes` cap of 262 144 bytes.

A receipt that fits is printed in full. When it does not, stdout uses a compact
JSON view that prioritizes failures and explicitly counts total and omitted
rows and failure rows. The compact view can omit auxiliary metadata and all
free-form details; `details_omitted` names that loss. The tail-visible summary
retains snippets for the latest failures first, trims names/details by UTF-8
byte size, and states how many earlier failures did not fit. Use `--report` to
retain the complete receipt, including all checks, metadata and unabridged
details; that file is written before stdout is bounded. Without `--report`,
the note identifies that option as the route to a full receipt.

Staging does not run or consume a source suite. `scripts/install.py` stages
exactly the tree it is given and checks only what installation produces: the
staged source manifest equals the current distribution manifest, pinned Pi
locks and adapter contract/version checks for a full Pi install, and the
manifest and locks of an already staged release before promotion. The offline
suite stays a separate command (`python3 scripts/check.py`); its receipt is
not an installer input, and `installation.json` contains no check rows, gate
provenance or CI acceptance identity. `./scripts/test-install.sh` takes no
arguments and exercises the same installer/CLI lifecycle on both installs.

On Windows without bash: run `python scripts/install.py --core-only ...` and test via `bin\mizu.cmd`. Missing bash marks shell-syntax checks as `not_run`; missing Node fails the suite. The Pi SDK, namespace, durable-contract, and reasoning-replay gates need the pinned adapter dependencies: absent dependencies fail closed with the provisioning remedy unless their exact gate is explicitly waived; a version mismatch always fails. The required `durable-contract` CI job provisions both pinned adapters from committed lockfiles in a network-enabled setup step, then runs all gates unwaived and offline; the CI matrix waiver is a scoped fallback, not a substitute for that authoritative job.

The gate installs the pinned dependencies itself when they are absent: it runs
`npm ci --offline --engine-strict --no-audit --no-fund --ignore-scripts` with
`npm_config_offline=true`, so the install never reaches the network. A frozen
source copy -- the input of a check job -- carries no `node_modules`, so
without this the SDK gates fail closed on absent dependencies and the
acceptance command has to be waived. The dependency-status classifier and
install eligibility are separate checks: `pi_sdk_deps_status()` reports only
whether pinned packages are present at their pinned versions. Its `absent`
status means none of the pinned packages was found; it does not mean the
`node_modules` path is missing. Automatic `npm ci` additionally requires that
the path itself not exist, because `npm ci` replaces the whole tree. Thus an
existing empty, partial, or unrelated-only tree is left untouched and fails
closed rather than dispatching npm; the regression
`test_an_adapter_that_holds_none_of_the_pinned_packages_is_refused` verifies
that an unrelated-only tree survives and npm is not dispatched. The install
happens only for a gate that will actually run (a waived gate needs no
dependencies) and only when the adapter has no dependency tree at all. A tree
holding some pinned packages fails closed and names the packages that are
missing; an installed version that differs from the pin is a contract
violation, never reinstalled over. A missing npm, a missing lockfile, a failed
install or an elapsed 300 s bound leaves the gate's verdict unchanged and the
previous installation untouched, and names npm's own output. Because `npm ci`
creates `node_modules` under the adapter source directory, that directory must
be writable whenever pinned dependencies are absent and the path is missing.
A permission failure names this precondition; the gate does not change
permissions or redirect the installation elsewhere.

The install resolves from npm's own cache, as selected by `npm_config_cache`
(npm's default is `~/.npm`). That cache is the mechanism's input and must hold
the tarballs of the committed lockfile; a cache that does not hold them fails
the install with npm's own `ENOTCACHED`. A sandboxed check needs the cache
visible inside the sandbox: mount the cache directory and name it in the
environment, for example:

```toml
[[sandbox.mounts]]
source = "/srv/npm-cache"
target = "/npm-cache"

[sandbox.env]
npm_config_cache = "/npm-cache"
```

`python3 scripts/check.py --no-provision` reports absent dependencies instead
of installing them.

The receipt names each child's own outcome. A child that was stopped for time
reported no exit code of its own, so the receipt carries no exit code for it
and records the reason instead; a suite that reported no summary carries no
test count rather than a count of zero. Podman and systemd validations only
run on Linux.

Offline tests require no API credentials, internet access, or running container daemons. The CI matrix targets Python 3.11–3.14; the recorded local result is Linux 3.14.

Test categories include path/symlink/hardlink refusal, immutable ID retries,
budget races and day changes, process cancellation/orphan pipes, unchanged
review skipping, goal/snapshot consistency, late queue wakeup, stale verification,
source changes after verification, read-only Editor transport, unsafe ingest,
backup traversal/links/limits, hostile HTML, exact model mismatch, early Pi exit,
Unicode LF framing and agent_end vs agent_settled.

### Atomic state read/replace contract

`read_json` opens managed state with Windows delete sharing (a `CreateFileW`
handle transferred to a Python stream). Non-exclusive Windows publication uses
`SetFileInformationByHandle(FileRenameInfoEx)` with `FILE_RENAME_INFO.Flags` set
to `REPLACE_IF_EXISTS | POSIX_SEMANTICS` (0x1 | 0x2); delete sharing alone does
not make `os.replace` work with a retained target reader. The source handle has
`DELETE` access and the destination name is absolute UTF-16 with a byte length.
Unsupported native operations and sharing/access errors fail immediately: no
fallback or retry window. Exclusive create-only publication still uses
non-replacing `os.rename`; POSIX publication still uses `os.replace`. For files
published by `atomic_write`, a retained product reader must read complete A
while publication and new product reads complete B. External Windows readers
that omit delete sharing can still block replacement; permission/sharing errors
propagate rather than becoming missing state. This is not the untrusted-path
validation contract of `safe_read`, nor a guarantee for in-place writes.

`safe_read_managed` applies the same handle-bound, delete-sharing contract to
managed records that can overlap a writer but still need link/reparse screening.
On Windows it opens through `_open_read`, validates the opened generation and
does not re-stat the replaceable path after the read; on POSIX it keeps the
openat-pinned path. `safe_read` remains the untrusted-tree contract.

`FileTests.test_atomic_replace_with_retained_reader` holds A behind events until
B is published and read, and checks create-only idempotence/conflicts before
releasing A. It is included in the ordinary CI matrix; Windows semantics require
an actual Windows result for the exact revision, not a Linux pass or mocked
Win32 calls. `WindowsReplaceTests` checks the native wrapper's flags, buffer
layout (including non-BMP UTF-16), error propagation and handle cleanup using
mocked calls; it does not establish actual filesystem semantics. API references:
[SetFileInformationByHandle](https://learn.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-setfileinformationbyhandle),
[FILE_RENAME_INFO](https://learn.microsoft.com/en-us/windows/win32/api/winbase/ns-winbase-file_rename_info),
and [rename flags](https://learn.microsoft.com/en-us/windows-hardware/drivers/ddi/ntifs/ns-ntifs-_file_rename_information).
To run the focused file suite on Windows:

```powershell
python -m unittest discover -s tests -p test_primitives.py -v
```

### Per-test timing evidence

Timing artifact emission is explicit, independent of `--report`:

```sh
python scripts/check.py --test-timings private-validation/test-timings.json
```

Ordinary local `python3 scripts/check.py` creates no timing artifact. The child
(`scripts/check_unittest.py`) flushes a value-free temporary JSONL sidecar per
event: a start row with stable ID and monotonic offset, then a stop row with
offset only. The serial runner lets the parent pair rows and derive duration
without repeating each ID. Parent and child share a system-wide monotonic clock
origin (Python 3.11+ on supported platforms); absolute clock values are never
exported. An unmatched start records elapsed duration at child exit or timeout,
before process cleanup, with `completed: false`; completed entries use the
matching start-to-stop duration. Malformed/unmatched stops and invalid durations
are ignored.

Writer and parser share bounds of 1,000,000 bytes, 20,000 lines/tests and
100,000 seconds per offset/duration. The writer reserves both rows, including
the worst-case stop offset, before admitting a start, and stops collecting at
the bound rather than growing past the parser's cap. Malformed lines are
skipped; missing, empty or oversized
sidecars yield no timing entries. When the reported unittest run count is
unknown or differs from recorded timing rows, the final summary is marked
partial and never treats recorded rows as the expected suite size. When the
count is known, the diagnostic line names the recorded/expected counts; when
it is unknown, the line names only the recorded rows and says the run count is
unavailable. Collection, parsing and artifact writing are best-effort
diagnostics only, never a test pass/failure signal. There is no retry protocol;
temporary sidecars are removed after use.

`--test-timings <path>` writes a **schema 2 summary** at that path and
**schema 1 detail pages** in the sibling `<path>.d/` directory (for example,
`test-timings.json.d/`). The summary retains suite/runtime versions, platform,
the `source_sha256` calculated by the gate's source-manifest implementation,
child timeout, elapsed time, status, and nullable exit code. A killed child has
`unittest_reason: "timeout"` and `unittest_exit_code: null`, not a fabricated
process exit code. `collection_state` is `partial` for the early write after
unittest collection, for a final coverage mismatch, or whenever the unittest
run count is unknown, and `complete` only after all gate phases return with the
reported run count matching the retained rows (for example, a fail-fast run
whose reported count matches its retained rows); this is not a claim that
the suite passed or that every test finished. Recorded rows alone never
establish the expected suite size.

The summary contains recorded/completed counts, completed-duration totals and
percentiles, up to 20 slowest test records and 20 unfinished IDs, and sanitized
phase results (name, status, duration, safe test counts, and the known reasons `timeout` or
`later-phase-budget-exhausted` where present), capped at 200 valid phase records.
`phases_expected` counts all valid phase records, including those beyond the cap;
more than 200 sets `artifact_status: "overflow"`, never complete evidence. There are no failure details, output
tails or diagnostics. Do not substitute the general `offline.json` receipt.

Whenever the timing payload is built, the gate also writes one bounded diagnostic line
to stderr, for example `test timings (partial): 3746/6596 tests completed; 3746/6596
tests recorded in 963.209s; p50=0.031s p95=0.402s; slowest: <id> <seconds>s, ...`
when the run count is known, or `test timings (partial): 1 test completed; 2 tests recorded;
run count unavailable in 8.000s; ...` when it is unknown.
With a known count it repeats the sanitized completed/recorded counts; without
one it never uses the recorded count as a denominator and instead states that
the run count is unavailable. It also repeats elapsed/percentile seconds and at
most five slowest test IDs, capped at 2,000 characters with an explicit
truncation marker, and appears once for the early partial write and once for
the final artifact. The log line exists
because job logs are the channel that survives when artifact retrieval is unavailable;
it is diagnostic only and never changes the gate outcome.


Detail pages contain `suite: "test-timing-details"`, `schema_version: 1`, the
same `source_sha256`, and `tests` as positional rows in the summary's
`test_fields` order: `[test, duration_seconds, completed]`. Every valid parsed
test row is retained in order, including unfinished rows with `completed: false`.
The summary's ordered `pages` manifest names each relative content-addressed
file and its SHA-256, serialized byte length, recorded count and completed count.
Reassembly requires **every** listed page, matching bytes/hash/schema/source and
counts; the total row/completion counts must match `summary`. Do not infer
completion from a missing page, an empty directory or the subset retrieved so far.
Ignore unreferenced pages left by an earlier write.

Both summary and pages use compact ASCII-escaped UTF-8 JSON and are checked
against **196,608 serialized bytes (192 KiB) per file**, leaving space for JSON
string escaping/envelopes under the unchanged 524,288-character VCS reader cap.
Pages are split by actual serialized bytes, not Python character counts. The
manifest permits at most 128 pages, enough for the existing bounded parser even
with maximum-length IDs. `artifact_status: "complete"` means all parsed rows and
valid phases were serialized, not that collection or tests completed. Phase-count, page-count,
single-row or summary-size overflow produces `artifact_status: "overflow"`;
page write failure produces `"write_error"`. The bounded failure summary retains
expected test/completion/phase counts and any successfully written page manifest;
summary overflow omits phase records and hotspot/unfinished lists explicitly under
that non-complete status. Never use such evidence as a full sample. If even the
summary cannot be written (for example, disk failure), missing/previous partial
evidence remains incomplete. Artifact failures never change the gate outcome.

Pages are published before an atomic summary replacement. Hash-named pages keep
the early manifest valid if the final rewrite is interrupted. There is no retry
or resume protocol. The embedded source digest is the same initial source
manifest identity as the offline receipt; the final phases include the existing
source-stability check. For authoritative source/run binding, select the artifact
through the **exact publication receipt's published SHA and recorded CI run**,
then verify the embedded source manifest identity and page manifest. Neither a
caller-supplied SHA/run ID, CI environment variable nor a later branch head is
an authority. Content digests detect missing/mixed pages; they do not authenticate
an arbitrary externally supplied artifact or create a new CI receipt.

### CI matrix

Workflow `Offline checks` runs four jobs, each green for the exact commit
before promotion:

| Job | Cells | Purpose |
|---|---|---|
| `core` | Linux x Python 3.11–3.13 plus 3.14 as two stable-ID shards; macOS x 3.14; Windows x 3.14 as six stable-ID shards | The complete gate and suite; Linux/3.13 also runs the installer gate, rootless OCI integration and the sdist build |
| `platform-compatibility` | macOS x 3.11; Windows x 3.11 as two stable-ID shards | Focused tests of OS-dependent runtime behavior at the oldest supported interpreter; no unrelated full-suite repeat |
| `durable-contract` | Linux 3.13 | Pinned Pi SDKs provisioned, gate unwaived |
| `delegation-recovery-smoke` | Linux 3.13 | Synthetic supervisor death and recovery on rootless OCI |

Coverage follows evidence, not a fixed cross-product: the full suite runs on
Linux for every supported Python and on macOS/Windows for newest Python 3.14;
oldest Python 3.11 remains on every OS, but its non-Linux cells run only the
platform-specific tests that distinguish host locks, symlink-safe reads,
filesystem replacement/exclusive publication, snapshot traversal and process
launch. These tests use the existing stable test IDs. This exercises the OS
branches and their oldest-interpreter interactions without paying for tests
whose behavior cannot vary along that combination. Linux still supplies full
oldest-version coverage, and all existing validation gates and timeouts remain
on the complete `core` cells.

The required Python gate discovers `tests/` plus every maintained `test*.py` module under
`examples/development/tests` through one explicit policy in `scripts/check_unittest.py`.
Example modules run as `examples.development.tests.*`; the legacy `test_work_view_changes.*`
suite keeps its existing top-level IDs. Root wrappers that re-export example cases do not
double-run them: the gate merges by canonical source-file/class/method identity so each case
executes exactly once, while a shared stable ID covering distinct cases fails closed
instead of silently dropping one. Raw `unittest discover -s tests` remains a quick subset.

Both check scripts accept `--test-shard INDEX [--test-shard-count COUNT]`.
The count defaults to two and must be positive; the index must be at least
zero and less than the count. Supplying a count without an index or using
duplicate or invalid stable IDs for sharding fails closed. Without shard
options, discovery runs the full suite as usual. The last four SHA-256 bytes
of each UTF-8 test ID form a big-endian integer; its remainder modulo the
count assigns it to one shard without changing test order. Ubuntu 3.14
`core` uses two default-count shards and Windows 3.14 `core` uses six
shards; Windows 3.11 compatibility uses two, preserving
SHA-256 parity. Compatibility cells record only their selected unittest
outcomes and bounded timing sidecar. `core` shard receipts identify the index
and count with `suite: "offline-shard"` and are never reusable as full offline
receipts.

Every core cell uploads its bounded timing summary and detail pages (per shard
on sharded Ubuntu 3.14 and Windows cells, whose `matrix.os` plus shard suffix
keeps every artifact name unique) and, on Windows, the managed-import
diagnostic (likewise suffixed per shard). Compatibility
cells upload only their bounded per-test timing sidecar; artifacts are
diagnostic, never pass/failure inputs. The suite child is bounded at 1,800
seconds, the later phase at 1,200 seconds (each check 600 seconds, each pinned
adapter install 300 seconds); with 60 seconds of setup and 120 seconds of
receipt reserve the modelled path is 3,246 seconds, inside the 60-minute
complete-suite cells. The compatibility job has a 15-minute outer bound for
its focused host tests. Linux/3.13 adds the installer staging gate and a
600-second OCI step: 7,146 seconds inside its 120-minute cell.
`durable-contract` has a 70-minute scope.

The later phase is bounded as a whole, not per child. It runs one child per
check: the transport suite, every SDK contract suite that is not waived, one
syntax check per JavaScript file, and one per shell wrapper -- fourteen children
on Windows, twenty-one in a POSIX matrix cell, twenty-five in the durable job.
The count test pins this account, and the gate's `later_phase_child_count`
derives it from the checked file set. A budget per child would make the
gate's own path grow with the number of checked files, so the phase carries
one 1200 s budget that every child and install shares: a child takes at most
its own 600 s bound and what is left of the phase, with its own cleanup
reserved inside that remainder.

A test that waits for a spawned child uses one shared host-cost bound (60 s,
with a 600 s backstop for the child's own release): the child is a
fresh interpreter that re-imports the product's modules, so its start-up is
the host's cost and not a bound the product sets. A short literal there let
a loaded host report a healthy child as a failed test.
If the bounded run stalls again, use its partial per-test artifact to identify
the unfinished test; timing samples are not bounds.

## Real-machine checklist

Use a disposable source copy and dedicated unprivileged account. Record release
SHA, dependency-lock SHA, Node/Python/CLI versions (Pi/Podman plus `codex`/`claude`
when those engines are configured), image digest, provider and
model IDs, engine per profile, container runtime and version, commands and sanitized evidence.
Do not store credentials in a public receipt.

Run doctor including the sandbox, then explicit live smoke. Execute the demo
work unit and inspect actual files and configured tests. Interrupt a bounded
command in a disposable project; confirm process groups/containers are gone,
the workspace remains, and restart does not silently replay. Try concurrent
workers and verify rejection. Lower request/time/output limits deliberately and
confirm refusal. Export an Editor capsule and attempt a write to its source;
confirm failure and successful proposal submission. Inspect artifact evidence
and stale snapshot labeling. Exercise backup/restore and staged update and removal of replaced code.

Then enable periodic roles with modest budgets. Observe an entire day, including
idle periods, paper generation, source refresh, provider failures and a restart.
Track request admissions, provider bills, container count, memory, disk growth,
iteration latency and usefulness of accepted changes. Use measured baselines;
no throughput or cost improvements are claimed without a reproducible workload.

Only after this evidence is reviewed should an operator mark a release as
accepted for that environment. An absent test is `not_run`, not a success.

### Single-ID hosts

Record additionally the wrapper path, the single `0 -> self` map observed by
doctor, the explicit storage paths, the delegated cgroup parent with its
enabled controllers, and the base-image digest reviewed before the build.
Prove the negative cases too: a multi-range map request against the wrapper
setup must fail, `doctor --sandbox` must fail when the cgroup parent is
missing, and an inherited `API_KEY` must fail the probe. Image-index
confusion after a failed build is recovered with `system reset` plus re-pull;
re-run `doctor --sandbox` afterwards and keep the recovery in the receipt.

## Workspace cache maintenance

`tests/test_workspace_cache.py` uses disposable workspaces and an actual Git
index to check opt-in defaults, aggregate size/cadence, snapshot identity,
unsafe-path, private-state and incomplete-scan refusal, ordinary/linked Git
worktree eligibility, nonblocking rollback for every role, workspace,
check-slot and shared-cache exclusion, and unchanged pause/drain state. A
separate Python process attempts every held exclusion during
preflight, proving kernel exclusion of new entrants rather than only the
process-local guard. Runtime/check-runner wiring is checked before execution
locks are held. No installed deployment or private workspace is inspected.


### Retained work-item delivery
`test_retained_delivery.py` exercises explicit delivery revisions, retained
membership, exact snapshot bindings, completion after workspace changes,
late receipt projection and exact-ID replay, corruption/digest/scope refusals,
forward dropped correction, schema downgrade refusal, publication-lock ordering
and storage protection of historical delivery manifests. The publication race
uses bounded event synchronization and a 60-second host-cost backstop, not CPU
saturation. Completion fixtures explicitly record doing and delivery revisions.
Retained-manifest tests cover exact bindings, replay, corruption refusal, and
eviction/reclaim; they do not preserve prior schemas. No real external CI or
deployment is asserted by these offline tests.

### Shared smoke retention (synthetic only)

`PYTHONPATH=src python3 -m unittest discover -s tests -p 'test_smoke*.py' -q`
checks the paid-probe caps with fake engines and the shared lifecycle without
calling a provider. `test_smoke_retention.py` constructs disposable pairs and
project record stores to cover atomic publication and member identity,
cross-project typed pins, exact work-item revisions, inherited task seeds,
blocked waits, active versus terminal owners, missing/malformed/oversized/linked
metadata, scan caps, strict age boundaries and zero, busy coordination, immutable
previews, pending rollback, committed partial-deletion recovery, and honest
partial I/O failure. Legacy flat outputs and the fixed probe policy must survive
apply unchanged. These tests are not live-provider or installed-state evidence;
never run paid smoke as part of offline acceptance.

### Internal continuation protocol

`tests/test_continuations.py` exercises the host-owned preparation, atomic
publication proof, FIFO reservation and single-use Engine admission/recovery.
Fault injection before/after publication, start and active-pointer writes, and
registry retirement distinguishes preparation, accepted execution and terminal
reconciliation. Tests reopen projects, advance beyond the history window, and
exercise real admission locks/capacity/FIFO. Engine tests use `ScriptDriver`
only: they prove local admission, not live-provider/session replay or actual
power-loss filesystem durability. A start without a terminal result is reported
interrupted, never re-executed. Terminal-result recovery preserves stored bytes.

Prepared-intent reconciliation regressions use exact interrupted source
result/error envelopes and the production bounded `storage_runs._terminal`
validator. They cover confirmed non-publication, later/truncated publications,
restart and before/after retirement-pointer faults, idempotent cleanup and new
preparation, and refusal to recreate a terminal failed source. Missing/crashed
or prepared-only results, malformed/oversized/unreadable or mismatched evidence,
unconfirmed durability, active sources, contradictory successor starts,
inconsistent history, and committed/reserved rows remain pinned. The tests
assert unrelated rows, failure evidence and dirty workspace bytes are unchanged.
Normal Engine admission is exercised with real role/workspace locks: eligible
cleanup runs after admission; ambiguous preparation still permits ordinary work.
These are deterministic local fault tests, not power-loss durability claims.

Regressions cover committed-only no-progress readiness, control/producer/check
holds, deterministic identity/current input, duplicate/stale wakes, refused
admission, abandoned pre-start temporaries, mismatched run evidence, dirty
workspace refusal, and identity ownership across slot-releasing selector waits.
Run-retirement and snapshot-audit checks pin pending evidence. Ordinary
`continue` remains one execution with no intent. Safe-point tests configure the
quantum and stub live FIFO demand; they do not exercise scheduler timing. The
feature remains default-disabled. All tests are offline; none calls a provider.

`tests/test_safe_point_preemption.py` also injects failed finish, preparation and
publication boundaries using synthetic Claude protocol peers. It checks dirty
and untracked file preservation, rejection after normal admission but before
another writer dispatches, read/finish-only same-role recovery, restart after
publication-before-clear, exact continuation commitment, interrupted successor
reconciliation, malformed evidence, deadline-claim rollback, no-repeat deadline
failure, bounded finish outcomes, maintenance pins and default-disabled ordinary
failures. These are local durable-lifecycle/RPC tests, not provider or
OCI evidence; they use no network and make no live inference claim.

Persistent exec transport/fault tests (`tests/test_persistent_exec.py`) use a local
shell double, not OCI isolation evidence. The ordinary offline gate skips
`tests/test_persistent_exec_oci.py` unless a trusted test host explicitly supplies
`MIZU_OCI_IMAGE`. The existing Ubuntu 24.04/Python 3.13 core CI cell builds a local
sandbox with `scripts/build-sandbox.sh`, then runs that bounded integration under
rootless Podman. It tests live state/background-job reuse, nonzero status, the
security floor, fresh one-shot verification/check commands, timeout/no replay,
reset and container removal. It does not expose the runtime/socket inside a role
sandbox. Local acceptance alone is not runtime proof: require the integration's
success on the exact published SHA before claiming real-OCI validation.


### Structured wait and obligation receipts

`test_wait_receipts`, `test_waits`, `test_dependencies`, `test_decision_receipts`,
`test_work_item_events`, `test_event_batch_limits` and `test_ci_waits` exercise
real local stores with fake model dispatch, not RPC/provider or live CI evidence.
They cover explicit mixed/partial/empty/omitted selections, role/source/payload
binding before finish intent, exact registration consumption and same-timestamp
re-registration, restart/backup/restore and idempotent/interrupted writes, result/publication
failure, full/delta prompts, malformed registration IDs, UTF-8 byte bounds and
corrupt/unsafe receipt paths. CI waiter results now carry explicit shared-record
tokens; omitted selections replay, there are no per-item acknowledgement files,
and finishing by itself is deliberately not handling. Fake role handlers share
`support.delivered_ack_tokens`.

`test_proposal_waits` uses offline fake proposal adapter responses and real local
Publication, WorkItems and SharedRecords stores. It covers publication/head/base
binding, work-item-only registration, incomplete and duplicate enumerations,
endpoint movement, exact merged holder wake, CAS/replay, explicit receipts,
source-current eligibility and unsafe filesystem paths. It does not claim a live
merge, review approval, installation or deployment.

### Synthetic systemd/OCI recovery CI smoke

`delegation-recovery-smoke` is a separate, eleven-minute GitHub-hosted Ubuntu
24.04 job, not an async runner, handoff, or pilot. Ordinary discovery of
`test_delegation_recovery_smoke.py` runs only small offline reservation tests.
Do not run its explicit `--prepare` / `--live` modes on a development host.
Missing systemd, cgroup-v2, or usable rootless Podman evidence fails this job;
it is not a skip or proof for other environments.

The fixture persists exact unit/cgroup and rootless-Podman name/ID/UID identities
in the private delegation ledger. It kills the synthetic supervisor, observes
its surviving `setsid` descendant, and invokes a separate `--recover` process;
an `always()` step retries cleanup. Bounded host recipes still live in this
fixture. They observe exact scope/container cleanup, verify that product
handback refuses, then explicitly seed terminal TEST state via a test helper.
That seed is not Mizu-proven handback, a supported backend, or general quiescence.
Unknown, mismatched or partial evidence fails the smoke rather than seeding it.

Offline tests also pause a disposable file-writing child until after recovery
refusal. Both a prepared recovery fence and a terminal claimed execution survive
ledger reopening, but neither revokes the outstanding external launch. The child
still writes its file after resuming; the reservation stays held. This ordered
race tests the missing launch-ownership boundary without systemd, Podman, an
actual delegate runner or an unbounded wait. See `async-delegation-gates.toml`
for why point-in-time absence cannot authorize production handback.

Commands have time/output bounds; the unit has PID/CPU/RAM/runtime/stop caps
and `PrivateNetwork=yes`. The single minimal container has PID/CPU/RAM/runtime
caps, no networking, no
host mounts, a read-only root without writable tmpfs, no capabilities, and no
logs. Only tool/image provisioning uses network. Cancellation that kills the entire
CI host cannot establish cleanup; the disposable-host boundary is not evidence
that the reservation was released.
