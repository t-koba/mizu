# Trusted CI acceptance (disabled by default)

This is an **operator-only** alternative producer for retained acceptance, not
an inference from a green CI status. Nothing enables it in shipped configuration.
Independent review must approve both the implementation and the project's actual
equivalence declaration before activation. It does not deploy, request CI, alter
CI waits, mutate another project's ledger, or satisfy a smoke/promotion gate.

## CI dispatch uncertainty (independent of acceptance)

A CI workflow attempt is keyed by publication receipt, exact SHA, workflow
name and attempt number, independent of the other workflows in the call. The
ledger records one immutable `*.dispatch.json` marker per workflow before the
adapter starts and one create-only `*.request.json` for each validated terminal
outcome. Runs bind to the exact workflow and SHA; typed `not_dispatched` proves
that no run could have been created and retains its bounded reason. A marker
without validated terminal evidence means `unknown`, not no-spend. A partial
response retains the known outcomes independently of omitted or unknown siblings.

Repeating the same attempt observes only its unresolved workflows via
`reconcile_runs`; it cannot dispatch. Both operations use the [same adapter
schema](configuration.md#vcs-ci-requests-exact-publication). An informational
`diagnostic` is labelled `external-untrusted`; a no-dispatch diagnostic is
retained for replay, while an unknown diagnostic is returned for the current
observation. Read-only listings and status polling do not reconcile outcomes.

### Exact receipt request state (read-only observation)

`CiRequests.exact_request_state(publication_id, sha)` reports the matching
local request state for one exact receipt without polling, dispatching, or
writing: `{"state", "request_ids", "truncated"}` with `not_requested`
(a validated seek index establishes no exact publication/SHA request),
`not_dispatched` (validated no-spend), `unresolved` (a dispatched request
that may still produce evidence, including a validated timeout-unknown),
`resolved` (validated runs), or `unknown` (invalid, incomplete, pending
reservation, or not safely establishable; never `not_requested`).
`request_ids` holds at most eight validated matching identities, newest
first. `truncated` marks identities omitted by the display count or a row-size
bound; `unknown` signals incomplete evidence. The lookup reads bounded
reservation and seek-retirement journals, one validated seek index, and bounded
dispatch/outcome/binding records per indexed entry (at most the configured
`CiRequestEvidence.record_limit` entries) using the configured policy. A
missing index, invalid entry, unreadable binding, stale index date, pending
or invalid reservation journal, invalid retirement journal, or retirement
naming this receipt reports `unknown` instead of inferring absence or remote
inactivity. A pending or invalid reservation journal, invalid retirement
journal, or retirement naming this receipt never reports `not_requested`. Any
corrupt or incomplete entry reports `unknown` even alongside a validated
`resolved` entry; mixed validated states report pending work first
(`unresolved` over `resolved` over `not_dispatched`). Trust is
`recorded-local-untrusted`; the helper is reusable for the future Stage-5
driver without wiring or cut-over. The lookup is read-only: no `daily()` scan,
adapter call, dispatch, lock, index creation/retirement, or remote inference.
Neither status absence, a green status nor elapsed time proves no-spend.

An explicit attempt N+1 requires every earlier exact attempt's durable
`not_dispatched` result for that workflow. Any run, unknown, missing, corrupt
or over-budget history refuses spend. Under the ledger lock Mizu checks for
existing markers and same-attempt overlaps using the bounded publication index
or a conservative scan; if that check cannot establish safety, no adapter
dispatch occurs. A later numbered attempt is therefore governed by that retry
gate, not by the presence of an old multi-workflow marker. The multi-workflow
reservation first writes one complete per-publication journal
(`seek/<publication>.reserve.json`) naming the exact batch and all workflows.
While it exists, another batch for that publication cannot reserve an
overlapping or unrelated workflow set. Per-workflow markers, index entries and
run-activity facts are written while the journal remains present. Process
termination or an I/O failure before commit leaves that intent and any partial
prefix for exact replay to complete; it does not make a partial marker look
like a provider dispatch. Once the complete set is ready, the writer removes
the journal and synchronizes its directory where supported immediately before
the adapter call. That removal is the durable point of no return: an exact
replay with complete markers and no journal only reconciles, never
redispatches. A corrupt, over-bound or ambiguous journal never authorizes
spend.

A resolved old multi-workflow record remains readable as a batch. Its exact
unresolved replay observes each original workflow through the original batch
`request_id` (repeated once per workflow, keyed by `(request_id, workflow,
attempt)`) via observation-only `reconcile_runs`; the adapter sees only the
old batch id and no dispatch occurs. Only after validating each answer against
that exact legacy marker does the writer materialize per-workflow singleton
proofs, each bound to the SHA-256 of the immutable legacy dispatch bytes (plus
any legacy outcome/resolution digests that existed when cut). The old marker is
never rewritten and the batch stays unresolved as an aggregate. Singleton reads
validate the binding on every access; a changed or deleted source refuses the
proof and any retry it would allow. Missing, unknown or corrupt results stay
unresolved. Only a workflow whose singleton proof is `not_dispatched` may be
retried, alone, at the next attempt; run, unknown, missing or corrupt siblings
are never resent.

A legacy singleton timeout-unknown remains unresolved. An exact provider answer
may settle it without rewriting history: a create-only `*.resolution.json`
sidecar carries `dispatch_digest`, `legacy_outcome_digest` (SHA-256 of the
canonical JSON records) and the validated `outcome`. Readers validate both
digests and the effective outcome against the original marker.

`possibly_duplicate_spend` records risk at dispatch time, not permission to
retry. Only validated no-spend outcomes for every earlier exact attempt clear
known risk, regardless of historical flags. Missing, unreadable, invalid or
over-budget history retains risk (`ci_requests.record_limit`, default 1000 prior
attempts). Later reconciliation never changes the risk recorded at dispatch.
Daily and per-run activity records expose workflow attempts as `unresolved`,
`not_dispatched` or `resolved`, dated by the original UTC dispatch day. A replay
or observation is not a new dispatch. Uncertainty never satisfies acceptance
or registers a covered wait without a validated run; a covered wait still
requires terminal check evidence for its entire check set.

A passing retained acceptance may emit `ci_passed`. The separate
[`ci_succeeded` / `ci_failed` held facts](kernel.md#held-snapshot-facts) are
terminal observations of a work item's check set, not acceptance evidence.

## Project policy

The operator may add this table to private `project.toml` (illustrative only;
replace the digests and review the complete coverage/environment declaration):

```toml
[ci_acceptance]
schema = 1
version = "reviewed-offline-v1"
repository = "example/project"
workflow = ".github/workflows/offline.yml"
workflow_digest = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
acceptance_scope = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

[[ci_acceptance.checks]]
check = "offline-linux"
commands = [0]
coverage = ["complete-offline-command-including-required-adapter-contracts"]
[ci_acceptance.checks.environment]
os = "linux"
python = "3.14.0"
image = "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
```

Omit the table to disable selection/ingestion. There is no implicit trusted
provider or default equivalence. The existing operator-configured `[vcs].command`
is the sole adapter authority; it must implement the protocol below. The policy
is not a workspace file and cannot be supplied by a model tool.

`acceptance_scope` is the SHA-256 of canonical JSON for the stable local
acceptance scope: full ordered `verify` scripts, execution fingerprint, observed
local environment (including dependencies) and pinned image. Exclude local
`cache_input` and `cache_input_empty`; they remain local producer provenance,
not CI identity. Code is bound separately by the exact snapshot and publication.
An operator can obtain it without a build using the installed host Python API:

```python
from mizu.config import load
from mizu.project import Project
from mizu.acceptance import scope
from mizu.fs import canonical, digest
project = Project(load(config_path), project_name, read_only=True)
bound = scope(project)
assert bound is not None
stable = {k: v for k, v in bound.items() if k not in ("cache_input", "cache_input_empty")}
print(digest(canonical(stable)))
```

As for local retained proof, this requires representable inputs: check reuse
explicitly enabled, no-network digest-pinned sandbox and fingerprintable mounts
and caches. A changed acceptance command, execution, environment, image or
dependency needs a newly reviewed scope declaration, not automatic equivalence.
Local cache mutation does not invalidate CI proof, and `allow_nonempty_cache`
does not govern CI producers. Unsafe or unbound current inputs still fail closed;
existing receipts and cache-bound declarations are not migrated. `version` is an
operator-owned revision label; the entire policy, not just that label, is bound
into the receipt's scope along with a digest of the configured VCS settings and
the exact Mizu snapshot ID.

This small contract supports **one workflow and one run attempt** per policy.
All required checks must be in that workflow; cross-workflow/run joins are not
supported. `workflow_digest` is SHA-256 of the authenticated workflow definition
bytes, not a display name. `checks` has 1–32 entries with unique exact check
names. `commands` is a nonempty, duplicate-free list of zero-based indices into
ordered project `verify`; their union must cover every command. Multiple checks
may cover the same command (for example, distinct OS coverage). `coverage` is a
nonempty unique list of operator-defined coverage obligations, not a generic
"green" label. `environment` is a nonempty exact string map of relevant execution
facts (OS/runtime/image/dependency/tool identities as appropriate). Each list/map
has at most 32 members; text fields are 1–1024 UTF-8 bytes without controls. The
whole policy is capped at 32 KiB. Unknown keys or incomplete mappings refuse.
The operator must justify why the declared coverage and environment establish
full equivalence to the pinned local scope; Mizu cannot discover that from names.

## Trusted VCS adapter protocol

The host CLI calls the existing bounded `vcs.invoke` transport with:

```json
{"op":"acceptance","repository":"example/project","workflow":".github/workflows/offline.yml","sha":"<published SHA>","run":"<immutable provider run ID>","attempt":1}
```

This operation is **not** in `vcs_read`; that tool stays read-only and cannot
retain proof. The request carries selectors only, never caller pass/receipt data.
The adapter must independently authenticate the configured provider/repository,
workflow definition, tested source, latest run attempt and every check/job ID.
It must retrieve complete provider records, not trust PR prose, status display
names, unauthenticated artifacts, or a self-reported pass file from tested code.
It must verify the actual executed scripts, coverage and environment through a
trusted workflow/runner provenance path. The response is exactly:

```json
{
  "schema":1,
  "repository":"example/project",
  "workflow":".github/workflows/offline.yml",
  "workflow_digest":"<64 lowercase hex>",
  "sha":"<40 or 64 lowercase hex>",
  "code_digest":"<exact Mizu whole-source digest>",
  "run":"<immutable provider run ID>", "attempt":1,
  "current_attempt":true, "complete":true,
  "checks":[{
    "check":"offline-linux", "check_id":"<immutable provider check/job ID>",
    "commands":[0],
    "coverage":["complete-offline-command-including-required-adapter-contracts"],
    "environment":{"os":"linux","python":"3.14.0","image":"sha256:<digest>"},
    "conclusion":"success"
  }]
}
```

All rows belong to the envelope's exact SHA/workflow/run/attempt; rows from
another attempt must never be combined. `complete` attests that provider paging
and scope observation are complete. `current_attempt` attests this is not a
superseded attempt **at ingestion**. Attempts are integers 1–2147483647. Check
names and IDs must each be unique. Every declared check must occur exactly once,
with exactly matching command indices, coverage and environment; no extra rows
or unknown fields are accepted. Failed/cancelled/skipped/neutral/pending results,
partial or unknown scope, stale attempts and green-status-only payloads refuse.

`code_digest` is the independently established digest of the actually tested
whole Mizu source capture, **not** a Git tree SHA or a public projection digest.
The adapter must refuse when it cannot establish that identity. In particular,
a publication's projection digest alone cannot establish the whole capture if
publication omitted files. The host separately resolves the exact immutable
publication receipt and matches both whole-source digest and published SHA;
it never substitutes a later branch head or changes external receipt identity.
No shipped adapter is presumed to meet this contract merely by supporting status.

Transport bounds remain `[vcs].max_bytes` and `timeout_seconds`, including
combined stdout/stderr. The durable receipt remains within the existing 1 MiB
acceptance cap. Unsupported op, provider/authentication failure, timeout,
cancellation or malformed/oversized response yields no authoritative receipt.
There is no automatic retry or remote CI dispatch.

## Retention and completion

After review and with an existing exact publication receipt, the operator runs:

```sh
mizu ci-acceptance PROJECT --snapshot SNAPSHOT_ID \
  --publication-id PUBLICATION_ID --run RUN_ID --attempt 1
```

This queries only the configured adapter and returns `receipt_id`. Only host
code normalizes and mints schema-2 proof. Schema-1 local receipts and old work-item
records remain readable and local selection behavior is unchanged. CI receipts
use the same immutable content-addressed objects and first-writer scope indexes,
object-before-index ordering, no-follow bounded reads, audit/backup/recovery and
idempotent replay. Repeating an already indexed exact selector returns the same
ID without querying the provider; a different publication/run/attempt cannot
replace it. Interrupted object-before-index writes can be recovered using the
existing acceptance recovery. Concurrent conflicting retention refuses rather
than silently returning another request's evidence.

Selection checks policy, adapter, local scope and snapshot ID without provider
I/O or writes. Local retained proof takes precedence. Local timeout, cancellation,
failed or incomplete verification records, including an embedded failed snapshot
result, remain unchanged and are never relabeled as passing. They do not veto a
separate CI producer: CI can be selected only through its own retained receipt for
the exact snapshot/publication and only when the configured full command,
coverage and environment policy, authenticated run/attempt, complete check set
and successful conclusions all validate. Local and CI outcomes remain separate
evidence; Mizu does not edit, delete or turn local failures green, and it does not
infer CI success from them. Retention is not a promise that the provider will
never rerun that SHA later.

The immutable snapshot's `verification` is never rewritten. Its separately
projected `effective_verification` can name the exact retained CI receipt. The
normal WorkItems doing-to-doing delivery binding must precede completion, with
unchanged accepted scope and exact retained published snapshot/tree. Completion
pins the exact receipt ID and acceptance-scope digest and validates its snapshot
ID and publication binding. Policy removal/change prevents new CI selection but
does not rewrite or invalidate historical completion records. It does not accept
model-supplied receipt bodies, infer implementation completion, or close anything
automatically. The CLI does not grant current-workspace acceptance or allow a
writer `finish(done)` without its normal verification authority.


## Installer does not consume CI acceptance

CI acceptance produces retained completion evidence for operator and role
workflow decisions. `scripts/install.py` no longer reads, selects or records
it: staging copies exactly the tree it is given, checks only installation-owned
state (staged manifest equality, pinned locks, adapter contract/version
checks), and verifies an existing release by manifest and locks. There is no
`--reuse-ci-checks` option, no CI receipt identifier or provenance in
`installation.json`, and no installer claim that CI checks ran locally. The
offline suite remains a separate command, `python3 scripts/check.py`, and a CI
acceptance receipt never replaces or waives it. `./scripts/test-install.sh`
takes no arguments.

Retained receipts, scope indices and the trust and freshness bounds above
still apply to the acceptance record itself; they are simply not an installer
input.
