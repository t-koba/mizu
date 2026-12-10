# Development instructions

This file guides contributors working on Mizu itself; it does not grant an
executing role extra permissions. Preserve mechanism/policy separation as an
architectural principle, not merely an implementation detail. Mechanism provides
capability without prescribing behavior. Keep mechanism minimal (KISS): do not
add code to enforce behavior, heuristics, or decisions that belong in operator
policy. When considering a restriction, ask: *does this provide a capability, or
enforce a behavior?* Never burden mechanism with unnecessary constraints.
Mizu is an operating system for model roles: the kernel is specified in
`docs/kernel.md` and the move to it in `docs/os-migration.md`. Kernel code names
no role, record kind, state, event, branch or workflow; those are deployment
configuration (the example userland lives in `examples/`). New work extends a
kernel part or the example userland, never a workflow inside the kernel. As a
contributor, do not add automatic deployment, secret access, host command
execution, or model-specific defaults.

Run the offline checks and add focused regression tests. Keep test-only drivers
out of production configuration. Do not change a failing test into a passing
claim by weakening a safety invariant. Distinguish fake-RPC tests from actual Pi
integration, argv mocks from actual rootless isolation, and request count from
money. Never include private environment paths or user data in public fixtures.

For new interfaces document schema, bounds, trust, retry/cancellation, evidence
and failure behavior. New policy is Markdown/TOML; new mechanism belongs behind
explicit grants. Work in the current development source; do not stage, promote,
or deploy a release from a contributor change.

The product's own `vcs_publish` and `vcs_dispose` merge paths require an
accepted `GO <branch>` approval bound to the exact code digest (see
`docs/configuration.md`). These product operations are distinct from the host's
external publisher: contributor commits and reviewer-approved snapshots do not
call them, and the host moves approved snapshots to `ci_branch` under its own
rules. Within the product, reviewer approval alone publishes nothing; the
product's `vcs_publish`/`vcs_dispose` paths remain subject to their configured
grants and exact-digest GO gate.

Operator tasks — deployment, credentials, scheduling, promotion — are out of
scope for this file. See `docs/setup.md`, `docs/operations.md`,
`docs/releasing.md`, and `docs/security.md`.
