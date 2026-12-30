# Public repository and release procedure

The source distribution is repository-ready; it does not create a remote or
publish anything automatically. Validate locally before creating the GitHub
repository. Keep private configuration, projects, sessions, reports, backups,
validation containing code and credentials outside the repository.

## Before the first public release

1. Run offline checks and the standalone installation smoke. Review security
   boundaries and the deployment-specific integration/soak evidence.
2. In a network-enabled environment run `scripts/lock-pi.sh`. Review and commit
   `adapters/pi/package-lock.json` and `adapters/pi-durable/package-lock.json`. Do not fabricate registry integrity hashes.
   Reinstall both adapters with `npm ci` under the supported Node version and repeat Pi smoke.
3. Review dependency licenses, advisories and the complete dependency tree.
   `npm --prefix adapters/pi ls --all --json` and
   `npm --prefix adapters/pi-durable ls --all --json` can record the installed
   trees; each package-lock plus its tree is inventory, not automatically a
   complete SBOM.
4. Scan staged files for keys, internal paths, hostnames, project data and
   copyrighted/private code. Review `.gitignore`, but do not trust it as DLP.
   Inspect `git diff --cached` before the first push.
5. Set repository description, enable private vulnerability reporting,
   branch protection, required CI and review rules. Add a security contact via
   the repository's supported private reporting channel, not a placeholder email.
6. Create a version tag only after recording precisely
   which integration tests ran. Initial version 0.1.0 must not imply production
   certification or an established support SLA.

Example local initialization, intentionally without a remote address:

```sh
git init --initial-branch=main
git add .
git status --short
git diff --cached --stat
# Review all staged content and lock before committing or adding a remote.
git commit -m 'Initial commit'
```

The workflow pins third-party action commit SHAs, grants `contents: read`, avoids
`pull_request_target`, and does not use provider secrets. Dependabot proposes
updates; it does not auto-merge or change the deployed runtime. Action SHA pins
and engine dependency locks should be refreshed through reviewed changes, not
silently replaced by `latest`.

For Pi package updates, Dependabot's npm entry covers both adapters but
explicitly ignores `@earendil-works/*`: its per-dependency grouping cannot satisfy
the lockstep invariant, and a partial update would fail the lockstep gate. Those
packages therefore are not release-detection signals from Dependabot. Configure
the Pi release Atom feed `https://github.com/earendil-works/pi/releases.atom` in
`[web].feeds` (with `github.com` allowed under `[web].hosts`). The configured
searcher consults it through `mizu_search`; search results are external-untrusted
inputs
that reach the writer as queue messages, not adoption decisions. There is no
Pi-specific release-check command or automatic package update. Use
`docs/upstream.md` to confirm the currently adopted version. Every new stable
release enters lockstep adoption review on its own, whether or not its changelog
fixes a Mizu-known defect: a stable patch with no matching known defect still
follows the review path below, so "no defect it fixes" is never a reason to skip
review. Only a blocking regression reproduced in that review justifies staying
pinned; record the regression and its reproduction in the decision to remain on
the current version. An unreproduced suspicion is not a hold, and a pin without
a recorded regression does not satisfy this procedure. The live release feed and
the currently adopted version are operator-owned policy tied by evidence to the
configured `[web].feeds` entry and `docs/upstream.md`; do not duplicate that
policy in harness code or add an automatic updater. When considering a
newer stable Pi release, review the package-specific changelogs, move every Pi
package in both adapters to that same version, regenerate both lockfiles with
the configured offline materializer, install from the approved offline npm
cache, and run the Pi SDK gate plus the full check. Make this lockstep adoption
one reviewed commit; do not claim that Dependabot produces a single
release-wide PR.

### Pi durable database migration and rollback

`@earendil-works/pi-durable` 1.4.0 automatically migrates a SQLite database to
schema version 2 when it is first opened; 1.5.0 and 1.6.0 keep that schema floor.
A database migrated by 1.4.0 cannot be opened by 1.3.0 or earlier. Separately,
1.5.0 stores `pi.live` at version 3 and `pi.tool` at version 3; 1.6.0 advances
`pi.tool` to version 4 and `pi.generation` to version 3. An older Harness treats
these newer tasks as `task_too_old`, and one older than 1.6.0 treats a sleep
without `until` as due. A store written by 1.5.0 or 1.6.0 is therefore
forward-only: do not roll back the runtime without restoring a pre-migration
backup.

Before installing 1.4.0, 1.5.0 or 1.6.0 on a deployment with existing durable SQLite
stores, quiesce the affected project and every process that can hold its durable
store open, then use the deployment's existing SQLite-consistent release backup
for `<data_dir>/durable/`. Keep that pre-migration backup through the rollback
window. If a rollback is needed, stop the newer runtime and restore the
pre-migration database backup before starting the older one; downgrading package
files alone cannot reverse schema version 2 or the newer stored `pi.live`,
`pi.tool` / `pi.generation` versions. Use the existing deployment backup/restore
process, not a raw copy of a live SQLite file. `mizu backup PROJECT` archives
project data and does not include the global `<data_dir>/durable/` stores, so it
is not this backup.

The Mizu adapter keeps `store_compat` unchanged so 1.5.0 and 1.6.0 continue the
existing conversation through their forward migration. That identity choice does
not make a migrated database usable by an earlier Harness. Mizu does not perform
the live migration or create a durable-store backup automatically.

## Build distribution

```sh
python3 scripts/package.py --output dist
# Strict public-release mode requires both reviewed locks:
python3 scripts/package.py --output dist --release
```

The archive includes source, tests, policies, docs and metadata, not npm binaries,
private state, caches or a vendored Node runtime. Files have a SHA256 manifest.
`DISTRIBUTION.json`/`MANIFEST.sha256` exist only inside built archives;
do not check them into the source tree. Tar/gzip and zip timestamps and permissions are deterministic; an optional
`SOURCE_DATE_EPOCH` changes the timestamp. SHA256 checks integrity, not publisher
identity. Sign tags/artifacts through the maintainer's chosen release process if
publisher authentication is required. The build also writes `dist/SHA256SUMS`
(checksums of the archives themselves); `dist/` is local build output, not source.

An offline source archive can be generated without dependency locks, but it is
labelled accordingly. `--release` refuses that state. `--release` requires both
adapter locks, and both locks are included with their digests in `DISTRIBUTION.json`. The initial generated
source bundle is useful for inspection and real-machine validation; it is not a
claim of byte-reproducible transitive npm resolution.

## Current formats and dependency changes

Version lives in `src/mizu/__init__.py` and product metadata. Mizu-owned
durable data has one current format: the runtime refuses earlier forms and does
not convert them. Complete any required stored-data conversion with an external
tool while the project is stopped, before starting the new runtime. Document the
exact current form and its refusal boundary in [operations](operations.md); do
not ship earlier-format readers or converters in Mizu.

The publication pending journal is now the checksummed record at
`evidence/publication-keys/create-pending.json`. Before switching a project to
a release with this format, stop its writers and ensure that file is absent.
If it remains, restart the installed release that wrote it and use that
release's normal receipt replay/recovery; for an interrupted branch re-exposure,
run `mizu publication complete-lines PROJECT --repository REPOSITORY --apply`.
Stop the old release again and verify from the project root that
`evidence/publication-keys/create-pending.json` is absent. The path is relative
to the project root; a portable check is:

```sh
python -c "from pathlib import Path; assert not Path('evidence/publication-keys/create-pending.json').exists()"
```

Do not delete or rewrite a pending journal by hand. The new runtime accepts
only the checksummed record and refuses an earlier bare-ID journal with the
file path in its error. If the installed release cannot recover it, keep the
old release in place and preserve the evidence for offline repair.

Activation removes the replaced managed release after successful pointer and
launcher updates. Keep its source bundle and the pre-conversion archives for rollback;
see [upgrade and rollback](operations.md#バージョン更新とロールバック).

Model profiles do not change the product version. Changing the Pi dependency
requires tagged API review, refreshed lock, installed-package validation, live
probe and release notes. See `docs/extensions.md`.

Distribution inventory is shared by installer and packager through src/mizu/distribution.py. Only config/config.example.toml is public configuration. Installation receipts record only installation-owned state (source digest, mode, adapter versions and locks); individual Python, Node, JavaScript and shell check results are not recorded by the installer and remain in the separate offline suite report. Candidate-copy manifests must match staged contents before promotion. Windows link fallback retains a recovery link; fallback replacement has a gap and is not atomic. See completion-contracts.md for current data requirements.
