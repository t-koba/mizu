"""Operator-only CI proof ingestion; never accepts caller-supplied verdicts.

One configured workflow/run/attempt supplies all declared coverage. The trusted
adapter authenticates provider facts; this module checks their exact scope.
"""
from __future__ import annotations

from contextlib import contextmanager

from mizu.errors import ConfigError, Denied
from mizu.fs import canonical, digest, is_digest
from .vcs import SHA

RECEIPT_SCHEMA = 2


def _text(value):
    try:
        return (isinstance(value, str) and 0 < len(value.encode('utf-8')) <= 1024
                and not any(ord(c) < 32 or ord(c) == 127 for c in value))
    except UnicodeError:
        return False


def policy(value, commands):
    """Validate an explicit, versioned operator declaration, not infer equivalence."""
    if (not isinstance(commands, (list, tuple)) or not 1 <= len(commands) <= 32
            or not isinstance(value, dict)
            or set(value) != {'schema', 'version', 'repository', 'workflow', 'workflow_digest', 'acceptance_scope', 'checks'}
            or type(value['schema']) is not int or value['schema'] != 1
            or any(not _text(value[k]) for k in ('version', 'repository', 'workflow'))
            or not is_digest(value['workflow_digest']) or not is_digest(value['acceptance_scope'])
            or not isinstance(value['checks'], list) or not 1 <= len(value['checks']) <= 32):
        raise Denied('Invalid CI equivalence policy')
    names, covered = set(), set()
    for row in value['checks']:
        if (not isinstance(row, dict) or set(row) != {'check', 'commands', 'coverage', 'environment'}
                or not _text(row['check']) or row['check'] in names
                or not isinstance(row['commands'], list) or not 1 <= len(row['commands']) <= 32
                or any(type(i) is not int or not 0 <= i < len(commands) for i in row['commands'])
                or len(set(row['commands'])) != len(row['commands'])
                or not isinstance(row['coverage'], list) or not 1 <= len(row['coverage']) <= 32
                or any(not _text(c) for c in row['coverage'])
                or len(set(row['coverage'])) != len(row['coverage'])
                or not isinstance(row['environment'], dict) or not 1 <= len(row['environment']) <= 32
                or any(not _text(k) or not _text(v) for k, v in row['environment'].items())):
            raise Denied('Invalid CI check equivalence')
        names.add(row['check'])
        covered.update(row['commands'])
    if not commands or covered != set(range(len(commands))) or len(canonical(value)) > 32768:
        raise Denied('CI equivalence must cover the complete acceptance scope within 32 KiB')
    return value


def configured(settings, commands):
    value = settings.get('ci_acceptance')
    if value is not None:
        try:
            policy(value, commands)
        except (Denied, UnicodeError) as exc:
            raise ConfigError('Invalid project.ci_acceptance policy') from exc
    return value


def validate_scope(value):
    """A CI proof extends the exact local scope, never cache provenance."""
    from mizu.acceptance import local_scope, scope_digest
    if not isinstance(value, dict) or 'ci' not in value:
        raise Denied('Missing CI acceptance scope')
    ci = value['ci']
    if (not isinstance(ci, dict) or set(ci) != {'policy', 'adapter', 'snapshot_id'}
            or not is_digest(ci['adapter']) or not is_digest(ci['snapshot_id'])):
        raise Denied('Invalid CI scope binding')
    spec = policy(ci['policy'], value.get('commands', []))
    local = {k: v for k, v in value.items() if k != 'ci'}
    if 'cache_input' in local or spec['acceptance_scope'] != local_scope(local):
        raise Denied('CI policy acceptance scope mismatch')
    scope_digest(value)


def _representable(snapshot):
    return is_digest(snapshot.get('id')) and not snapshot.get('skipped') and not snapshot.get('reserved')


def bound(project, snapshot, local):
    """Cache-independent CI identity; no adapter I/O or evidence writes."""
    value = configured(project.settings, project.verify)
    if value is None or local is None or not project.config.vcs.get('command'):
        return None
    # CI is an independent producer: local timeout/failure evidence remains
    # untouched, but does not veto a complete receipt for this exact scope.
    if not _representable(snapshot):
        return None
    from mizu.acceptance import local_scope, scope_digest
    # Validate provenance before excluding it; cache safety is still required.
    identity = local_scope(local)
    if 'cache_input' in local:
        local = {k: v for k, v in local.items() if k not in ('cache_input', 'cache_input_empty')}
        identity = digest(canonical(local))
    if value['acceptance_scope'] != identity:
        return None
    scope = {**local, 'ci': {'policy': value, 'adapter': digest(canonical(project.config.vcs)),
                             'snapshot_id': snapshot['id']}}
    scope_digest(scope)
    return scope


def validate(value, *, mint=False):
    """Validate provider facts; normalize enumeration order only at ingestion."""
    if (set(value) != {'schema', 'code_digest', 'scope', 'publication_id', 'passed', 'evidence'}
            or value.get('passed') is not True or not is_digest(value.get('code_digest'))
            or not is_digest(value.get('publication_id'))):
        raise Denied('Invalid CI acceptance receipt')
    validate_scope(value['scope'])
    ci = value['scope']['ci']
    spec, evidence = ci['policy'], value['evidence']
    if (not isinstance(evidence, dict) or set(evidence) != {
            'schema', 'repository', 'workflow', 'workflow_digest', 'sha', 'code_digest',
            'run', 'attempt', 'current_attempt', 'complete', 'checks'}
            or type(evidence['schema']) is not int or evidence['schema'] != 1
            or any(evidence[k] != spec[k] for k in ('repository', 'workflow', 'workflow_digest'))
            or evidence['code_digest'] != value['code_digest']
            or not isinstance(evidence['sha'], str)
            or not SHA.fullmatch(evidence['sha'])
            or not _text(evidence['run']) or type(evidence['attempt']) is not int or evidence['attempt'] < 1
            or evidence['attempt'] > 2147483647
            or evidence['complete'] is not True or evidence['current_attempt'] is not True
            or not isinstance(evidence['checks'], list)
            or len(evidence['checks']) != len(spec['checks'])):
        raise Denied('Incomplete or mismatched CI provenance')
    expected = {r['check']: r for r in spec['checks']}
    seen, ids = set(), set()
    for row in evidence['checks']:
        if (not isinstance(row, dict) or set(row) != {
                'check', 'check_id', 'commands', 'coverage', 'environment', 'conclusion'}
                or not _text(row['check']) or row['check'] not in expected or row['check'] in seen
                or not _text(row['check_id']) or row['check_id'] in ids
                or row['conclusion'] != 'success'
                or canonical({k: v for k, v in row.items() if k not in ('check_id', 'conclusion')})
                   != canonical(expected[row['check']])):
            raise Denied('CI coverage is not one-to-one successful equivalence')
        seen.add(row['check'])
        ids.add(row['check_id'])
    if mint:
        evidence['checks'] = sorted(evidence['checks'], key=lambda row: row['check'])


def _publication(root, publication_id, code, snapshot_id):
    from mizu_development.publication import Publication
    record = Publication.read_receipt(root, publication_id)
    if record['code_digest'] != code or record.get('snapshot_id', snapshot_id) != snapshot_id:
        raise Denied('CI publication source or snapshot mismatch')
    return record


def publication_pins(root, limit):
    """Charge every CI object, indexed or not."""
    from mizu import acceptance
    from . import project_config
    for _, value in acceptance._objects(root, acceptance._OBJECTS, limit,
                                        deployment=project_config):
        yield value['publication_id']


def publication_matches(root, value):
    record = _publication(root, value['publication_id'], value['code_digest'],
                          value['scope']['ci']['snapshot_id'])
    if record['published_sha'] != value['evidence']['sha']:
        raise Denied('CI proof does not match the immutable publication')


@contextmanager
def _selection(project, snapshot_id):
    """Keep the current input scope stable through reuse or ingestion."""
    from mizu import acceptance
    from mizu.check_jobs import cache_guard
    snapshot = project.snapshots.get(snapshot_id)
    if not _representable(snapshot) or snapshot_id not in project.snapshots._history_ids():
        raise Denied('CI acceptance requires an exact representable published snapshot')
    with cache_guard(project, blocking=False):
        scope = bound(project, snapshot, acceptance._current_scope(project))
        if scope is None:
            raise Denied('CI acceptance is disabled or the current scope is ineligible')
        code = snapshot['code_digest']
        yield code, scope, acceptance.lookup(project.root, code, scope,
                                             deployment=project.config.deployment)


def selected(project, snapshot_id):
    """Read only schema-2 proof for an exact published snapshot/current scope.

    Missing, disabled or stale evidence refuses; never fall back to local proof,
    ingest/repair evidence, or query the adapter. Provider freshness is known
    only at ingestion, not rechecked here. Returns (receipt_id, receipt).
    """
    with _selection(project, snapshot_id) as (_, _, match):
        if match is None:
            raise Denied('No retained CI acceptance for this snapshot and current scope')
        return match


def retain(project, *, snapshot_id, publication_id, run, attempt):
    """Host CLI only. Identity selectors are not proof; query the trusted adapter.

    No build/CI dispatch or retries. Cache guard precedes acceptance.lock, just
    as for local producers. A retry first resolves the exact immutable index.
    """
    from mizu import acceptance
    from mizu_development import vcs
    from mizu_development import author_notices
    if not _text(run) or type(attempt) is not int or not 1 <= attempt <= 2147483647:
        raise Denied('Invalid CI run/attempt selector')
    with _selection(project, snapshot_id) as (code, scope, match):
        if match is not None:
            receipt_id, existing = match
            if (existing['publication_id'] != publication_id or existing['evidence']['run'] != run
                    or existing['evidence']['attempt'] != attempt):
                raise Denied('CI acceptance already pinned to a different publication/run/attempt')
            return {'receipt_id': receipt_id}
        publication = _publication(project.root, publication_id, code, snapshot_id)
        spec = scope['ci']['policy']
        # Deliberately not a vcs_read op: read tools never mint retained authority.
        evidence = vcs.invoke(project.config.vcs, {
            'op': 'acceptance', 'repository': spec['repository'], 'workflow': spec['workflow'],
            'sha': publication['published_sha'], 'run': run, 'attempt': attempt})
        if evidence.get('run') != run or evidence.get('attempt') != attempt:
            raise Denied('CI run/attempt selector mismatch')
        value = {'schema': RECEIPT_SCHEMA, 'code_digest': code, 'scope': scope,
                 'publication_id': publication_id, 'passed': True, 'evidence': evidence}
        receipt_id = acceptance._retain(project.root, value, imported=True,
                                        deployment=project.config.deployment)
        if receipt_id != digest(canonical(value)):
            raise Denied('Concurrent CI acceptance pinned different evidence')
        # Only a newly retained passing receipt wakes the snapshot's author;
        # rejected proofs, failures and replayed selectors never reach here.
        retained = project.snapshots.get(snapshot_id)
        author_notices.emit_snapshot_fact(project, retained, 'ci_passed', receipt_id)
        return {'receipt_id': receipt_id}
