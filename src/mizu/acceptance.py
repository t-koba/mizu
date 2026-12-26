"""Retained acceptance evidence, not current-workspace acceptance or delivery.

Objects and first-writer indexes are immutable. An index selects one exact
receipt, never a mutable latest verdict. No command output is retained here.
Local producers and the operator-only trusted CI importer supply bound results.
"""
from __future__ import annotations

import json
import os
import re
import stat
from pathlib import Path

from .config import MAX_CHECK_INPUT_BOUND
from .errors import Denied, LimitExceeded
from .check_job_index import entry_key
from .fs import atomic_write, canonical, digest, is_digest, loads_finite, lock, safe_read, sync_dir

MAX_BYTES = 1048576
#: Request sequences fit SQLite's signed 64-bit integer storage domain.
MAX_CHECK_REQUEST_SEQUENCE = (1 << 63) - 1
# Reserve half the receipt envelope for scope; full receipts still use MAX_BYTES.
MAX_ACCEPTANCE_SCOPE_BYTES = MAX_BYTES // 2
MAX_INVALID_PRODUCER_DIAGNOSTIC_ENTRIES = 32
#: One bounded cache diagnostic for each input/output capture phase.
MAX_CACHE_DIAGNOSTIC_ENTRIES = 2
_BASE = 'evidence/acceptance'
# CI inventory includes unindexed objects but never scans local receipts.
_OBJECTS = f'{_BASE}/objects'
_LOCAL = f'{_BASE}/local'


# Only safely read cache content can cross this boundary. Store/path failures
# and durable proof validation deliberately remain ordinary Denied/OSError.
class InvalidProducer(Denied):
    CODES = frozenset({'job_json', 'job_schema', 'job_scope',
                      'job_integrity', 'result_json', 'result_integrity',
                      'job_file_bytes', 'result_file_bytes', 'job_subscription'})

    def __init__(self, job_id, code):
        if not is_digest(job_id) or code not in self.CODES:
            raise Denied('Invalid producer diagnostic')
        self.job_id, self.code = job_id, code
        super().__init__(f'Invalid acceptance producer {job_id}: {code}')


def producer_diagnostics(invalid):
    """Bound the public view, not the internal exclusion/deduplication set."""
    if not invalid:
        return {}
    entries = []
    for key in sorted(invalid, key=str)[:MAX_INVALID_PRODUCER_DIAGNOSTIC_ENTRIES]:
        identity = {'entry_digest': key[1]} if isinstance(key, tuple) else {'job_id': key}
        entries.append({**identity, 'code': invalid[key]})
    return {'invalid_producers': {'entries': entries, 'total': len(invalid),
                                  'omitted': len(invalid) - len(entries),
                                  'coverage_complete': False}}


def _producer_read(project, job_id, name):
    # safe_read failures are NOT content failures. In particular, never catch
    # Denied here: it includes unsafe links, changing files and shared paths.
    raw = safe_read(project.root, f'check-jobs/{job_id}/{name}.json', project.config.limits.file_bytes)
    try:
        return loads_finite(raw)
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise InvalidProducer(job_id, name + '_json') from exc


def valid_cache_diagnostics(diagnostics):
    """Accept only bounded, redacted cache diagnostics from retained jobs/results."""
    reasons = ('unstable', 'entry_limit', 'byte_limit', 'unsafe_entry',
               'unsafe_or_unreadable', 'reset_failed')
    return (isinstance(diagnostics, list) and len(diagnostics) <= MAX_CACHE_DIAGNOSTIC_ENTRIES
            and all(isinstance(item, dict) and not set(item) - {'phase', 'reason', 'path'}
                    and item.get('phase') in ('input', 'output')
                    and item.get('reason') in reasons
                    and ('path' not in item or isinstance(item['path'], str)
                         and len(item['path']) <= 256
                         and re.fullmatch(r'[A-Za-z0-9_. /-]+', item['path'])
                         and all(part not in ('', '.', '..') for part in item['path'].split('/')))
                    for item in diagnostics))


def valid_environment_bounds(bounds):
    return (isinstance(bounds, dict) and set(bounds) == {'files', 'bytes'}
            and all(type(value) is int and 1 <= value <= MAX_CHECK_INPUT_BOUND
                    for value in bounds.values()))


def validate_request(job):
    """Validate retained identity on both indexed and direct reads."""
    cached = 'cache_request' in job
    if cached or 'request_sequence' in job:
        sequence = job.get('request_sequence')
        request = job.get('cache_request')
        if (job.get('kind') != 'verify' or not is_digest(request)
                or type(sequence) is not int or not 0 <= sequence <= MAX_CHECK_REQUEST_SEQUENCE
                or job['id'] != digest(canonical({'cache_request': request, 'sequence': sequence}))):
            raise InvalidProducer(job['id'], 'job_schema')
    if any((cached or key in job) and type(job.get(key)) is not bool
           for key in ('fresh', 'inputs_bound_required')):
        raise InvalidProducer(job['id'], 'job_schema')
    if ((cached or job.get('environment') is not None or 'environment_bounds' in job)
            and not valid_environment_bounds(job.get('environment_bounds'))):
        raise InvalidProducer(job['id'], 'job_schema')


def read_job(project, job_id):
    if not is_digest(job_id):
        raise Denied('Invalid acceptance job ID')
    job = _producer_read(project, job_id, 'job')
    # Validate every field consumed by sorting, filtering, summaries and the
    # one-hop subscription overlay.
    strings = ('role', 'run', 'kind', 'status', 'created_at', 'finished_at', 'error',
               'purpose')
    identities = ('code_digest', 'execution', 'environment', 'cache_input', 'shared_key',
                  'shared_job', 'replaced_by', 'acceptance_receipt_id', 'cache_request')
    flags = ('acknowledged', 'detached', 'passed', 'cache_input_empty')
    if (not isinstance(job, dict) or job.get('id') != job_id
            or any(k in job and not isinstance(job[k], str) for k in strings)
            or any(k in job and job[k] is not None and not is_digest(job[k]) for k in identities)
            or any(k in job and type(job[k]) is not bool for k in flags)
            or not isinstance(job.get('commands', []), list)
            or len(job.get('commands', [])) > 32
            or any(not isinstance(c, str) for c in job.get('commands', []))):
        raise InvalidProducer(job_id, 'job_schema')
    if ('cache_input_empty' in job
            and (job.get('kind') != 'verify' or not is_digest(job.get('cache_input')))):
        raise InvalidProducer(job_id, 'job_schema')
    validate_request(job)
    if not valid_cache_diagnostics(job.get('cache_diagnostics', [])):
        raise InvalidProducer(job_id, 'job_schema')
    if ('cache_binding_pending' in job
            and (type(job['cache_binding_pending']) is not int or job['cache_binding_pending'] != 1 or not is_digest(job.get('cache_request')) or job.get('kind') != 'verify'
                 or not project.config.sandbox.check_cache_paths
                 or 'cache_input' in job or 'cache_input_empty' in job
                 or 'shared_key' in job or job.get('shared_job')
                 or job.get('acceptance_scope') is not None or job.get('acceptance_receipt_id') is not None
                 or job.get('status') not in ('queued', 'refused', 'cancelled', 'interrupted'))):
        raise InvalidProducer(job_id, 'job_schema')
    if 'cache_request' in job and not project.config.sandbox.check_cache_paths:
        raise InvalidProducer(job_id, 'job_schema')
    scratch = job.get('scratch_paths', [])
    if (not isinstance(scratch, list) or len(scratch) > 32
            or any(not isinstance(name, str) or len(name) > 255
                   or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]*', name) for name in scratch)
            or len(set(scratch)) != len(scratch)
            or scratch and (job.get('kind') != 'experiment' or job.get('shared_job')
                            or job.get('shared_key') is not None or job.get('acceptance_scope') is not None)):
        raise InvalidProducer(job_id, 'job_schema')
    try:
        canonical(job)  # Reject non-finite numbers and unencodable JSON strings.
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise InvalidProducer(job_id, 'job_schema') from exc
    return job


def _inspect_evidence(project, job):
    """Shared pure inspection for discovery/retention; never mint or repair proof."""
    job_id = job['id']
    bound = job.get('acceptance_scope')
    if bound is None:
        return None, None
    if (not isinstance(bound, dict) or job.get('shared_job') or job.get('kind') != 'verify'
            or job.get('status') != 'completed' or job.get('passed') is not True
            or _present(project.root, f'check-jobs/{job_id}/cancel.json')
            or any(bound.get(k) != job.get(k) for k in ('commands', 'execution', 'environment', 'cache_input', 'cache_input_empty'))):
        raise InvalidProducer(job_id, 'job_integrity')
    try:
        local_scope(bound)
    except (Denied, ValueError, UnicodeError) as exc:
        raise InvalidProducer(job_id, 'job_scope') from exc
    existing = job.get('acceptance_receipt_id')
    if existing is not None:
        receipt = get(project.root, existing)  # Durable-store corruption stays fatal.
        if receipt['code_digest'] != job.get('code_digest') or receipt['scope'] != bound:
            raise InvalidProducer(job_id, 'job_integrity')
        return existing, None
    try:
        record = _producer_read(project, job_id, 'result')
    except LimitExceeded as exc:
        raise InvalidProducer(job_id, 'result_file_bytes') from exc
    try:
        value = normalize(record, bound, producer={'kind': 'check_verify', 'id': job_id, 'run': job.get('run')})
    except (Denied, ValueError, UnicodeError) as exc:
        raise InvalidProducer(job_id, 'result_integrity') from exc
    if record.get('code_digest') != job.get('code_digest'):
        raise InvalidProducer(job_id, 'result_integrity')
    return None, value


def _jobs(project, *, locked=False):
    return project.ledger.read('check_jobs', locked=locked)


def discover(project, *, ids=None):
    """One consistent read of the job index with complete internal exclusions.

    Records and their retained evidence were validated when the index was
    written or built; an invalid record is excluded and reported by code.
    Raw records are retained so overlays remain exactly one hop. With ``ids``,
    only those jobs and the originals they overlay are read; the projection is
    identical. No retention, acknowledgement, proof creation or producer writes
    occur here.
    """
    jobs, invalid = {}, {}
    wanted = None if ids is None else list(dict.fromkeys(ids))
    with _jobs(project) as db:
        def read_wanted(names):
            if not names:
                return
            marks = ", ".join("?" * len(names))
            for job_id, valid, code, raw in db.execute(
                    f'SELECT id, valid, code, job FROM check_jobs WHERE id IN ({marks})',
                    tuple(names)):
                if not valid:
                    invalid[('entry', entry_key(job_id)) if code == 'non_producer_entry' else job_id] = code
                else:
                    jobs[job_id] = json.loads(raw)
        if wanted is None:
            for job_id, valid, code, raw in db.execute('SELECT id, valid, code, job FROM check_jobs'):
                if not valid:
                    invalid[('entry', entry_key(job_id)) if code == 'non_producer_entry' else job_id] = code
                else:
                    jobs[job_id] = json.loads(raw)
        else:
            read_wanted(wanted)
            originals = [job['shared_job'] for job in jobs.values()
                         if job.get('shared_job') and job['shared_job'] not in jobs]
            read_wanted(list(dict.fromkeys(originals)))
    projected = {}
    for job_id, raw in jobs.items():
        job = dict(raw)
        if job.get('shared_job') and not job.get('detached'):
            original = jobs.get(job['shared_job'])
            if original is None:
                invalid[job_id] = 'job_subscription'
                continue
            for key in ('status', 'passed', 'error', 'finished_at', 'cache_input', 'cache_input_empty', 'shared_key', 'cache_diagnostics'):
                if key in original:
                    job[key] = original[key]
        elif job.get('detached'):
            job.update(status='cancelled', passed=False)
        projected[job_id] = job
    return projected, invalid


def _directory(root, relative):
    # Managed directories are never aliases. Reads additionally pin components
    # with safe_read. Writers are serialized by acceptance.lock.
    path = root
    for part in Path(relative).parts:
        path = path / part
        try:
            path.mkdir()
        except FileExistsError:
            pass
        else:
            sync_dir(path.parent)
        if not stat.S_ISDIR(path.lstat().st_mode) or path.is_symlink():
            raise Denied('Unsafe acceptance evidence directory')
    return path


def _present(root, relative):
    path = root
    parts = Path(relative).parts
    for index, part in enumerate(parts):
        path = path / part
        try:
            info = path.lstat()
        except FileNotFoundError:
            return False
        if stat.S_ISLNK(info.st_mode) or (index < len(parts) - 1 and not stat.S_ISDIR(info.st_mode)):
            raise Denied('Unsafe acceptance evidence path')
    return info


def _read(root, relative, maximum=MAX_BYTES):
    try:
        return loads_finite(safe_read(root, relative, maximum))
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise Denied('Malformed acceptance evidence') from exc


def scope(project):
    from .check_jobs import cache_guard
    with cache_guard(project, blocking=False):
        return _current_scope(project)


def _base_scope(project):
    """The scope fields that do not depend on the check cache.

    They need no cache lock: the environment fingerprint has its own validated
    inputs lock, and the rest is configuration.
    """
    from .check_jobs import environment, execution_key
    if not project.verify:
        return None
    env = environment(project)
    if env is None:
        return None
    return {'commands': list(project.verify), 'execution': execution_key(project.config),
            'environment': env, 'image': project.config.sandbox.image}


def _current_scope(project, *, diagnostic=None):
    """Build a scope with cache_guard already held; never reacquire it."""
    from .check_jobs import cache_input
    value = _base_scope(project)
    if value is None:
        return None
    if project.config.sandbox.check_cache_paths:
        state = {}
        current = cache_input(project, state=state)
        if current is None:
            if diagnostic is not None:
                diagnostic.update(status='uncomputable', reason='cache_input_unbound')
            return None
        value.update(cache_input=current, cache_input_empty=state['empty'])
    try:
        local_scope(value)
    except Denied:
        return None  # Fresh unrepresentable inputs cannot select retained proof.
    return value


def _cache_pair(value):
    if 'cache_input' not in value and 'cache_input_empty' not in value:
        return None
    if not is_digest(value.get('cache_input')) or type(value.get('cache_input_empty')) is not bool:
        raise Denied('Invalid acceptance cache input provenance')
    return value['cache_input'], value['cache_input_empty']


def _scope(value):
    if isinstance(value, dict) and 'ci' in value:
        from mizu_development.ci_acceptance import validate_scope
        validate_scope(value)
        return _scope_digest(value)
    return local_scope(value)


def local_scope(value):
    """Local producers cannot claim extensions belonging to other authorities."""
    if (not isinstance(value, dict) or set(value) not in ({'commands', 'execution', 'environment', 'image'},
                                                         {'commands', 'execution', 'environment', 'image', 'cache_input', 'cache_input_empty'})
            or not is_digest(value['execution']) or not is_digest(value['environment'])
            or not isinstance(value['image'], str)
            or not re.fullmatch(r'(?:.*@)?sha256:[a-f0-9]{64}', value['image'])
            or not isinstance(value['commands'], list) or not 1 <= len(value['commands']) <= 32
            or any(not isinstance(c, str) or not c or '\x00' in c or '\n' in c for c in value['commands'])):
        raise Denied('Invalid acceptance scope')
    _cache_pair(value)
    return _scope_digest(value)


def _scope_digest(value):
    raw = canonical(value)
    if len(raw) > MAX_ACCEPTANCE_SCOPE_BYTES:
        raise Denied('Acceptance scope exceeds receipt bound')
    return digest(raw)


def normalize(record, bound, *, producer):
    """Validate a producer result and discard previews, logs and cache paths."""
    if bound is None:
        return None
    local_scope(bound)
    validate_result(record, bound, producer=producer)
    commands = record['commands']
    # Full scripts belong to scope, not to the producer's truncated previews.
    return {'schema': 1, 'code_digest': record['code_digest'], 'scope': bound,
            'producer': producer, 'passed': True,
            'commands': [{'id': c['id'], 'exit_code': 0, 'reason': 'exited'} for c in commands]}


def validate_result(record, bound, *, producer):
    """Check execution facts independently of retained-scope size and eligibility."""
    if (not isinstance(record, dict) or any(record.get(k) is not True for k in
            ('passed', 'snapshot_representable', 'unchanged_during_verification', 'dependencies_unchanged'))
            or not is_digest(record.get('code_digest')) or record.get('image') != bound['image']):
        raise Denied('Invalid acceptance producer result')
    if (not isinstance(producer, dict) or set(producer) != {'kind', 'id', 'run'}
            or producer['kind'] not in ('verify', 'check_verify')
            or not isinstance(producer['run'], str) or not re.fullmatch('[a-f0-9]{32}', producer['run'])
            or not isinstance(producer['id'], str)
            or not re.fullmatch('[a-f0-9]{64}' if producer['kind'] == 'check_verify' else '[a-f0-9]{32}', producer['id'])
            or (producer['kind'] == 'verify' and producer['id'] != producer['run'])
            or record.get('run') != producer['run']
            or (producer['kind'] == 'check_verify' and record.get('job') != producer['id'])):
        raise Denied('Invalid acceptance producer identity')
    if _cache_pair(record) != _cache_pair(bound):
        raise Denied('Invalid acceptance cache input provenance')
    commands = record.get('commands')
    if (not isinstance(commands, list) or len(commands) != len(bound['commands'])
            or any(not isinstance(c, dict) or c.get('reason') != 'exited'
                   or type(c.get('exit_code')) is not int or c['exit_code'] != 0
                   or not isinstance(c.get('id'), str) or not re.fullmatch('[a-f0-9]{32}', c['id'])
                   for c in commands)):
        raise Denied('Invalid acceptance command results')


def _validate(value, receipt_id):
    if isinstance(value, dict) and type(value.get('schema')) is int and value['schema'] == 2:
        from mizu_development.ci_acceptance import validate
        validate(value)
        if digest(canonical(value)) != receipt_id:
            raise Denied('Invalid acceptance receipt identity')
        return value
    if (not isinstance(value, dict) or set(value) != {'schema', 'code_digest', 'scope', 'producer', 'passed', 'commands'}
            or type(value['schema']) is not int or value['schema'] != 1
            or not isinstance(value['scope'], dict) or not isinstance(value['producer'], dict)):
        raise Denied('Invalid acceptance receipt identity')
    try:
        raw = canonical(value)
    except (ValueError, TypeError, UnicodeError, RecursionError) as exc:
        raise Denied('Invalid acceptance receipt identity') from exc
    if len(raw) > MAX_BYTES or digest(raw) != receipt_id:
        raise Denied('Invalid acceptance receipt identity')
    record = {**value, 'snapshot_representable': True, 'unchanged_during_verification': True,
              'dependencies_unchanged': True, 'image': value['scope'].get('image'),
              'run': value['producer'].get('run'), 'job': value['producer'].get('id'),
              **{k: value['scope'][k] for k in ('cache_input', 'cache_input_empty') if k in value['scope']}}
    if normalize(record, value['scope'], producer=value['producer']) != value:
        raise Denied('Invalid acceptance receipt')
    return value


def object_name(root, receipt_id):
    if not is_digest(receipt_id):
        raise Denied('Invalid acceptance receipt ID')
    original = f'{_OBJECTS}/{receipt_id}.json'
    local = f'{_LOCAL}/{receipt_id}.json'
    if not _present(root, original):
        return local
    if _present(root, local):
        raise Denied('Duplicate acceptance object')
    return original


def get(root, receipt_id):
    """Resolve only an exact immutable ID; no scope/index substitution."""
    name = object_name(root, receipt_id)
    value = _validate(_read(root, name), receipt_id)
    if (value['schema'] == 2) != name.startswith(_OBJECTS + '/'):
        raise Denied('Misplaced acceptance object')
    if value['schema'] == 2:
        from mizu_development.ci_acceptance import publication_matches
        publication_matches(root, value)
    return value


def _proof_scope(bound):
    """Local cache provenance is immutable, but not completion identity.

    The execution-start classification gives two fixed lookup slots.
    """
    identity = _scope(bound)
    return _slot_digest(bound) if 'cache_input_empty' in bound else identity


def _slot_digest(bound):
    if 'cache_input_empty' in bound:
        bound = {k: v for k, v in bound.items() if k != 'cache_input'}
    return digest(canonical(bound))


def _slot(code, base, empty):
    """Index name for one execution-start classification.

    Cache content is provenance, not lookup identity (_proof_scope drops it),
    so a slot is the non-cache scope plus the classification flag and can be
    named without reading the cache.
    """
    return f'{_BASE}/index/{code}/{digest(canonical({**base, "cache_input_empty": empty}))}.json'


def _index(code, bound):
    if not is_digest(code):
        raise Denied('Invalid acceptance source digest')
    return f'{_BASE}/index/{code}/{_proof_scope(bound)}.json'


def _index_id(root, name):
    value = _read(root, name)
    if not isinstance(value, dict) or set(value) != {'schema', 'receipt_id'} or type(value['schema']) is not int or value['schema'] != 1:
        raise Denied('Invalid acceptance index')
    if not is_digest(value['receipt_id']):
        raise Denied('Invalid acceptance receipt ID')
    return value['receipt_id']


def lookup(root, code, bound):
    """Read the exact slot for a validated request; only absence returns None."""
    name = _index(code, bound)
    return _selected(root, name, code) if _present(root, name) else None


def _selected(root, name, code):
    receipt_id = _index_id(root, name)
    receipt = get(root, receipt_id)
    # get validated the stored scope. Compare its lookup identity with the
    # requested slot, not its cache provenance.
    scope = receipt['scope']
    if receipt['code_digest'] != code or _slot_digest(scope) != Path(name).stem:
        raise Denied('Acceptance index scope mismatch')
    return receipt_id, receipt


def retain(project, record, bound, *, producer):
    value = normalize(record, bound, producer=producer)
    if value is None:
        return None
    return _retain(project.root, value)


def _retain(root, value):
    receipt_id = digest(canonical(value))
    _validate(value, receipt_id)
    with lock(root / 'locks/acceptance.lock'):
        if _present(root, object_name(root, receipt_id)):
            get(root, receipt_id)
        else:
            if value['schema'] == 2:
                # Receipt retirement holds this same lock through unlink.
                from mizu_development.ci_acceptance import publication_matches
                publication_matches(root, value)
            directory = _directory(root, _OBJECTS if value['schema'] == 2 else _LOCAL)
            atomic_write(directory / f'{receipt_id}.json', canonical(value), exclusive=True)
        return _select(root, receipt_id, value)


def _select(root, receipt_id, value):
    name = _index(value['code_digest'], value['scope'])
    # Object is durable before index. A retry repairs this crash window.
    if _present(root, name):
        selected, _ = _selected(root, name, value['code_digest'])
        # A class index may select another input. Pin this producer's
        # exact provenance, not the selected producer's scope, in its job.
        return receipt_id if 'cache_input_empty' in value['scope'] else selected
    _write_index(root, name, receipt_id)
    return receipt_id


def _write_index(root, name, receipt_id):
    _directory(root, str(Path(name).parent))
    atomic_write(root / name, canonical({'schema': 1, 'receipt_id': receipt_id}), exclusive=True)


def retained_projection(project, snapshot):
    """Summarize one indexed receipt for this code, without assessing applicability.

    Only this code's scope-index names are enumerated (not producer history or
    execution inputs). Lexical scope order is deterministic, not a latest/best
    verdict. Existing stores need no migration or status-time writes.
    """
    code = snapshot['code_digest']
    if not is_digest(code):
        raise Denied('Invalid acceptance source digest')
    name = f'{_BASE}/index/{code}'
    if not _present(project.root, name):
        return None
    directory = project.root / name
    if not stat.S_ISDIR(directory.lstat().st_mode):
        raise Denied('Unsafe acceptance evidence directory')
    for path in sorted(directory.iterdir()):
        # In-flight atomic-write staging is never evidence. Audit/recovery
        # still validate the whole store under the acceptance writer lock.
        if path.name.startswith('.new-'):
            continue
        if not path.name.endswith('.json') or not is_digest(path.stem):
            raise Denied('Invalid acceptance index name')
        receipt_id, _ = _selected(project.root, f'{name}/{path.name}', code)
        return {'passed': True, 'code_digest': code, 'source': 'retained_acceptance',
                'receipt_id': receipt_id, 'applicability': 'unassessed'}
    return None


# A projection that could not be judged is not a judgement: these causes are
# momentary and retryable, never a statement that verification is missing.
UNDECIDED = {
    "cache_owned": "configured check cache is busy; retry after its owner releases it",
    "cache_input_unbound": "check cache input is unbound; retry once the cache is readable and within its bounds",
}


def undecided(diagnostic) -> str | None:
    """The retryable reason a projection was not judged, or None if it was."""
    if isinstance(diagnostic, dict):
        return UNDECIDED.get(diagnostic.get("reason"))
    return None


def effective_projection(project, snapshot):
    """Return proof and a separate diagnostic; neither mutates the snapshot."""
    if snapshot.get("skipped"):
        return None, None
    from .check_jobs import CacheOwned, cache_guard
    # Validate cache safety under exclusion, not as completion identity.
    # Local selection uses execution-start provenance; CI excludes cache input.
    try:
        with cache_guard(project, blocking=False):
            diagnostic = {}
            bound = _current_scope(project, diagnostic=diagnostic)
            if bound is None:
                return None, diagnostic or None
            diagnostic = None
            candidates = [bound]
            if 'cache_input' in bound:
                candidates = [{**bound, 'cache_input_empty': empty} for empty in (True, False)]
            allow = project.settings.get('acceptance', {}).get('allow_nonempty_cache', False)
            for candidate in candidates:
                match = lookup(project.root, snapshot['code_digest'], candidate)
                if match is None:
                    continue
                receipt_id, _ = match
                if candidate.get('cache_input_empty') is False and not allow:
                    diagnostic = {'status': 'inapplicable', 'reason': 'nonempty_cache_input',
                                  'allow_nonempty_cache': False, 'receipt_id': receipt_id}
                    continue
                return ({'passed': True, 'code_digest': snapshot['code_digest'],
                         'source': 'retained_acceptance', 'receipt_id': receipt_id}, None)
            # CI binds the stable scope plus exact policy/adapter/snapshot identity.
            from mizu_development.ci_acceptance import bound as ci_bound
            bound = ci_bound(project, snapshot, bound)
            if bound is not None:
                match = lookup(project.root, snapshot['code_digest'], bound)
                if match is not None:
                    receipt_id, _ = match
                    return ({'passed': True, 'code_digest': snapshot['code_digest'],
                             'source': 'retained_acceptance', 'receipt_id': receipt_id}, None)
            return None, diagnostic
    except CacheOwned:
        # A busy cache hides the live scope, not the answer when nothing is
        # retained for this code: no scope can select a receipt that does not
        # exist. Judge that case instead of reporting an unjudged projection.
        code = snapshot.get('code_digest')
        if is_digest(code) and not _present(project.root, f'{_BASE}/index/{code}'):
            return None, None
        # Selection never reads cache content, so a receipt that matches the
        # non-cache scope can be judged even while its owner holds the lock.
        # A torn environment read can only miss, never match: _selected
        # revalidates the receipt's own scope against the slot name.
        base = _base_scope(project) if is_digest(code) else None
        if base is not None:
            allow = project.settings.get('acceptance', {}).get('allow_nonempty_cache', False)
            for empty in ((True, False) if allow else (True,)):
                name = _slot(code, base, empty)
                if _present(project.root, name):
                    return ({'passed': True, 'code_digest': code,
                             'source': 'retained_acceptance',
                             'receipt_id': _selected(project.root, name, code)[0]}, None)
        return None, {'status': 'uncomputable', 'reason': 'cache_owned', 'owner_job': None}


def effective(project, snapshot):
    return effective_projection(project, snapshot)[0]


def _objects(root, relative, limit=None):
    info = _present(root, relative)
    if not info:
        return
    if not stat.S_ISDIR(info.st_mode):
        raise Denied('Unsafe acceptance evidence directory')
    with os.scandir(root / relative) as entries:
        for number, entry in enumerate(entries, 1):
            if limit is not None and number > limit:
                raise LimitExceeded('Acceptance object scan budget exhausted')
            key = entry.name.removesuffix('.json')
            if not entry.name.endswith('.json') or not is_digest(key):
                raise Denied('Invalid acceptance object name')
            yield key, get(root, key)


def audit(root, *, blocking=True):
    """Validate the durable store; maintenance may opt out of waiting for its lock."""
    with lock(root / 'locks/acceptance.lock', blocking=blocking):
        return _audit(root)


def _audit(root, recovery=None):
    if not _present(root, _BASE):
        return 0
    evidence = root / 'evidence'
    if not stat.S_ISDIR(evidence.lstat().st_mode) or evidence.is_symlink():
        raise Denied('Unsafe acceptance evidence directory')
    def children(relative):
        path = root / relative
        if not stat.S_ISDIR(path.lstat().st_mode) or path.is_symlink():
            raise Denied('Unsafe acceptance evidence directory')
        return sorted(path.iterdir())
    members = {p.name for p in children(_BASE)}
    if members - {'objects', 'local', 'index'}:
        raise Denied('Invalid acceptance store members')
    # Join each pointer to its exact source/scope and receipt in one pass.
    # Keep only slot names and IDs, never the archive of command bodies.
    selected = {}
    for directory in children(f'{_BASE}/index') if 'index' in members else ():
        if not is_digest(directory.name):
            raise Denied('Invalid acceptance index source')
        for path in children(f'{_BASE}/index/{directory.name}'):
            if not path.name.endswith('.json') or not is_digest(path.stem):
                raise Denied('Invalid acceptance index name')
            name = path.relative_to(root).as_posix()
            selected[name] = _index_id(root, name)
    count = 0
    for directory in (_OBJECTS, _LOCAL):
        for key, value in _objects(root, directory):
            count += 1
            name = _index(value['code_digest'], value['scope'])
            if name in selected:
                if selected[name] == key:
                    selected[name] = None
            elif recovery is not None:
                # Preserve the first ID in lexical order for an unindexed slot.
                recovery[name] = min(key, recovery.get(name, key))
    if any(selected.values()):
        raise Denied('Acceptance index scope mismatch or missing receipt')
    return count


def recover(root):
    """Idempotently index validated immutable producer receipts after a crash.

    No check-jobs lock is acquired here. Cache eviction cannot lose these
    objects, and no cache result or preview is promoted into authority.
    """
    # Audit and enumerate under the writer's lock: temporary atomic-write
    # files are never mistaken for corrupt receipts by concurrent recovery.
    with lock(root / 'locks/acceptance.lock'):
        missing = {}
        _audit(root, missing)
        for name, key in missing.items():
            _write_index(root, name, key)


def recover_run(project, run_id):
    if not isinstance(run_id, str) or not re.fullmatch('[a-f0-9]{32}', run_id):
        raise Denied('Invalid acceptance run ID')
    try:
        record = _read(project.root, f'runs/{run_id}/verification.json', project.config.limits.file_bytes)
    except LimitExceeded:
        return None  # Unrepresentable producer evidence cannot mint proof.
    bound = record.get('acceptance_scope') if isinstance(record, dict) else None
    if bound is not None:
        return retain(project, record, bound, producer={'kind': 'verify', 'id': run_id, 'run': run_id})
    return None


def recover_job(project, job_id):
    # Snapshot the producer under its own lock, then release BEFORE retaining.
    if not is_digest(job_id):
        raise Denied('Invalid acceptance job ID')
    with lock(project.root / 'locks/check-jobs.lock'):
        if not _present(project.root, f'check-jobs/{job_id}/job.json'):
            return None  # Cache eviction is not loss of durable proof.
        try:
            job = read_job(project, job_id)
        except LimitExceeded:
            return None
        try:
            existing, value = _inspect_evidence(project, job)
        except InvalidProducer as exc:
            if exc.code != 'result_file_bytes':
                raise
            # Recovery alone owns this terminal non-authoritative size
            # disposition. Read-only discovery leaves the scope and bytes alone.
            job.pop('acceptance_scope')
            job['acceptance_retention_refusal'] = 'result_file_bytes'
            write_job(project, job_id, job)
            return None
        if existing is not None or value is None:
            return existing
    receipt_id = _retain(project.root, value)
    # Separate acquisitions: never acceptance.lock -> check-jobs.lock while
    # retaining. Eviction waits for this durable-proof acknowledgement.
    with lock(project.root / 'locks/check-jobs.lock'):
        if not _present(project.root, f'check-jobs/{job_id}/job.json'):
            return receipt_id
        latest = read_job(project, job_id)
        if latest.get('acceptance_receipt_id') != receipt_id:
            latest['acceptance_receipt_id'] = receipt_id
            write_job(project, job_id, latest)
    return receipt_id


def write_job(project, job_id, job):
    """Commit one job record and its index row; the caller holds check-jobs.lock."""
    from .fs import write_json
    with project.ledger.write('check_jobs', [job_id]):
        write_json(project.root / f'check-jobs/{job_id}/job.json', job)


def recover_producers(project, *, include_runs=False):
    """Recovery trigger for runner/backup; terminal producers are idempotent.

    Only jobs whose index row shows a scope without its receipt need work.
    Old/unbound results have no scope marker and cannot acquire one in recovery.
    Invalid jobs are returned by ID/code, never modified or retained.
    Callers bound the visible diagnostics separately from the exclusion set.
    Runner recovery scans only the job index. Backup maintenance can
    also retry retained run records and unindexed objects.
    """
    if include_runs:
        recover(project.root)
    with lock(project.root / 'locks/check-jobs.lock'), _jobs(project, locked=True) as db:
        invalid = {('entry', entry_key(job_id)) if code == 'non_producer_entry' else job_id: code
                   for job_id, code in db.execute('SELECT id, code FROM check_jobs WHERE valid=0')}
        pending = [row[0] for row in db.execute('SELECT id FROM check_jobs WHERE proof_pending=1')]
    for job_id in pending:
        try:
            recover_job(project, job_id)
        except InvalidProducer as exc:
            invalid[exc.job_id] = exc.code
    if include_runs:
        for path in sorted((project.root / 'runs').glob('*/verification.json')):
            recover_run(project, path.parent.name)
    return invalid
