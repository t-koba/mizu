"""Synthetic trusted-CI cleanup probe; no supported product handback.

Bound and prepared cleanup seed terminal TEST state only after product handback
is refused. This fixture is not a runtime/adapter integration or a production
launch fence.

Ordinary discovery runs only the offline tests. Live commands require explicit
CLI opt-in and Ubuntu 24.04; no unavailable-evidence path is a successful skip.
"""
import argparse
import copy
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / 'src') not in sys.path:
    sys.path.insert(0, str(ROOT / 'src'))
from mizu.delegation_jobs import DelegationJobs, user_cgroup
from support import seed_terminal_delegation_fixture
from mizu.delegation_create import CREATE_LABEL, create_argv
from mizu import delegation_systemd
from mizu.delegation_recovery import _recover_quiescent
from mizu.delegation_scope import _scope_empty
from mizu.errors import Denied
from mizu.fs import canonical, loads_finite
CGROOT = Path('/sys/fs/cgroup')
IMAGE = 'docker.io/library/busybox:1.37.0'
MARKER = 'io.mizu.recovery.run'
assert MARKER == CREATE_LABEL, 'recovery label is Mizu-owned, not fixture-owned'


def trusted_config():
    """Trusted operator-policy defaults for the synthetic create, no literals."""
    from types import SimpleNamespace
    from mizu.config import Limits, Sandbox, ServiceSettings
    return SimpleNamespace(sandbox=Sandbox(), limits=Limits(),
                           services=ServiceSettings(systemd_stop_timeout_seconds=5))


def create_spec(container):
    """Minimal Mizu-owned projection; stored config/CreateCommand has no authority."""
    return {key: container[key] for key in ('name', 'image', 'marker', 'uid')}


def mock_pin(nonce='smoke'):
    """Valid mocked Podman pin shape for the prelaunch create tests."""
    return {'schema': 1, 'release_authority': False, 'uid': os.getuid(), 'nonce': nonce}


def production_create(store, reservation, scope, container):
    """Run the production-owned create through runner_effect phase create.

    Submit stays test-owned and explicitly non-authoritative (it only satisfies
    the durable ordering fence); the create operation itself is Mizu-owned:
    no caller callback, no caller argv, and the stored CreateCommand decoy is
    never executed. The adapter captures the trusted Podman identity and
    durably persists that exact pin before any create is admitted, then
    consumes the persisted pin with revalidation before/after the single
    create. Returns (cid, config, spec).
    """
    from mizu import delegation_create as prod
    credentials = reservation['id'], reservation['token']
    config = trusted_config()
    intent = store.reservation()['intent']
    if intent['attempts']['submit']['state'] == 'not-issued':
        store.runner_effect(*credentials, intent, 'submit', lambda: scope['unit'],
                            authority_digest='b' * 64)
        intent = store.reservation()['intent']
    spec = create_spec(container)
    cid = prod.runner_create(store, config, *credentials, intent, spec,
                             authority_digest='b' * 64)
    return cid, config, spec
COMMAND_DIAGNOSTIC_BYTES_MAX = 1024


def command(*argv, seconds=10, codes=(0,), maximum=8192, diagnostic_bytes=0):
    # Reuse the bounded pipe/group teardown primitive, not shell capture or an
    # unbounded log file. A timeout/output overflow is unknown, never absence.
    from mizu.process import run
    result = run(list(argv), timeout=seconds, maximum=maximum)
    if result.reason != 'exited' or result.exit_code not in codes or result.survivors:
        detail = ''
        limit = (min(diagnostic_bytes, COMMAND_DIAGNOSTIC_BYTES_MAX)
                 if type(diagnostic_bytes) is int and diagnostic_bytes > 0 else 0)
        if result.reason == 'exited' and result.exit_code != 0 and limit > 0:
            raw = result.stderr.encode('utf-8')[-limit:]
            excerpt = raw.decode('utf-8', 'replace')
            for path in (str(Path.home()), os.environ.get('RUNNER_TEMP')):
                if path:
                    excerpt = excerpt.replace(path, '<path>')
            if excerpt.strip():
                detail = f'; stderr_tail={excerpt!r}'
        raise RuntimeError(f'{argv[0]} failed: {result.reason}/{result.exit_code}{detail}')
    return result


# A shared CI runner's apt mirror can stall past a single command bound or
# fail a fetch with a transient error (exit 100). Retry only the idempotent
# package-list refresh: apt retries individual fetches itself, and a short
# bounded wait between whole attempts lets a momentary mirror fault clear.
# Every attempt keeps the same hard bound and fail-closed rule (a timeout or
# overflow is never read as absence). Exhausting the retries re-raises the last
# failure, so an unanswered mirror aborts --prepare rather than letting
# --recover run against an empty fixture.
APT_UPDATE_ATTEMPTS = 2
APT_UPDATE_RETRY_DELAY_SECONDS = 3


def provision_package_lists():
    last = None
    for attempt in range(APT_UPDATE_ATTEMPTS):
        try:
            command('sudo', '-n', 'apt-get', '-qq', '-o', 'Acquire::Retries=3',
                    'update', seconds=60, maximum=32768)
            return
        except RuntimeError as exc:
            last = exc
            if attempt + 1 < APT_UPDATE_ATTEMPTS:
                time.sleep(APT_UPDATE_RETRY_DELAY_SECONDS)
    raise last


def atomic_json(path, value):
    """Same-directory replace, private file, fsync file AND parent directory."""
    fd, temporary = tempfile.mkstemp(prefix='.record-', dir=path.parent)
    try:
        with os.fdopen(fd, 'w') as stream:
            json.dump(value, stream, sort_keys=True)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        if os.name == 'posix':
            directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def ledger(path):
    # Recovery never initializes a missing store or reconstructs identities from
    # fixture files, process memory, or the current branch. Prepared recovery
    # discovers only through the exact name/marker intent already in this ledger.
    root = path.parent / 'delegation-jobs'
    for target, mode in ((path.parent, 0o700), (root, 0o700),
                         (root / 'state.json', 0o600), (root / 'store.lock', 0o600)):
        info = target.lstat()  # missing lock/state is never initialized/repaired
        if (stat.S_IMODE(info.st_mode) != mode or info.st_uid != os.getuid()
                or stat.S_ISLNK(info.st_mode)):
            raise RuntimeError('ledger is not private and owned')
    return DelegationJobs(path.parent)


def create_job(path, key='smoke'):
    store = DelegationJobs(path.parent)
    store.start('worker', key, {'role': 'helper', 'task': 'Synthetic recovery fixture',
                                  'profile': 'fixture', 'source_snapshot': 'a' * 64, 'authority_digest': 'b' * 64})
    reservation = store.reservation()
    directory = path.parent / reservation['run_id']
    directory.mkdir(mode=0o700)
    return store, reservation, directory


def require_host():
    import platform
    release = platform.freedesktop_os_release()
    if (release.get('ID'), release.get('VERSION_ID')) != ('ubuntu', '24.04') or os.geteuid() == 0:
        raise RuntimeError('requires non-root Ubuntu 24.04 trusted CI user')
    if not (CGROOT / 'cgroup.controllers').read_text().strip():
        raise RuntimeError('requires cgroup v2 controllers')
    # cgroup v2 is checked from the kernel's controllers file above. Keep the
    # Podman query to HostInfo fields present in supported versions; some
    # Podman releases do not expose Host.CgroupVersion in their template.
    # Rootless Podman startup can exceed the generic 10-second command bound
    # on a loaded CI host; keep a larger per-query bound inside the workflow cap.
    info = command('podman', 'info', '--format',
                   '{{.Host.Security.Rootless}} {{.Host.CgroupManager}}',
                   seconds=30, diagnostic_bytes=COMMAND_DIAGNOSTIC_BYTES_MAX)
    if info.stdout.strip() != 'true systemd':
        raise RuntimeError('requires rootless Podman with systemd/cgroup v2')


def unit_state(record):
    # --all: systemctl omits empty-valued properties, and a never-started
    # unit's ControlGroup is empty; absence of the property is not absence.
    result = command('systemctl', '--user', 'show', '--all', record['unit'],
                     '--property=LoadState,ActiveState,ControlGroup', codes=(0, 1))
    fields = dict(line.split('=', 1) for line in result.stdout.splitlines())
    if (set(fields) != {'LoadState', 'ActiveState', 'ControlGroup'}
            or fields['LoadState'] not in ('loaded', 'not-found')
            or fields['ControlGroup'] not in ('', record['cgroup'])):
        raise RuntimeError('unknown or mismatched systemd identity')
    return fields


def scope_query(unit):
    result = command(
        'systemctl', '--user', 'show', '--all', unit,
        '--property=LoadState,ActiveState,ControlGroup', codes=(0, 1))
    # The CI substrate is the only live systemd host, so a refused scope proof
    # must say what it observed; these fields hold no private data.
    print('scope query:', result.exit_code, ' '.join(result.stdout.split()))
    return result


def container_exists(identity):
    result = command('podman', 'container', 'exists', identity, codes=(0, 1))
    return result.exit_code == 0  # Podman: 1 absent; 125 runtime error (refused above)


def clean_container(container):
    name, saved = container['name'], container['id']
    if container['uid'] != os.getuid():
        raise RuntimeError('OCI runtime namespace mismatch')
    by_name, by_id = container_exists(name), container_exists(saved)
    if by_name != by_id:
        raise RuntimeError('renamed or mismatched container identity')
    if by_name:
        for selector in (name, saved):
            found = command('podman', 'inspect', '--format', '{{.Id}} {{.Name}}', selector).stdout.strip()
            if found.split() != [saved, name] and found.split() != [saved, '/' + name]:
                raise RuntimeError('container identity mismatch')
        command('podman', 'rm', '--force', '--time=2', saved)
    # Check both exact selectors independently; CLI errors are unknown, not absence.
    absent_name = not container_exists(name)
    absent_id = not container_exists(saved)
    return absent_name and absent_id


def fixture_container(reservation, image):
    """Synthetic intent with a decoy CreateCommand that production never executes.

    The persisted intent (name/uid/marker/image) is recovery authority for
    identity; the stored CreateCommand/Cmd config is a bounded decoy with no
    authority. Production builds its own Mizu-owned argv from trusted Config
    plus the minimal spec, and inspection must match that argv, never this
    decoy.
    """
    name, marker = 'mizu-delegation-' + reservation['run_id'], reservation['run_id']
    argv = ['podman', 'create', '--pull=never', '--name', name, '--label', MARKER + '=' + marker,
            '--network=none', '--read-only', '--read-only-tmpfs=false', '--cap-drop=ALL',
            '--security-opt=no-new-privileges', '--user=65534:65534', '--pids-limit=16',
            '--cpus=0.1', '--memory=32m', '--timeout=90', '--log-driver=none',
            image, '/bin/sleep', '90']
    return {'name': name, 'uid': os.getuid(), 'marker': marker, 'image': image,
            'config': {'CreateCommand': argv, 'Cmd': ['/bin/sleep', '90'], 'Entrypoint': [],
                       'EffectiveCaps': [], 'BoundingCaps': [],
                       'User': '65534:65534', 'Labels': {MARKER: marker},
                       'NetworkMode': 'none', 'ReadonlyRootfs': True, 'Privileged': False,
                       'Binds': [], 'Mounts': [], 'CapAdd': [],
                       'SecurityOpt': ['no-new-privileges'], 'PidsLimit': 16,
                       'Memory': 33554432, 'CpuPeriod': 100000, 'CpuQuota': 10000,
                       'LogDriver': 'none'}}


def intent_candidates(container):
    """Two bounded exact selectors; unknown or truncated inventories raise."""
    if container['uid'] != os.getuid():
        raise RuntimeError('OCI runtime namespace mismatch')
    found = []
    for selector in ('name=^/?' + container['name'] + '$',
                     'label=' + MARKER + '=' + container['marker']):
        ids = command('podman', 'ps', '--all', '--no-trunc', '--filter', selector,
                      '--format', '{{.ID}}').stdout.splitlines()
        if (len(ids) > 1 or any(re.fullmatch(r'[0-9a-f]{64}', cid) is None for cid in ids)):
            raise RuntimeError('ambiguous or malformed provisioning inventory')
        found.append(ids)
    if found[0] != found[1]:
        raise RuntimeError('missing, renamed or substituted provisioning container')
    return found[0]


def inspection_object(pairs):
    value = dict(pairs)
    if len(value) != len(pairs):
        raise RuntimeError('ambiguous duplicate inspection field')
    return value


def inspect_prepared(container, config, spec, cid):
    """Validate the Mizu-owned create result; the stored decoy has no authority.

    Both exact selectors must resolve to a prelaunch container whose identity
    (Id/Name/Image/Labels) matches the persisted intent spec, whose safety
    and resource fields match trusted Config policy, and whose CreateCommand
    equals the Mizu-owned argv -- never the stored decoy.
    """
    from mizu.platform import container_user
    expected_argv = create_argv(config, spec)
    decoy = container['config']['CreateCommand']
    if canonical(expected_argv) == canonical(decoy):
        raise RuntimeError('stored decoy must differ from the Mizu-owned argv')
    for selector in (container['name'], cid):
        observed = loads_finite(command('podman', 'inspect', '--format', '{{json .}}', selector,
                                        maximum=32768).stdout, object_pairs_hook=inspection_object)
        cfg, host, state = observed['Config'], observed['HostConfig'], observed['State']
        if list(cfg['CreateCommand']) != expected_argv:
            raise RuntimeError('container was not created with the Mizu-owned argv')
        if list(cfg['CreateCommand']) == list(decoy):
            raise RuntimeError('stored decoy CreateCommand has no authority and was executed')
        if (observed['Id'] != cid or observed['Name'] not in (container['name'], '/' + container['name'])
                or observed['Image'].removeprefix('sha256:') != container['image']
                or cfg['User'] != container_user()
                or cfg['Labels'] != {MARKER: container['marker']}
                or host['NetworkMode'] != config.sandbox.network
                or host['ReadonlyRootfs'] is not True or host['Privileged'] is not False
                or host['SecurityOpt'] != ['no-new-privileges']
                or host['PidsLimit'] != config.sandbox.pids
                or host['Memory'] != config.sandbox.memory_mb * 1024 * 1024
                or host['CpuPeriod'] != 100000
                or host['CpuQuota'] != config.sandbox.cpus * 100000
                or host['LogConfig']['Type'] != 'none'):
            raise RuntimeError('provisioning identity, configuration or prelaunch state mismatch')
        # Podman versions encode empty optional lists as either null or [].
        for field, holder in (('Binds', host), ('CapAdd', host), ('Mounts', observed),
                              ('EffectiveCaps', observed), ('BoundingCaps', observed)):
            value = holder[field]
            if value not in (None, [], ''):
                raise RuntimeError('unexpected provisioning mount/capability state')
        entrypoint = cfg['Entrypoint']
        if entrypoint not in (None, '', []):
            raise RuntimeError('unexpected provisioning entrypoint')
        if cfg['Cmd'] == ['/bin/sleep', '90']:
            raise RuntimeError('stored decoy Cmd has no authority and was executed')
        if (state['Status'] not in {'configured', 'created'}
                or state['Running'] is not False or type(state['Pid']) is not int or state['Pid'] != 0
                or state['StartedAt'] != '0001-01-01T00:00:00Z'
                or state['FinishedAt'] != '0001-01-01T00:00:00Z'
                or type(observed['RestartCount']) is not int or observed['RestartCount'] != 0):
            raise RuntimeError('provisioning prelaunch state mismatch')


def recover_prepared(store, credentials):
    # The trusted fixture controller/provisioner must have stopped and all create
    # commands settled. The durable fence prevents a later bind/runner claim; it
    # is not a distributed fence against an unrelated external Podman client.
    intent = store.runner_recover_prepared(*credentials)
    require_host()
    scope, container = intent['scope'], intent['container']
    fields = unit_state(scope)
    try:
        (CGROOT / scope['cgroup'].lstrip('/')).lstat()
    except FileNotFoundError:
        scope_absent = True
    else:
        scope_absent = False
    if (fields != {'LoadState': 'not-found', 'ActiveState': 'inactive', 'ControlGroup': ''}
            or not scope_absent):
        raise RuntimeError('prepared child scope may have started')
    candidates = intent_candidates(container)
    cid = intent['id']
    if candidates:
        candidate = candidates[0]
        if cid is not None and candidate != cid:
            raise RuntimeError('provisioning container ID mismatch')
        # Recovery inspection uses the live trusted Config to rebuild the
        # Mizu-owned expectation; the stored decoy config has no authority.
        _rec_config, _rec_spec = trusted_config(), create_spec(container)
        inspect_prepared(container, _rec_config, _rec_spec, candidate)
        # Write uncertainty MUST abort before rm; retry inspects the persisted ID.
        intent = store.runner_recover_prepared(*credentials, container_id=candidate)
        cid = intent['id']
        command('podman', 'rm', cid)  # never force a running or raced candidate
    elif cid is None:
        raise RuntimeError('initial provisioning container evidence missing')
    absent_name = not container_exists(container['name'])
    absent_id = not container_exists(cid)
    if not absent_name or not absent_id or intent_candidates(container):
        raise RuntimeError('provisioning container absence unproven')
    # Test-only physical cleanup preceded this call. The product itself now
    # settles the exact unit and scope, proves the container absent in the
    # pinned store and releases the reservation; no terminal state is seeded.
    store.runner_prepared_quiescent(*credentials, 'Synthetic prelaunch cleanup verified',
                                    config=trusted_config())


def recover(path):
    store = ledger(path)
    reservation = store.reservation()
    if reservation is None:
        return  # Already sealed by an earlier, acknowledged or uncertain commit.
    credentials = reservation['id'], reservation['token']
    if (reservation['binding'] is None or (reservation['intent'] is not None
            and not reservation['intent']['claimed'] and reservation['execution'] is None)):
        recover_prepared(store, credentials)
        return
    binding = store.runner_binding(*credentials)
    scope = binding['scope']
    # Host fixture owns the one-shot launch fence: no relaunch path exists,
    # create/start commands have settled, and --live waited for the synthetic
    # supervisor to die. This is NOT a fence against unrelated host mutation.
    # Validate terminal execution before any host query or cleanup action.
    if reservation['execution'] is None:
        raise Denied('Delegation execution is not terminal')
    if reservation['status'] == 'cancel-requested':
        # The durable launch fence is committed, so the product owns the whole
        # settlement (stop, empty scope, pinned-store removal, locked release).
        # The fixture supplies no cleanup proof and seeds no terminal state.
        store.runner_quiescent(*credentials, 'Live bounded child settled',
                               config=trusted_config())
        return
    def query(unit):
        # All systemd preflight/settle failures are scope-proof failures: the
        # fixture's try/finally still attempts every saved OCI cleanup, but
        # no synthetic terminal state is seeded without scope proof. Host commands
        # stay in this fixture query; Mizu itself never executes host commands.
        require_host()
        if unit != scope['unit']:
            raise RuntimeError('systemd unit mismatch')
        fields = unit_state(scope)
        if fields['LoadState'] == 'loaded':
            command('systemctl', '--user', 'kill', '--kill-whom=all',
                    '--signal=SIGKILL', scope['unit'], codes=(0, 1))
        if fields['LoadState'] == 'loaded' or os.path.exists(
                delegation_systemd.unit_file(os.environ, reservation['run_id'])):
            delegation_systemd.stop(trusted_config(), reservation['run_id'])
        return scope_query(unit)

    # Synthetic host cleanup remains test-only, NOT the product handback path.
    # A settled one-shot fixture is not a durable launch fence Mizu can verify.
    errors = []
    try:
        scope_clean = _scope_empty(binding, query=query, maximum=8192)
    finally:
        for container in binding['containers']:
            try:
                if clean_container(copy.deepcopy(container)) is not True:
                    raise Denied('Synthetic container absence unproven')
            except Exception as error:
                errors.append(error)
        if errors:
            raise errors[0]
    if scope_clean is not True:
        raise Denied('Synthetic scope is not empty')
    # Even successful physical fixture cleanup must not unlock the product path.
    try:
        _recover_quiescent(store, *credentials, 'Synthetic cleanup', binding=binding)
    except Denied as error:
        if 'fenced product settlement' not in str(error):
            raise
    else:
        raise AssertionError('Unsupported product handback accepted')
    seed_terminal_delegation_fixture(store, *credentials, 'Synthetic cleanup; seeded terminal fixture')


def process_in_scope(pid, record):
    return Path(f'/proc/{pid}/cgroup').read_text().strip() == '0::' + record['cgroup']


def supervise(path):
    # Actual child directory comes only from the durable ledger. No runtime,
    # socket, credentials, or production IDs enter this synthetic unit.
    store = ledger(path)
    reservation = store.reservation()
    if (reservation is None or reservation['status'] != 'running'
            or reservation['execution'] is not None or reservation['intent'] is None
            or not reservation['intent']['claimed']):
        raise RuntimeError('synthetic supervisor requires a durable runner claim')
    binding = store.runner_binding(reservation['id'], reservation['token'])
    child = subprocess.Popen(['/usr/bin/setsid', '/usr/bin/sleep', '90'],
                             stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                             stderr=subprocess.DEVNULL)
    atomic_json(Path(binding['directory']['path']) / 'ready.json',
                {'supervisor': os.getpid(), 'descendant': child.pid})
    time.sleep(90)


def provision(store, reservation, directory, scope):
    """Create via the production adapter; every external create has an intent.

    The stored CreateCommand decoy is never executed: production builds its
    own Mizu-owned argv from trusted Config plus the minimal spec through
    runner_effect phase create. Physical cleanup below stays test-owned and
    explicitly non-authoritative; terminal TEST seeding is test-only state.
    """
    credentials = reservation['id'], reservation['token']
    image = command('podman', 'image', 'inspect', '--format', '{{.Id}}', IMAGE).stdout.strip()
    container = fixture_container(reservation, image.removeprefix('sha256:'))
    store.runner_prepare(*credentials, str(directory), scope, container)
    cid, _config, _spec = production_create(store, reservation, scope, container)
    if not re.fullmatch(r'[0-9a-f]{64}', cid):
        raise RuntimeError('missing container ID')
    # Never claim the stdout ID post hoc: the durable intent alone selects the
    # candidate, and inspection must confirm its exact image/config/prelaunch
    # state before the ID is bound and claimed. A retagged or substituted image
    # fails here and retains the hold without binding.
    candidates = intent_candidates(container)
    if candidates != [cid]:
        raise RuntimeError('provisioning container identity mismatch')
    inspect_prepared(container, _config, _spec, cid)
    store.runner_bind(*credentials, str(directory), scope,
                      [{'name': container['name'], 'id': cid, 'uid': container['uid']}], authority_digest='b' * 64)
    return cid


def live(path):
    path.parent.mkdir(mode=0o700)  # refuse reuse; CI owns this disposable directory
    require_host()
    command('podman', 'pull', '--quiet', IMAGE, seconds=60)
    # Phase 1: bounded real pre-binding recovery. A fixture container is durably
    # prepared and created, then this controller simulates interruption before ID
    # binding; a separate recovery process must fence, validate the singleton
    # intent candidate, persist its ID before removal, observe test-only cleanup,
    # and then hand the reservation back through the product's own prepared
    # settlement (stop, empty scope, pinned-store absence). Uses its own
    # idempotency key and exact ledger IDs.
    store, reservation, directory = create_job(path, key='smoke-prepared')
    credentials = reservation['id'], reservation['token']
    name = 'mizu-delegation-' + reservation['run_id']
    scope = {'unit': name + '.service', 'cgroup': user_cgroup(name + '.service')}
    image = command('podman', 'image', 'inspect', '--format', '{{.Id}}', IMAGE).stdout.strip()
    container = fixture_container(reservation, image.removeprefix('sha256:'))
    store.runner_prepare(*credentials, str(directory), scope, container)
    cid_prepared, _, _ = production_create(store, reservation, scope, container)
    if not re.fullmatch(r'[0-9a-f]{64}', cid_prepared):
        raise RuntimeError('missing prepared container ID')
    # Simulated crash before runner_bind/runner_started: no binding or claim.
    if ledger(path).reservation()['id'] != reservation['id']:
        raise RuntimeError('pre-binding ledger identity mismatch')
    command(sys.executable, str(Path(__file__).resolve()), '--recover', str(path),
            seconds=75, diagnostic_bytes=COMMAND_DIAGNOSTIC_BYTES_MAX)
    if ledger(path).reservation() is not None:
        raise RuntimeError('pre-binding recovery did not release the synthetic reservation')
    if store.status('worker', reservation['id'])['execution'] != 'cancelled':
        raise RuntimeError('pre-binding terminal outcome missing')
    if container_exists(container['name']) or container_exists(cid_prepared):
        raise RuntimeError('pre-binding container absence unproven')
    if intent_candidates(container):
        raise RuntimeError('pre-binding marker absence unproven')
    print('Synthetic pre-binding fixture cleanup observed; product handback released the reservation.')
    # Phase 2: a real bound child (unit, setsid descendant, started container)
    # is fenced and settled by the product handback: stop, empty scope, exact
    # pinned-store removal and locked release. No terminal state is seeded.
    store, reservation, directory = create_job(path, key='smoke-bound')
    credentials = reservation['id'], reservation['token']
    name = 'mizu-delegation-' + reservation['run_id']
    scope = {'unit': name + '.service', 'cgroup': user_cgroup(name + '.service')}
    try:
        cid = provision(store, reservation, directory, scope)
        store.runner_started(*credentials, authority_digest='b' * 64)  # durable identities AND claim precede execution
        launch = delegation_systemd.start(trusted_config(), delegation_systemd.LaunchRequest(
            run_id=reservation['run_id'],
            argv=(sys.executable, str(Path(__file__).resolve()), '--supervise', str(path)),
            tasks_max=8, cpu_quota_percent=10, memory_max_mb=64, runtime_max_seconds=120))
        if launch.unit != scope['unit'] or launch.settled.active_state != 'active':
            raise RuntimeError('production unit lifecycle identity mismatch')
        ready_path = directory / 'ready.json'
        deadline = time.monotonic() + 5
        while not ready_path.is_file() and time.monotonic() < deadline:
            time.sleep(.05)
        ready = json.loads(ready_path.read_text())
        while os.getsid(ready['descendant']) != ready['descendant'] and time.monotonic() < deadline:
            time.sleep(.05)
        if (os.getsid(ready['descendant']) != ready['descendant']
                or not all(process_in_scope(pid, scope) for pid in ready.values())
                or unit_state(scope)['ControlGroup'] != scope['cgroup']):
            raise RuntimeError('supervisor/setsid cgroup evidence missing')
        command('podman', 'start', cid)
        # Production create intentionally supplies no command, so the image's
        # default process may exit immediately. This fixture needs a retained
        # container object for its cleanup probe, not a running payload.
        if not container_exists(cid):
            raise RuntimeError('container did not persist after test-owned start')
        command('systemctl', '--user', 'kill', '--kill-whom=main',
                '--signal=SIGKILL', scope['unit'])
        deadline = time.monotonic() + 5
        while Path(f"/proc/{ready['supervisor']}").exists() and time.monotonic() < deadline:
            time.sleep(.05)
        if (Path(f"/proc/{ready['supervisor']}").exists()
                or not process_in_scope(ready['descendant'], scope)
                or _scope_empty(store.runner_binding(*credentials), query=scope_query, maximum=8192)
                or not container_exists(cid)
                or ledger(path).reservation()['binding']['containers'][0]['id'] != cid):
            raise RuntimeError('supervisor-death/held-reservation evidence missing')
        # All launches have settled and the execution supervisor is dead, but
        # its setsid descendant AND container remain: terminal != quiescent.
        store.runner_finished(*credentials, 'failed')
        if ledger(path).reservation() is None:
            raise RuntimeError('terminal execution released reservation prematurely')
        # The fixture's payload has no reason to keep running; a started
        # container must be stopped before an unforced `rm` can remove it.
        command('podman', 'stop', cid, codes=(0, 1))
        # Commit the durable launch fence, then let a separate process settle
        # through the product's own handback.
        store.runner_cancel_effects(*credentials, trusted_config())
    finally:
        # Separate process uses ONLY the actual durable job ledger. CI repeats
        # recovery in always() if the controller dies. Unsettled execution or
        # unknown evidence retains the hold; a prepared fixture needs its own
        # positive prelaunch and absence proofs.
        command(sys.executable, str(Path(__file__).resolve()), '--recover', str(path),
                seconds=75, diagnostic_bytes=COMMAND_DIAGNOSTIC_BYTES_MAX)
    if ledger(path).reservation() is not None:
        raise RuntimeError('recovery did not release the synthetic reservation')
    if container_exists(cid):
        raise RuntimeError('bound container absence unproven after settlement')
    print('Synthetic bound fixture settled by the product handback.')


class RecoveryReservationTests(unittest.TestCase):
    def test_provision_package_lists_retries_transient_stall(self):
        module = sys.modules[__name__]
        stall = RuntimeError('sudo failed: timeout/-9')
        with mock.patch.object(module, 'command',
                               side_effect=[stall, mock.Mock()]) as invoke, \
             mock.patch.object(module.time, 'sleep') as sleep:
            module.provision_package_lists()
        self.assertEqual(invoke.call_count, 2)
        sleep.assert_called_once_with(module.APT_UPDATE_RETRY_DELAY_SECONDS)
        invoke.assert_called_with(
            'sudo', '-n', 'apt-get', '-qq', '-o', 'Acquire::Retries=3',
            'update', seconds=60, maximum=32768)

    def test_provision_package_lists_fails_closed_when_exhausted(self):
        module = sys.modules[__name__]
        stall = RuntimeError('sudo failed: timeout/-9')
        with mock.patch.object(module, 'command',
                               side_effect=[stall, stall]) as invoke, \
             mock.patch.object(module.time, 'sleep') as sleep:
            with self.assertRaises(RuntimeError):
                module.provision_package_lists()
        self.assertEqual(invoke.call_count, module.APT_UPDATE_ATTEMPTS)
        self.assertEqual(sleep.call_count, module.APT_UPDATE_ATTEMPTS - 1)

    @unittest.skipUnless(os.name == 'posix', 'host preflight is POSIX-only')
    def test_host_preflight_uses_supported_podman_template_fields(self):
        module = sys.modules[__name__]
        with tempfile.TemporaryDirectory() as temporary:
            cgroup_root = Path(temporary)
            (cgroup_root / 'cgroup.controllers').write_text('cpu memory\n')
            with (mock.patch('platform.freedesktop_os_release', return_value={
                      'ID': 'ubuntu', 'VERSION_ID': '24.04'}),
                  mock.patch.object(os, 'geteuid', return_value=1000),
                  mock.patch.object(module, 'CGROOT', cgroup_root),
                  mock.patch.object(module, 'command', return_value=mock.Mock(
                      stdout='true systemd\n')) as invoke):
                require_host()
        invoke.assert_called_once_with(
            'podman', 'info', '--format',
            '{{.Host.Security.Rootless}} {{.Host.CgroupManager}}',
            seconds=30, diagnostic_bytes=COMMAND_DIAGNOSTIC_BYTES_MAX)

    def test_host_preflight_diagnostic_is_bounded_and_redacts_user_path(self):
        if str(ROOT / 'src') not in sys.path:
            sys.path.insert(0, str(ROOT / 'src'))
        from mizu.process import Result
        home = str(Path.home())
        result = Result(exit_code=125, stdout='', stderr='x' * 4096 + home,
                        reason='exited', seconds=0)
        with mock.patch('mizu.process.run', return_value=result):
            with self.assertRaises(RuntimeError) as raised:
                command('podman', 'info', diagnostic_bytes=128)
        message = str(raised.exception)
        self.assertIn('stderr_tail=', message)
        self.assertNotIn(home, message)
        self.assertLess(len(message), 512)

    def fixture(self, path, terminal=True, containers=1):
        store, reservation, directory = create_job(path)
        credentials = reservation['id'], reservation['token']
        unit = 'mizu-delegation-' + reservation['run_id'] + '.service'
        scope = {'unit': unit, 'cgroup': user_cgroup(unit)}
        saved = [{'name': 'fixture-' + str(i), 'id': str(i + 1) * 64, 'uid': os.getuid()}
                 for i in range(containers)]
        store.runner_bind(*credentials, str(directory), scope, saved, authority_digest='b' * 64)
        store.runner_started(*credentials, authority_digest='b' * 64)
        if terminal:
            store.runner_finished(*credentials, 'failed')
        return store

    @unittest.skipUnless(os.name == 'posix', 'systemd/rootless OCI recovery fixture')
    def test_recovery_requires_every_scope_and_terminal_execution(self):
        module = sys.modules[__name__]
        for group, container, terminal in ((True, True, True), (False, True, True),
                (None, True, True), (True, False, True), (True, None, True),
                (True, True, False), (OSError('unknown cgroup'), True, True),
                (True, OSError('unknown runtime'), True)):
            with self.subTest(group=group, container=container, terminal=terminal), \
                    tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp).resolve() / 'state.json'
                self.fixture(path, terminal, containers=2)
                def probe(value):
                    self.assertIsNotNone(ledger(path).reservation())
                    if isinstance(value, Exception):
                        raise value
                    return value
                with (mock.patch.object(module, 'require_host'),
                      mock.patch.object(module, 'unit_state', return_value={
                          'LoadState': 'not-found', 'ActiveState': 'inactive', 'ControlGroup': ''}),
                      mock.patch.object(module, '_scope_empty', side_effect=lambda *a, **k: probe(group)),
                      mock.patch.object(module, 'clean_container', side_effect=lambda _: probe(container)) as cleanup):
                    if group is True and container is True and terminal:
                        recover(path)
                        recover(path)  # uncertain final acknowledgement: inspect, never relaunch
                        self.assertIsNone(ledger(path).reservation())
                    else:
                        with self.assertRaises((Denied, OSError)):
                            recover(path)
                        self.assertIsNotNone(ledger(path).reservation())
                    self.assertEqual(cleanup.call_count, 2 if terminal else 0)

    @unittest.skipUnless(os.name == 'posix', 'systemd/rootless OCI recovery fixture')
    def test_unavailable_host_or_missing_binding_never_releases(self):
        module = sys.modules[__name__]
        for bound in (False, True):
            with self.subTest(bound=bound), tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp).resolve() / 'state.json'
                if bound:
                    store = self.fixture(path)
                    expected = len(store.reservation()['binding']['containers'])
                else:
                    create_job(path)
                    expected = 0
                with (mock.patch.object(module, 'require_host', side_effect=RuntimeError('unsupported host')),
                      mock.patch.object(module, 'clean_container', return_value=True) as cleanup):
                    with self.assertRaises((RuntimeError, Denied)):
                        recover(path)
                self.assertIsNotNone(ledger(path).reservation())
                # Settling preflight is a scope-proof failure inside the fixture's
                # try/finally: every saved OCI cleanup is still attempted, but no
                # quiescent occurs without passing scope proof.
                self.assertEqual(cleanup.call_count, expected)

    @unittest.skipUnless(os.name == 'posix', 'private POSIX job ledger')
    def test_recovery_rejects_unsafe_incomplete_or_changed_directory_before_commands(self):
        module = sys.modules[__name__]
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp).resolve() / 'state.json'
            store = self.fixture(path)
            directory = Path(store.reservation()['binding']['directory']['path'])
            targets = [path.parent, store.root, store.root / 'state.json']
            with mock.patch.object(module, 'command') as invoke:
                for target in targets:
                    mode = stat.S_IMODE(target.stat().st_mode)
                    target.chmod(mode | 0o044)
                    with self.assertRaisesRegex(RuntimeError, 'private'):
                        recover(path)
                    target.chmod(mode)
                lock = store.root / 'store.lock'
                lock.rename(store.root / 'missing.lock')
                with self.assertRaises(FileNotFoundError):
                    recover(path)
                self.assertFalse(lock.exists())
                (store.root / 'missing.lock').rename(lock)
                directory.rename(directory.with_name('renamed'))
                with self.assertRaises(OSError):
                    recover(path)
                invoke.assert_not_called()
            self.assertIsNotNone(store.reservation())

    @unittest.skipUnless(os.name == 'posix', 'rootless OCI identity namespace')
    def test_exact_container_identity_rename_mismatch_unknown_and_absence(self):
        module = sys.modules[__name__]
        saved = {'name': 'fixture', 'id': 'a' * 64, 'uid': os.getuid()}
        for exists, inspected, success in [
                ([False, False, False, False], None, True),
                ([True, True, False, False], 'a' * 64 + ' fixture', True),
                ([False, True], None, False), ([True, False], None, False),
                ([True, True], 'b' * 64 + ' fixture', False),
                ([True, True], 'a' * 64 + ' renamed', False),
                ([OSError('unknown runtime')], None, False)]:
            with self.subTest(exists=exists, inspected=inspected):
                with (mock.patch.object(module, 'container_exists', side_effect=exists),
                      mock.patch.object(module, 'command', return_value=mock.Mock(stdout=inspected)) as invoke):
                    if success:
                        self.assertTrue(clean_container(saved))
                    else:
                        with self.assertRaises((OSError, RuntimeError)):
                            clean_container(saved)
                        if inspected is None:
                            invoke.assert_not_called()
                        self.assertFalse(any(call.args[:2] == ('podman', 'rm') for call in invoke.call_args_list))
        with mock.patch.object(module, 'command') as invoke:
            with self.assertRaises(RuntimeError):
                clean_container({**saved, 'uid': os.getuid() + 1})
            invoke.assert_not_called()

    @unittest.skipUnless(os.name == 'posix', 'systemd/rootless OCI recovery fixture')
    def test_recovery_uses_saved_identities_not_fixture_or_derived_names(self):
        module = sys.modules[__name__]
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp).resolve() / 'state.json'
            store = self.fixture(path)
            binding = store.reservation()['binding']
            # A misleading old fixture file is not recovery authority.
            atomic_json(path, {'name': 'wrong', 'container_id': 'b' * 64})
            with (mock.patch.object(module, 'require_host') as preflight,
                  mock.patch.object(module, 'unit_state', return_value={
                      'LoadState': 'not-found', 'ActiveState': 'inactive', 'ControlGroup': ''}) as scope,
                  mock.patch.object(module, 'scope_query',
                                    return_value=mock.Mock(reason='exited', exit_code=1, survivors=(),
                                                           stdout=('LoadState=not-found\nActiveState=inactive\n'
                                                                   'ControlGroup=\n'))) as queried,
                  mock.patch.object(module, '_scope_empty', return_value=True) as proof,
                  mock.patch.object(module, 'clean_container', return_value=True) as cleanup):
                recover(path)
                self.assertEqual(proof.call_args.args, (binding,))
                cleanup.assert_called_once_with(binding['containers'][0])
                # The settling query is only exercised via the fixture's scope
                # proof; a mocked proof bypasses it, so invoke the captured query
                # to prove it uses the saved scope, not the misleading file.
                query = proof.call_args.kwargs['query']
                scope.assert_not_called()
                queried.assert_not_called()
                preflight.assert_not_called()
                query(binding['scope']['unit'])
                preflight.assert_called_once_with()
                scope.assert_called_once_with(binding['scope'])
                queried.assert_called_once_with(binding['scope']['unit'])
                with self.assertRaises(RuntimeError):
                    query('mizu-delegation-' + '0' * 32 + '.service')
            self.assertIsNone(store.reservation())

    @unittest.skipUnless(sys.platform == 'linux', 'Linux read-only scope proof')
    def test_synthetic_cleanup_uses_read_only_product_scope_observer(self):
        module = sys.modules[__name__]
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp).resolve() / 'state.json'
            store = self.fixture(path)  # terminal supervisor, reservation still held
            binding = store.runner_binding(store.reservation()['id'], store.reservation()['token'])
            root = path.parent / 'cgroup'
            group = root / binding['scope']['cgroup'].lstrip('/')
            group.mkdir(parents=True)
            (root / 'cgroup.controllers').write_text('cpu memory pids\n')
            events = group / 'cgroup.events'
            events.write_text('populated 1\n')  # surviving descendant, no direct process
            (group / 'cgroup.procs').write_text('')
            observed = mock.Mock(reason='exited', exit_code=0, survivors=(), stderr='', stdout=(
                'LoadState=loaded\nActiveState=inactive\nControlGroup=' + binding['scope']['cgroup'] + '\n'))
            product_proof = _scope_empty
            def proof(saved, **kwargs):
                return product_proof(saved, **(kwargs | {'cgroup_root': root}))
            with (mock.patch.object(module, 'require_host'),
                  mock.patch.object(module, 'unit_state', return_value={'LoadState': 'not-found'}),
                  mock.patch.object(module, 'command', return_value=observed) as query,
                  mock.patch.object(module, '_scope_empty', side_effect=proof),
                  mock.patch.object(module, 'clean_container', return_value=True)):
                with self.assertRaises(Denied):
                    recover(path)
                self.assertIsNotNone(store.reservation())
                events.unlink()
                with self.assertRaises(FileNotFoundError):
                    recover(path)
                self.assertIsNotNone(store.reservation())
                events.write_text('populated 0\n')
                recover(path)
                self.assertIsNone(store.reservation())
                self.assertEqual(query.call_count, 3)
                for call in query.call_args_list:
                    self.assertEqual(call.args[:4], ('systemctl', '--user', 'show', '--all'))

    @unittest.skipUnless(os.name == 'posix', 'private POSIX job ledger')
    def test_product_recovery_rejects_identity_drift_before_any_effects(self):
        for case in ('exact', 'job', 'token', 'inactive', 'unbound', 'container-id',
                     'namespace', 'run', 'scope', 'missing-binding', 'directory', 'execution', 'result'):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp).resolve() / 'state.json'
                if case == 'unbound':
                    store, pending, _ = create_job(path)
                    store.runner_finished(pending['id'], pending['token'], 'failed')
                else:
                    store = self.fixture(path, terminal=case != 'execution')
                reservation = store.reservation()
                binding = copy.deepcopy(reservation['binding'])
                job_id, token = reservation['id'], reservation['token']
                result = 'Recovery evidence'
                expected = 'fenced product settlement'
                if case == 'inactive':
                    seed_terminal_delegation_fixture(store, job_id, token, result)
                elif case == 'job':
                    job_id = '0' * 64
                elif case == 'token':
                    token = '0' * 64
                elif case == 'container-id':
                    binding['containers'][0]['id'] = 'e' * 64
                elif case == 'namespace':
                    binding['containers'][0]['uid'] += 1
                elif case == 'run':
                    binding['run_id'] = '0' * 32
                elif case == 'scope':
                    binding['scope']['unit'] = 'other.service'
                elif case == 'missing-binding':
                    binding = None
                elif case == 'directory':
                    directory = Path(binding['directory']['path'])
                    directory.rename(directory.with_name('replaced'))
                    directory.mkdir()
                elif case == 'result':
                    result = 'x' * (32 * 1024 + 1)
                if case in ('container-id', 'namespace', 'run', 'scope', 'missing-binding'):
                    expected = 'binding mismatched'
                before = (store.root / 'state.json').read_bytes()
                callbacks = [mock.Mock(return_value=True) for _ in range(4)]
                with mock.patch.object(store, 'runner_quiescent') as seal:
                    with self.assertRaises(Denied) as refused:
                        _recover_quiescent(store, job_id, token, result, binding=binding,
                                           attest_launch_fence=callbacks[0],
                                           attest_supervisor_settled=callbacks[1], query=callbacks[2],
                                           reconcile_container=callbacks[3], maximum=8192)
                    seal.assert_not_called()
                if case == 'exact' or expected == 'binding mismatched':
                    self.assertIn(expected, str(refused.exception))
                for callback in callbacks:
                    callback.assert_not_called()
                self.assertEqual((store.root / 'state.json').read_bytes(), before)

    @unittest.skipUnless(os.name == 'posix', 'private POSIX job ledger')
    def test_outstanding_launch_is_not_revoked_by_ledger_fences(self):
        # A disposable file-writing child stands in for an already admitted
        # external create/start command, NOT a real systemd/Podman runner.
        # Events force the launch AFTER attempted recovery, without sleeps.
        for phase in ('prepared', 'claimed'):
            with self.subTest(phase=phase), tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp).resolve() / 'state.json'
                store, saved, directory = create_job(path)
                credentials = saved['id'], saved['token']
                unit = 'mizu-delegation-' + saved['run_id'] + '.service'
                scope = {'unit': unit, 'cgroup': user_cgroup(unit)}
                container = fixture_container(saved, 'a' * 64)
                store.runner_prepare(*credentials, str(directory), scope, container)
                if phase == 'claimed':
                    store.runner_bind(*credentials, str(directory), scope, [{
                        'name': container['name'], 'id': 'd' * 64, 'uid': os.getuid()}],
                        authority_digest='b' * 64)
                    store.runner_started(*credentials, authority_digest='b' * 64)
                resume = threading.Event()
                marker = directory / 'late-resource'
                def delayed_launch():
                    if not resume.wait(5):
                        raise TimeoutError('fixture launch was not resumed')
                    command(sys.executable, '-c',
                            'import pathlib,sys; pathlib.Path(sys.argv[1]).touch()',
                            str(marker), seconds=5)
                with ThreadPoolExecutor(max_workers=1) as pool:
                    pending = pool.submit(delayed_launch)
                    try:
                        if phase == 'claimed':
                            store.runner_finished(*credentials, 'failed')
                            with self.assertRaises(Denied):
                                store.runner_recover_prepared(*credentials)
                        else:
                            intent = store.runner_recover_prepared(*credentials, container_id='d' * 64)
                        store = ledger(path)  # fence/report survives reopening
                        before = (store.root / 'state.json').read_bytes()
                        self.assertFalse(marker.exists())
                        if phase == 'claimed':
                            with self.assertRaisesRegex(Denied, 'fenced product settlement'):
                                _recover_quiescent(store, *credentials, 'Evidence',
                                                   binding=store.runner_binding(*credentials))
                        else:
                            # The saved ID has no store pin, so container
                            # absence is unprovable and the durable fence keeps
                            # the reservation; the late launch still completes.
                            with (mock.patch('mizu.delegation_systemd.stop') as stop,
                                  self.assertRaisesRegex(Denied, 'identity is unpinned')):
                                store.runner_prepared_quiescent(
                                    *credentials, 'Evidence', config=trusted_config())
                            stop.assert_not_called()
                        for action in (
                                lambda: store.runner_started(*credentials, authority_digest='b' * 64),
                                lambda: store.start('worker', 'another', saved['request'])):
                            with self.assertRaises(Denied):
                                action()
                        self.assertEqual((store.root / 'state.json').read_bytes(), before)
                    finally:
                        resume.set()
                    pending.result(timeout=10)
                self.assertTrue(marker.is_file())  # old launch still completes
                self.assertIsNotNone(ledger(path).reservation())

    @unittest.skipUnless(os.name == 'posix', 'private POSIX job ledger')
    def test_product_recovery_interrupted_before_proof_never_releases_on_retry(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp).resolve() / 'state.json'
            store = self.fixture(path)
            saved = store.reservation()
            before = (store.root / 'state.json').read_bytes()
            with mock.patch.object(store, '_load', side_effect=KeyboardInterrupt):
                with self.assertRaises(KeyboardInterrupt):
                    _recover_quiescent(store, saved['id'], saved['token'], 'Evidence', binding=saved['binding'])
            reopened = ledger(path)
            with self.assertRaisesRegex(Denied, 'fenced product settlement'):
                _recover_quiescent(reopened, saved['id'], saved['token'], 'Evidence', binding=saved['binding'])
            self.assertEqual(reopened.reservation(), saved)
            self.assertEqual((store.root / 'state.json').read_bytes(), before)

    @unittest.skipUnless(os.name == 'posix', 'private POSIX job ledger')
    def test_synthetic_cleanup_and_terminal_fixture_write_retry(self):
        module = sys.modules[__name__]
        for boundary in ('container', 'before-commit', 'after-commit'):
            with self.subTest(boundary=boundary), tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp).resolve() / 'state.json'
                store = self.fixture(path, containers=2)
                binding = store.reservation()['binding']
                remaining = {c['id'] for c in binding['containers']}
                interrupted = False
                def reconcile(container):
                    nonlocal interrupted
                    if boundary == 'container' and len(remaining) == 1 and not interrupted:
                        interrupted = True
                        raise OSError('interrupted after first removal')
                    remaining.discard(container['id'])
                    return True  # exact absence remains positive on retry
                original_save = DelegationJobs._save
                def uncertain_save(current, state):
                    if boundary == 'after-commit':
                        original_save(current, state)
                    raise OSError('interrupted handback acknowledgement')
                with (mock.patch.object(module, 'require_host'),
                      mock.patch.object(module, 'unit_state', return_value={'LoadState': 'not-found'}),
                      mock.patch.object(module, '_scope_empty', return_value=True),
                      mock.patch.object(module, 'clean_container', side_effect=reconcile) as cleanup):
                    if boundary == 'container':
                        with self.assertRaises(OSError):
                            recover(path)
                    else:
                        with mock.patch.object(DelegationJobs, '_save', uncertain_save):
                            with self.assertRaises(OSError):
                                recover(path)
                    self.assertEqual(ledger(path).reservation() is None, boundary == 'after-commit')
                    recover(path)  # reopen ledger; no persisted partial proof is reused
                    recover(path)  # uncertain success is resolved without any more callbacks
                    self.assertIsNone(ledger(path).reservation())
                    self.assertFalse(remaining)
                    self.assertEqual(cleanup.call_count, 2 if boundary == 'after-commit' else 4)

    @unittest.skipUnless(os.name == 'posix', 'systemd/rootless OCI recovery fixture')
    def test_settling_preflight_failure_still_attempts_all_container_cleanup_and_retries(self):
        # Synthetic cleanup must not skip saved OCI
        # cleanup when systemd preflight/settle fails. The settling query runs
        # inside the fixture's try/finally, so every saved container is
        # still attempted, but no terminal fixture is seeded without scope proof.
        module = sys.modules[__name__]
        for failure in ('require_host', 'unit_state', 'settle_kill', 'settle_stop',
                        'settle_reset', 'scope_show'):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp).resolve() / 'state.json'
                store = self.fixture(path, containers=2)
                binding = copy.deepcopy(store.reservation()['binding'])
                seen = []
                def tracking_cleanup(container):
                    seen.append(copy.deepcopy(container))
                    return True
                observed_show = mock.Mock(reason='exited', exit_code=1, survivors=(),
                                          stdout=('LoadState=not-found\nActiveState=inactive\n'
                                                  'ControlGroup=\n'))
                def settling_command(*argv, **kwargs):
                    sub = argv[2] if len(argv) > 2 else ''
                    if failure == 'settle_kill' and sub == 'kill':
                        raise RuntimeError('systemctl kill failed')
                    if failure == 'settle_stop' and sub == 'stop':
                        raise RuntimeError('systemctl stop failed')
                    if failure == 'settle_reset' and sub == 'reset-failed':
                        raise RuntimeError('systemctl reset-failed failed')
                    if failure == 'scope_show' and sub == 'show':
                        raise RuntimeError('systemctl show failed')
                    if sub == 'show':
                        return observed_show
                    return mock.Mock(reason='exited', exit_code=0, survivors=(), stdout='')
                require_patch = (mock.patch.object(module, 'require_host',
                                                   side_effect=RuntimeError('unsupported host'))
                                 if failure == 'require_host'
                                 else mock.patch.object(module, 'require_host'))
                if failure == 'unit_state':
                    unit_patch = mock.patch.object(module, 'unit_state',
                                                   side_effect=RuntimeError('unknown systemd identity'))
                elif failure.startswith('settle'):
                    unit_patch = mock.patch.object(module, 'unit_state', return_value={
                        'LoadState': 'loaded', 'ActiveState': 'active',
                        'ControlGroup': binding['scope']['cgroup']})
                else:
                    unit_patch = mock.patch.object(module, 'unit_state', return_value={
                        'LoadState': 'not-found', 'ActiveState': 'inactive', 'ControlGroup': ''})
                with (require_patch as preflight,
                      unit_patch as scope_state,
                      mock.patch.object(module, 'command', side_effect=settling_command) as settled,
                      mock.patch.object(module, 'clean_container', side_effect=tracking_cleanup) as cleanup):
                    # Real scope proof invokes the settling query; preflight/settle
                    # failures surface as scope-proof failures after cleanup.
                    with self.assertRaises((RuntimeError, Denied, OSError)):
                        recover(path)
                    # Exact per-container attempts in saved order, reservation held.
                    self.assertEqual(cleanup.call_count, 2)
                    self.assertEqual(seen, binding['containers'])
                    self.assertIsNotNone(store.reservation())
                    if failure == 'require_host':
                        scope_state.assert_not_called()
                        settled.assert_not_called()
                    elif failure == 'unit_state':
                        settled.assert_not_called()
                # Synthetic retry with passing scope proof seeds terminal test state and
                # reuses no persisted partial proof.
                with (mock.patch.object(module, 'require_host'),
                      mock.patch.object(module, 'unit_state', return_value={
                          'LoadState': 'not-found', 'ActiveState': 'inactive', 'ControlGroup': ''}),
                      mock.patch.object(module, '_scope_empty', return_value=True),
                      mock.patch.object(module, 'clean_container', return_value=True) as retry_cleanup):
                    recover(path)
                    self.assertIsNone(store.reservation())
                    self.assertEqual(retry_cleanup.call_count, 2)

    def prepared_fixture(self, path, uid_offset=0, prepared=True):
        store, reservation, directory = create_job(path)
        credentials = reservation['id'], reservation['token']
        container = fixture_container(reservation, 'a' * 64)
        container['uid'] += uid_offset
        name = container['name']
        scope = {'unit': name + '.service', 'cgroup': user_cgroup(name + '.service')}
        if prepared:
            store.runner_prepare(*credentials, str(directory), scope, container)
            store.runner_podman_pin(*credentials, {**mock_pin(), 'uid': container['uid']},
                                    authority_digest='b' * 64)
        cid = 'b' * 64
        # Mocked inspection reflects the Mizu-owned argv, never the decoy.
        _cfg, _spec = trusted_config(), create_spec(container)
        _argv = create_argv(_cfg, _spec) if uid_offset == 0 else None
        from mizu.platform import container_user
        observed = {'Id': cid, 'Name': name, 'Image': container['image'], 'RestartCount': 0,
                    'Config': {'CreateCommand': _argv if _argv is not None else container['config']['CreateCommand'],
                               'Cmd': ['sh'], 'Entrypoint': [],
                               'User': container_user(), 'Labels': {MARKER: container['marker']}},
                    'EffectiveCaps': [], 'BoundingCaps': [],
                    'HostConfig': {'NetworkMode': _cfg.sandbox.network, 'ReadonlyRootfs': True,
                        'Privileged': False, 'Binds': [], 'CapAdd': [],
                        'SecurityOpt': ['no-new-privileges'], 'PidsLimit': _cfg.sandbox.pids,
                        'Memory': _cfg.sandbox.memory_mb * 1024 * 1024,
                        'CpuPeriod': 100000, 'CpuQuota': _cfg.sandbox.cpus * 100000},
                    'Mounts': [], 'State': {'Status': 'configured', 'Running': False, 'Pid': 0,
                        'StartedAt': '0001-01-01T00:00:00Z', 'FinishedAt': '0001-01-01T00:00:00Z'}}
        observed['HostConfig']['LogConfig'] = {'Type': 'none'}
        runtime = {'name': [cid], 'marker': [cid], 'observed': observed}
        def invoke(*argv, **kwargs):
            if argv[:3] == ('podman', 'image', 'inspect'):
                return mock.Mock(stdout=container['image'])
            if argv[:2] == ('podman', 'create'):
                raise AssertionError('production create must not use the test command helper')
            if argv[:2] == ('podman', 'ps'):
                selector = argv[argv.index('--filter') + 1]
                expected = ('name=^/?' + name + '$' if selector.startswith('name=')
                            else 'label=' + MARKER + '=' + container['marker'])
                self.assertEqual(selector, expected)
                ids = runtime['name' if selector.startswith('name=') else 'marker']
                return mock.Mock(stdout='\n'.join(ids))
            if argv[:2] == ('podman', 'inspect'):
                self.assertIn(argv[-1], (name, cid))
                if isinstance(runtime['observed'], Exception):
                    raise runtime['observed']
                return mock.Mock(stdout=(runtime['observed'] if isinstance(runtime['observed'], str)
                                         else json.dumps(runtime['observed'])))
            if argv[:2] == ('podman', 'rm'):
                self.assertEqual(argv, ('podman', 'rm', cid))
                current = ledger(path).reservation()
                self.assertIsNotNone(current)
                self.assertEqual(current['intent']['id'], cid)  # durable BEFORE rm
                self.assertTrue(current['intent']['recovering'])
                runtime.update(name=[], marker=[])
                return mock.Mock(stdout=cid)
            if argv[:3] == ('podman', 'container', 'exists'):
                self.assertIn(argv[-1], (name, cid))
                return mock.Mock(exit_code=0 if runtime['name'] else 1)
            raise AssertionError(argv)
        return store, credentials, runtime, invoke

    @unittest.skipUnless(os.name == 'posix', 'private POSIX job ledger')
    def test_supervisor_cannot_start_a_prepared_or_recovering_child(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp).resolve() / 'state.json'
            store, credentials, runtime, invoke = self.prepared_fixture(path)
            intent = store.reservation()['intent']
            with mock.patch.object(subprocess, 'Popen') as launch:
                for stage in ('unbound', 'bound', 'recovering'):
                    if stage == 'bound':
                        store.runner_bind(*credentials, intent['directory']['path'], intent['scope'],
                            [{'name': intent['container']['name'], 'id': 'b' * 64, 'uid': os.getuid()}], authority_digest='b' * 64)
                    elif stage == 'recovering':
                        store.runner_recover_prepared(*credentials)
                    with self.assertRaisesRegex(RuntimeError, 'durable runner claim'):
                        supervise(path)
                launch.assert_not_called()

    @unittest.skipUnless(os.name == 'posix', 'private POSIX job ledger')
    def test_created_before_bind_and_uncertain_bind_write_recover_without_launch(self):
        module = sys.modules[__name__]
        # No bind, failed pre-replace bind, and committed-but-unacknowledged bind.
        for failure in ('interrupted', 'before', 'after'):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp).resolve() / 'state.json'
                store, credentials, runtime, invoke = self.prepared_fixture(path, prepared=False)
                reservation = store.reservation()
                directory = path.parent / reservation['run_id']
                name = runtime['observed']['Name']
                scope = {'unit': name + '.service', 'cgroup': user_cgroup(name + '.service')}
                save = store._save
                def uncertain(state):
                    binding = state['jobs'][credentials[0]]['binding']
                    if binding is not None:
                        if failure == 'after':
                            save(state)
                        raise OSError('injected bind acknowledgement loss')
                    save(state)
                from mizu.process import Result as _Result
                from mizu.fs import canonical as _canonical
                _pin = mock_pin()
                def fake_run(argv, *, timeout, maximum, env):
                    # Production argv only: the decoy CreateCommand never runs.
                    # Read the ledger file directly: runner_effect holds store.lock.
                    # The exact pin is already durably persisted before this call.
                    from mizu.fs import loads_finite as _loads
                    from mizu.delegation_create import create_argv as _argv
                    _state = _loads((store.root / 'state.json').read_bytes())
                    _intent = _state['jobs'][credentials[0]]['intent']
                    self.assertIsNotNone(_intent['podman_pin'])
                    self.assertEqual(_canonical(_intent['podman_pin']), _canonical(_pin))
                    self.assertEqual(_intent['attempts']['create'], {'state': 'issued', 'result': None})
                    _spec = {k: _intent['container'][k]
                             for k in ('name', 'image', 'marker', 'uid')}
                    self.assertEqual(list(argv), _argv(trusted_config(), _spec))
                    self.assertNotEqual(list(argv), _intent['container']['config']['CreateCommand'])
                    if failure == 'interrupted':
                        raise OSError('injected interruption after external create')
                    return _Result(0, 'b' * 64 + '\n', '', 'exited', 0)
                def interrupted(*argv, **kwargs):
                    return invoke(*argv, **kwargs)
                with (mock.patch.object(store, '_save', side_effect=uncertain),
                      mock.patch.object(module, 'command', side_effect=interrupted),
                      mock.patch('mizu.delegation_podman.capture', return_value=_pin),
                      mock.patch('mizu.delegation_podman.revalidate', return_value=_pin),
                      mock.patch('mizu.process.run', side_effect=fake_run)):
                    with self.assertRaises(OSError):
                        provision(store, reservation, directory, scope)
                # The exact pin is preserved after the uncertain create/bind.
                from mizu.fs import canonical as _canonical2
                _current = store.reservation()['intent']
                self.assertIsNotNone(_current['podman_pin'])
                self.assertEqual(_canonical2(_current['podman_pin']), _canonical2(_pin))
                self.assertEqual(store.reservation()['binding'] is not None, failure == 'after')
                def scope_empty(binding, *, query=None, maximum=None):
                    return query is not None  # only the settlement's exact proof is mocked empty
                with (mock.patch.object(module, 'require_host'),
                      mock.patch.object(module, 'unit_state', return_value={
                          'LoadState': 'not-found', 'ActiveState': 'inactive', 'ControlGroup': ''}),
                      mock.patch('mizu.delegation_systemd.stop'),
                      mock.patch('mizu.delegation_systemd.scope_query', return_value=mock.Mock()),
                      mock.patch('mizu.delegation_scope._scope_empty', side_effect=scope_empty),
                      mock.patch('mizu.delegation_podman.absent', return_value=True),
                      mock.patch.object(module, 'command', side_effect=invoke) as commands):
                    recover(path)
                    recover(path)
                    self.assertEqual(sum(c.args[:2] == ('podman', 'rm') for c in commands.call_args_list), 1)
                self.assertIsNone(store.reservation())
                self.assertEqual(store.status('worker', credentials[0])['execution'], 'cancelled')

    @unittest.skipUnless(os.name == 'posix', 'private POSIX job ledger')
    def test_provision_verifies_singleton_identity_before_bind(self):
        # The stdout ID is never claimed post hoc: provision must find exactly
        # the durable intent candidate and confirm its image/config/prelaunch
        # state before runner_bind. Any mismatch retains the hold unbound.
        module = sys.modules[__name__]
        for failure in ('mismatch-id', 'duplicate', 'wrong-image', 'wrong-command', 'running'):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp).resolve() / 'state.json'
                store, credentials, runtime, invoke = self.prepared_fixture(path, prepared=False)
                reservation = store.reservation()
                directory = path.parent / reservation['run_id']
                name = runtime['observed']['Name']
                scope = {'unit': name + '.service', 'cgroup': user_cgroup(name + '.service')}
                observed = runtime['observed']
                if failure == 'mismatch-id':
                    runtime.update(name=['b' * 64], marker=['c' * 64])
                elif failure == 'duplicate':
                    runtime['marker'] = ['b' * 64, 'c' * 64]
                elif failure == 'wrong-image':
                    observed['Image'] = 'c' * 64
                elif failure == 'wrong-command':
                    observed['Config']['CreateCommand'] = ['podman', 'create', '--evil']
                elif failure == 'running':
                    observed['State']['Running'] = True
                from mizu.process import Result as _Result2
                from mizu.fs import canonical as _canonical3
                _pin2 = mock_pin()
                def fake_create(argv, *, timeout, maximum, env):
                    # The exact pin is already durably persisted before this call.
                    from mizu.fs import loads_finite as _loads2
                    _state2 = _loads2((store.root / 'state.json').read_bytes())
                    _intent2 = _state2['jobs'][credentials[0]]['intent']
                    assert _intent2['podman_pin'] is not None
                    assert _canonical3(_intent2['podman_pin']) == _canonical3(_pin2)
                    assert _intent2['attempts']['create'] == {'state': 'issued', 'result': None}
                    return _Result2(0, 'b' * 64 + '\n', '', 'exited', 0)
                with (mock.patch.object(module, 'command', side_effect=invoke),
                      mock.patch('mizu.delegation_podman.capture', return_value=_pin2),
                      mock.patch('mizu.delegation_podman.revalidate', return_value=_pin2),
                      mock.patch('mizu.process.run', side_effect=fake_create)):
                    with self.assertRaises(RuntimeError):
                        provision(store, reservation, directory, scope)
                current = store.reservation()
                self.assertIsNotNone(current)
                self.assertIsNotNone(current['intent'])
                self.assertIsNone(current['binding'])
                self.assertEqual(current['intent']['container']['marker'], reservation['run_id'])
                # The exact pin is preserved after the failed singleton check.
                self.assertIsNotNone(current['intent']['podman_pin'])
                from mizu.fs import canonical as _canonical4
                self.assertEqual(_canonical4(current['intent']['podman_pin']), _canonical4(_pin2))

    @unittest.skipUnless(os.name == 'posix', 'private POSIX job ledger')
    def test_production_pin_mismatch_and_refusal_prevent_create(self):
        # The production adapter never creates with a missing/invalid pin:
        # a conflicting persisted pin or a refusing capture fails closed with
        # no external create. Cleanup stays test-owned; no handback is granted.
        from mizu.errors import Denied
        from mizu.fs import canonical as _canonical5
        for failure in ('mismatch', 'refusal', 'invalid'):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp).resolve() / 'state.json'
                store, credentials, runtime, invoke = self.prepared_fixture(path, prepared=False)
                reservation = store.reservation()
                directory = path.parent / reservation['run_id']
                name = runtime['observed']['Name']
                scope = {'unit': name + '.service', 'cgroup': user_cgroup(name + '.service')}
                module = sys.modules[__name__]
                from mizu.process import Result as _Result3
                def _fake(argv, *, timeout, maximum, env):
                    raise AssertionError('no external create with missing/invalid pin')
                if failure == 'mismatch':
                    # Prepare then durably pin the first identity; the
                    # production create capturing a different identity must
                    # fail closed before any external create.
                    container = fixture_container(reservation, 'a' * 64)
                    store.runner_prepare(*credentials, str(directory), scope, container)
                    first = mock_pin('first')
                    store.runner_podman_pin(*credentials, first, authority_digest='b' * 64)
                    capture_pin = mock_pin('second')
                    assert _canonical5(first) != _canonical5(capture_pin)
                    with (mock.patch.object(module, 'command', side_effect=invoke),
                          mock.patch('mizu.delegation_podman.capture', return_value=capture_pin),
                          mock.patch('mizu.delegation_podman.revalidate', return_value=capture_pin),
                          mock.patch('mizu.process.run', side_effect=_fake)):
                        with self.assertRaises(Denied):
                            production_create(store, reservation, scope, container)
                    current = store.reservation()
                    self.assertEqual(current['intent']['attempts']['create']['state'], 'not-issued')
                    self.assertIsNone(current['binding'])
                    self.assertEqual(_canonical5(current['intent']['podman_pin']), _canonical5(first))
                else:
                    if failure == 'refusal':
                        capture_patch = mock.patch('mizu.delegation_podman.capture',
                                                   side_effect=Denied('no pin'))
                    else:
                        capture_patch = mock.patch('mizu.delegation_podman.capture',
                                                   return_value={'pin': 'fixture'})
                    with (mock.patch.object(module, 'command', side_effect=invoke),
                          capture_patch,
                          mock.patch('mizu.delegation_podman.revalidate', return_value=mock_pin()),
                          mock.patch('mizu.process.run', side_effect=_fake)):
                        with self.assertRaises(Denied):
                            provision(store, reservation, directory, scope)
                    current = store.reservation()
                    self.assertEqual(current['intent']['attempts']['create']['state'], 'not-issued')
                    self.assertIsNone(current['binding'])
                    self.assertIsNone(current['intent']['podman_pin'])

    @unittest.skipUnless(os.name == 'posix', 'private POSIX job ledger')
    def test_prepared_unknown_candidates_never_remove_or_release(self):
        module = sys.modules[__name__]
        mutations = ['missing', 'renamed', 'duplicate', 'malformed-id', 'unobservable', 'malformed', 'duplicate-json', 'nonfinite',
                     'wrong-id', 'wrong-name', 'wrong-label', 'wrong-image', 'wrong-command',
                     'wrong-entrypoint', 'wrong-caps',
                     'writable', 'running', 'started', 'scope', 'namespace']
        for failure in mutations:
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp).resolve() / 'state.json'
                store, credentials, runtime, invoke = self.prepared_fixture(
                    path, uid_offset=1 if failure == 'namespace' else 0)
                observed = runtime['observed']
                fields = {'LoadState': 'not-found', 'ActiveState': 'inactive', 'ControlGroup': ''}
                if failure == 'missing':
                    runtime.update(name=[], marker=[])
                elif failure == 'renamed':
                    runtime['name'] = []
                elif failure == 'duplicate':
                    runtime['marker'] = ['b' * 64, 'c' * 64]
                elif failure == 'malformed-id':
                    runtime.update(name=['short'], marker=['short'])
                elif failure == 'unobservable':
                    runtime['observed'] = OSError('runtime unavailable')
                elif failure == 'malformed':
                    runtime['observed'] = {}
                elif failure == 'duplicate-json':
                    runtime['observed'] = '{"Id":"' + 'c' * 64 + '",' + json.dumps(observed)[1:]
                elif failure == 'nonfinite':
                    observed['Unknown'] = float('nan')
                elif failure == 'wrong-id':
                    observed['Id'] = 'c' * 64
                elif failure == 'wrong-name':
                    observed['Name'] = 'substitute'
                elif failure == 'wrong-label':
                    observed['Config']['Labels'] = {MARKER: 'c' * 32}
                elif failure == 'wrong-image':
                    observed['Image'] = 'c' * 64
                elif failure == 'wrong-command':
                    observed['Config']['CreateCommand'] = ['podman', 'create', '--evil']
                elif failure == 'wrong-entrypoint':
                    observed['Config']['Entrypoint'] = '/bin/sh'
                elif failure == 'wrong-caps':
                    observed['BoundingCaps'] = ['CAP_CHOWN']
                elif failure == 'writable':
                    observed['HostConfig']['ReadonlyRootfs'] = False
                elif failure == 'running':
                    observed['State']['Running'] = True
                elif failure == 'started':
                    observed['State']['StartedAt'] = '2026-01-01T00:00:00Z'
                elif failure == 'scope':
                    fields['LoadState'] = 'loaded'
                with (mock.patch.object(module, 'require_host'),
                      mock.patch.object(module, 'unit_state', return_value=fields),
                      mock.patch.object(module, 'command', side_effect=invoke) as commands):
                    with self.assertRaises((RuntimeError, OSError, KeyError, ValueError)):
                        recover(path)
                    self.assertFalse(any(c.args[:2] == ('podman', 'rm') for c in commands.call_args_list))
                self.assertIsNotNone(store.reservation())

    @unittest.skipUnless(os.name == 'posix', 'private POSIX job ledger')
    def test_prepared_settlement_uncertainty_retains_and_retry_releases(self):
        # The product settlement is ordered and retry-safe: an uncertain ID
        # write, a present container, an uncertain absence proof or a lost
        # terminal acknowledgement never releases the reservation early, and a
        # retry settles it exactly once.
        module = sys.modules[__name__]
        for failure in ('id-before', 'id-after', 'container-present',
                        'proof-uncertain', 'seal-after'):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp).resolve() / 'state.json'
                store, credentials, runtime, invoke = self.prepared_fixture(path)
                real_save = DelegationJobs._save
                def save(instance, state):
                    active = state['active']
                    candidate = state['jobs'][credentials[0]]['intent']
                    if (failure in ('id-before', 'id-after')
                            and candidate is not None and candidate['id'] is not None):
                        if failure == 'id-after':
                            real_save(instance, state)
                        raise OSError('injected ID write uncertainty')
                    real_save(instance, state)
                    if failure == 'seal-after' and active is None:
                        raise OSError('injected seal acknowledgement loss')
                def scope_empty(binding, *, query=None, maximum=None):
                    if query is None:
                        return False  # prelaunch scope: the test-only removal still runs
                    if failure == 'proof-uncertain':
                        raise Denied('injected absence uncertainty')
                    return True
                with (mock.patch.object(module, 'require_host'),
                      mock.patch.object(module, 'unit_state', return_value={
                          'LoadState': 'not-found', 'ActiveState': 'inactive', 'ControlGroup': ''}),
                      mock.patch.object(module, 'command', side_effect=invoke),
                      mock.patch.object(DelegationJobs, '_save', new=save),
                      mock.patch('mizu.delegation_systemd.stop'),
                      mock.patch('mizu.delegation_systemd.scope_query', return_value=mock.Mock()),
                      mock.patch('mizu.delegation_scope._scope_empty', side_effect=scope_empty),
                      mock.patch('mizu.delegation_podman.absent',
                                 side_effect=lambda *args: failure != 'container-present')):
                    with self.assertRaises((OSError, Denied)):
                        recover(path)
                self.assertEqual(store.reservation() is None, failure == 'seal-after')
                with (mock.patch.object(module, 'require_host'),
                      mock.patch.object(module, 'unit_state', return_value={
                          'LoadState': 'not-found', 'ActiveState': 'inactive', 'ControlGroup': ''}),
                      mock.patch.object(module, 'command', side_effect=invoke),
                      mock.patch('mizu.delegation_systemd.stop'),
                      mock.patch('mizu.delegation_systemd.scope_query', return_value=mock.Mock()),
                      mock.patch('mizu.delegation_scope._scope_empty', return_value=True),
                      mock.patch('mizu.delegation_podman.absent', return_value=True)):
                    recover(path)
                    recover(path)
                self.assertIsNone(store.reservation())


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_mutually_exclusive_group(required=True)
    actions.add_argument('--prepare', action='store_true')
    actions.add_argument('--live', type=Path)
    actions.add_argument('--recover', type=Path)
    actions.add_argument('--supervise', type=Path)
    args = parser.parse_args()
    if args.prepare:
        provision_package_lists()
        command('sudo', '-n', 'apt-get', '-y', '-qq', 'install', 'podman', 'uidmap',
                'slirp4netns', 'fuse-overlayfs', seconds=90, maximum=32768)
    elif args.live:
        live(args.live)
    elif args.recover:
        recover(args.recover)
    else:
        supervise(args.supervise)
