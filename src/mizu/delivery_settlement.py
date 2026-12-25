"""Host-only, exact delivery settlement for actual executions.

One canonical bounded file per run lives outside disposable run directories.
Receipt registration precedes dispatch; neither selectors nor readiness register.
Only live finalization records selections, and only Context revocation plus
successful exec cleanup records closure. Recovery replays message appends only
from those boundaries, never from a result, seal, process or missing pointer. Uncertain files
remain roots; corrupt/over-budget inventories stop maintenance without truncation.
"""
from dataclasses import asdict
import re
import stat

from . import message_acks
from .errors import Denied, LimitExceeded
from .fs import (ATOMIC_WRITE_TEMP_PREFIX, MAX_FRAME, atomic_write, canonical, digest, identifier,
                 loads_finite, lock, reuse_owned_locks, safe_read, sync_dir)
from .shared_records import MANIFEST_ROWS, RECORD_BYTES, Delivery, SharedRecords

DIRECTORY = 'delivery-settlements'
#: Receipt-pinned waits and optional successful message-ack appends.
FAMILIES = ('ci', 'proposal', 'messages')
_CI_REFERENCES = "shared-record-receipts/ci-wait-references"
_CI_INDEXED = b"1\n"
_RUN = re.compile(r'[0-9a-f]{32}\Z')
_FIELDS = {'schema', 'run', 'role', 'manifests', 'selected', 'effects', 'closed', 'finalized'}
_STATES = {'unresolved', 'succeeded', 'not-selected', 'check-join', 'bounded', 'source-unavailable'}


def _path(root, run):
    if not isinstance(run, str) or not _RUN.fullmatch(run):
        raise Denied('Invalid delivery settlement run')
    return root / DIRECTORY / (run + '.json')


def _validate(row, run):
    if (type(row) is not dict or set(row) != _FIELDS or type(row['schema']) is not int
            or row['schema'] != 1 or row['run'] != run or not _RUN.fullmatch(run)
            or type(row['closed']) is not bool or type(row['finalized']) is not bool):
        raise Denied('Invalid delivery settlement binding')
    identifier(row['role'])
    for field in ('manifests', 'effects'):
        families = set(row[field]) if type(row[field]) is dict else set()
        if not {'ci'} <= families or not families <= set(FAMILIES):
            raise Denied('Invalid delivery settlement families')
    selected = row['selected']
    if selected is not None and (type(selected) is not dict
                                 or set(selected) != set(row['manifests'])):
        raise Denied('Invalid delivery settlement selection')
    if selected is None and row['finalized']:
        raise Denied('Delivery finalized without selections')
    for family, entries in row['manifests'].items():
        if type(entries) is not list or len(entries) > MANIFEST_ROWS:
            raise Denied('Invalid delivery settlement manifest')
        try:
            if family == 'messages':
                if selected is None or not entries:
                    raise Denied('Message acknowledgement requires a selection boundary')
                allowed = message_acks.manifest(row['role'], entries)
            else:
                manifest = tuple(Delivery(**entry) for entry in entries)
                allowed = SharedRecords._manifest(row['role'], manifest)
        except (TypeError, ValueError) as exc:
            raise Denied('Invalid delivery settlement manifest') from exc
        effects = row['effects'][family]
        if (type(effects) is not dict or set(effects) != set(allowed)
                or any(type(value) is not str or value not in _STATES for value in effects.values())):
            raise Denied('Invalid delivery settlement effects')
        if selected is None:
            if any(value != 'unresolved' for value in effects.values()):
                raise Denied('Delivery effect without selection boundary')
        else:
            tokens = selected[family]
            if (type(tokens) is not list or any(type(t) is not str for t in tokens)
                    or len(tokens) != len(set(tokens)) or not set(tokens) <= set(allowed)):
                raise Denied('Invalid delivery settlement tokens')
            if family == 'messages' and set(tokens) != set(allowed):
                raise Denied('Message settlement must bind only selected sources')
            for token, state in effects.items():
                if ((token not in tokens and state != 'not-selected')
                        or (token in tokens and state == 'not-selected')
                        or (state in ('check-join', 'bounded') and family != 'ci')
                        or (state == 'source-unavailable' and family != 'messages')):
                    raise Denied('Invalid delivery settlement disposition')
    if len(canonical(row)) > MAX_FRAME:
        raise LimitExceeded('Delivery settlement exceeds frame bound')
    return row


def _read(root, run):
    path = _path(root, run)
    raw = safe_read(root, path.relative_to(root).as_posix(), MAX_FRAME)
    return _decode(raw, run)


def _decode(raw, run):
    try:
        envelope = loads_finite(raw)
        if (type(envelope) is not dict or set(envelope) != {'record', 'digest'}
                or envelope['digest'] != digest(canonical(envelope['record']))):
            raise Denied('Delivery settlement digest mismatch')
        row = _validate(envelope['record'], run)
    except (ValueError, TypeError, KeyError, RecursionError) as exc:
        raise Denied('Corrupt delivery settlement') from exc
    if canonical(envelope) != raw:
        raise Denied('Noncanonical delivery settlement')
    return row


def _write(root, row, *, exclusive=False):
    _validate(row, row['run'])
    raw = canonical({'record': row, 'digest': digest(canonical(row))})
    if len(raw) > MAX_FRAME:
        raise LimitExceeded('Delivery settlement exceeds frame bound')
    path = _path(root, row['run'])
    # Persist the registry directory before publishing a pin in it.
    path.parent.mkdir(mode=0o700, exist_ok=True)
    if not stat.S_ISDIR(path.parent.lstat().st_mode):
        raise Denied('Unsafe delivery settlement directory')
    if exclusive:
        sync_dir(root)
    atomic_write(path, raw, exclusive=exclusive)


def _ci_reference_name(record_id):
    return f"{_CI_REFERENCES}/{digest(record_id.encode())}"


def _pin_ci(shared, run, record_id):
    # The caller validated the run ID using _path or _decode. A pin is a
    # directory entry; create and sync it before committing the forward record.
    name = _ci_reference_name(record_id)
    shared._parents(f"{name}/{run}/entry", create=True)
    sync_dir(shared.root / name)


def _index_ci(shared):
    """Enroll pre-index registrations once under records.lock, not on hot reads."""
    from .storage_runs import Scan

    name = f"{_CI_REFERENCES}/indexed"
    raw = shared._read(name, len(_CI_INDEXED))
    if raw == _CI_INDEXED:
        return
    if raw is not None:
        raise Denied("Invalid CI delivery reference index")
    for row in _registrations(shared.root, Scan(shared.root)):
        if not isinstance(row, str):
            for entry in row['manifests']['ci']:
                _pin_ci(shared, row['run'], entry['record_id'])
    shared._parents(name, create=True)
    atomic_write(shared.root / name, _CI_INDEXED, exclusive=True)


def _retire_unpinned_ci(shared, name, entry):
    marker = f"{name}/retired"
    binding = entry.ack_token.encode()
    raw = shared._read(marker, len(binding))
    if raw is not None and raw != binding:
        raise Denied("Retired CI delivery binding mismatch")
    if not shared._parents(f"{name}/entry"):
        # The digest directory is already gone: retirement completed and its
        # removal was the last durable step. Persist the parent once more so a
        # crash between rmdir and its sync remains replayable.
        try:
            sync_dir((shared.root / name).parent)
        except FileNotFoundError:
            pass
        return
    from .storage_runs import Scan
    observed = [path.name for path in Scan(shared.root).children(shared.root / name)]
    candidates = [ref_name for ref_name in observed if ref_name != "retired"]
    if candidates:
        # Reclaim interrupted pre-dispatch pins without scanning historical
        # SharedRecords: register holds records.lock across pin plus forward
        # row, so a pin whose run has no durable forward row never backed
        # dispatch. Only this retired delivery's run IDs are inspected. A
        # forward row that exists and lists this record backs a live
        # registration; corrupt, uncertain or unlisted evidence retains.
        remaining = []
        for run in candidates:
            if not _RUN.fullmatch(run):
                remaining.append(run)
                continue
            forward = shared.root / DIRECTORY / (run + ".json")
            try:
                forward.lstat()
            except FileNotFoundError:
                pin = shared.root / name / run
                try:
                    pin.rmdir()
                except FileNotFoundError:
                    pass
                except OSError:
                    remaining.append(run)
                    continue
                try:
                    sync_dir(pin.parent)
                except FileNotFoundError:
                    pass
                continue
            except OSError:
                remaining.append(run)
                continue
            remaining.append(run)
        for run in remaining:
            if not _RUN.fullmatch(run):
                return
            try:
                row = _read(shared.root, run)
            except (Denied, LimitExceeded, OSError, ValueError, TypeError, KeyError,
                    RecursionError):
                return
            try:
                listed = any(raw_entry["record_id"] == entry.record_id
                             for raw_entry in row["manifests"]["ci"])
            except (TypeError, KeyError):
                return
            if listed:
                return
            return
    if raw is not None:
        shared._retire(entry.record_id, writer="host.ci", role=entry.role,
                      expected_digest=entry.record_digest)
        (shared.root / marker).unlink()
    (shared.root / name).rmdir()
    sync_dir((shared.root / name).parent)


def retire_ci(shared, entry):
    """Record a committed waiter supersession, under records.lock."""
    _index_ci(shared)
    name = _ci_reference_name(entry.record_id)
    marker = f"{name}/retired"
    binding = entry.ack_token.encode()
    if shared._read(marker, len(binding)) is None:
        shared._parents(marker, create=True)
        atomic_write(shared.root / marker, binding, exclusive=True)
    _retire_unpinned_ci(shared, name, entry)


def _discard_ci_pin(root, shared, run, entry):
    """Remove one run pin and complete deferred retirement where unblocked."""
    name = _ci_reference_name(entry.record_id)
    if shared._parents(f"{name}/entry"):
        pin = root / name / run
        try:
            pin.rmdir()
        except FileNotFoundError:
            pass
        try:
            sync_dir(pin.parent)
        except FileNotFoundError:
            pass
    # Also replay cleanup when the group is already absent. Its parent may
    # still need a directory flush after an earlier rmdir/sync interruption.
    _retire_unpinned_ci(shared, name, entry)


def _unpin_ci(root, row):
    from mizu_development.ci_waits import _shared_store

    shared = _shared_store(root)
    for raw in row['manifests']['ci']:
        entry = Delivery(**raw)
        _discard_ci_pin(root, shared, row['run'], entry)


def register(context):
    manifests = {'ci': context.ci_wait_manifest}
    if context.proposal_wait_manifest:
        manifests['proposal'] = context.proposal_wait_manifest
    if not any(manifests.values()):
        return
    for entries in manifests.values():
        SharedRecords._manifest(context.role.name, entries)
    row = {'schema': 1, 'run': context.run_dir.name, 'role': context.role.name,
           'manifests': {family: [asdict(e) for e in entries] for family, entries in manifests.items()},
           'selected': None,
           'effects': {family: {e.ack_token: 'unresolved' for e in entries}
                       for family, entries in manifests.items()},
           'closed': False, 'finalized': False}
    root = context.project.root
    _path(root, row['run'])
    with lock(root / "locks" / "records.lock"):
        shared = SharedRecords(root)
        for entry in manifests['ci']:
            raw = shared._read(shared.record_name(entry.record_id), RECORD_BYTES)
            if raw is None or digest(raw) != entry.record_digest:
                raise Denied("Missing or changed CI delivery at registration")
        pinned: list = []
        try:
            for entry in manifests['ci']:
                _pin_ci(shared, row['run'], entry.record_id)
                pinned.append(entry)
            # Set before publication: an ambiguous write must not erase a pin.
            # Dispatch is permitted only after the forward record commits.
            context.delivery_settlement_run = row['run']
            _write(root, row, exclusive=True)
        except BaseException:
            # A failed registration must not leave pins without a forward
            # record: without that sole recovery record a later unpin has no
            # replay key and the envelope could stay pinned forever. When the
            # forward record is absent the pins just created are orphans; undo
            # only this run's directories and complete a deferred retirement
            # that is now unblocked. An ambiguous write that did commit keeps
            # both the run binding and its pins for the normal close path.
            try:
                path = _path(root, row['run'])
                try:
                    path.lstat()
                    committed = True
                except FileNotFoundError:
                    committed = False
                except OSError:
                    # Uncertain: retain pins rather than risk removing a
                    # committed recovery record's only references.
                    committed = True
                if not committed:
                    from mizu_development.ci_waits import _shared_store as _ci_shared_store

                    discard_shared = _ci_shared_store(root)
                    for entry in pinned:
                        try:
                            _discard_ci_pin(root, discard_shared, row['run'], entry)
                        except (Denied, LimitExceeded, OSError, ValueError):
                            # Best effort: retain rather than mask the
                            # original registration failure with cleanup noise.
                            # A remaining orphan without a forward record
                            # stays fail-closed until repaired by hand.
                            pass
                    if getattr(context, 'delivery_settlement_run', None) == row['run']:
                        try:
                            delattr(context, 'delivery_settlement_run')
                        except AttributeError:
                            pass
                    # Persist orphan removal before the caller retries: a crash
                    # between rmdir and its sync is covered by the per-pin
                    # directory syncs above, not by a missing forward record.
                    try:
                        sync_dir(root / _CI_REFERENCES)
                    except OSError:
                        pass
            except BaseException:
                pass
            raise


def _owned(context):
    run = getattr(context, 'delivery_settlement_run', None)
    if run is None:
        return None
    row = _read(context.project.root, run)
    if row['role'] != context.role.name or run != context.run_dir.name:
        raise Denied('Delivery settlement Context mismatch')
    return row


def begin(context, finished):
    eligible = not (finished.get('wait_for_check') or finished.get('bound')
                    or getattr(context, 'bound_hit', None))
    entries = []
    if eligible:
        try:
            selected = context.message_acks.selected(finished)
        except (AttributeError, ValueError, TypeError):
            selected = []
        entries = selected or []
    row = _owned(context)
    if row is None:
        if not entries:
            return
        allowed = message_acks.manifest(context.role.name, entries)
        tokens = sorted(allowed)
        row = {'schema': 1, 'run': context.run_dir.name, 'role': context.role.name,
               'closed': False, 'finalized': False,
               'manifests': {'ci': [], 'messages': entries},
               'selected': {'ci': [], 'messages': tokens},
               'effects': {'ci': {}, 'messages': dict.fromkeys(tokens, 'unresolved')}}
        context.delivery_settlement_run = row['run']
        _write(context.project.root, row, exclusive=True)
        return
    if row['selected'] is not None or row['closed']:
        raise Denied('Delivery settlement already selected or closed')
    tokens = set(finished.get('ack_events', []))
    row['selected'] = {}
    for family, effects in row['effects'].items():
        row['selected'][family] = sorted(tokens & effects.keys())
        for token in effects:
            if token not in tokens:
                effects[token] = 'not-selected'
            elif family == 'ci':
                if finished.get('wait_for_check'):
                    effects[token] = 'check-join'
                elif finished.get('bound') or getattr(context, 'bound_hit', None):
                    effects[token] = 'bounded'
    if entries:
        if 'messages' in row['manifests']:
            raise Denied('Message acknowledgement already selected')
        allowed = message_acks.manifest(context.role.name, entries)
        message_tokens = sorted(allowed)
        row['manifests']['messages'] = entries
        row['selected']['messages'] = message_tokens
        row['effects']['messages'] = dict.fromkeys(message_tokens, 'unresolved')
    _write(context.project.root, row)


def succeeded(context, family):
    """Call only after the existing family receipt operation returned normally.

    Exceptions (including a partially written batch) leave unresolved effects.
    In particular no receipt probing or source-current bypass is used on replay.
    """
    row = _owned(context)
    if row is None or family not in row['effects']:
        return
    if row['selected'] is None or row['closed']:
        raise Denied('No open delivery settlement selection')
    changed = False
    for token in row['selected'][family]:
        if row['effects'][family][token] == 'unresolved':
            row['effects'][family][token] = 'succeeded'
            changed = True
    if changed:
        _write(context.project.root, row)


def finalized(context):
    row = _owned(context)
    if row is not None:
        if row['selected'] is None:
            raise Denied('No delivery settlement selection')
        row['finalized'] = True
        _write(context.project.root, row)


def _pending_messages(row):
    return (row['closed'] and row['finalized']
            and 'unresolved' in row['effects'].get('messages', {}).values())


def _wait_result_lookup(project, store, source):
    from mizu_development import work_wait_results

    try:
        result = store.message(source.id, 'host')
    except Denied:
        return lambda _: None
    if 'removed' in result:
        return lambda _: None
    event = work_wait_results.replay_wait_event(project, result)
    event_id = result['body']['wait_event']
    return lambda selected: event if selected == event_id else None


def _append_messages(store, row, *, project=None):
    effects = row['effects']['messages']
    entries = message_acks.manifest(row['role'], row['manifests']['messages'])
    changed = False
    try:
        for token in row['selected']['messages']:
            if effects[token] != 'unresolved':
                continue
            source = entries[token]
            if source.queue == 'work_wait_results':
                if project is None:
                    raise Denied('Work wait result acknowledgement replay needs the project')
                from mizu_development import work_wait_results

                ack_id = token[:32]
                lookup = _wait_result_lookup(project, store, source)
                settled = work_wait_results.process_ack(
                    store, ack_id, wait_event_lookup=lookup, source=source)
                if settled is None:
                    applied = source.append(store, row['role'], token)
                    if applied:
                        lookup = _wait_result_lookup(project, store, source)
                        settled = work_wait_results.process_ack(
                            store, ack_id, wait_event_lookup=lookup, source=source)
                    else:
                        settled = work_wait_results.process_ack(
                            store, ack_id, wait_event_lookup=lookup, source=source)
                        if settled is None:
                            effects[token] = 'source-unavailable'
                            changed = True
                            continue
                if settled is None:
                    raise Denied('Work wait result acknowledgement did not settle')
                effects[token] = 'succeeded'
                changed = True
                continue
            applied = source.append(store, row['role'], token)
            effects[token] = 'succeeded' if applied else 'source-unavailable'
            changed = True
    finally:
        if changed:
            _write(store.root, row)


def terminal(row):
    return (row['closed'] and row['finalized'] and row['selected'] is not None
            and all(state != 'unresolved' for effects in row['effects'].values()
                    for state in effects.values()))


def cleanup(root, run, *, queues=None, project=None):
    """Exact idempotent replay after the durable terminal boundary only."""
    path = _path(root, run)
    with lock(root / "locks" / "records.lock"):
        try:
            path.lstat()
        except FileNotFoundError:
            return
        row = _read(root, run)
        if _pending_messages(row):
            if queues is None:
                raise Denied('Message acknowledgement replay needs queue declarations')
            # Confirm the closed success boundary before making an append
            # visible. A partially applied batch retries exact operation IDs.
            sync_dir(path.parent)
            _append_messages(queues, row, project=project)
        if terminal(row):
            # Recover an ambiguous terminal write before releasing any pin,
            # then release pins before removing the sole recovery record. A
            # crash during unpin/retirement replays from this forward row;
            # deleting it first would strand pins and envelopes with no key.
            # Backup checks each persisted forward registration, including
            # terminal leftovers, so release stays covered until it is gone.
            sync_dir(path.parent)
            _unpin_ci(root, row)
            # The release above is durably complete (per-pin and retirement
            # directory syncs); only then remove the recovery record.
            path.unlink()
            sync_dir(path.parent)


def closed(context):
    """Caller revoked Context execution under its mutex and closed exec."""
    with context.mutex:
        if (not context.closed or context.exec_session is not None
                or context.operation_active.is_set() or not context.joins_idle.is_set()):
            raise Denied('Delivery settlement requires closed Context execution')
    row = _owned(context)
    if row is not None:
        row['closed'] = True
        _write(context.project.root, row)
        if _pending_messages(row):
            cleanup(context.project.root, row['run'], queues=context.project.kernel_queues,
                    project=context.project)
        else:
            cleanup(context.project.root, row['run'])


def _registrations(root, scan):
    for path in scan.children(root / DIRECTORY):
        raw = scan.raw(path)
        if path.name.startswith(ATOMIC_WRITE_TEMP_PREFIX):
            yield path.name
        elif path.suffix != '.json' or not _RUN.fullmatch(path.stem):
            raise Denied('Unknown delivery settlement registry entry')
        else:
            yield _decode(raw, path.stem)


def inventory(root, scan):
    """Use maintenance's existing aggregate entry/byte budgets, never truncate.

    All records, including corrupt records and terminal cleanup leftovers, are
    inspected before maintenance acts. Invalid data stops it globally, including
    already-committed quarantine deletion. Backup retains these raw bytes.
    """
    pins, settled, temporary = set(), [], []
    for row in _registrations(root, scan):
        if isinstance(row, str):
            temporary.append(row)
        elif terminal(row):
            settled.append(row['run'])
        else:
            pins.add(row['run'])
            if _pending_messages(row):
                settled.append(row['run'])
    return pins, settled, temporary


def backup_preflight(root, scan):
    """Refuse backups that would omit a trusted settlement reference.

    Corrupt settlement bytes with safe filenames remain opaque backup evidence;
    valid rows must retain their exact run, source records and success receipts.
    The caller supplies its aggregate bounded scan to keep backup work governed
    by storage's existing limits.
    """
    from . import shared_records

    source_store = shared_records.SharedRecords(root)
    source_digests = {}
    verified_receipts = set()
    for path in scan.children(root / DIRECTORY):
        raw = scan.raw(path)
        if path.name.startswith(ATOMIC_WRITE_TEMP_PREFIX):
            continue
        if path.suffix != ".json" or not _RUN.fullmatch(path.stem):
            raise Denied("Backup refused: unknown delivery settlement member")
        target = root / "runs" / path.stem
        try:
            target_info = target.lstat()
        except FileNotFoundError as exc:
            raise Denied("Backup refused: missing settlement run evidence") from exc
        if (not stat.S_ISDIR(target_info.st_mode)
                or getattr(target_info, "st_file_attributes", 0) & 0x400):
            raise Denied("Backup refused: unsafe settlement run evidence")
        try:
            row = _decode(raw, path.stem)
        except (Denied, LimitExceeded):
            # Corrupt bytes are still backed up for repair; they cannot
            # authorize a claim about which source records are required.
            continue
        for family, entries in row["manifests"].items():
            if family == 'messages':
                continue  # queue contents/operation receipts are in the queue store, not SharedRecords
            for entry in entries:
                record_id, expected = entry["record_id"], entry["record_digest"]
                if record_id in source_digests:
                    if source_digests[record_id] != expected:
                        raise Denied("Backup refused: conflicting settlement source digests")
                else:
                    source_digests[record_id] = expected
                    source_raw = source_store._read(source_store.record_name(record_id),
                                                    shared_records.RECORD_BYTES)
                    if source_raw is None or digest(source_raw) != expected:
                        raise Denied("Backup refused: missing or changed settlement source")
                if row["effects"][family][entry["ack_token"]] != "succeeded":
                    continue
                receipt_key = (entry["role"], record_id, expected)
                if receipt_key in verified_receipts:
                    continue
                verified_receipts.add(receipt_key)
                receipt_raw = source_store._read(
                    source_store._receipt_name(entry["role"], record_id), shared_records.RECEIPT_BYTES)
                if receipt_raw is None:
                    raise Denied("Backup refused: missing settlement success receipt")
                try:
                    receipt = shared_records.loads_finite(receipt_raw)
                except (ValueError, TypeError, UnicodeError) as exc:
                    raise Denied("Backup refused: corrupt settlement success receipt") from exc
                if (type(receipt) is not dict
                        or set(receipt) != {"role", "record_id", "record_digest", "acknowledged_at"}
                        or receipt["role"] != entry["role"]
                        or receipt["record_id"] != record_id
                        or receipt["record_digest"] != expected):
                    raise Denied("Backup refused: mismatched settlement success receipt")
                shared_records._time(receipt["acknowledged_at"])
                if shared_records._bytes(receipt, shared_records.RECEIPT_BYTES) != receipt_raw:
                    raise Denied("Backup refused: noncanonical settlement success receipt")

def recover(root, settled, temporary, *, queues=None, project=None):
    """Under maintenance exclusions, replay closed message appends and terminal cleanup, and abandon temps.

    atomic_write renames, never links, its temporary. A leftover .new- file is
    not a committed registration or update; it cannot authorize dispatch. Its
    bytes/shape were charged and checked by inventory before any cleanup.
    """
    with reuse_owned_locks((root / "locks" / "records.lock",)):
        for run in settled:
            cleanup(root, run, queues=queues, project=project)
    for name in temporary:
        (root / DIRECTORY / name).unlink()
    if temporary:
        sync_dir(root / DIRECTORY)
