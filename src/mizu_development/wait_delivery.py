"""Reverse pins for shared wait evidence, always under records.lock.

A forward settlement is the durable recovery key. Pin before registration,
release before deleting the terminal settlement. The worker result queue
has its own exact acknowledgement route and does not acquire these pins.
"""
from contextlib import suppress

from mizu.errors import Denied, LimitExceeded
from mizu.fs import atomic_write, digest, sync_dir
from mizu.shared_records import Delivery, RECORD_BYTES, SharedRecords, _token

REFERENCES = "shared-record-receipts/wait-references"
_INDEXED = b"1\n"


def reference_name(record_id):
    return f"{REFERENCES}/{digest(record_id.encode())}"


def _pin(shared, run, record_id):
    # The caller validated the run ID using _path or _decode. A pin is a
    # directory entry; create and sync it before committing the forward record.
    name = reference_name(record_id)
    shared._parents(f"{name}/{run}/entry", create=True)
    sync_dir(shared.root / name)


def _ensure_index(shared):
    """Rebuild a missing index from bounded current forward settlements."""
    from mizu.delivery_settlement import _registrations
    from mizu.storage_runs import Scan

    name = f"{REFERENCES}/indexed"
    raw = shared._read(name, len(_INDEXED))
    if raw == _INDEXED:
        return
    if raw is not None:
        raise Denied("Invalid wait delivery reference index")
    from . import project_config

    for row in _registrations(shared.root, Scan(shared.root), deployment=project_config):
        if not isinstance(row, str):
            for _, entries in _families(row['manifests']):
                for entry in entries:
                    _pin(shared, row['run'], entry['record_id'])
    shared._parents(name, create=True)
    atomic_write(shared.root / name, _INDEXED, exclusive=True)


def _retire_unpinned(shared, name, entry, writer):
    marker = f"{name}/retired"
    binding = entry.ack_token.encode()
    raw = shared._read(marker, len(binding))
    if raw is not None and raw != binding:
        raise Denied("Retired wait delivery binding mismatch")
    if not shared._parents(f"{name}/entry"):
        # The digest directory is already gone: retirement completed and its
        # removal was the last durable step. Persist the parent once more so a
        # crash between rmdir and its sync remains replayable.
        try:
            sync_dir((shared.root / name).parent)
        except FileNotFoundError:
            pass
        return
    from mizu.delivery_settlement import _path
    from mizu.storage_runs import Scan
    # Registration holds records.lock through the forward write. Only an
    # absent row proves a pin never backed dispatch. A present row retains
    # regardless of contents, so never decode another run's full manifest.
    retained = False
    for pin in Scan(shared.root).children(shared.root / name):
        if pin.name == "retired":
            continue
        try:
            _path(shared.root, pin.name).lstat()
        except FileNotFoundError:
            try:
                pin.rmdir()
                sync_dir(pin.parent)
            except FileNotFoundError:
                pass
            except OSError:
                retained = True
        except (Denied, OSError):
            retained = True
        else:
            retained = True
    if retained:
        return
    if raw is not None:
        shared._retire(entry.record_id, writer=writer, role=entry.role,
                      expected_digest=entry.record_digest)
        (shared.root / marker).unlink()
    (shared.root / name).rmdir()
    sync_dir((shared.root / name).parent)


def retire(shared, envelope, computed):
    """Record source release under records.lock using the exact delivery binding."""
    holder, identity = envelope["subject"]["holder"], envelope["id"]
    entry = Delivery(holder, identity, computed, _token(holder, identity, computed))
    _ensure_index(shared)
    name = reference_name(entry.record_id)
    marker = f"{name}/retired"
    binding = entry.ack_token.encode()
    if shared._read(marker, len(binding)) is None:
        shared._parents(marker, create=True)
        atomic_write(shared.root / marker, binding, exclusive=True)
    _retire_unpinned(shared, name, entry, envelope["writer"])


def _discard_pin(root, run, source, entry):
    """Remove one run pin and complete deferred retirement where unblocked."""
    shared = source._shared_store(root)
    name = reference_name(entry.record_id)
    if shared._parents(f"{name}/entry"):
        pin = shared.root / name / run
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
    _retire_unpinned(shared, name, entry, source.WRITER)


def _families(manifests):
    from .work_wait_results import SHARED

    for family, source in SHARED.items():
        if entries := manifests.get(family):
            yield source, entries


def pin_manifest(root, run, manifests, attempted):
    shared = SharedRecords(root)
    for source, entries in _families(manifests):
        for entry in entries:
            raw = shared._read(shared.record_name(entry.record_id), RECORD_BYTES)
            if raw is None or digest(raw) != entry.record_digest:
                raise Denied("Missing or changed wait delivery at registration")
            # Even a failed directory sync can leave the run pin on disk.
            attempted.append((source, entry))
            _pin(shared, run, entry.record_id)


def rollback(root, run, attempted):
    """Best effort after proven noncommit; supersession retries orphan removal."""
    if not attempted:
        return
    for source, entry in attempted:
        with suppress(Denied, LimitExceeded, OSError, ValueError):
            _discard_pin(root, run, source, entry)
    with suppress(OSError):
        sync_dir(root / REFERENCES)


def release(root, row):
    for source, entries in _families(row['manifests']):
        for raw in entries:
            _discard_pin(root, row['run'], source, Delivery(**raw))
