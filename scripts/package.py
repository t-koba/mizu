#!/usr/bin/env python3
"""Build deterministic, inspectable source archives without runtime/private state."""
from __future__ import annotations

import argparse
import datetime
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import stat
import sys
import tarfile
import zipfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'src'))
from mizu import NODE_MINIMUM, __version__
from mizu.distribution import read_source_file, source_files as inventory


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def source_files(output: Path):
    for relative, path in inventory(ROOT):
        if output in path.parents:
            continue
        data, info = read_source_file(ROOT, relative)
        yield relative.as_posix(), data, 0o755 if info.st_mode & 0o111 else 0o644


LOCKS = {'pi': ROOT / 'adapters/pi/package-lock.json',
         'pi-durable': ROOT / 'adapters/pi-durable/package-lock.json'}
REQUIRED = {'pi': ('@earendil-works/pi-coding-agent', '@earendil-works/pi-ai'),
            'pi-durable': ('@earendil-works/chord', '@earendil-works/pi-ai',
                           '@earendil-works/pi-coding-agent', '@earendil-works/pi-durable')}


def validate_locks(locks=LOCKS, required=REQUIRED, source_bytes=None):
    """Validate reviewed adapter locks from safe reads or captured source bytes."""
    pinned = {}
    for adapter, lock in locks.items():
        if source_bytes is None and not lock.exists():
            raise ValueError(f'Strict release requires reviewed adapters/{adapter}/package-lock.json; run scripts/lock-pi.sh first')
        relative = lock.relative_to(ROOT).as_posix() if source_bytes is not None else None
        if source_bytes is not None and relative not in source_bytes:
            raise ValueError(f'Strict release requires reviewed adapters/{adapter}/package-lock.json; run scripts/lock-pi.sh first')
        try:
            if source_bytes is None:
                data, _info = read_source_file(lock.parent, Path(lock.name))
            else:
                data = source_bytes[relative]
            content = json.loads(data.decode("utf-8"))
        except (OSError, ValueError) as exc:
            raise ValueError(f'Dependency lock adapters/{adapter}/package-lock.json is unreadable') from exc
        version = content.get('lockfileVersion') if isinstance(content, dict) else None
        if (type(version) is not int or version < 2
                or not isinstance(content.get('packages'), dict) or not content['packages']):
            raise ValueError(f'Dependency lock adapters/{adapter}/package-lock.json is incomplete')
        packages = content['packages']
        for name in required[adapter]:
            item = packages.get('node_modules/' + name)
            if not isinstance(item, dict) or not item.get('version') or not item.get('integrity'):
                raise ValueError(f'Lock adapters/{adapter}/package-lock.json must pin reviewed Pi packages with registry integrity')
        versions = set()
        for key, item in packages.items():
            installed = key.rsplit('node_modules/', 1)[-1]
            if installed.startswith('@earendil-works/') and installed.count('/') == 1:
                version = item.get('version') if isinstance(item, dict) else None
                if not version or not item.get('integrity'):
                    raise ValueError(f'Lock adapters/{adapter}/package-lock.json must pin reviewed Pi packages with registry integrity')
                versions.add(version)
        if len(versions) != 1:
            raise ValueError(f'Lock adapters/{adapter}/package-lock.json mixes @earendil-works versions; keep one stable version')
        pinned[adapter] = next(iter(versions))
    if len(set(pinned.values())) != 1:
        raise ValueError('Both adapter locks must use the same @earendil-works version; regenerate them together')
    return pinned


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, default=ROOT / 'dist')
    parser.add_argument('--release', action='store_true', help='Require a complete dependency lock before building a public release')
    args = parser.parse_args()
    output = args.output.resolve()
    if output == ROOT or output in ROOT.parents:
        parser.error('Output must not be the source root or its ancestor')
    epoch = int(os.environ.get('SOURCE_DATE_EPOCH', '0'))
    if epoch < 0:
        parser.error('SOURCE_DATE_EPOCH cannot be negative')
    files = list(source_files(output))
    source_bytes = {name: data for name, data, _mode in files}
    if args.release:
        try:
            validate_locks(source_bytes=source_bytes)
        except (OSError, ValueError) as exc:
            parser.error(str(exc))
    lock_names = {adapter: lock.relative_to(ROOT).as_posix()
                  for adapter, lock in sorted(LOCKS.items())}
    lock_data = {adapter: source_bytes[name] for adapter, name in lock_names.items()
                 if name in source_bytes}
    both_present = len(lock_data) == len(LOCKS)
    metadata = {'name': 'mizu', 'version': __version__, 'kind': 'locked-source' if both_present else 'source-unlocked',
                'node_minimum': NODE_MINIMUM, 'dependency_lock_present': both_present,
                'dependency_locks': {adapter: sha(data) for adapter, data in sorted(lock_data.items())},
                'integration_acceptance': 'See docs/VALIDATION.md; no live acceptance implied by packaging'}
    files.append(('DISTRIBUTION.json', (json.dumps(metadata, indent=2) + '\n').encode(), 0o644))
    files.sort(key=lambda x: x[0])
    manifest = ''.join(f'{sha(data)}  {name}\n' for name, data, mode in files).encode()
    files.append(('MANIFEST.sha256', manifest, 0o644))
    files.sort(key=lambda x: x[0])
    output.mkdir(parents=True, exist_ok=True)
    stem = 'mizu-' + __version__
    tarpath, zippath = output / (stem + '.tar.gz'), output / (stem + '.zip')
    with tarpath.open('wb') as raw, gzip.GzipFile(fileobj=raw, filename='', mode='wb', mtime=epoch) as compressed:
        with tarfile.open(fileobj=compressed, mode='w', format=tarfile.PAX_FORMAT) as archive:
            for name, data, mode in files:
                info = tarfile.TarInfo(stem + '/' + name)
                info.size, info.mode, info.mtime = len(data), mode, epoch
                info.uid = info.gid = 0
                info.uname = info.gname = ''
                archive.addfile(info, io.BytesIO(data))
    date = datetime.datetime.fromtimestamp(max(epoch, 315532800), datetime.timezone.utc).timetuple()[:6]
    with zipfile.ZipFile(zippath, 'w', compression=zipfile.ZIP_DEFLATED, compresslevel=9) as archive:
        for name, data, mode in files:
            info = zipfile.ZipInfo(stem + '/' + name, date_time=date)
            info.create_system = 3
            info.external_attr = (stat.S_IFREG | mode) << 16
            info.compress_type = zipfile.ZIP_DEFLATED
            archive.writestr(info, data)
    sums = ''.join(f'{sha(path.read_bytes())}  {path.name}\n' for path in (tarpath, zippath))
    (output / 'SHA256SUMS').write_text(sums)
    print(json.dumps({'archives': [str(tarpath), str(zippath)], 'files': len(files), 'kind': metadata['kind']}, indent=2))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
