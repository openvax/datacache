"""Run with python -m examples.versioned_datasets; no network required."""

import csv
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

from datacache import VersionedDatasetRegistry, inspect_bundle


def main():
    with TemporaryDirectory() as temporary:
        root = Path(temporary)
        upstream = root / 'upstream'
        upstream.mkdir()
        assets = {}
        for name, content in [('records.csv', b'id,sequence\n1,ACGT\n'),
                              ('manifest.json', b'{"release":"2026-09"}\n'),
                              ('source.txt', b'example source\n')]:
            source = upstream / name
            source.write_bytes(content)
            assets[name] = dict(url=source.as_uri(), size=len(content),
                                sha256=sha256(content).hexdigest())
        datasets = {
            name: dict(default_version='2026-09', versions={'2026-09': selected})
            for name, selected in [
                ('single', {'records.csv': assets['records.csv']}),
                ('pair', {k: assets[k] for k in ('records.csv', 'manifest.json')}),
                ('multi', assets),
            ]
        }
        registry = VersionedDatasetRegistry(datasets, cache_root=root / 'shared')
        assert registry.inspect('single').status == 'missing'
        assert not (root / 'shared').exists()
        for name in datasets:
            paths = registry.download(name)
            assert set(paths) == set(datasets[name]['versions']['2026-09'])
            assert registry.inspect(name).verified
        with open(registry.local_path('pair', asset='records.csv'), newline='') as handle:
            rows = list(csv.DictReader(handle))
        assert rows == [{'id': '1', 'sequence': 'ACGT'}]
        registry.download('pair', force=True)
        for source in upstream.iterdir():
            source.unlink()
        consumer = VersionedDatasetRegistry(datasets, cache_root=root / 'shared')
        for name in datasets:
            consumer.download(name)  # Verified reuse with no upstream available.
            assert consumer.inspect(name).verified
            assert inspect_bundle(consumer.store_path(name)).status == 'available'
        print('Three dataset shapes installed, shared, and inspected offline.')


if __name__ == '__main__':
    main()
