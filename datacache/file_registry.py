"""Fixed-path single-file registry for applications with established caches.

Unlike bundle stores, this preserves legacy files and a root manifest.
The caller owns trusted dataset definitions; writers serialize per root. Use bundles for transactional multi-file data.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path

from .filesystem import file_lock, write_json
from .download import fetch_file
from .integrity import sha256_stream


class VersionedFileRegistry:
    """Download + cache for versioned, version-pinned external datasets.

    Parameters
    ----------
    datasets
        Mapping of ``name -> spec`` where each spec has::

            {
                "filename": "local_name.tsv",      # name on disk (post-decompress)
                "urls": {"v23": "https://...zip", "latest": "https://..."},
                "default_version": "v23",          # used when caller passes version=None
                "description": "...",              # optional, for status()
            }

    cache_dir : callable
        Zero-argument callable returning the cache root ``pathlib.Path`` or
        ``str`` (created on demand; construction creates nothing). The on-disk
        layout is ``<cache>/<name>/<version>/<filename>`` plus a
        ``<cache>/manifest.json`` provenance file.
    error_cls : type, optional
        Exception type raised for unknown datasets/versions and download
        failures. Defaults to ``RuntimeError``; consumers may pass their own
        subclass to preserve their public error type.
    """

    def __init__(self, datasets, *, cache_dir, error_cls=RuntimeError):
        self._datasets = datasets
        self._cache_dir = cache_dir
        self._error_cls = error_cls

    # -- dataset / version resolution --

    def _dataset(self, name: str) -> dict:
        try:
            return self._datasets[name]
        except KeyError:
            known = ", ".join(sorted(self._datasets))
            raise self._error_cls(f"unknown dataset {name!r}; known: {known}") from None

    def resolve_version(self, name: str, version: str | None = None) -> str:
        """Return the concrete version for *name*, applying its default."""
        spec = self._dataset(name)
        if version is None:
            version = spec["default_version"]
        if version not in spec["urls"]:
            avail = ", ".join(sorted(spec["urls"]))
            raise self._error_cls(f"{name!r} has no version {version!r}; available: {avail}")
        return version

    # -- cache paths / manifest --

    @staticmethod
    def _read_manifest_at(path: Path) -> dict:
        try:
            manifest = json.loads(path.read_text())
            return manifest if isinstance(manifest, dict) else {}
        except (json.JSONDecodeError, OSError):
            return {}

    def local_path(self, name: str, version: str | None = None) -> Path:
        """Expected cache path for *name*/*version* (may not exist yet)."""
        version = self.resolve_version(name, version)
        spec = self._dataset(name)
        return Path(self._cache_dir()) / name / version / spec["filename"]

    def is_cached(self, name: str, version: str | None = None) -> bool:
        """Whether name/version's file is present at local_path.

        Checks presence only, not integrity: nothing is hashed, downloaded or
        written. Raises error_cls for an unknown dataset or version.
        """
        return self.local_path(name, version).is_file()

    # -- fetch --

    def download(
        self, name: str, version: str | None = None, *, force: bool = False, **download_options
    ) -> Path:
        """Fetch a fixed path, serializing writers and forwarding fetch_file options.

        Ordinary cache hits neither hash nor write. Explicit integrity options
        validate cache hits. New bytes and the root receipt publish separately.
        """
        version = self.resolve_version(name, version)
        spec = self._dataset(name)
        root = Path(self._cache_dir())
        dest = root / name / version / spec["filename"]
        url = spec["urls"][version]

        # Ordinary legacy hits need neither a lock file nor a new receipt.
        check_hit = any(download_options.get(key) is not None for key in (
            'expected_sha256', 'expected_size', 'validator', 'expire_after',
        ))
        if not force and not check_hit and dest.is_file():
            return dest
        root.mkdir(parents=True, exist_ok=True)
        with file_lock(root / '.datacache-file-registry.lock'):
            previous = dest.stat() if dest.is_file() else None
            if previous is not None and not force and not check_hit:
                return dest
            try:
                fetch_file(url, destination=dest, force=force, **download_options)
            except Exception as error:
                raise self._error_cls(f"failed to download {name} ({url}): {error}") from error
            # fetch_file publishes by atomic replacement. A validated hit or
            # stale fallback keeps the same file and its original receipt.
            current = dest.stat()
            if previous is not None and os.path.samestat(previous, current):
                return dest
            with dest.open("rb") as handle:
                digest, _ = sha256_stream(handle)
            manifest_path = root / 'manifest.json'
            manifest = self._read_manifest_at(manifest_path)
            manifest[name] = {
                "version": version, "url": url, "path": str(dest),
                "bytes": current.st_size, "sha256": digest,
                "downloaded_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            }
            write_json(manifest_path, manifest)
        return dest

    def ensure(self, name: str, version: str | None = None, **download_options) -> Path:
        """Return a local path to *name*/*version*, downloading if absent."""
        return self.download(name, version, **download_options)

    def status(self) -> list[dict]:
        """Report each default file, omitting receipts for other versions."""
        root = Path(self._cache_dir())
        manifest = self._read_manifest_at(root / "manifest.json")
        rows = []
        for name, spec in sorted(self._datasets.items()):
            default_v = spec["default_version"]
            path = root / name / default_v / spec["filename"]
            cached = path.is_file()
            record = manifest.get(name, {})
            if not cached or not isinstance(record, dict) or record.get("version") != default_v:
                record = {}
            rows.append(
                {
                    "name": name,
                    "description": spec.get("description", ""),
                    "default_version": default_v,
                    "available_versions": sorted(spec["urls"]),
                    "cached": cached,
                    "cached_version": record.get("version"),
                    "url": record.get("url"),
                    "bytes": record.get("bytes"),
                    "sha256": record.get("sha256"),
                    "downloaded_at": record.get("downloaded_at"),
                    "path": str(path),
                }
            )
        return rows
