"""Transactional caller-built artifacts with durable raw-input dependencies."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
from urllib.parse import urlsplit
from uuid import uuid4

from .bundle_store import (
    CHUNK_SIZE, INVALID_STORE_ERRORS, MANIFEST, BundleStore, absolute_source_url, check_expected, check_tree,
    discard_private_directory, hash_file, local_file_identity, normalize_source_identity,
    parent_directories, private_directory, require_directory, source_identity_matches,
    user_key, validate_distinct_paths, validate_file_record,
    validate_no_sidecar_collisions, validate_relative_name,
)
from .download import validate_download_options
from .filesystem import (
    CLONE_UNSUPPORTED_ERRNOS,
    clone_file,
    open_regular,
    path_present,
    read_json,
    write_json,
)
from .integrity import FileValidationError, validate_expectations, sha256_stream
from . import provenance
from .space import translate_enospc
from .staging import normal_creation_mode
from .streaming import validate_size_within_limit

INPUTS = '.datacache-inputs.json'
FORMAT = 1


def _json_copy(value):
    # Reject non-JSON identities and NaNs, and detach from caller mutation.
    return json.loads(json.dumps(value, sort_keys=True, allow_nan=False))


def _fingerprint(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, allow_nan=False).encode()).hexdigest()


def _inventory(mapping):
    if not isinstance(mapping, dict) or not mapping:
        raise ValueError('sources and outputs must be nonempty mappings')
    for name in mapping:
        validate_relative_name(name)
    validate_distinct_paths(mapping)
    return mapping


def _expectations(spec):
    if not isinstance(spec, dict) or set(spec) - {'sha256', 'size'}:
        raise ValueError('output expectations must contain only sha256 and size')
    digest, size = spec.get('sha256'), spec.get('size')
    validate_expectations(digest, size)
    return dict(sha256=digest.lower() if digest else None, size=size)


def _transform(value):
    if (not isinstance(value, dict) or set(value) - {'version', 'options'} or
            not isinstance(value.get('version'), str) or not value['version']):
        raise ValueError('transform requires a nonempty version and optional JSON options')
    return dict(version=value['version'], options=_json_copy(value.get('options', {})))


def _definition(sources, transform, outputs):
    normalized, acquisition = {}, {}
    for name, spec in _inventory(sources).items():
        if not isinstance(spec, dict) or set(spec) - {'url', 'path', 'sha256', 'size', 'source_identity'}:
            raise ValueError('source metadata supports url or path, sha256, size and source_identity')
        if ('url' in spec) == ('path' in spec):
            raise ValueError('each source requires exactly one of url or path')
        expected = _expectations({key: spec[key] for key in ('sha256', 'size') if key in spec})
        if 'path' in spec:
            origin = local_file_identity(spec['path'])
            acquisition[name] = ('path', str(Path(spec['path']).absolute()))
        else:
            origin = spec['url']
            if not isinstance(origin, str) or not origin:
                raise ValueError('source URL must be a nonempty string')
            origin = absolute_source_url(origin)
            parts = urlsplit(origin)
            if parts.scheme not in ('http', 'https', 'ftp', 'file'):
                raise ValueError('source URL must use HTTP(S), FTP or file')
            if parts.scheme == 'file':
                if parts.netloc not in ('', 'localhost') or parts.query or parts.fragment:
                    raise ValueError('local file URLs cannot have remote hosts, queries or fragments')
                # Imported here: urllib.request loads http.client, email and ssl.
                from urllib.request import url2pathname
                acquisition[name] = ('path', str(Path(url2pathname(parts.path)).absolute()))
            else:
                acquisition[name] = ('url', origin)
        normalized[name] = dict(expected, identity=_fingerprint(origin), origin=provenance.redact_url(origin))
        if 'source_identity' in spec:
            normalized[name]['source_identity'] = normalize_source_identity(spec['source_identity'])
    validate_no_sidecar_collisions(normalized)
    output_specs = {name: _expectations(spec) for name, spec in _inventory(outputs).items()}
    return dict(sources=normalized, transform=_transform(transform), outputs=output_specs), acquisition


def _recorded_definition(value):
    if not isinstance(value, dict) or set(value) != {'sources', 'transform', 'outputs'}:
        raise ValueError('invalid materialization dependency definition')
    for spec in _inventory(value['sources']).values():
        if not isinstance(spec, dict) or set(spec) - {'source_identity'} != {'origin', 'identity', 'sha256', 'size'}:
            raise ValueError('invalid source dependency definition')
        _expectations({key: spec[key] for key in ('sha256', 'size')})
        validate_expectations(spec['identity'], None)
        if spec['identity'] is None or not isinstance(spec['origin'], str):
            raise ValueError('source identity and origin are required')
        if 'source_identity' in spec:
            normalize_source_identity(spec['source_identity'])
    for spec in _inventory(value['outputs']).values():
        _expectations(spec)
    if _transform(value['transform']) != value['transform']:
        raise ValueError('invalid transform definition')
    return value


def _reuse_definition(definition, requested):
    # Keep actual acquisition origins in receipts. Only completed bundles may
    # substitute a caller assertion for the URL; private inputs and partial
    # downloads remain keyed by the full original source definition.
    sources = {}
    for name, spec in definition['sources'].items():
        ignored = (('identity', 'origin') if 'source_identity' in requested['sources'].get(name, {})
                   else ('source_identity',))
        sources[name] = {key: value for key, value in spec.items() if key not in ignored}
    return dict(definition, sources=sources)


def _source_records(value, definition):
    if not isinstance(value, dict) or set(value) != set(definition):
        raise ValueError('source receipt inventory disagrees with definition')
    for name, record in value.items():
        if not isinstance(record, dict):
            raise ValueError('invalid source receipt')
        observed = {key: record.get(key) for key in ('sha256', 'size')}
        check_expected(name, validate_file_record(observed), definition[name])
        trusted = definition[name]['sha256'] is not None
        if (record.get('identity') != definition[name]['identity'] or
                record.get('origin') != definition[name]['origin'] or
                not source_identity_matches(record, definition[name]) or
                record.get('verified') is not trusted or
                not isinstance(record.get('fetched_at'), str)):
            raise ValueError('source receipt identity or trust disagrees with definition')
        transport = record.get('transport')
        if transport is not None:
            from .resume import valid_validator
            if not valid_validator(transport):
                raise ValueError('invalid validated transport metadata')
    return value


@dataclass(frozen=True)
class MaterializationInspection:
    """Frozen read-only status of the current bundle of derived outputs and its sources.

    Returned by ``inspect_materialization``.

    Attributes
    ----------
    path : str
        Materialization store directory path string.
    status : {"available", "missing", "invalid", "inaccessible"}
        Overall store status.
    verified : bool
        ``True`` only when every output file matched caller-trusted hashes
        during this inspection.
    bundle : str or None
        Directory path of the current bundle generation, or ``None``.
    files : dict[str, FileInspection]
        Per-output ``FileInspection`` results.
    sources : dict[str, dict]
        Per-source receipt records reporting raw observed hashes, sizes,
        redacted origins, URL identity fingerprints, optional caller-declared
        ``source_identity``, acquisition time, acquisition-time trusted
        verification flag, and any validated transport metadata.
    transform : dict or None
        Recorded transform metadata (``{"version": ..., "options": ...}``).
    error : Exception or None
        Underlying validation or OS exception when unavailable.
    """
    path: str
    status: str
    verified: bool = False
    bundle: object = None
    files: dict = field(default_factory=dict)
    sources: dict = field(default_factory=dict)
    transform: object = None
    error: object = None


def _check_bundle(store, directory, expected=None, *, verify_files=True):
    receipt = read_json(directory / MANIFEST, limit=None, unique_keys=True)
    if not isinstance(receipt, dict) or receipt.get('format') != FORMAT:
        raise ValueError('unrecognized materialization receipt')
    definition = _recorded_definition(receipt.get('definition'))
    if (expected is not None and
            _fingerprint(_reuse_definition(definition, expected)) !=
            _fingerprint(_reuse_definition(expected, expected))):
        raise FileValidationError(directory, 'dependency identity changed; use force=True to refresh')
    sources = _source_records(receipt.get('sources'), definition['sources'])
    outputs = receipt.get('outputs')
    if not isinstance(outputs, dict) or set(outputs) != set(definition['outputs']):
        raise ValueError('output receipt inventory disagrees with definition')
    for name, record in outputs.items():
        check_expected(name, validate_file_record(record), definition['outputs'][name])
    trusted = expected['outputs'] if expected is not None else None
    hashed = check_tree(directory, outputs, parent_directories(outputs), ignore=(MANIFEST,),
                        hash_contents=verify_files)
    # Only a hash the caller supplied verifies an output; the receipt's own doesn't.
    files = {name: value.inspection(verified=bool(verify_files and trusted and trusted[name]['sha256']))
             for name, value in hashed.items()}
    verified = verify_files and trusted is not None and all(spec['sha256'] for spec in trusted.values())
    return MaterializationInspection(str(store.path), 'available', bool(verified), str(directory),
                                      files, sources, definition['transform'])


def inspect_materialization(destination, sources=None, *, transform=None, outputs=None, verify_files=True):
    """Inspect a materialization store's current bundle offline without writes, locks, or source access.

    Supply all three of ``sources``, ``transform``, and ``outputs`` to validate
    the requested dependency identity, or omit all three for receipt-only
    consistency checks.

    Parameters
    ----------
    destination : str or os.PathLike
        Managed materialization store directory.
    sources : Mapping[str, dict] or None, optional
        Source definitions (must be supplied together with ``transform`` and
        ``outputs``, or all three omitted).
    transform : dict or None, optional
        Transform specification ``{"version": str, "options": JSON}``.
    outputs : Mapping[str, dict or None] or None, optional
        Declared output inventory with optional ``sha256`` / ``size``.
    verify_files : bool, optional
        If ``True`` (default), hash output payloads. If ``False``, check
        inventory, file types, and sizes without reading payloads
        (``verified`` is always ``False``).

    Returns
    -------
    MaterializationInspection
        Frozen inspection result for the current bundle.
    """
    if not isinstance(verify_files, bool):
        raise ValueError('verify_files must be a boolean')
    supplied = sum(value is not None for value in (sources, transform, outputs))
    if supplied not in (0, 3):
        raise ValueError('provide sources, transform and outputs together, or omit all three')
    expected = _definition(sources, transform, outputs)[0] if supplied else None
    return _inspect_materialization(destination, expected, verify_files=verify_files)


def _inspect_materialization(destination, expected, *, verify_files=True):
    path = Path(destination)
    store = BundleStore(path, 'materialization')
    try:
        bundle = store.current_bundle()
        if bundle is None:
            return MaterializationInspection(str(path), 'missing')
        return _check_bundle(store, bundle, expected, verify_files=verify_files)
    except PermissionError as error:
        return MaterializationInspection(str(path), 'inaccessible', error=error)
    except INVALID_STORE_ERRORS as error:
        return MaterializationInspection(str(path), 'invalid', error=error)


def _input_directory(store, definition):
    return store / ('.inputs-%s-%s' % (_fingerprint(definition['sources']), user_key()))


def _cleanup_inputs(store, definition, retain_sources):
    if not retain_sources:
        discard_private_directory(_input_directory(store, definition))


def stage_local_file(source, directory, target, spec, options):
    """Stage a local regular file into ``target`` via CoW clone when supported, else byte-copy.

    When the underlying filesystem supports copy-on-write cloning (APFS
    ``fclonefileat`` on macOS or ``FICLONE`` on Linux), clones ``source`` into
    a private temporary file without duplicating data blocks, then verifies its
    SHA-256 and byte size on the cloned private file so caller edits to
    ``source`` cannot affect the staged bytes or receipt. Falls back
    transparently to streaming byte-copy across filesystems or when cloning is
    unsupported.

    Parameters
    ----------
    source : str or os.PathLike
        Path to the caller-owned local regular file.
    directory : Path
        Private staging directory holding temporary staging files.
    target : Path
        Destination path inside ``directory`` to replace atomically.
    spec : dict
        Expected ``sha256`` and ``size`` dictionary from the definition.
    options : dict
        Validated transfer options (``show_progress``, ``chunk_size``,
        ``progress_callback``).

    Returns
    -------
    dict
        Observed ``{"sha256": str, "size": int}`` record of the staged bytes.
    """
    temporary = directory / ('.copy-' + uuid4().hex)
    read_flags = os.O_RDONLY | getattr(os, 'O_BINARY', 0)
    try:
        with os.fdopen(open_regular(source, read_flags), 'rb') as handle:
            cloned = False
            try:
                clone_file(handle.fileno(), temporary, mode=0o600)
                cloned = True
            except OSError as error:
                if error.errno not in CLONE_UNSUPPORTED_ERRNOS:
                    raise
            if cloned:
                # Hash the cloned private inode, not source, so concurrent caller
                # mutations to source can never diverge from the recorded receipt.
                with os.fdopen(open_regular(temporary, read_flags), 'rb') as cloned_handle:
                    digest, size = sha256_stream(
                        cloned_handle,
                        total=os.fstat(cloned_handle.fileno()).st_size,
                        show_progress=options['show_progress'],
                        label='Verifying',
                        chunk_size=options.get('chunk_size', CHUNK_SIZE),
                        progress_callback=options.get('progress_callback'),
                    )
            else:
                with open(temporary, 'xb', opener=lambda p, f: os.open(p, f, 0o600)) as output:
                    digest, size = sha256_stream(
                        handle,
                        total=os.fstat(handle.fileno()).st_size,
                        show_progress=options['show_progress'],
                        label='Copying',
                        chunk_size=options.get('chunk_size', CHUNK_SIZE),
                        writer=output,
                        progress_callback=options.get('progress_callback'),
                    )
                    output.flush()
                    os.fsync(output.fileno())
        observed = dict(sha256=digest, size=size)
        check_expected(temporary, observed, spec)
        os.replace(temporary, target)
        return observed
    finally:
        temporary.unlink(missing_ok=True)


def _acquire_inputs(directory, definition, acquisition, options, *, force=False):
    from .download import fetch_file
    private_directory(directory)
    receipt_path = directory / INPUTS
    try:
        records = read_json(receipt_path, limit=None, unique_keys=True) if path_present(receipt_path) else {}
        if not isinstance(records, dict) or set(records) - set(definition):
            raise FileValidationError(receipt_path, 'invalid private input receipt')
    except (ValueError, RecursionError) as error:
        if not force:
            raise FileValidationError(
                receipt_path, 'invalid private input receipt; use force=True to repair') from error
        # Unrecorded inputs are checked or acquired again below.
        records = {}
        write_json(receipt_path, records)
    paths = {}
    for name, spec in definition.items():
        target = directory / name
        for parent in reversed(target.relative_to(directory).parents):
            current = directory / parent
            if not path_present(current):
                current.mkdir(mode=0o700)
            require_directory(current)
        kind, source = acquisition[name]
        if force and kind == 'path' and name in records and path_present(Path(source)):
            # The caller may have corrected a local source in place without
            # changing its path, so a forced refresh copies it again while the
            # original exists; once it's gone, the retained copy still serves.
            del records[name]
            write_json(receipt_path, records)
            if path_present(target):
                os.close(open_regular(target))  # Never remove a planted link/special file.
                target.unlink()
            provenance.remove(target)
        if name in records:
            try:
                _source_records({name: records[name]}, {name: spec})
                hash_file(target, records[name])
            except (FileNotFoundError, ValueError) as error:
                if not force:
                    raise FileValidationError(
                        target, 'invalid private input; use force=True to repair') from error
                if path_present(target):
                    fd = open_regular(target)  # Never repair a planted link/special file.
                    os.close(fd)
                    target.unlink()
                provenance.remove(target)
                del records[name]
                write_json(receipt_path, records)
            else:
                paths[name] = str(target)
                continue
        if path_present(target):
            # Only installer-created, private completed bytes can exist here.
            # Validate their type before fetch_file's ordinary cache-hit path.
            fd = open_regular(target)
            os.close(fd)
            # A hash-pinned acquisition is independently reusable. A bare
            # size-only/unverified file has no durable completion receipt yet.
            if spec['sha256'] is None:
                target.unlink()
            else:
                try:
                    hash_file(target, spec)
                except FileValidationError:
                    if not force:
                        raise FileValidationError(target, 'invalid private input; use force=True to repair')
                    target.unlink()
                    provenance.remove(target)
        copied = None
        if kind == 'url':
            fetch_file(source, destination=target, raw=True, record_provenance=True,
                       expected_sha256=spec['sha256'], expected_size=spec['size'], **options)
        elif not path_present(target):
            copied = stage_local_file(source, directory, target, spec, options)
        if copied is not None:
            observed, info = copied, os.stat(target)
        else:
            hashed = hash_file(target, spec, show_progress=options['show_progress'])
            observed, info = hashed.record, hashed.info
        origin_record = provenance.read(target, info) or {}
        record = dict(observed, origin=spec['origin'], identity=spec['identity'],
                      verified=spec['sha256'] is not None,
                      fetched_at=origin_record.get('fetched_at', datetime.now(timezone.utc).isoformat()))
        if 'source_identity' in spec:
            record['source_identity'] = spec['source_identity']
        if origin_record.get('transport') is not None:
            record['transport'] = origin_record['transport']
        records[name] = record
        write_json(receipt_path, records)
        paths[name] = str(target)
    return paths, records


def materialize(destination, sources, *, transform, outputs, builder, force=False,
                retain_sources=False, verify_files=True, download_options=None):
    """Build declared outputs with ``builder`` and publish them atomically as a new bundle.

    Cache hits are offline and read-only. Completed inputs survive build
    failures (even without HTTP resume); successful publication removes owned
    private inputs unless ``retain_sources=True``. Caller-owned local inputs
    and previous bundle generations are never deleted. Works on Linux, macOS,
    and Windows local storage (``resume=True`` requires POSIX).

    Parameters
    ----------
    destination : str or os.PathLike
        Managed materialization store directory.
    sources : Mapping[str, str or dict]
        Mapping of relative source names to ``{url: ...}`` or ``{path: ...}``
        plus optional raw-byte ``sha256``, ``size``, and bounded JSON
        ``source_identity`` (which enables reuse across URLs while preserving
        acquisition provenance without establishing trusted verification).
    transform : dict
        Mapping ``{"version": nonempty_str, "options": json_value}`` recording
        the build definition in the dependency receipt.
    outputs : Mapping[str, dict or None]
        Mapping of relative output names to optional output-byte ``sha256`` and
        ``size`` expectations (or ``{}`` / ``None``).
    builder : callable
        ``builder(source_paths, output_paths)`` receiving private dicts of
        source and output path strings. Must leave inputs unchanged and create
        and close exactly the declared regular output files; its return value
        is ignored.
    force : bool, optional
        Rebuild outputs even on dependency mismatch, corruption, or an existing
        valid bundle (reusing any complete matching private inputs). Default is
        ``False``.
    retain_sources : bool, optional
        Keep private acquired inputs after successful publication. Default is
        ``False``.
    verify_files : bool, optional
        Controls cache-hit hashing cost only (``False`` skips payload reads on
        reuse). Newly built outputs are always hashed before publication.
        Default is ``True``.
    download_options : dict or None, optional
        Transfer options forwarded to ``fetch_file`` (download/copy/hash
        progress defaults to ``True`` here and can be overridden in
        ``download_options``).

    Returns
    -------
    dict[str, str]
        Mapping from declared output names to path strings inside the published
        bundle.
    """
    if not all(isinstance(value, bool) for value in (force, retain_sources, verify_files)):
        raise ValueError('force, retain_sources and verify_files must be booleans')
    if not callable(builder):
        raise ValueError('builder must be callable')
    definition, acquisition = _definition(sources, transform, outputs)
    options = validate_download_options(download_options, 'materialization')
    options.setdefault('show_progress', True)
    for name, (kind, source) in acquisition.items():
        if kind == 'url':
            validate_size_within_limit(definition['sources'][name]['size'], options.get('max_bytes'),
                                       '%s size' % name)
    if options.get('resume') is True:  # "auto" downloads normally where it can't resume.
        from .resume import validate_resume
        for name, (kind, source) in acquisition.items():
            if kind == 'url':
                validate_resume(source, definition['sources'][name]['sha256'], definition['sources'][name]['size'])
    path = Path(destination).absolute()
    store = BundleStore(path, 'materialization')

    def inspect_current():
        # A forced refresh rebuilds whatever is there; it only needs to know
        # whether the store is readable, not to hash the old outputs.
        return _inspect_materialization(path, definition, verify_files=verify_files and not force)

    inspection = inspect_current()
    if store.can_reuse(inspection, force=force):
        return {name: value.path for name, value in inspection.files.items()}
    with translate_enospc(path):
        path.parent.mkdir(parents=True, exist_ok=True)
        with store.lock():
            store.create()
            inspection = inspect_current()
            if store.can_reuse(inspection, force=force):
                return {name: value.path for name, value in inspection.files.items()}
            inputs = _input_directory(path, definition)
            source_paths, records = _acquire_inputs(inputs, definition['sources'], acquisition, options, force=force)
            working = path / ('.staging-%s-%s' % (_fingerprint(definition), user_key()))
            # Start from nothing: discard this user's own outputs from a failed build.
            discard_private_directory(working)
            private_directory(working)
            staged = working / 'files'
            staged.mkdir()
            output_paths = {name: str(staged / name) for name in definition['outputs']}
            for target in output_paths.values():
                Path(target).parent.mkdir(parents=True, exist_ok=True)
            try:
                builder(dict(source_paths), dict(output_paths))
                # Builder callbacks are trusted code, not a sandbox; enforce their
                # read-only-input contract before creating a dependency receipt.
                for name, source in source_paths.items():
                    hash_file(source, records[name])
                # Reject extras/links/specials before hashing any declared output.
                declared = definition['outputs']
                check_tree(staged, declared, parent_directories(declared), hash_contents=False)
                mode = normal_creation_mode(staged)
                observed = {}
                for name, target in output_paths.items():
                    observed[name] = hash_file(target, declared[name], show_progress=options['show_progress']).record
                    os.chmod(target, mode)
                receipt = dict(format=FORMAT, created_at=datetime.now(timezone.utc).isoformat(),
                               definition=definition, sources=records, outputs=observed)
                write_json(staged / MANIFEST, receipt, mode=mode)
                # The outputs were just hashed into the manifest; check its
                # structure, inventory and sizes without hashing them again.
                _check_bundle(store, staged, definition, verify_files=False)
                bundle = store.publish(staged)
                _cleanup_inputs(path, definition, retain_sources)
                return {name: str(bundle / name) for name in declared}
            finally:
                discard_private_directory(working)
