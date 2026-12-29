# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Safe, transactional installation of complete directory trees from tar archives."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import tarfile
from typing import Any
from uuid import uuid4

from .filesystem import open_regular, read_json, write_json
from .bundle_store import (
    CHUNK_SIZE, INVALID_STORE_ERRORS, MANIFEST, BundleStore, absolute_source_url, check_tree,
    discard_private_directory, hash_file, list_tree, local_file_identity, private_directory,
    source_fingerprint, validate_distinct_paths, validate_file_record, validate_relative_name,
)
from .download import normal_creation_mode, run_validator, validate_download_options, validate_limit, validate_size_within_limit
from .integrity import FileValidationError, sha256_stream, validate_expectations
from .provenance import redact_url
from .space import translate_enospc


FORMAT = 1


@dataclass(frozen=True)
class ArchiveInspection:
    """Frozen read-only status of an archive store's current extracted tree bundle.

    Returned by ``inspect_archive``.

    Attributes
    ----------
    path : str
        Archive store directory path string.
    status : {"available", "missing", "invalid", "inaccessible"}
        Overall store status.
    verified : bool
        ``True`` only when caller-supplied trusted archive or part hashes
        vouched for the installed bytes and full file verification ran.
        Receipt-only inspection still hashes every file, but an observed
        receipt is not an independent source of trust.
    bundle : str or None
        Extracted tree directory applications should read from, or ``None``
        when unavailable.
    files : dict[str, FileInspection]
        Mapping from every installed relative file name to its
        ``FileInspection`` (empty when ``verify_files=False`` or unavailable).
    error : Exception or None
        Underlying validation or OS exception when unavailable.
    source_urls : tuple[str, ...]
        Redacted source URLs recorded in the archive receipt.
    fetched_at : str or None
        UTC ISO 8601 timestamp when the archive bundle was installed.
    archive_size : int or None
        Total assembled archive size in bytes.
    recorded_sha256 : str or None
        Observed archive SHA-256 recorded in the receipt (not independent
        verification).
    """

    path: str
    status: str
    verified: bool = False
    bundle: object = None
    files: dict = field(default_factory=dict)
    error: object = None
    source_urls: tuple = ()
    fetched_at: object = None
    archive_size: object = None
    recorded_sha256: object = None


def _normalize_sources(sources):
    """Normalize one source or an explicitly ordered sequence of archive parts."""
    if isinstance(sources, (str, os.PathLike, dict)):
        sources = [sources]
    elif not isinstance(sources, (list, tuple)):
        raise ValueError("sources must be a URL, path, mapping, or ordered sequence")
    if not sources:
        raise ValueError("sources must contain at least one archive source")

    result = []
    for source in sources:
        if isinstance(source, os.PathLike):
            source = {"path": source}
        elif isinstance(source, str):
            source = {"url": source}
        elif isinstance(source, dict):
            source = dict(source)
        else:
            raise ValueError("each archive source must be a URL, path, or mapping")
        unknown = set(source) - {"url", "path", "sha256", "size"}
        if unknown:
            raise ValueError("unknown archive source options: %s" % sorted(unknown))
        url, path = source.get("url"), source.get("path")
        if url is not None and (not isinstance(url, str) or not url):
            raise ValueError("archive source url must be a nonempty string")
        if url is not None:
            url = absolute_source_url(url)
        if path is not None:
            try:
                path = Path(path)
            except TypeError as error:
                raise ValueError("archive source path must be path-like") from error
        if url is None and path is None:
            raise ValueError("each archive source requires url or path")
        identity = url if url is not None else local_file_identity(path)
        digest, size = source.get("sha256"), source.get("size")
        validate_expectations(digest, size)
        result.append({
            "url": url,
            "path": path,
            "identity": identity,
            "fingerprint": source_fingerprint(identity),
            "sha256": digest.lower() if digest else None,
            "size": size,
        })
    return tuple(result)


def _normalize_extra_files(extra_files, *, portable_names=True):
    if extra_files is None:
        return {}
    if not isinstance(extra_files, dict):
        raise ValueError("extra_files must be a mapping of relative paths to text or bytes")
    result = {}
    for name, value in extra_files.items():
        validate_relative_name(name, portable_names=portable_names)
        if isinstance(value, str):
            value = value.encode("utf-8")
        elif not isinstance(value, bytes):
            raise ValueError("extra file contents must be text or bytes")
        result[name] = value
    validate_distinct_paths(result)
    return result


def _definition(
        sources, expected_sha256, expected_size, extra_files,
        require_verified=False, portable_names=True):
    normalized = _normalize_sources(sources)
    validate_expectations(expected_sha256, expected_size)
    expected_sha256 = expected_sha256.lower() if expected_sha256 else None
    extras = _normalize_extra_files(extra_files, portable_names=portable_names)
    trusted = bool(expected_sha256 and expected_size is not None) or all(
        source["sha256"] and source["size"] is not None for source in normalized)
    if require_verified and not trusted:
        raise ValueError(
            "verified archive installs require expected_sha256 and expected_size "
            "for the assembled archive, or sha256 and size for every part")
    return {
        "sources": normalized,
        "expected_sha256": expected_sha256,
        "expected_size": expected_size,
        "extra_files": extras,
        "trusted": trusted,
    }


def _manifest(receipt, *, portable_names=None):
    if (not isinstance(receipt, dict) or receipt.get("format") != FORMAT or
            receipt.get("kind") != "archive-tree"):
        raise ValueError("unrecognized archive manifest")
    recorded_portable = receipt.get("portable_names", True)
    if not isinstance(recorded_portable, bool):
        raise ValueError("invalid archive manifest")
    effective_portable = recorded_portable if portable_names is None else portable_names
    archive = receipt.get("archive")
    sources = receipt.get("sources")
    files = receipt.get("files")
    extra_files = receipt.get("extra_files")
    directories = receipt.get("directories")
    fetched_at = receipt.get("fetched_at")
    if (not isinstance(archive, dict) or not isinstance(sources, list) or
            not sources or not isinstance(files, dict) or not files or
            not isinstance(extra_files, dict) or not isinstance(directories, list) or
            not isinstance(fetched_at, str)):
        raise ValueError("invalid archive manifest")
    validate_file_record(archive)
    normalized_sources = []
    for source in sources:
        if not isinstance(source, dict):
            raise ValueError("invalid archive source receipt")
        if set(source) != {"url", "fingerprint", "sha256", "size"}:
            raise ValueError("invalid archive source receipt")
        if (not isinstance(source["url"], str) or
                not isinstance(source["fingerprint"], str) or
                len(source["fingerprint"]) != 64 or
                any(char not in "0123456789abcdef" for char in source["fingerprint"])):
            raise ValueError("invalid archive source receipt")
        validate_file_record({"sha256": source["sha256"], "size": source["size"]})
        normalized_sources.append(source)
    normalized_files = {}
    for name, spec in files.items():
        normalized_files[
            validate_relative_name(name, portable_names=effective_portable)
        ] = validate_file_record(spec)
    for name, spec in extra_files.items():
        if name not in normalized_files or spec != normalized_files[name]:
            raise ValueError("consumer extra file receipt disagrees with tree manifest")
    normalized_directories = []
    folded = set()
    for name in directories:
        validate_relative_name(name, portable_names=effective_portable)
        key = name.casefold()
        if key in folded:
            raise ValueError("duplicate directory in archive manifest")
        folded.add(key)
        normalized_directories.append(name)
    file_keys = {name.casefold() for name in normalized_files}
    if len(file_keys) != len(normalized_files) or file_keys & folded:
        raise ValueError("colliding paths in archive manifest")
    return (
        archive, normalized_sources, normalized_files, normalized_directories,
        fetched_at, extra_files, effective_portable,
    )


def _open_local_source(path):
    descriptor = open_regular(path, os.O_RDONLY | getattr(os, "O_BINARY", 0))
    try:
        return os.fdopen(descriptor, "rb")
    except BaseException:
        os.close(descriptor)
        raise


def _matches_definition(receipt_archive, receipt_sources, receipt_extras, definition):
    expected_sha256 = definition["expected_sha256"]
    expected_size = definition["expected_size"]
    if expected_sha256 is not None and receipt_archive["sha256"] != expected_sha256:
        raise FileValidationError("archive", "assembled archive hash disagrees with requested source")
    if expected_size is not None and receipt_archive["size"] != expected_size:
        raise FileValidationError("archive", "assembled archive size disagrees with requested source")
    if len(receipt_sources) != len(definition["sources"]):
        raise FileValidationError("archive", "archive part count disagrees with requested source")
    for recorded, expected in zip(receipt_sources, definition["sources"]):
        if expected["sha256"] is not None and recorded["sha256"] != expected["sha256"]:
            raise FileValidationError("archive", "archive part hash disagrees with requested source")
        if expected["size"] is not None and recorded["size"] != expected["size"]:
            raise FileValidationError("archive", "archive part size disagrees with requested source")
    if not definition["trusted"]:
        fingerprints = [source["fingerprint"] for source in receipt_sources]
        expected = [source["fingerprint"] for source in definition["sources"]]
        if fingerprints != expected:
            raise FileValidationError("archive", "ordered archive source identities disagree")
    if set(receipt_extras) != set(definition["extra_files"]):
        raise FileValidationError("archive", "consumer extra file names disagree with requested definition")
    for name, value in definition["extra_files"].items():
        expected = {"sha256": hashlib.sha256(value).hexdigest(), "size": len(value)}
        if receipt_extras[name] != expected:
            raise FileValidationError(name, "extra file disagrees with requested content")


def _check_bundle(store, directory, definition, verify_files=True, portable_names=None):
    """Check one bundle, or a tree staged to become one, against its manifest."""
    # Tree inventories grow with the archive; the writer has no fixed size cap.
    receipt = read_json(directory / MANIFEST, limit=None)
    (
        archive, sources, files, directories, fetched_at, extras, effective_portable,
    ) = _manifest(receipt, portable_names=portable_names)
    if definition is not None:
        _matches_definition(archive, sources, extras, definition)
    metadata: dict[str, Any] = {
        "source_urls": tuple(source["url"] for source in sources),
        "fetched_at": fetched_at,
        "archive_size": archive["size"],
        "recorded_sha256": archive["sha256"],
    }
    if not verify_files:
        # The manifest alone: path lookups stay one read, however large the tree.
        return ArchiveInspection(str(store.path), "available", False, str(directory), **metadata)
    hashed = check_tree(
        directory, files, directories, ignore=(MANIFEST,),
        portable_names=effective_portable)
    # Only hashes the caller supplied verify files; the manifest's own don't.
    verified = bool(definition and definition["trusted"])
    inspections = {name: value.inspection(verified=verified) for name, value in hashed.items()}
    return ArchiveInspection(
        str(store.path), "available", verified, str(directory), inspections, **metadata)


def inspect_archive(
        destination, sources=None, *, expected_sha256=None, expected_size=None,
        extra_files=None, verify_files=True, portable_names=None):
    """Inspect the current archive bundle offline without writes, locks, or repair.

    Parameters
    ----------
    destination : str or os.PathLike
        Archive bundle store directory.
    sources : str, os.PathLike, dict, sequence, or None, optional
        Archive source definition matching ``install_archive`` to validate the
        requested identity. Omit for receipt-only consistency checking
        (``verified=False``).
    expected_sha256 : str or None, optional
        Expected SHA-256 digest of the assembled archive (requires ``sources``).
    expected_size : int or None, optional
        Expected byte size of the assembled archive (requires ``sources``).
    extra_files : Mapping[str, str or bytes] or None, optional
        Expected extra consumer receipt files (requires ``sources``).
    verify_files : bool, optional
        If ``True`` (default), hash every extracted file against the manifest.
        Set ``False`` for a fast manifest and source-identity check that reads
        none of the extracted tree (returns empty ``files`` and
        ``verified=False``).
    portable_names : bool or None, optional
        Whether member names must also be valid on Windows. ``None`` (default)
        honors the policy recorded in the bundle manifest (``True`` for bundles
        installed with the default policy, ``False`` for bundles installed with
        ``portable_names=False``). Pass ``True`` to reject non-portable names
        even in bundles installed with ``portable_names=False``.

    Returns
    -------
    ArchiveInspection
        Frozen inspection record for the store's current bundle.
    """
    if not isinstance(verify_files, bool):
        raise ValueError("verify_files must be a boolean")
    if portable_names is not None and not isinstance(portable_names, bool):
        raise ValueError("portable_names must be a boolean or None")
    definition = None
    if sources is not None:
        definition = _definition(
            sources, expected_sha256, expected_size, extra_files,
            require_verified=False,
            portable_names=(portable_names is not False))
    elif any(value is not None for value in (expected_sha256, expected_size, extra_files)):
        raise ValueError("sources are required with archive expectations or extra_files")
    path = Path(destination)
    store = BundleStore(path, "archive")
    try:
        bundle = store.current_bundle()
        if bundle is None:
            return ArchiveInspection(str(path), "missing")
        return _check_bundle(
            store, bundle, definition, verify_files=verify_files,
            portable_names=portable_names)
    except PermissionError as error:
        return ArchiveInspection(str(path), "inaccessible", error=error)
    except INVALID_STORE_ERRORS as error:
        return ArchiveInspection(str(path), "invalid", error=error)


def _archive_members(
        archive, max_members=None, max_extracted_size=None, extra_names=(),
        portable_names=True):
    nodes = {}
    planned = []
    total = 0
    regular_files = 0
    member_count = 0
    for member in archive:
        member_count += 1
        if max_members is not None and member_count > max_members:
            raise FileValidationError(archive.name, "archive has more than %d members" % max_members)
        if member.isdir():
            name, kind = member.name.rstrip("/"), "directory"
        elif member.isfile():
            name, kind = member.name, "file"
            if member.size < 0:
                raise FileValidationError(archive.name, "archive member has negative size")
            total += member.size
            if max_extracted_size is not None and total > max_extracted_size:
                raise FileValidationError(
                    archive.name, "archive expands to more than %d bytes" % max_extracted_size)
            regular_files += 1
        else:
            raise FileValidationError(
                archive.name, "archive contains a link or special member: %s" % member.name)
        # Standard tar tools use '.' for the root and './' for relative paths.
        while name.startswith("./"):
            name = name[2:]
        if kind == "directory" and name == ".":
            continue
        try:
            validate_relative_name(name, portable_names=portable_names)
        except ValueError as error:
            raise FileValidationError(
                archive.name, "unsafe archive member path: %s" % member.name) from error
        parts = name.split("/")
        for index in range(1, len(parts)):
            parent = "/".join(parts[:index])
            key = parent.casefold()
            previous = nodes.get(key)
            if previous is None:
                nodes[key] = (parent, "directory", False)
            elif previous[0] != parent or previous[1] != "directory":
                raise FileValidationError(archive.name, "archive member paths collide: %s" % name)
        key = name.casefold()
        previous = nodes.get(key)
        if kind == "directory" and previous is not None and previous[1] == "directory" and not previous[2]:
            if previous[0] != name:
                raise FileValidationError(archive.name, "archive member paths collide: %s" % name)
            nodes[key] = (name, kind, True)
        elif previous is not None:
            raise FileValidationError(archive.name, "archive member paths collide: %s" % name)
        else:
            nodes[key] = (name, kind, True)
        planned.append((member, name, kind))
    if not member_count:
        raise FileValidationError(archive.name, "archive is empty")
    for name in extra_names:
        parts = name.split("/")
        for index in range(1, len(parts)):
            parent = "/".join(parts[:index])
            key = parent.casefold()
            previous = nodes.get(key)
            if previous is None:
                nodes[key] = (parent, "directory", False)
            elif previous[0] != parent or previous[1] != "directory":
                raise FileValidationError(
                    archive.name, "extra file path collides with archive content: %s" % name)
        if name.casefold() in nodes:
            raise FileValidationError(
                archive.name, "extra file path collides with archive content: %s" % name)
        nodes[name.casefold()] = (name, "file", True)
    if not regular_files:
        raise FileValidationError(archive.name, "archive contains no regular files")
    return planned


def _extract_tar(
        archive_path, destination, max_members=None, max_extracted_size=None,
        extra_names=(), portable_names=True):
    try:
        with tarfile.open(archive_path, "r:*") as archive:
            planned = _archive_members(
                archive, max_members, max_extracted_size, extra_names,
                portable_names=portable_names)
            directories = sorted(
                {name for _, name, kind in planned if kind == "directory"} |
                {"/".join(name.split("/")[:index])
                 for _, name, _ in planned for index in range(1, len(name.split("/")))},
                key=lambda name: (name.count("/"), name.casefold()))
            for name in directories:
                (destination / Path(*name.split("/"))).mkdir(exist_ok=True)
            for member, name, kind in planned:
                if kind == "directory":
                    continue
                target = destination / Path(*name.split("/"))
                source = archive.extractfile(member)
                if source is None:
                    raise FileValidationError(archive_path, "could not read archive member %s" % name)
                flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0)
                flags |= getattr(os, "O_NOFOLLOW", 0)
                descriptor = os.open(target, flags, 0o666)
                count = 0
                try:
                    output = os.fdopen(descriptor, "wb")
                except BaseException:
                    os.close(descriptor)
                    source.close()
                    raise
                with source, output:
                    for chunk in iter(lambda: source.read(CHUNK_SIZE), b""):
                        output.write(chunk)
                        count += len(chunk)
                if count != member.size:
                    raise FileValidationError(
                        archive_path, "archive member %s is truncated" % name)
    except FileValidationError:
        raise
    except (tarfile.TarError, EOFError) as error:
        raise FileValidationError(archive_path, "invalid tar archive: %s" % error) from error



def _working_key(definition):
    serializable = {
        "sources": [{key: source[key] for key in ("identity", "sha256", "size")}
                    for source in definition["sources"]],
        "expected_sha256": definition["expected_sha256"],
        "expected_size": definition["expected_size"],
        "extra_files": {name: hashlib.sha256(value).hexdigest()
                        for name, value in definition["extra_files"].items()},
    }
    return hashlib.sha256(json.dumps(serializable, sort_keys=True).encode("utf-8")).hexdigest()


def _part_expectations(definition, index):
    source = definition["sources"][index]
    digest, size = source["sha256"], source["size"]
    if len(definition["sources"]) == 1:
        digest = digest or definition["expected_sha256"]
        size = size if size is not None else definition["expected_size"]
    return digest, size


def _assemble_archive(working, definition, options, keep_parts):
    from .download import fetch_file

    archive_path = working / "archive.tar"
    aggregate = hashlib.sha256()
    aggregate_size = 0
    recorded = []
    with archive_path.open("wb") as assembled:
        for index, source in enumerate(definition["sources"]):
            expected_sha256, expected_size = _part_expectations(definition, index)
            temporary = None
            if source["path"] is not None:
                handle = _open_local_source(source["path"])
            else:
                temporary = working / ("part-%06d" % index)
                fetch_file(
                    source["url"], destination=temporary, raw=True,
                    expected_sha256=expected_sha256, expected_size=expected_size,
                    **options)
                handle = _open_local_source(temporary)
            with handle:
                actual, size = sha256_stream(
                    handle, chunk_size=CHUNK_SIZE, writer=assembled, extra_digest=aggregate)
            aggregate_size += size
            if expected_size is not None and size != expected_size:
                raise FileValidationError(source["path"] or source["url"], "archive part size mismatch")
            if expected_sha256 is not None and actual != expected_sha256:
                raise FileValidationError(source["path"] or source["url"], "archive part SHA-256 mismatch")
            recorded.append({
                "url": redact_url(source["identity"]),
                "fingerprint": source["fingerprint"],
                "sha256": actual,
                "size": size,
            })
            if temporary is not None and not keep_parts:
                temporary.unlink()
    actual_sha256 = aggregate.hexdigest()
    if (definition["expected_size"] is not None and
            aggregate_size != definition["expected_size"]):
        raise FileValidationError(archive_path, "assembled archive size mismatch")
    if (definition["expected_sha256"] is not None and
            actual_sha256 != definition["expected_sha256"]):
        raise FileValidationError(archive_path, "assembled archive SHA-256 mismatch")
    return archive_path, {"sha256": actual_sha256, "size": aggregate_size}, recorded


def install_archive(
        destination, sources, *, expected_sha256=None, expected_size=None,
        extra_files=None, force=False, verified=True, download_options=None,
        max_members=None, max_extracted_size=None, validator=None,
        portable_names=True):
    """Safely extract a complete tar archive into a private directory and publish the tree as a new bundle.

    Multiple sources are concatenated byte-for-byte in the supplied order,
    supporting split archives. Benign leading ``./`` paths are normalized and
    root ``.`` directory entries are ignored; symlinks, hard links, and local
    special files such as FIFOs are rejected without blocking. A legacy or
    otherwise foreign destination is never claimed, even with ``force=True``.

    Parameters
    ----------
    destination : str or os.PathLike
        Managed archive bundle store directory.
    sources : str, os.PathLike, dict, or sequence
        One URL, one ``Path``, a mapping containing ``url``, ``path``,
        ``sha256``, and/or ``size``, or an explicitly ordered sequence of
        parts. Supplying both ``url`` and ``path`` reads local bytes while
        retaining ``url`` as the logical source identity.
    expected_sha256 : str or None, optional
        Trusted SHA-256 hex digest of the assembled archive. Required (along
        with ``expected_size``, or per-part ``sha256`` and ``size``) unless
        ``verified=False``.
    expected_size : int or None, optional
        Trusted byte size of the assembled archive.
    extra_files : Mapping[str, str or bytes] or None, optional
        Safe relative filenames mapped to text or bytes written after
        extraction and before publication (for example ``DOWNLOAD_INFO.csv``).
        Collisions with archive content fail the installation; the extra-file
        inventory is part of the archive's identity.
    force : bool, optional
        Install a fresh bundle generation even when the current bundle is valid
        or invalid. Default is ``False``.
    verified : bool, optional
        Require trusted hashes and sizes on the assembled archive or every
        part. Set ``False`` explicitly for historical sources without published
        integrity metadata. Default is ``True``.
    download_options : dict or None, optional
        Transfer options forwarded to ``fetch_file`` (``timeout``,
        ``chunk_size``, ``progress_callback``, ``show_progress``,
        ``max_retries``, ``retry_backoff``, ``retry_max_delay``, ``resume``,
        ``max_bytes``, ``offline``). Resumable URL parts require trusted
        ``sha256`` and ``size``.
    max_members : int or None, optional
        Maximum archive member count checked as headers arrive.
    max_extracted_size : int or None, optional
        Maximum total extracted byte count checked as headers arrive.
    validator : callable or None, optional
        Optional ``validator(tree)`` receiving the extracted ``Path`` (after
        ``extra_files`` are written, before publication, and on cache reuse).
        Must leave the tree unchanged; raising or returning ``False`` rejects
        the tree with ``FileValidationError``.
    portable_names : bool, optional
        If ``True`` (default), require every archive member path to also be
        valid on Windows. Set ``False`` on POSIX to permit POSIX-safe member
        names containing characters forbidden on Windows (such as ``*`` or
        ``:`` in historical archives) while keeping all path-traversal,
        symlink, control-character, case-collision, and ``.datacache-*``
        checks active. On Windows, Windows-illegal names are still rejected.

    Returns
    -------
    pathlib.Path
        Directory path of the extracted tree (the store's current bundle, not
        the store root). Existing returned paths remain usable across forced
        refreshes.

    Raises
    ------
    ValueError
        For invalid definitions, non-callable ``validator``, or unsupported
        options.
    FileValidationError
        For integrity failures, unsafe members, malformed tar archives, extra
        file collisions, validator rejection, or an invalid existing
        installation without ``force=True``.
    """
    if not isinstance(force, bool) or not isinstance(verified, bool):
        raise ValueError("force and verified must be booleans")
    if not isinstance(portable_names, bool):
        raise ValueError("portable_names must be a boolean")
    if validator is not None and not callable(validator):
        raise ValueError("validator must be callable")
    validate_limit("max_members", max_members)
    validate_limit("max_extracted_size", max_extracted_size)
    definition = _definition(
        sources, expected_sha256, expected_size, extra_files,
        require_verified=verified, portable_names=portable_names)
    options = validate_download_options(download_options, "archive")
    for index, source in enumerate(definition["sources"]):
        if source["path"] is None:
            size = _part_expectations(definition, index)[1]
            validate_size_within_limit(size, options.get("max_bytes"), "part %d size" % index)
    if options.get("resume") is True:  # "auto" downloads normally where it can't resume.
        # Check before creating anything: a resumable install keeps its staging.
        from .resume import validate_resume
        for index, source in enumerate(definition["sources"]):
            digest, size = _part_expectations(definition, index)
            if source["path"] is None:
                if digest is None or size is None:
                    raise ValueError("resumable archive parts require sha256 and size")
                validate_resume(source["url"], digest, size)

    path = Path(destination)
    store = BundleStore(path, "archive")
    inspection = inspect_archive(
        path, sources, expected_sha256=expected_sha256,
        expected_size=expected_size, extra_files=extra_files,
        verify_files=not force, portable_names=portable_names)  # A forced install replaces it unhashed.
    if store.can_reuse(inspection, force=force):
        run_validator(validator, Path(inspection.bundle), path, "archive tree")
        return Path(inspection.bundle)

    with translate_enospc(path, needed_bytes=expected_size):
        path.parent.mkdir(parents=True, exist_ok=True)
        with store.lock():
            store.create()
            inspection = inspect_archive(
                path, sources, expected_sha256=expected_sha256,
                expected_size=expected_size, extra_files=extra_files,
                verify_files=not force, portable_names=portable_names)
            if store.can_reuse(inspection, force=force):
                run_validator(validator, Path(inspection.bundle), path, "archive tree")
                return Path(inspection.bundle)

            # Parts are kept across attempts only when each is pinned, so a kept
            # part can never be stale; "auto" doesn't require pinning, True does.
            resumable = options.get("resume") is True or (options.get("resume") == "auto" and all(
                source["path"] is not None or None not in _part_expectations(definition, index)
                for index, source in enumerate(definition["sources"])))
            working = private_directory(
                path / (".staging-" + (_working_key(definition) if resumable else uuid4().hex)))
            tree = working / "tree"
            if tree.exists():
                shutil.rmtree(tree)
            tree.mkdir()
            published = False
            try:
                archive_path, archive_record, source_records = _assemble_archive(
                    working, definition, options, keep_parts=resumable)
                _extract_tar(
                    archive_path, tree, max_members, max_extracted_size,
                    definition["extra_files"], portable_names=portable_names)
                for name, value in definition["extra_files"].items():
                    target = tree / Path(*name.split("/"))
                    target.parent.mkdir(parents=True, exist_ok=True)
                    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0)
                    flags |= getattr(os, "O_NOFOLLOW", 0)
                    try:
                        descriptor = os.open(target, flags, 0o666)
                    except FileExistsError as error:
                        raise FileValidationError(target, "extra file collides with archive content") from error
                    with os.fdopen(descriptor, "wb") as output:
                        output.write(value)
                run_validator(validator, tree, path, "archive tree")
                listing = list_tree(tree, portable_names=portable_names)
                files = {name: hash_file(file_path).record for name, file_path in listing.files.items()}
                receipt = {
                    "format": FORMAT,
                    "kind": "archive-tree",
                    "fetched_at": datetime.now(timezone.utc).isoformat(),
                    "archive": archive_record,
                    "sources": source_records,
                    "files": files,
                    "extra_files": {name: files[name] for name in definition["extra_files"]},
                    "directories": listing.directories,
                }
                if not portable_names:
                    receipt["portable_names"] = False
                write_json(tree / MANIFEST, receipt, mode=normal_creation_mode(tree))
                # Every file was just hashed into the manifest: read it back and
                # check it against the tree, without hashing again.
                _check_bundle(
                    store, tree, definition, verify_files=False,
                    portable_names=portable_names)
                bundle = store.publish(tree)
                published = True
                return bundle
            finally:
                if published or not resumable:
                    discard_private_directory(working)
