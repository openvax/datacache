"""Hash- or strong-ETag-validated HTTP downloads with private partials."""

from contextlib import closing, contextmanager
import hashlib
import logging
import os
from pathlib import Path
import re
import stat
import time
from urllib.parse import urlsplit

from ._filesystem import file_lock, open_regular, path_present, read_json, write_json
from .common import USER_AGENT
from .integrity import FileValidationError, validate_expectations, validate_file
from .offline import require_online
from .progress import Progress
from .retries import error_description, is_retryable_http_error, retry_delay
from .space import InsufficientSpaceError, free_disk_bytes, is_enospc, translate_enospc

logger = logging.getLogger(__name__)


class CannotResume(FileValidationError):
    """A resumable transfer isn't possible here, though a normal one may be.

    Raised by ``fetch_file(..., resume=True)`` when the server sends no strong
    ETag (without a trusted SHA-256), encodes a response in decoded mode,
    answers ranges inconsistently or with an unexpected status, or when the
    destination filesystem cannot keep private resume state or locks.
    ``resume="auto"`` catches this exception and downloads the file in full
    instead. The installed file is unchanged.
    """


def can_resume(download_url, expected_sha256, expected_size):
    """Whether resume=True would accept these arguments; see validate_resume."""
    try:
        validate_resume(download_url, expected_sha256, expected_size)
    except (ValueError, NotImplementedError):
        return False
    return True


def validate_resume(download_url, expected_sha256, expected_size):
    """Raise unless resume=True can be used with these arguments.

    A resumable download needs an expected_size, an HTTP or HTTPS URL and a
    POSIX filesystem; expected_sha256, when given, must be a SHA-256 hex
    digest. Nothing is downloaded or written. Raises ValueError for unusable
    arguments and NotImplementedError on platforms without POSIX files. Use
    can_resume for the same check as a boolean.
    """
    validate_expectations(expected_sha256, expected_size)
    if expected_size is None:
        raise ValueError('resume=True requires expected_size')
    if urlsplit(download_url).scheme.lower() not in ('http', 'https'):
        raise ValueError('resume=True supports only raw HTTP/HTTPS downloads')
    if os.name != 'posix':
        raise NotImplementedError('Resumable downloads require a POSIX local filesystem')


def _state_directory(destination):
    destination = Path(destination)
    key = hashlib.sha256(os.fsencode(destination.name)).hexdigest()[:32]
    return destination.parent / ('.datacache-resume-%d-%s' % (os.getuid(), key))


def _prepare_directory(destination):
    directory = _state_directory(destination)
    directory.mkdir(mode=0o700, exist_ok=True)
    info = directory.lstat()
    if (not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid()
            or stat.S_IMODE(info.st_mode) & 0o077):
        raise CannotResume(directory, 'resume directory must be owner-only and not a link')
    return directory


@contextmanager
def _state_lock(directory, *, destination=None, needed_bytes=None):
    """The private lock on resume state; CannotResume if this filesystem can't hold it."""
    try:
        lock = file_lock(directory / 'lock', private=True)
        lock.__enter__()
    except (OSError, FileValidationError) as error:
        if is_enospc(error):
            report_path = destination if destination is not None else directory
            raise InsufficientSpaceError(
                report_path, needed_bytes=needed_bytes, free_bytes=free_disk_bytes(report_path)
            ) from error
        raise CannotResume(directory, 'cannot lock resume state on this filesystem: %s' % error) from error
    try:
        yield
    finally:
        lock.__exit__(None, None, None)


def inspect_partial_bytes(
        destination,
        *,
        download_url=None,
        expected_sha256=None,
        expected_size=None,
        http_representation="decoded"):
    """Return usable resumable partial bytes already on disk for ``destination``, read-only.

    Performs no writes, directory creation, locking, or recovery. Returns
    ``0`` on non-POSIX platforms, when no private resume state exists, when
    the partial's recorded identity or HTTP validator does not match the
    supplied expectations, or if the partial is unreadable, non-regular, or
    larger than ``expected_size``.

    Parameters
    ----------
    destination : str or os.PathLike
        Exact destination file path whose resume state should be inspected.
    download_url : str or None, optional
        Source URL expected to match the recorded resume identity.
    expected_sha256 : str or None, optional
        Expected 64-character hexadecimal SHA-256 digest.
    expected_size : int or None, optional
        Expected total size in bytes.
    http_representation : {"decoded", "encoded"}, optional
        HTTP representation expected to match the recorded resume identity.
        Default is ``"decoded"``.

    Returns
    -------
    int
        Number of reusable partial bytes currently stored, or ``0``.
    """
    if os.name != 'posix' or expected_size is None:
        return 0
    directory = _state_directory(destination)
    try:
        dir_info = directory.lstat()
    except OSError:
        return 0
    if (not stat.S_ISDIR(dir_info.st_mode)
            or dir_info.st_uid != os.getuid()
            or stat.S_IMODE(dir_info.st_mode) & 0o077):
        return 0
    try:
        metadata = read_json(directory / 'metadata.json')
    except (OSError, ValueError, RecursionError, FileValidationError):
        return 0
    if not isinstance(metadata, dict):
        return 0
    if download_url is not None:
        expected_identity = {
            'sha256': expected_sha256.lower() if expected_sha256 is not None else None,
            'size': expected_size,
            'http_representation': http_representation,
            'url_hash': hashlib.sha256(download_url.encode()).hexdigest(),
        }
        if metadata.get('identity') != expected_identity:
            return 0
    validator = metadata.get('validator')
    is_valid_validator = valid_validator(validator)
    strong_validator = is_valid_validator and validator['header'] == 'ETag'
    if ((validator is not None and not is_valid_validator)
            or (expected_sha256 is None and not strong_validator)):
        return 0
    partial = directory / 'partial'
    try:
        info = partial.lstat()
    except OSError:
        return 0
    if (not stat.S_ISREG(info.st_mode)
            or info.st_nlink != 1
            or info.st_uid != os.getuid()
            or stat.S_IMODE(info.st_mode) & 0o077):
        return 0
    if info.st_size > expected_size:
        return 0
    return info.st_size


def discard_partial(destination):
    """Explicitly discard this user's resumable bytes for an exact destination, under lock.

    The installed file is unchanged and absent state is a no-op. The small
    private directory and permanent lock file remain to coordinate concurrent
    calls. See [resumable downloads](downloads.md#resumable-http-downloads).

    Parameters
    ----------
    destination : str or os.PathLike
        Exact destination file path whose partial state should be discarded.

    Raises
    ------
    NotImplementedError
        On non-POSIX platforms where resumable downloads are unsupported.
    """
    if os.name != 'posix':
        raise NotImplementedError('Resumable downloads require a POSIX local filesystem')
    directory = _state_directory(destination)
    if not path_present(directory):
        return
    directory = _prepare_directory(destination)
    with file_lock(directory / 'lock', private=True):
        for name in ('partial', 'metadata.json'):
            (directory / name).unlink(missing_ok=True)


def valid_validator(validator):
    """Check whether a recorded HTTP transport validator is a usable ``If-Range`` value.

    A valid validator is a mapping with exactly the keys ``"header"`` and
    ``"value"``, where ``"header"`` is ``"ETag"`` (with a strong entity tag per
    ``strong_etag``) or ``"Last-Modified"``, and ``"value"`` is a single header
    line containing no CR or LF characters.

    Parameters
    ----------
    validator : object
        Candidate validator mapping read from resume or receipt metadata.

    Returns
    -------
    bool
        ``True`` if ``validator`` is well-formed and safe to send in
        ``If-Range``, ``False`` otherwise.
    """
    return (
        isinstance(validator, dict) and set(validator) == {'header', 'value'}
        and validator['header'] in ('ETag', 'Last-Modified')
        and isinstance(validator['value'], str)
        and '\r' not in validator['value'] and '\n' not in validator['value']
        and (validator['header'] != 'ETag' or strong_etag(validator['value'])))


def strong_etag(value):
    """Check whether ``value`` is a syntactically valid strong HTTP ETag.

    Follows RFC 9110 entity-tag syntax without the weak ``W/`` prefix;
    embedded quotes, whitespace, and control characters are rejected because
    they cannot authorize an ``If-Range`` request.

    Parameters
    ----------
    value : object
        Candidate ``ETag`` header value.

    Returns
    -------
    bool
        ``True`` if ``value`` is a quoted strong entity-tag string.
    """
    # RFC 9110 entity-tag syntax, without the weak W/ prefix. Embedded quotes,
    # whitespace, and control characters cannot authorize an If-Range request.
    return isinstance(value, str) and re.fullmatch(r'"[\x21\x23-\x7e\x80-\xff]*"', value) is not None


def _validator(headers):
    etag = headers.get('ETag', '')
    if strong_etag(etag):
        return {'header': 'ETag', 'value': etag}
    # Last-Modified is not always strong, but changes still invalidate a partial.
    modified = headers.get('Last-Modified')
    return {'header': 'Last-Modified', 'value': modified} if modified else None


def _reset_partial(output, metadata):
    """Truncate the private partial file and clear its HTTP validator."""
    output.seek(0)
    output.truncate()
    metadata['validator'] = None


def _prepare_resume_state(partial, metadata_path, identity, expected_sha256,
                          destination, expected_size):
    """Load or reset private resume metadata and open the owner-only partial file."""
    try:
        metadata = read_json(metadata_path)
    except (OSError, ValueError, RecursionError):
        metadata = {}
    if not isinstance(metadata, dict) or metadata.get('identity') != identity:
        metadata = {'identity': identity, 'validator': None}
        # Unlink, never truncate an unknown path planted in the state dir.
        partial.unlink(missing_ok=True)
    validator = metadata.get('validator')
    is_valid_validator = valid_validator(validator)
    strong_validator = (is_valid_validator and validator['header'] == 'ETag')
    if ((validator is not None and not is_valid_validator)
            or (expected_sha256 is None and not strong_validator)):
        metadata['validator'] = None
        partial.unlink(missing_ok=True)
    with translate_enospc(destination, needed_bytes=expected_size):
        write_json(metadata_path, metadata)
        try:
            fd = open_regular(partial, os.O_RDWR | os.O_CREAT, private=True)
        except FileValidationError as error:
            raise CannotResume(partial, error.reason) from error
    return metadata, fd


def _stream_resume_attempt(
        output,
        offset,
        download_url,
        destination,
        *,
        metadata,
        metadata_path,
        expected_sha256,
        expected_size,
        timeout,
        chunk_size,
        http_representation,
        offline,
        report,
        mark_callback_failed,
        requests_module,
        download_module):
    """Perform one resumable HTTP attempt (allowing one protocol restart)."""
    # One protocol restart per attempt, independent of retries.
    for restart in range(2):
        require_online(download_url, offline=offline)
        headers = {'Accept-Encoding': 'identity', 'User-Agent': USER_AGENT}
        validator = metadata.get('validator')
        if offset:
            headers['Range'] = 'bytes=%d-' % offset
            if validator and validator['header'] == 'ETag':
                headers['If-Range'] = validator['value']
        with closing(requests_module.get(download_url, headers=headers,
                                         timeout=timeout, stream=True)) as response:
            if offset and response.status_code == 416:
                _reset_partial(output, metadata)
                offset = 0
                continue
            response.raise_for_status()
            encoding = response.headers.get('Content-Encoding', 'identity').strip().lower()
            if http_representation == 'decoded' and encoding != 'identity':
                raise CannotResume(destination, 'resume requires identity Content-Encoding')
            current_validator = _validator(response.headers)
            if response.status_code == 206:
                match = re.fullmatch(r'bytes (\d+)-(\d+)/(\d+)',
                                     response.headers.get('Content-Range', ''))
                valid_range = (match is not None and
                               tuple(map(int, match.groups())) ==
                               (offset, expected_size - 1, expected_size))
                same_identity = not offset or (
                    (not validator or validator == current_validator)
                    and metadata.get('content_encoding', 'identity') == encoding)
                if not valid_range or not same_identity:
                    _reset_partial(output, metadata)
                    offset = 0
                    if restart == 0:
                        continue
                    raise CannotResume(destination, 'incompatible HTTP Content-Range or validator')
            elif response.status_code == 200:
                output.seek(0)
                output.truncate()
                offset = 0
            else:
                raise CannotResume(destination, 'expected HTTP 200 or 206')
            if expected_sha256 is None and (
                    current_validator is None or current_validator['header'] != 'ETag'):
                raise CannotResume(
                    destination, 'resume without expected_sha256 requires a strong ETag')
            metadata['validator'] = current_validator
            metadata['content_encoding'] = encoding
            write_json(metadata_path, metadata)
            for chunk in download_module.http_chunks(response, chunk_size, http_representation):
                if not chunk:
                    continue
                if output.tell() + len(chunk) > expected_size:
                    output.seek(0)
                    output.truncate()
                    raise FileValidationError(destination, 'download exceeds expected_size')
                output.write(chunk)
                try:
                    report()
                except BaseException:
                    mark_callback_failed()
                    raise
            if output.tell() != expected_size:
                raise requests_module.ConnectionError('incomplete resumable response')
            return
    raise CannotResume(destination, 'server could not restart the download')


def _publish_resumed_partial(
        partial,
        metadata_path,
        destination,
        *,
        download_url,
        expected_sha256,
        expected_size,
        metadata,
        record_provenance,
        http_representation,
        download_module,
        provenance_module):
    """Copy a validated private partial into sibling staging, publish it, and clean state."""
    # Keep the resumable inode private even if publication fails after chmod.
    # Copy into ordinary sibling staging; never expose persistent partials.
    with translate_enospc(destination, needed_bytes=expected_size):
        staged = None
        try:
            with download_module.open_staging_file(directory=Path(destination).parent) as handle:
                staged = handle.name
                with partial.open('rb') as source:
                    download_module.copyfileobj(source, handle)
            record = (provenance_module.describe(download_url, os.stat(staged), expected_sha256,
                                                 transport=metadata.get('validator'),
                                                 http_representation=http_representation)
                      if record_provenance else None)
            download_module.publish_file(staged, destination, record)
        finally:
            if staged is not None:
                download_module.remove_staging_file(staged)
    partial.unlink()
    metadata_path.unlink(missing_ok=True)


def download_resumable(download_url, destination, *, expected_sha256, expected_size,
                       timeout, chunk_size, progress_callback, show_progress,
                       max_retries, retry_backoff, retry_max_delay, record_provenance,
                       force, http_representation="decoded", offline=None):
    """Download download_url to destination, continuing an earlier partial transfer.

    This is the engine behind fetch_file(resume=True); call fetch_file rather
    than this function. Partial bytes and their HTTP validator live in a
    private, owner-only directory next to destination and are reused only
    when the URL, expected size and digest, HTTP representation and the
    server's validator (a strong ETag when no digest is given) still match.
    Completed bytes are validated against expected_sha256/expected_size and
    then published to destination; the partial state is removed. Unless
    force is True, a destination already present once the resume lock is
    held (for example, one another process just finished) is checked and
    kept without a request. The remaining keyword arguments have
    fetch_file's meanings.

    Returns None. Raises CannotResume when the server or filesystem can't
    support a resumable transfer (fetch_file(resume="auto") then downloads
    in full), FileValidationError for a destination or download that fails
    validation, InsufficientSpaceError on ENOSPC (leaving destination
    unchanged and retaining only the private resumable partial), and the
    final transport error when retries are exhausted.
    """
    from . import download, provenance
    import requests

    with translate_enospc(destination, needed_bytes=expected_size):
        directory = _prepare_directory(destination)
    partial = directory / 'partial'
    metadata_path = directory / 'metadata.json'
    identity = {'sha256': expected_sha256.lower() if expected_sha256 is not None else None,
                'size': expected_size,
                'http_representation': http_representation,
                'url_hash': hashlib.sha256(download_url.encode()).hexdigest()}
    with _state_lock(directory, destination=destination, needed_bytes=expected_size):
        # Another installer may have completed while we waited for its lock.
        if not force:
            try:
                download.check_cached_file(destination, expected_sha256, expected_size,
                                           expected_size != 0, None, http_representation)
            except FileNotFoundError:
                pass
            else:
                return
        metadata, fd = _prepare_resume_state(
            partial, metadata_path, identity, expected_sha256, destination, expected_size)
        try:
            with os.fdopen(fd, 'r+b') as output:
                backoff = retry_backoff
                with Progress(show_progress, 'Downloading', expected_size) as progress:
                    def report():
                        done = output.tell()
                        progress(done, expected_size)
                        if progress_callback is not None:
                            progress_callback(done, expected_size)

                    for attempt in range(max_retries + 1):
                        output.seek(0, os.SEEK_END)
                        offset = output.tell()
                        if offset >= expected_size:
                            output.flush()
                            if expected_sha256 is not None:
                                try:
                                    validate_file(partial, expected_sha256, expected_size)
                                except FileValidationError:
                                    pass
                                else:
                                    report()
                                    break
                            # Size alone cannot validate a completed persistent
                            # partial, including an empty one. Request fresh bytes.
                            _reset_partial(output, metadata)
                            offset = 0
                        callback_failed = False

                        def mark_callback_failed():
                            nonlocal callback_failed
                            callback_failed = True

                        try:
                            _stream_resume_attempt(
                                output,
                                offset,
                                download_url,
                                destination,
                                metadata=metadata,
                                metadata_path=metadata_path,
                                expected_sha256=expected_sha256,
                                expected_size=expected_size,
                                timeout=timeout,
                                chunk_size=chunk_size,
                                http_representation=http_representation,
                                offline=offline,
                                report=report,
                                mark_callback_failed=mark_callback_failed,
                                requests_module=requests,
                                download_module=download,
                            )
                            output.flush()
                            try:
                                validate_file(partial, expected_sha256, expected_size, show_progress=show_progress)
                            except FileValidationError:
                                output.seek(0)
                                output.truncate()
                                raise
                            break
                        except BaseException as error:
                            try:
                                output.flush()
                            except OSError as flush_error:
                                if not is_enospc(error) and is_enospc(flush_error):
                                    error = flush_error
                            if is_enospc(error):
                                raise error
                            if callback_failed or not is_retryable_http_error(error) or attempt == max_retries:
                                raise
                            delay = retry_delay(error, backoff, retry_max_delay)
                            if delay is None:
                                raise
                            logger.warning('Resumable HTTP attempt %d/%d failed (%s); retrying in %.3g seconds',
                                           attempt + 1, max_retries + 1, error_description(error), delay)
                            if delay:
                                time.sleep(delay)
                            backoff *= 2  # retry_delay caps it at retry_max_delay.
                    output.flush()
                    os.fsync(output.fileno())
        except OSError as error:
            if is_enospc(error):
                try:
                    written = partial.stat().st_size
                except OSError:
                    written = 0
                remaining = max(0, expected_size - written)
                raise InsufficientSpaceError(
                    destination,
                    needed_bytes=remaining,
                    free_bytes=free_disk_bytes(destination),
                ) from error
            raise
        _publish_resumed_partial(
            partial,
            metadata_path,
            destination,
            download_url=download_url,
            expected_sha256=expected_sha256,
            expected_size=expected_size,
            metadata=metadata,
            record_provenance=record_provenance,
            http_representation=http_representation,
            download_module=download,
            provenance_module=provenance,
        )
