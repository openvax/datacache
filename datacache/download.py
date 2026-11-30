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

"""Download, validate, decompress, and atomically publish cached files."""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import logging
import math
import os
from shutil import copyfileobj as copyfileobj
import stat
from tempfile import TemporaryDirectory
import time
from uuid import uuid4 as uuid4
import warnings

from . import common, provenance
from ._decompress import (
    choose_zip_member as _choose_zip_member,  # noqa: F401
    copy_with_progress as _copy_with_progress,  # noqa: F401
    download_and_decompress_if_necessary as _download_and_decompress_if_necessary,
)
from ._staging import (
    normal_creation_mode as normal_creation_mode,
    open_staging_file as open_staging_file,
    publish_file,
    publish_staged_file as _publish_staged_file,  # noqa: F401
    remove_staging_file as remove_staging_file,
)
from ._streaming import (
    DEFAULT_CHUNK_SIZE,
    EmptyResponse as EmptyResponse,
    LimitedWriter as LimitedWriter,
    MaxBytesExceeded as MaxBytesExceeded,
    download_to_temp_file as _download_to_temp_file,  # noqa: F401
    fetch_bytes as fetch_bytes,
    http_chunks as http_chunks,
    refuse_if_over as refuse_if_over,
    stream_to_file as _stream_to_file,  # noqa: F401
    validate_limit,
    validate_size_within_limit,
    with_retries as _with_retries,  # noqa: F401
)
from .common import (
    build_local_filename,
    parse_content_length as parse_content_length,
    source_suffix,
)
from .inspection import path_exists
from .integrity import FileValidationError, validate_expectations, validate_file
from .offline import require_online
from .retries import (
    DEFAULT_MAX_RETRIES,
    DEFAULT_RETRY_BACKOFF,
    DEFAULT_RETRY_MAX_DELAY,
    error_description,
    validate_retry_options,
)
from .space import translate_enospc

logger = logging.getLogger(__name__)


def __getattr__(name):
    """Keep download.pd and download.requests, now imported only when needed.

    pandas and requests are imported inside the functions that use them, so
    importing datacache stays fast. Existing references to these module
    attributes, such as test patches, still reach the same modules.
    """
    if name == "pd":
        import pandas
        return pandas
    if name == "requests":
        import requests
        return requests
    raise AttributeError("module %r has no attribute %r" % (__name__, name))


def run_validator(validator, path, reported_path, description):
    """Run an optional content validator callback and translate rejection into ``FileValidationError``.

    Parameters
    ----------
    validator : callable or None
        Optional callable ``validator(path)`` that rejects content by raising
        an exception or returning ``False``. If ``None``, this is a no-op.
    path : str or os.PathLike
        Path to the staged or cached file or tree passed to ``validator``.
    reported_path : str or os.PathLike
        Destination path reported on any raised ``FileValidationError``.
    description : str
        Short human-readable label for the validated target (for example
        ``"downloaded file"`` or ``"cached file"``).

    Raises
    ------
    FileValidationError
        If ``validator(path)`` raises an exception or returns ``False``.
    """
    if validator is None:
        return
    try:
        accepted = validator(path)
    except Exception as error:
        raise FileValidationError(
            reported_path, "%s failed validation: %s" % (description, error)) from error
    if accepted is False:
        raise FileValidationError(reported_path, "%s failed validation" % description)


def _expiry_seconds(expire_after):
    """expire_after as seconds, or None for no expiry; ValueError if invalid."""
    if expire_after is None:
        return None
    if isinstance(expire_after, timedelta):
        expire_after = expire_after.total_seconds()
    if (isinstance(expire_after, bool) or not isinstance(expire_after, (int, float)) or
            not math.isfinite(expire_after) or expire_after < 0):
        raise ValueError("expire_after must be a non-negative number of seconds or a timedelta")
    return expire_after


def check_cached_file(full_path, expected_sha256, expected_size, reject_empty, validator,
                      http_representation="decoded"):
    """Validate that an existing cached file is a usable cache hit.

    Parameters
    ----------
    full_path : str or os.PathLike
        Path to the cached file to check.
    expected_sha256 : str or None
        Optional expected 64-character hexadecimal SHA-256 digest.
    expected_size : int or None
        Optional expected non-negative byte size.
    reject_empty : bool
        If ``True``, raise ``FileValidationError`` when the cached file is
        zero bytes.
    validator : callable or None
        Optional content validator callback run via ``run_validator``.
    http_representation : {"decoded", "encoded"}, optional
        Required HTTP representation compared against any recorded provenance.

    Raises
    ------
    FileNotFoundError
        If ``full_path`` does not exist.
    FileValidationError
        If integrity checks, recorded HTTP representation, non-empty check, or
        ``validator`` reject the cached file.
    """
    validate_file(full_path, expected_sha256, expected_size)
    record = provenance.read(full_path, os.stat(full_path))
    if record is not None and record.get("http_representation", "decoded") != http_representation:
        raise FileValidationError(full_path, "cached HTTP representation differs from http_representation")
    if reject_empty and os.stat(full_path).st_size == 0:
        raise FileValidationError(full_path, "cached file is empty (pass allow_empty=True if an empty file is expected)")
    run_validator(validator, full_path, full_path, "cached file")


def _age_seconds(full_path):
    """Seconds since full_path was fetched: from its provenance record when one
    describes it, otherwise from its modification time, which atomic
    publication sets when the download is written."""
    info = os.stat(full_path)
    fetched = info.st_mtime
    record = provenance.read(full_path, info)
    if record is not None:
        try:
            recorded = datetime.fromisoformat(record["fetched_at"])
            if recorded.tzinfo is None:
                recorded = recorded.replace(tzinfo=timezone.utc)  # Records are UTC.
            fetched = recorded.timestamp()
        except (TypeError, ValueError, OverflowError):
            pass
    # A modification time in the future (clock skew, rsync) counts as new.
    return max(0.0, time.time() - fetched)


def expected_path(
        download_url=None,
        filename=None,
        decompress=False,
        subdir=None,
        *,
        destination=None,
        cache_root=None):
    """Compute the path that ``fetch_file`` would use, without filesystem access.

    No directories are created and no files are inspected. Either
    ``download_url``, ``filename``, or ``destination`` must identify the
    output.

    Parameters
    ----------
    download_url : str or None, optional
        Source URL used to derive a cache key when ``filename`` and
        ``destination`` are omitted.
    filename : str or None, optional
        Cache key filename normalized by ``build_local_filename``.
    decompress : bool, optional
        Whether to compute the decompressed cache key. Default is ``False``.
    subdir : str or None, optional
        Application name selecting the platform cache directory when
        ``cache_root`` and ``destination`` are omitted.
    destination : str or os.PathLike or None, optional
        Exact output path; mutually exclusive with ``filename``, ``subdir``,
        and ``cache_root``.
    cache_root : str or os.PathLike or None, optional
        Exact cache directory overriding ``subdir``.

    Returns
    -------
    str
        Resolved path string (possibly relative if ``destination`` or
        ``cache_root`` is relative).

    Raises
    ------
    ValueError
        If neither URL nor filename is provided, ``destination`` is empty, or
        mutually exclusive path arguments are combined.
    """
    if destination is not None:
        if filename is not None or subdir is not None or cache_root is not None:
            raise ValueError("destination cannot be combined with filename, subdir, or cache_root")
        result = os.fspath(destination)
        if not isinstance(result, str) or not result:
            raise ValueError("destination must be a non-empty text path")
        return result
    filename = build_local_filename(download_url, filename, decompress)
    return common.resolve_path(filename, subdir, cache_root=cache_root)


DOWNLOAD_OPTIONS = frozenset((
    "timeout", "chunk_size", "progress_callback", "show_progress",
    "max_retries", "retry_backoff", "retry_max_delay", "resume", "max_bytes",
    "offline"))


def validate_download_options(options, kind):
    """Check the download_options an install passes to each fetch_file call.

    Bundle, archive and materialization installs accept the transfer settings
    named in DOWNLOAD_OPTIONS and nothing else. Each is checked as fetch_file
    checks it, so a bad value fails before an install creates anything rather
    than at its first download. options may be None. kind names the install
    in messages, such as "bundle". Returns a new dict of the options.
    """
    options = dict(options or {})
    unsupported = set(options) - DOWNLOAD_OPTIONS
    if unsupported:
        raise ValueError("unsupported %s download options: %s" % (kind, sorted(unsupported)))
    if options.get("max_bytes") == 0:
        raise ValueError("max_bytes=0 allows only empty downloads")
    validate_transfer_settings(
        chunk_size=options.get("chunk_size", DEFAULT_CHUNK_SIZE),
        progress_callback=options.get("progress_callback"),
        show_progress=options.get("show_progress", False),
        resume=options.get("resume", False),
        max_retries=options.get("max_retries", DEFAULT_MAX_RETRIES),
        retry_backoff=options.get("retry_backoff", DEFAULT_RETRY_BACKOFF),
        retry_max_delay=options.get("retry_max_delay", DEFAULT_RETRY_MAX_DELAY),
        max_bytes=options.get("max_bytes"),
        offline=options.get("offline"))
    return options


def validate_transfer_settings(
        *, chunk_size, progress_callback, show_progress, resume,
        max_retries, retry_backoff, retry_max_delay, max_bytes=None,
        offline=None):
    """Check fetch_file's transfer settings; return the retry delays as floats."""
    validate_limit("max_bytes", max_bytes)
    if offline is not None and not isinstance(offline, bool):
        raise ValueError("offline must be a boolean or None")
    if not isinstance(resume, bool) and resume != "auto":
        raise ValueError('resume must be True, False or "auto"')
    if not isinstance(show_progress, bool) and show_progress != "auto":
        raise ValueError('show_progress must be a boolean or "auto"')
    if progress_callback is not None and not callable(progress_callback):
        raise ValueError("progress_callback must be callable")
    if not isinstance(chunk_size, int) or isinstance(chunk_size, bool) or chunk_size <= 0:
        raise ValueError("chunk_size must be a positive integer")
    return validate_retry_options(max_retries, retry_backoff, retry_max_delay)


def download_transform(download_url, full_path, *, decompress=False, raw=False, explicit_output=True):
    """Determine the installed-byte transformation selected by ``fetch_file`` URL rules.

    Parameters
    ----------
    download_url : str
        Source URL being fetched.
    full_path : str or os.PathLike
        Target destination path.
    decompress : bool, optional
        Whether decompression was explicitly requested. Default is ``False``.
    raw : bool, optional
        If ``True``, disable all decompression and HTML conversion.
    explicit_output : bool, optional
        Whether the caller supplied an explicit output filename or destination
        (which enables suffix-mismatch decompression and HTML-to-CSV rules).

    Returns
    -------
    {"none", "gunzip", "unzip", "html-to-csv"}
        Name of the transformation applied before publication.
    """
    if raw:
        return "none"
    src_suffix = source_suffix(download_url)
    output_suffix = os.path.splitext(full_path)[1].lower()
    if decompress or (explicit_output and output_suffix != src_suffix):
        if src_suffix == ".gz":
            return "gunzip"
        if src_suffix == ".zip":
            return "unzip"
    if explicit_output and src_suffix in (".htm", ".html") and output_suffix == ".csv":
        return "html-to-csv"
    return "none"


@dataclass(frozen=True)
class _FetchConfig:
    """Validated, normalized configuration for one ``fetch_file`` call."""

    full_path: str
    retry_backoff: float
    retry_max_delay: float
    expiry: float | None
    reject_empty: bool
    explicit_output: bool
    archive_decompression: bool
    html_conversion: bool
    resume: bool
    resume_if_possible: bool


def _validate_fetch_args(
        download_url,
        *,
        filename,
        decompress,
        subdir,
        destination,
        cache_root,
        use_wget_if_available,
        chunk_size,
        progress_callback,
        expected_sha256,
        expected_size,
        max_bytes,
        max_retries,
        retry_backoff,
        retry_max_delay,
        show_progress,
        record_provenance,
        allow_empty,
        resume,
        raw,
        http_representation,
        expire_after,
        return_stale_on_error,
        validator,
        offline):
    """Validate ``fetch_file`` arguments and resolve destination and transform flags."""
    retry_backoff, retry_max_delay = validate_transfer_settings(
        chunk_size=chunk_size, progress_callback=progress_callback, show_progress=show_progress,
        resume=resume, max_retries=max_retries, retry_backoff=retry_backoff,
        retry_max_delay=retry_max_delay, max_bytes=max_bytes, offline=offline)
    # "auto" is decided once the download's shape is known, below.
    resume_if_possible = resume == "auto"
    if resume_if_possible:
        resume = False
    if not isinstance(raw, bool):
        raise ValueError("raw must be a boolean")
    if raw and decompress:
        raise ValueError("raw=True cannot be combined with decompress=True")
    if http_representation not in ("decoded", "encoded"):
        raise ValueError('http_representation must be "decoded" or "encoded"')
    if http_representation == "encoded" and not raw:
        raise ValueError('http_representation="encoded" requires raw=True')
    if resume:
        from .resume import validate_resume
        validate_resume(download_url, expected_sha256, expected_size)
    validate_expectations(expected_sha256, expected_size)
    validate_size_within_limit(expected_size, max_bytes)
    if max_bytes == 0 and not allow_empty and expected_size != 0:
        raise ValueError("max_bytes=0 allows only an empty file; pass allow_empty=True")
    if not isinstance(record_provenance, bool):
        raise ValueError("record_provenance must be a boolean")
    if not isinstance(allow_empty, bool):
        raise ValueError("allow_empty must be a boolean")
    expiry = _expiry_seconds(expire_after)
    if not isinstance(return_stale_on_error, bool):
        raise ValueError("return_stale_on_error must be a boolean")
    if validator is not None and not callable(validator):
        raise ValueError("validator must be callable")
    if validator is not None and resume:
        raise ValueError("validator cannot be combined with resume=True")
    reject_empty = not allow_empty and expected_size != 0
    # Query/fragment text in an inferred cache key is not an output-format request.
    explicit_output = destination is not None or bool(filename)
    if use_wget_if_available is not None:
        warnings.warn(
            "use_wget_if_available is deprecated and ignored; datacache now always "
            "uses its streaming Python downloader (handles http(s) and ftp).",
            DeprecationWarning,
            stacklevel=3)
    full_path = expected_path(
        download_url, filename, decompress, subdir,
        destination=destination, cache_root=cache_root)
    transform = download_transform(download_url, full_path, decompress=decompress,
                                   raw=raw, explicit_output=explicit_output)
    archive_decompression = transform in ("gunzip", "unzip")
    html_conversion = transform == "html-to-csv"
    if html_conversion and max_bytes is not None:
        raise ValueError("max_bytes can't bound HTML-to-CSV conversion; use raw=True for the HTML itself")
    transformed = bool(decompress or transform != "none")
    if resume and transformed:
        raise ValueError("resume=True supports raw downloads only; use raw=True or retain the archive suffix")
    if resume_if_possible:
        from .resume import can_resume
        resume = can_resume(download_url, expected_sha256, expected_size) and not transformed and validator is None
    return _FetchConfig(
        full_path=full_path,
        retry_backoff=retry_backoff,
        retry_max_delay=retry_max_delay,
        expiry=expiry,
        reject_empty=reject_empty,
        explicit_output=explicit_output,
        archive_decompression=archive_decompression,
        html_conversion=html_conversion,
        resume=resume,
        resume_if_possible=resume_if_possible,
    )


def _check_existing_cache(
        full_path,
        download_url,
        *,
        force,
        expiry,
        expected_sha256,
        expected_size,
        reject_empty,
        validator,
        http_representation):
    """Inspect any existing cached file and return ``(hit, cached, refresh)``."""
    # Whether the cached file is known valid, for a failed refresh to fall
    # back to (return_stale_on_error); with force=True it is checked only on failure.
    if force:
        return False, False, True
    try:
        check_cached_file(full_path, expected_sha256, expected_size, reject_empty, validator,
                          http_representation)
    except FileNotFoundError:
        return False, False, False
    except FileValidationError as error:
        # force=True replaces a mismatched file, but never a directory or
        # other non-regular path, so only suggest it when it can help.
        try:
            replaceable = stat.S_ISREG(os.stat(full_path).st_mode)
        except OSError:
            replaceable = False
        if not replaceable:
            raise
        if expiry is None:
            raise FileValidationError(
                full_path, error.reason + "; use force=True to explicitly replace it") from error
        # An expiring cache replaces content that no longer validates.
        logger.info("Cached file %s is invalid (%s); fetching it again", full_path, error.reason)
        return False, False, True
    if expiry is None or (expiry > 0 and _age_seconds(full_path) < expiry):
        logger.info("Cached file %s from URL %s", full_path, download_url)
        return True, True, False
    logger.info("Cached file %s has expired; fetching it again", full_path)
    return False, True, True


def _execute_fetch(
        config,
        download_url,
        *,
        cached,
        refresh,
        timeout,
        chunk_size,
        progress_callback,
        expected_sha256,
        expected_size,
        max_bytes,
        max_retries,
        show_progress,
        record_provenance,
        allow_empty,
        http_representation,
        return_stale_on_error,
        validator,
        offline):
    """Run the network/file transfer with resume fallback and stale-on-error handling."""
    full_path = config.full_path
    # A progress callback's exception cancels the fetch; never fall back.
    callback_errors = []
    if progress_callback is not None:
        caller_callback = progress_callback

        def progress_callback(done, total):
            try:
                caller_callback(done, total)
            except BaseException as error:
                callback_errors.append(error)
                raise

    def download_in_full():
        _download_and_decompress_if_necessary(
            full_path=full_path,
            download_url=download_url,
            timeout=timeout,
            chunk_size=chunk_size,
            progress_callback=progress_callback,
            decompress=config.archive_decompression,
            convert_html=config.html_conversion,
            explicit_output=config.explicit_output,
            expected_sha256=expected_sha256,
            expected_size=expected_size,
            max_retries=max_retries,
            retry_backoff=config.retry_backoff,
            retry_max_delay=config.retry_max_delay,
            show_progress=show_progress,
            record_provenance=record_provenance,
            allow_empty=allow_empty,
            validator=validator,
            max_bytes=max_bytes,
            http_representation=http_representation,
            offline=offline)

    try:
        require_online(download_url, offline=offline)
        with translate_enospc(full_path, needed_bytes=expected_size):
            os.makedirs(os.path.dirname(full_path) or ".", exist_ok=True)
        logger.info("Fetching %s from URL %s", full_path, download_url)
        if config.resume:
            from .resume import CannotResume, discard_partial, download_resumable
            try:
                download_resumable(
                    download_url, full_path, expected_sha256=expected_sha256,
                    expected_size=expected_size, timeout=timeout, chunk_size=chunk_size,
                    progress_callback=progress_callback, show_progress=show_progress,
                    max_retries=max_retries, retry_backoff=config.retry_backoff,
                    retry_max_delay=config.retry_max_delay, record_provenance=record_provenance,
                    force=refresh, http_representation=http_representation,
                    offline=offline)
            except CannotResume as error:
                if not config.resume_if_possible:
                    raise
                logger.info("Cannot resume %s (%s); downloading it in full", full_path, error.reason)
                try:
                    discard_partial(full_path)
                except (OSError, FileValidationError) as discard_error:
                    logger.debug("Could not discard resume state for %s: %s", full_path, discard_error)
                download_in_full()
        else:
            download_in_full()
    except Exception as error:
        if not return_stale_on_error or any(error is cancel for cancel in callback_errors):
            raise
        if not cached:
            try:
                # A failed download leaves the destination untouched.
                check_cached_file(full_path, expected_sha256, expected_size, config.reject_empty, validator,
                                  http_representation)
                cached = True
            except (OSError, ValueError):
                pass
        if not cached:
            raise  # The refresh's own error, with its cause.
        logger.warning("Could not refresh %s (%s); using the cached copy",
                       full_path, error_description(error))
    return full_path


def fetch_file(
        download_url,
        filename=None,
        decompress=False,
        subdir=None,
        force=False,
        timeout=None,
        use_wget_if_available=None,
        chunk_size=DEFAULT_CHUNK_SIZE,
        progress_callback=None,
        *,
        destination=None,
        cache_root=None,
        expected_sha256=None,
        expected_size=None,
        max_bytes=None,
        max_retries=DEFAULT_MAX_RETRIES,
        retry_backoff=DEFAULT_RETRY_BACKOFF,
        retry_max_delay=DEFAULT_RETRY_MAX_DELAY,
        show_progress=False,
        record_provenance=False,
        allow_empty=False,
        resume=False,
        raw=False,
        http_representation="decoded",
        expire_after=None,
        return_stale_on_error=False,
        validator=None,
        offline=None):
    """
    Download a remote file and store it locally in a cache directory. Don't
    download it again if it's already present (unless `force` is True, or the
    cached copy is older than `expire_after`).

    Parameters
    ----------
    download_url : str
        Remote URL of file to download.

    filename : str, optional
        Local filename, used as cache key. If omitted, then determine the local
        filename from the URL.

    decompress : bool, optional
        With an inferred filename, archives are retained by default, including
        for URLs with query strings or fragments. Set True to decompress them
        under a distinct cache key. An explicit filename or destination lacking
        the source's .zip/.gz suffix still implies decompression for compatibility.

    raw : bool, optional
        Disable archive decompression and HTML-to-CSV conversion regardless of
        the output name. Incompatible with decompress=True. Defaults to False,
        preserving legacy output-name inference. Integrity expectations then
        describe the payload selected by http_representation.

    http_representation : "decoded" or "encoded", optional
        "decoded" (default) keeps Requests' HTTP Content-Encoding decoding.
        "encoded" requires raw=True and preserves those encoded body bytes,
        while still removing HTTP chunk framing. It requests identity encoding
        to avoid negotiated compression; sources that supply Content-Encoding
        anyway are preserved. Hashes, sizes, byte limits, progress, provenance
        and resume offsets all refer to the selected bytes. File/FTP sources
        are copied unchanged and must already contain the desired representation.
        Cache keys do not change: use distinct paths or trusted expectations.
        A recorded representation mismatch rejects reuse, including stale fallback.

    subdir : str, optional
        Application name selecting a platform cache directory, "datacache" by
        default. It is not nested inside the default cache. Ignored when
        cache_root is supplied.

    force : bool, optional
        By default, a remote file is not downloaded if it's already present.
        However, with this argument set to True, it will be overwritten.

    timeout : float or (float, float), optional
        Per-attempt connect/read timeout in seconds. The default None waits
        indefinitely. HTTP(S) also accepts a Requests (connect, read) tuple.

    use_wget_if_available : bool, optional
        Deprecated and ignored. datacache now always uses its streaming Python
        downloader (which handles http(s) and ftp); the legacy `wget` path was
        removed. Passing this argument emits a DeprecationWarning.

    chunk_size : int, optional
        Number of bytes to stream from the server to disk at a time.
        Defaults to 1 MB.

    progress_callback : callable, optional
        If provided, called as ``progress_callback(bytes_downloaded,
        total_bytes)`` after each chunk is written, where `total_bytes` is the
        server-reported size or None if unknown. Lets callers render a progress
        display in their application's own UI instead of the built-in bar.

    show_progress : bool, optional
        Show tqdm download, decompression, and hash-verification progress.
        tqdm is installed with datacache. Defaults to False; cache hits are quiet.
        Can be combined with progress_callback. Each retry starts a fresh bar.

    destination : str or os.PathLike, optional
        Exact output path, including filename, instead of the default cache.
        Mutually exclusive with filename, subdir, and cache_root. Parent directories are
        created only when downloading. With decompress=True, the destination
        name is kept exactly as supplied while archive contents are installed.

    cache_root : str or os.PathLike, optional
        Directory containing cached files, overriding the location selected by
        subdir. Cannot be combined with destination.

    expected_sha256 : str, optional
        Trusted SHA-256 hex digest of the installed bytes, after any requested
        decompression or HTML conversion. In raw mode these are the selected
        HTTP representation, or the unchanged bytes of a file/FTP source.
        Checked both on cache reuse and before publishing a replacement.

    expected_size : int, optional
        Expected non-negative byte count of the same installed bytes.

    max_bytes : int, optional
        The most bytes any file this fetch writes may hold, checked before
        every write. It bounds the selected HTTP body representation (whether
        or not Content-Length is sent), and the installed file after decompress=True,
        so allow for the compressed download too; together they never need
        more than twice max_bytes. A larger transfer raises FileValidationError
        without retrying: an existing file stays and temporary files are
        removed. Cache hits write nothing and are unaffected. expected_size
        must not be larger, and HTML-to-CSV conversion can't be bounded;
        options that can't work together raise ValueError, even on a cache
        hit. Default None: no limit.

    max_retries : int, optional
        Additional attempts after transient HTTP/transport failures, default 2.
        Set 0 to disable retries. File and FTP transfers are not retried.

    retry_backoff : float, optional
        Initial retry delay in seconds, default 1. Doubles after each retry,
        capped by retry_max_delay. Progress counts restart for each attempt.

    retry_max_delay : float, optional
        Maximum delay between attempts, default 30 seconds. Retry-After is
        honored when within this limit; longer server waits stop retries.
        timeout still applies per attempt, not as a total download deadline.

    resume : bool or "auto", optional
        Keep private partials and resume raw HTTP(S) transfers, default False.
        "auto" resumes whenever it can and otherwise downloads normally: when
        the platform, URL, size or options don't allow it, and when the server
        turns out not to support it (the partial is then discarded and the
        file downloaded in full). resume=True instead raises in those cases.
        Requires expected_size and a POSIX local filesystem. If expected_sha256
        is omitted, the server must supply a strong ETag on every accepted
        response; it is sent as If-Range when resuming. ETags prevent mixing
        representations, but do not verify a trusted checksum. Cache hits with
        size alone check only their byte count. Does not support decompression
        or HTML conversion; raw=True permits arbitrary output names. Retries
        report cumulative bytes, resetting only when the server requires a
        fresh transfer. discard_partial(destination) explicitly drops partials.
        Interrupted downloads retain at most expected_size partial bytes.
        Encoded mode resumes encoded bytes and checks Content-Encoding across
        ranges. Decoded mode requires identity Content-Encoding for resume;
        "auto" falls back to a full decoded transfer otherwise.

    record_provenance : bool, optional
        After publishing a download, also write a hidden ".<name>.datacache.json"
        record of http_representation and the source URL (without user name,
        password, query, or fragment; the path is kept as is), fetch time, size, and the SHA-256
        when expected_sha256 verified it, which inspect_file reports offline.
        The record has the file's permissions. Off by default: a caller that
        downloads to a temporary name and then moves the file would leave the
        record behind. Cache hits never write one, and any new download removes
        a previous record first.
    allow_empty : bool, optional
        Accept an empty file, default False. A complete but empty response,
        such as a withdrawn upstream record, is otherwise never published: HTTP
        retries it as transient, then FileValidationError is raised. An empty
        cached file is likewise invalid. expected_size=0 also allows it.

    expire_after : float or datetime.timedelta, optional
        How long a cached file stays fresh, in seconds or as a timedelta, like
        requests-cache's option of the same name. An older cached file is
        downloaded again, as is one that no longer validates; 0 refreshes
        every time. Its age comes from the provenance record's fetch time when
        one describes the file (see record_provenance), otherwise from its
        modification time; a future time counts as new. Default None reuses a
        valid file however old and raises for an invalid one.

    return_stale_on_error : bool, optional
        When a refresh (force=True or an expired expire_after) fails with an
        exception and a valid cached file exists, log a warning and return the
        cached path instead, as HTTP's stale-if-error directive allows.
        Without a valid cached file the error
        propagates, as does an exception from progress_callback, which
        cancels the fetch. Default False.

    validator : callable, optional
        ``validator(path)`` checks content that a successful transfer can still
        get wrong, such as an HTTP 200 error page. It rejects the file by
        raising (normally ``ValueError``) or returning ``False``. It runs on
        the installed bytes before publication, so a rejected download never
        replaces the cached file, and on cache hits. Rejection raises
        ``FileValidationError``, chained to any exception. Not supported with
        ``resume=True``.

    offline : bool or None, optional
        Override ``DATACACHE_OFFLINE`` / ``OPENVAX_OFFLINE``. When offline,
        cache hits and ``file://`` URLs still succeed, while remote transfers
        raise ``OfflineError`` before modifying disk.

    Returns
    -------
    str
        Local path string (not necessarily absolute when given a relative
        ``destination`` or ``cache_root``).

    Raises
    ------
    ValueError
        For conflicting paths or invalid expectations, chunk size, byte limit,
        retry options, callback, or progress flag. Empty ZIP archives also
        raise ``ValueError``.
    FileValidationError
        For non-regular files, empty responses (unless ``allow_empty=True``),
        or size, digest, representation, or validator mismatches.
    OfflineError
        When offline mode forbids a remote transfer.
    InsufficientSpaceError
        When the destination filesystem runs out of disk space (``ENOSPC``)
        during directory creation, download, decompression, or publication.
        Staging files are removed (or, when ``resume`` is enabled, only the
        private resumable partial file is retained) and the destination file
        is left untouched.
    OSError
        For other filesystem access or publication failures (such as
        ``PermissionError``).
    requests.RequestException
        For HTTP failures, preserved after retry exhaustion.
    urllib.error.URLError
        For URL-handler failures on file or FTP sources.
    ImportError
        If HTML-to-CSV conversion is requested without ``datacache[html]``
        (``lxml``).

    Notes
    -----
    A corrupt cache hit raises ``FileValidationError``; use ``force=True`` for
    an explicit repair. Failed downloads (including ``InsufficientSpaceError``
    on ``ENOSPC``) leave any existing destination unchanged and remove staging
    files (when ``resume`` is enabled, only the private resumable partial is
    kept and never exposed at the final destination). Atomic replacement
    requires a local
    filesystem supporting ``os.replace``. Staging files remain private until
    publication; new files use normal creation permissions (``0666`` filtered
    by umask) and replacements preserve existing read/write/execute bits.

    ZIP downloads install the member stored at the output name, otherwise a
    member with that name ignoring letter case in any folder (nearest the
    archive root, then exact-case match, then largest), or else the largest
    non-directory member. HTML-to-CSV conversion is enabled by an explicit
    ``.csv`` output for an HTML source and requires ``datacache[html]``.
    """
    config = _validate_fetch_args(
        download_url,
        filename=filename,
        decompress=decompress,
        subdir=subdir,
        destination=destination,
        cache_root=cache_root,
        use_wget_if_available=use_wget_if_available,
        chunk_size=chunk_size,
        progress_callback=progress_callback,
        expected_sha256=expected_sha256,
        expected_size=expected_size,
        max_bytes=max_bytes,
        max_retries=max_retries,
        retry_backoff=retry_backoff,
        retry_max_delay=retry_max_delay,
        show_progress=show_progress,
        record_provenance=record_provenance,
        allow_empty=allow_empty,
        resume=resume,
        raw=raw,
        http_representation=http_representation,
        expire_after=expire_after,
        return_stale_on_error=return_stale_on_error,
        validator=validator,
        offline=offline,
    )
    hit, cached, refresh = _check_existing_cache(
        config.full_path,
        download_url,
        force=force,
        expiry=config.expiry,
        expected_sha256=expected_sha256,
        expected_size=expected_size,
        reject_empty=config.reject_empty,
        validator=validator,
        http_representation=http_representation,
    )
    if hit:
        return config.full_path
    return _execute_fetch(
        config,
        download_url,
        cached=cached,
        refresh=refresh,
        timeout=timeout,
        chunk_size=chunk_size,
        progress_callback=progress_callback,
        expected_sha256=expected_sha256,
        expected_size=expected_size,
        max_bytes=max_bytes,
        max_retries=max_retries,
        show_progress=show_progress,
        record_provenance=record_provenance,
        allow_empty=allow_empty,
        http_representation=http_representation,
        return_stale_on_error=return_stale_on_error,
        validator=validator,
        offline=offline,
    )


def fetch_and_transform(
        transformed_filename,
        transformer,
        loader,
        source_filename,
        source_url,
        subdir=None,
        *,
        force=False,
        cache_root=None,
        download_options=None,
        show_progress=False,
        decompress=None):
    """Download a source and cache a successful single-file transformation.

    ``transformer(source_path, output_path)`` must create and close one regular
    file at the supplied, initially absent path in a private sibling staging
    directory (matching the final basename and extension). The output is
    published atomically only after validation; cache hits call
    ``loader(final_path)`` and ignore source options apart from the
    ``decompress`` checks below. Failed transformations preserve any previous
    transformed file and clean up staging files.

    Parameters
    ----------
    transformed_filename : str or os.PathLike
        Output filename resolved under the cache directory.
    transformer : callable
        ``transformer(source_path, output_path)`` building the transformed file
        and returning an object (prefer in-memory results over paths nested
        inside objects).
    loader : callable
        ``loader(final_path)`` loading an existing cached transformed file.
    source_filename : str
        Download cache key passed as ``filename`` to ``fetch_file``.
    source_url : str
        Source URL passed to ``fetch_file``.
    subdir : str or None, optional
        Application name selecting the default output and source cache root.
    force : bool, optional
        Rebuild the transformed output while reusing the cached source. Pass
        ``download_options={"force": True}`` to refresh the source too.
    cache_root : str or os.PathLike or None, optional
        Explicit cache directory for both output and source (unless overridden
        inside ``download_options``).
    download_options : dict or None, optional
        Extra keyword arguments copied and forwarded to ``fetch_file``
        (integrity expectations here validate the downloaded source, not the
        transformed output). Do not duplicate ``download_url``, ``filename``,
        or ``subdir``.
    show_progress : bool, optional
        Default ``show_progress`` passed to ``fetch_file``; arbitrary
        transformer work has no automatic bar.
    decompress : bool or None, optional
        ``True`` requests decompressed ``.gz``/``.zip`` source contents;
        ``False`` requests the source as downloaded. May also be given in
        ``download_options["decompress"]`` (conflicting values raise
        ``ValueError``). Omitting both does not request decompression except
        when a nonempty ``subdir`` is passed (deprecated; emits
        ``DeprecationWarning`` even on cache hits).

    Returns
    -------
    object
        The return value of ``transformer`` after a build, or of ``loader`` on
        cache reuse. If ``transformer`` returns its staged output path directly
        as a ``str`` or ``Path``, it is remapped to the final published path.

    Raises
    ------
    ValueError
        For conflicting ``decompress`` settings or invalid ``fetch_file``
        options.
    RuntimeError
        If ``transformer`` does not create its output file.
    FileValidationError
        If the cached or generated output is not a valid regular file.
    """
    options = dict(download_options or {})
    if decompress is None:
        if "decompress" not in options and subdir:
            warnings.warn(
                "fetch_and_transform requests source decompression because "
                "subdir=%r was given and decompress was not. This coupling is "
                "deprecated and a future major release will not request it by "
                "default; pass decompress=True to keep the current behavior or "
                "decompress=False to keep the source as downloaded." % (subdir,),
                DeprecationWarning,
                stacklevel=2)
        decompress = options.get("decompress", bool(subdir))
    elif bool(options.get("decompress", decompress)) != bool(decompress):
        raise ValueError(
            "decompress=%r conflicts with download_options['decompress']=%r" % (
                decompress, options["decompress"]))
    options["decompress"] = bool(decompress)
    transformed_path = common.resolve_path(transformed_filename, subdir, cache_root=cache_root)
    try:
        if force:
            raise FileNotFoundError(transformed_path)
        validate_file(transformed_path)
    except FileNotFoundError:
        options.setdefault("cache_root", cache_root)
        options.setdefault("show_progress", show_progress)
        source_path = None
        # Older versions accidentally passed subdir as decompress and cached
        # the source in the default root. Check only that exact legacy path,
        # after preferring the requested root, and never move/chmod it.
        if (subdir and options["cache_root"] is None and not options.get("force") and
                "destination" not in options):
            current = expected_path(source_url, source_filename, options["decompress"], subdir)
            legacy = expected_path(source_url, source_filename, options["decompress"])
            if not path_exists(current):
                try:
                    validate_file(legacy, options.get("expected_sha256"), options.get("expected_size"))
                except FileNotFoundError:
                    pass
                else:
                    source_path = legacy
        if source_path is None:
            source_path = fetch_file(source_url, filename=source_filename, subdir=subdir, **options)
        logger.info("Generating data file %s from %s", transformed_path, source_path)
        with translate_enospc(transformed_path):
            os.makedirs(os.path.dirname(transformed_path) or ".", exist_ok=True)
            # A private directory keeps arbitrary transformer output private while
            # preserving the filename/extension and the absent-output contract.
            with TemporaryDirectory(
                    dir=os.path.dirname(transformed_path) or ".",
                    prefix=".datacache-transform-") as staging_directory:
                staged_path = os.path.join(staging_directory, os.path.basename(transformed_path))
                result = transformer(source_path, staged_path)
                try:
                    validate_file(staged_path)
                except FileNotFoundError as error:
                    raise RuntimeError("Transformer did not create %s" % transformed_path) from error
                publish_file(staged_path, transformed_path)
                if isinstance(result, (str, os.PathLike)) and os.fspath(result) == staged_path:
                    result = type(result)(transformed_path)
    else:
        logger.info("Cached data file: %s", transformed_path)
        result = loader(transformed_path)
    return result
