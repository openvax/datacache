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

"""Streaming HTTP/FTP/file transfer primitives, byte limits, and retry handling."""

from contextlib import closing, ExitStack
import io
import logging
import os
import time
import urllib.parse

from . import common, provenance
from .common import parse_content_length
from .offline import offline_source, require_online
from .progress import Progress
from .retries import (
    DEFAULT_MAX_RETRIES, DEFAULT_RETRY_BACKOFF, DEFAULT_RETRY_MAX_DELAY,
    RETRYABLE_HTTP_STATUSES, error_description, is_retryable_http_error, retry_delay, validate_retry_options,
)
from .space import InsufficientSpaceError, free_disk_bytes, is_enospc
from .staging import open_staging_file, remove_staging_file

logger = logging.getLogger("datacache.download")

# Number of bytes to read/write at a time when streaming a download to disk.
DEFAULT_CHUNK_SIZE = 2 ** 20  # 1 MB


def _origin(url):
    parts = urllib.parse.urlsplit(url)
    port = parts.port
    if port is None:
        port = 443 if parts.scheme == "https" else 80
    return parts.scheme, parts.hostname, port


def header_session(header_names):
    """Return a ``requests.Session`` that strips caller headers on cross-origin redirects."""
    from requests import Session

    caller_headers = tuple(header_names)

    class _ScopedHeaderSession(Session):
        def rebuild_auth(self, prepared_request, response):
            if _origin(prepared_request.url) != _origin(response.request.url):
                for name in caller_headers:
                    prepared_request.headers.pop(name, None)
                prepared_request.headers.setdefault("User-Agent", common.USER_AGENT)
            super().rebuild_auth(prepared_request, response)

    return _ScopedHeaderSession()


class EmptyResponse(Exception):
    """A transfer completed without error but delivered no bytes.

    A withdrawn upstream record or a misbehaving edge server can answer with a
    clean, empty 200. HTTP attempts retry it like a transient failure.
    """


class TruncatedResponse(Exception):
    """An HTTP transfer ended cleanly before delivering its declared Content-Length.

    Some intermediaries close a connection without raising a socket error after
    delivering only a prefix. HTTP attempts discard the partial staging file and
    retry it like a transient failure.
    """


class MaxBytesExceeded(Exception):
    """Writing more would make a file larger than the caller's max_bytes.

    Never retried: the same request would deliver the same oversized bytes.
    """


def validate_limit(name, value):
    """Raise ValueError unless value is None (no limit) or a non-negative integer."""
    if value is not None and (isinstance(value, bool) or not isinstance(value, int) or value < 0):
        raise ValueError("%s must be a non-negative integer" % name)


def validate_size_within_limit(size, max_bytes, what="expected_size"):
    """Raise ValueError when a known size can never fit within max_bytes."""
    if max_bytes is not None and size is not None and size > max_bytes:
        raise ValueError("%s %d is larger than max_bytes %d" % (what, size, max_bytes))


def refuse_if_over(size, max_bytes):
    """Raise MaxBytesExceeded if size is more than max_bytes."""
    if max_bytes is not None and size > max_bytes:
        raise MaxBytesExceeded("more than max_bytes=%d bytes" % max_bytes)


class LimitedWriter:
    """A file that refuses any write that would take it past max_bytes.

    The refused write raises MaxBytesExceeded before anything is written, so
    the file never holds more than max_bytes bytes.
    """

    def __init__(self, file, max_bytes):
        self.file = file
        self.max_bytes = max_bytes
        self.written = 0

    def write(self, data):
        """Write ``data`` to the underlying file after checking ``max_bytes``."""
        refuse_if_over(self.written + len(data), self.max_bytes)
        self.written += len(data)
        return self.file.write(data)


def http_chunks(response, chunk_size, http_representation):
    """Stream chunks of one HTTP representation, preserving Requests transport errors.

    Parameters
    ----------
    response : requests.Response
        Streaming HTTP response object.
    chunk_size : int
        Maximum number of bytes per yielded chunk.
    http_representation : {"decoded", "encoded"}
        ``"decoded"`` yields ``response.iter_content`` chunks with HTTP
        ``Content-Encoding`` decoded. ``"encoded"`` streams raw body bytes
        via ``response.raw.stream(..., decode_content=False)`` (removing HTTP
        chunk framing while keeping ``Content-Encoding`` intact) and translates
        urllib3 transport exceptions to Requests exceptions.

    Yields
    ------
    bytes
        Consecutive chunks from the response body.
    """
    if http_representation == "decoded":
        yield from response.iter_content(chunk_size=chunk_size)
        return
    import requests
    from urllib3.exceptions import ProtocolError, ReadTimeoutError, SSLError
    try:
        # urllib3 still removes HTTP chunk framing; Content-Encoding stays intact.
        yield from response.raw.stream(chunk_size, decode_content=False)
    except ProtocolError as error:
        raise requests.exceptions.ChunkedEncodingError(error) from error
    except ReadTimeoutError as error:
        raise requests.ConnectionError(error) from error
    except SSLError as error:
        raise requests.exceptions.SSLError(error) from error


def stream_to_file(
        download_url,
        file_handle,
        timeout=None,
        chunk_size=DEFAULT_CHUNK_SIZE,
        progress_callback=None,
        max_bytes=None,
        http_representation="decoded",
        offline=None,
        headers=None):
    """
    Stream the contents of `download_url` into an already-open binary file
    handle, one chunk at a time, so the entire payload never has to be held in
    memory at once.

    This performs one attempt. ``download_to_temp_file`` owns retries and creates
    a fresh staging file for each attempt.

    If `progress_callback` is given it is called as
    ``progress_callback(bytes_downloaded, total_bytes)`` after each chunk is
    written, where `total_bytes` is taken from the server's Content-Length
    header (or None when the server doesn't report a size). This lets callers
    drive an application's own progress display instead of the built-in bar.

    max_bytes, if given, is checked before each write, so no more than that
    many bytes are ever written; a larger Content-Length is refused before
    the body is read. Exceeding it raises MaxBytesExceeded.

    Returns the total number of bytes written.
    """
    require_online(download_url, offline=offline)
    bytes_downloaded = 0
    target_name = getattr(file_handle, "name", None)
    if max_bytes is not None:
        file_handle = LimitedWriter(file_handle, max_bytes)
        # Never read, and so never decode, much more than the limit at once.
        chunk_size = min(chunk_size, max_bytes + 1)

    def report(total_bytes):
        if progress_callback is not None:
            progress_callback(bytes_downloaded, total_bytes)

    def write_chunk(chunk, total_bytes):
        try:
            file_handle.write(chunk)
        except OSError as error:
            if is_enospc(error):
                target = target_name if isinstance(target_name, (str, os.PathLike)) else "."
                raise InsufficientSpaceError(
                    target,
                    needed_bytes=total_bytes,
                    free_bytes=free_disk_bytes(target),
                ) from error
            raise

    if urllib.parse.urlsplit(download_url).scheme.lower() in ("http", "https"):
        import requests
        from requests.structures import CaseInsensitiveDict
        request_headers = CaseInsensitiveDict({"User-Agent": common.USER_AGENT})
        if headers:
            request_headers.update(headers)
        if http_representation == "encoded":
            # Avoid negotiated compression, but preserve any encoding the source
            # supplies anyway (for example a deposited gzip file named .rds).
            request_headers["Accept-Encoding"] = "identity"
        with ExitStack() as stack:
            get = requests.get
            if headers:
                get = stack.enter_context(header_session(headers)).get
            response = stack.enter_context(closing(get(
                download_url, headers=request_headers, timeout=timeout, stream=True)))
            response.raise_for_status()
            # Requests decodes content encoding before yielding chunks; a wire
            # length is not a valid total for the bytes we write in that case.
            encoding = response.headers.get("Content-Encoding", "identity").strip().lower()
            total_bytes = (parse_content_length(response.headers.get("Content-Length"))
                           if encoding == "identity" or http_representation == "encoded" else None)
            # Chunked transfer makes Content-Length meaningless (RFC 9112).
            if "Transfer-Encoding" in response.headers:
                total_bytes = None
            refuse_if_over(total_bytes or 0, max_bytes)
            for chunk in http_chunks(response, chunk_size, http_representation):
                if not chunk:
                    # skip keep-alive chunks that carry no data
                    continue
                write_chunk(chunk, total_bytes)
                bytes_downloaded += len(chunk)
                report(total_bytes)
            if total_bytes is not None and bytes_downloaded < total_bytes:
                raise TruncatedResponse(
                    "expected %d bytes, received %d" % (total_bytes, bytes_downloaded))
    else:
        # Only file and FTP URLs need urllib.request (which loads http.client,
        # email and ssl), so importing this module doesn't load it.
        from urllib.request import Request, urlopen
        req = Request(download_url)
        with urlopen(req, data=None, timeout=timeout) as response:
            total_bytes = parse_content_length(response.headers.get("Content-Length"))
            refuse_if_over(total_bytes or 0, max_bytes)
            while True:
                chunk = response.read(chunk_size)
                if not chunk:
                    break
                write_chunk(chunk, total_bytes)
                bytes_downloaded += len(chunk)
                report(total_bytes)
    return bytes_downloaded


def with_retries(
        download_url,
        attempt,
        *,
        max_retries=DEFAULT_MAX_RETRIES,
        retry_backoff=DEFAULT_RETRY_BACKOFF,
        retry_max_delay=DEFAULT_RETRY_MAX_DELAY,
        may_retry=None,
        retry_statuses=RETRYABLE_HTTP_STATUSES):
    """Return attempt(), retrying transient HTTP(S) failures.

    Connection errors, the selected HTTP error statuses and empty bodies (EmptyResponse)
    are retried with doubling backoff capped by retry_max_delay; Retry-After is
    honored within that cap. Other schemes and other errors are not retried,
    nor is any failure for which may_retry(error) is false. Options must
    already be validated.
    """
    http = urllib.parse.urlsplit(download_url).scheme.lower() in ("http", "https")
    backoff = retry_backoff
    for number in range(max_retries + 1):
        try:
            return attempt()
        except BaseException as error:
            retryable = (
                isinstance(error, (EmptyResponse, TruncatedResponse))
                or is_retryable_http_error(error, retry_statuses=retry_statuses)
            )
            if not http or not retryable or (may_retry is not None and not may_retry(error)):
                raise
            if number == max_retries:
                logger.warning("HTTP download failed after %d attempt(s): %s",
                               number + 1, error_description(error))
                raise
            delay = retry_delay(error, backoff, retry_max_delay)
            if delay is None:
                logger.warning("HTTP download attempt %d/%d failed (%s); Retry-After exceeds retry_max_delay",
                               number + 1, max_retries + 1, error_description(error))
                raise
            logger.warning("HTTP download attempt %d/%d failed (%s); retrying in %.3g seconds",
                           number + 1, max_retries + 1, error_description(error), delay)
            if delay:
                time.sleep(delay)
            backoff *= 2  # retry_delay caps it at retry_max_delay.


def download_to_temp_file(
        download_url,
        timeout=None,
        base_name="download",
        chunk_size=DEFAULT_CHUNK_SIZE,
        progress_callback=None,
        directory=None,
        *,
        max_retries=DEFAULT_MAX_RETRIES,
        retry_backoff=DEFAULT_RETRY_BACKOFF,
        retry_max_delay=DEFAULT_RETRY_MAX_DELAY,
        show_progress=False,
        allow_empty=True,
        max_bytes=None,
        http_representation="decoded",
        offline=None,
        report_path=None,
        needed_bytes=None):
    retry_backoff, retry_max_delay = validate_retry_options(max_retries, retry_backoff, retry_max_delay)
    if not download_url:
        raise ValueError("URL not provided")

    callback_failed = False

    def attempt():
        nonlocal callback_failed
        callback_failed = False
        tmp_path = None

        def report(done, total):
            nonlocal callback_failed
            try:
                progress(done, total)
                if progress_callback is not None:
                    progress_callback(done, total)
            except BaseException:
                callback_failed = True
                raise

        try:
            with Progress(show_progress, "Downloading") as progress, open_staging_file(
                    directory=directory, suffix='.tmp', prefix=base_name) as tmp:
                tmp_path = tmp.name
                count = stream_to_file(
                    download_url,
                    tmp,
                    timeout=timeout,
                    chunk_size=chunk_size,
                    progress_callback=report if progress_callback is not None or progress.enabled else None,
                    max_bytes=max_bytes,
                    http_representation=http_representation,
                    offline=offline)
                if count == 0:
                    progress(0, 0)
                    if not allow_empty:
                        raise EmptyResponse("the transfer delivered no bytes")
            return tmp_path
        except BaseException as error:
            if tmp_path is not None:
                remove_staging_file(tmp_path)
            if isinstance(error, InsufficientSpaceError):
                target = report_path if report_path is not None else (tmp_path or directory or ".")
                needed = error.needed_bytes if error.needed_bytes is not None else needed_bytes
                raise InsufficientSpaceError(
                    target,
                    needed_bytes=needed,
                    free_bytes=free_disk_bytes(target),
                ) from (error.__cause__ or error)
            if is_enospc(error):
                target = report_path if report_path is not None else (tmp_path or directory or ".")
                raise InsufficientSpaceError(
                    target,
                    needed_bytes=needed_bytes,
                    free_bytes=free_disk_bytes(target),
                ) from error
            raise

    return with_retries(
        download_url, attempt, max_retries=max_retries, retry_backoff=retry_backoff,
        retry_max_delay=retry_max_delay, may_retry=lambda error: not callback_failed)


def fetch_bytes(
        download_url,
        *,
        timeout=None,
        max_retries=DEFAULT_MAX_RETRIES,
        retry_backoff=DEFAULT_RETRY_BACKOFF,
        retry_max_delay=DEFAULT_RETRY_MAX_DELAY,
        allow_empty=False,
        max_bytes=None,
        offline=None,
        headers=None,
        retry_statuses=RETRYABLE_HTTP_STATUSES):
    """
    Return a remote resource's bytes in memory, transferred and retried
    exactly as fetch_file downloads are. Nothing is written to disk.

    Meant for small resources such as directory listings and metadata: the
    whole body is held in memory. It also works where a cache is read-only.

    Parameters
    ----------
    download_url : str
        HTTP, HTTPS, FTP, or file:// URL.

    headers : mapping of str to str, optional
        HTTP(S) request headers, including a caller-specific User-Agent. Names
        override defaults case-insensitively. Caller-supplied headers are
        removed when a redirect changes scheme, host, or effective port.

    timeout, max_retries, retry_backoff, retry_max_delay : optional
        As for fetch_file: a per-attempt timeout (None waits indefinitely),
        and retries of connection errors, selected HTTP error responses and empty
        bodies with capped backoff that honors Retry-After. Only HTTP(S)
        transfers are retried.

    retry_statuses : iterable of int, optional
        HTTP error status codes to retry. Defaults to 408, 429, 500, 502,
        503, and 504. Connection errors and timeouts retain their usual policy.

    allow_empty : bool, optional
        Accept an empty body, default False. An empty HTTP response is
        otherwise retried as transient, then rejected with ValueError.

    max_bytes : int, optional
        The largest body to accept, after HTTP transfer decoding. It is
        checked before each chunk is kept, so the returned bytes never grow
        past it, and the body is read in chunks no larger than the limit. A
        larger body raises ValueError without retrying. Default None: no limit.

    offline : bool or None, optional
        Explicitly forbid (``True``) or allow (``False``) remote network
        transfers. Default ``None`` honors ``DATACACHE_OFFLINE`` and
        ``OPENVAX_OFFLINE``. Remote URLs raise ``OfflineError`` when
        offline; ``file://`` URLs are always allowed.

    Returns
    -------
    bytes
        Downloaded response body.

    Raises
    ------
    ValueError
        For invalid options, an empty body (unless ``allow_empty=True``), or a
        body larger than ``max_bytes``.
    OfflineError
        When offline mode forbids a remote transfer.
    requests.RequestException
        For HTTP failures, preserved after retry exhaustion.
    urllib.error.URLError
        For file and FTP failures.
    """
    retry_backoff, retry_max_delay = validate_retry_options(max_retries, retry_backoff, retry_max_delay)
    if not isinstance(download_url, str) or not download_url:
        raise ValueError("URL not provided")
    if not isinstance(allow_empty, bool):
        raise ValueError("allow_empty must be a boolean")
    retry_statuses = frozenset(retry_statuses)
    if any(not isinstance(code, int) or not 400 <= code <= 599 for code in retry_statuses):
        raise ValueError("retry_statuses must contain integer HTTP error codes (400-599)")
    if headers and urllib.parse.urlsplit(download_url).scheme.lower() not in ("http", "https"):
        raise ValueError("headers require an HTTP(S) URL")
    validate_limit("max_bytes", max_bytes)
    if max_bytes == 0 and not allow_empty:
        raise ValueError("max_bytes=0 allows only an empty body; pass allow_empty=True")
    offline_source(offline)

    def attempt():
        buffer = io.BytesIO()
        stream_to_file(download_url, buffer, timeout=timeout, max_bytes=max_bytes, offline=offline, headers=headers)
        if not buffer.getbuffer().nbytes and not allow_empty:
            raise EmptyResponse("the transfer delivered no bytes")
        return buffer.getvalue()

    try:
        return with_retries(
            download_url, attempt, max_retries=max_retries,
            retry_backoff=retry_backoff, retry_max_delay=retry_max_delay,
            retry_statuses=retry_statuses)
    except EmptyResponse as error:
        raise ValueError(
            "%s returned no bytes; pass allow_empty=True if an empty body is expected"
            % provenance.redact_url(download_url)) from error
    except TruncatedResponse as error:
        raise ValueError(
            "%s returned truncated body (%s)"
            % (provenance.redact_url(download_url), error)) from error
    except MaxBytesExceeded as error:
        raise ValueError("%s returned %s" % (provenance.redact_url(download_url), error)) from error
