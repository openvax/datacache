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

"""Archive decompression, HTML-to-CSV conversion, and staged download installation."""

import gzip
import logging
import os
from shutil import copyfileobj
import sys
import zipfile

from . import provenance
from ._staging import open_staging_file, publish_file, remove_staging_file
from ._streaming import (
    DEFAULT_CHUNK_SIZE,
    EmptyResponse,
    LimitedWriter,
    MaxBytesExceeded,
    download_to_temp_file,
    refuse_if_over,
)
from .common import source_suffix
from .integrity import FileValidationError, validate_file
from .progress import Progress, should_show_progress
from .retries import DEFAULT_MAX_RETRIES, DEFAULT_RETRY_BACKOFF, DEFAULT_RETRY_MAX_DELAY
from .space import InsufficientSpaceError, free_disk_bytes, is_enospc

logger = logging.getLogger("datacache.download")


def _facade():
    return sys.modules.get("datacache.download")


def copy_with_progress(source, destination, show_progress, total=None, max_bytes=None):
    """Stream ``source`` into ``destination``, optionally reporting progress and enforcing ``max_bytes``."""
    facade = _facade()
    copy_fn = getattr(facade, "copyfileobj", copyfileobj)
    if max_bytes is not None:
        destination = LimitedWriter(destination, max_bytes)
    if not should_show_progress(show_progress):
        return copy_fn(source, destination)
    with Progress(show_progress, "Decompressing", total) as progress:
        completed = 0
        while True:
            chunk = source.read(DEFAULT_CHUNK_SIZE)
            if not chunk:
                break
            destination.write(chunk)
            completed += len(chunk)
            progress(completed, total)


def choose_zip_member(infos, filename, warn=True):
    """Pick the archive member to install as filename.

    Prefer the member stored at exactly that name, then a member with that
    name, ignoring case, in any folder: nearest the archive root first, then
    exact case, then the largest. Otherwise install the largest member,
    warning (if warn) when that was a guess among several.
    """
    chosen = next((info for info in infos if info.filename == filename), None)
    if chosen is not None:
        return chosen
    paths = {info: info.filename.replace("\\", "/") for info in infos}
    names = {info: path.rsplit("/", 1)[-1] for info, path in paths.items()}
    depths = {info: sum(part not in ("", ".") for part in path.split("/")[:-1])
              for info, path in paths.items()}
    named = [info for info in infos if names[info].casefold() == filename.casefold()]
    if named:
        return min(named, key=lambda info: (
            depths[info], names[info] != filename, -info.file_size))
    chosen = max(infos, key=lambda info: info.file_size)
    if warn and len(infos) > 1:
        logger.warning("No ZIP member is named %s; installing the largest of %d members, %s",
                       filename, len(infos), chosen.filename)
    return chosen


def _transform_staged_file(
        tmp_path,
        staged_path,
        *,
        filename,
        unzip,
        gunzip,
        explicit_output,
        show_progress,
        max_bytes,
        needed_state):
    """Write the decompressed or HTML-converted bytes from ``tmp_path`` into ``staged_path``."""
    facade = _facade()
    choose_fn = getattr(facade, "_choose_zip_member", choose_zip_member)
    copy_progress_fn = getattr(facade, "_copy_with_progress", copy_with_progress)
    if unzip:
        with zipfile.ZipFile(tmp_path) as z:
            infos = [info for info in z.infolist() if not info.is_dir()]
            if not infos:
                raise ValueError("Empty zip archive")
            # Never extract stored paths: stream one member's contents.
            chosen = choose_fn(infos, filename, warn=explicit_output is not False)
            if needed_state["bytes"] is None and chosen.file_size is not None:
                needed_state["bytes"] = chosen.file_size
            refuse_if_over(chosen.file_size, max_bytes)
            with z.open(chosen) as src, open(staged_path, "wb") as dst:
                copy_progress_fn(src, dst, show_progress, chosen.file_size, max_bytes)
    elif gunzip:
        with gzip.GzipFile(tmp_path) as src, open(staged_path, "wb") as dst:
            copy_progress_fn(src, dst, show_progress, max_bytes=max_bytes)
    else:
        import pandas as pd
        df = pd.read_html(tmp_path, header=0)[0]
        df.to_csv(staged_path, sep=',', index=False, encoding='utf-8')


def download_and_decompress_if_necessary(
        full_path,
        download_url,
        timeout=None,
        chunk_size=DEFAULT_CHUNK_SIZE,
        progress_callback=None,
        *,
        decompress=None,
        convert_html=None,
        explicit_output=None,
        expected_sha256=None,
        expected_size=None,
        max_retries=DEFAULT_MAX_RETRIES,
        retry_backoff=DEFAULT_RETRY_BACKOFF,
        retry_max_delay=DEFAULT_RETRY_MAX_DELAY,
        show_progress=False,
        record_provenance=False,
        allow_empty=False,
        validator=None,
        max_bytes=None,
        http_representation="decoded",
        offline=None):
    """
    Download, transform and validate in sibling staging files, then publish
    with one atomic replace. Expectations always describe installed bytes.

    Unspecified transform flags retain the pre-1.8 literal-URL heuristics for
    downstream callers (including pyensembl) using this private entry point.
    Explicit flags use the parsed URL format, including download endpoints.
    explicit_output=False marks an inferred cache key, which no archive member
    can match, so installing the largest ZIP member is not reported as a guess.
    Publishing always removes a stale provenance record; record_provenance
    writes a new one describing the staged bytes.
    An empty download or installed file is rejected unless allow_empty is true
    or expected_size is 0; empty HTTP responses are retried first.
    """
    facade = _facade()
    download_temp_fn = getattr(facade, "_download_to_temp_file", download_to_temp_file)
    open_fn = getattr(facade, "open_staging_file", open_staging_file)
    remove_fn = getattr(facade, "remove_staging_file", remove_staging_file)
    validate_fn = getattr(facade, "validate_file", validate_file)
    publish_fn = getattr(facade, "publish_file", publish_file)
    run_validator_fn = facade.run_validator

    logger.info("Downloading %s to %s", download_url, full_path)
    full_path = os.fspath(full_path)
    filename = os.path.basename(full_path)
    out_dir = os.path.dirname(full_path) or "."
    src_suffix = source_suffix(download_url)
    output_suffix = os.path.splitext(filename)[1].lower()
    if decompress is None:
        unzip = download_url.endswith("zip") and not filename.endswith("zip")
        gunzip = download_url.endswith("gz") and not filename.endswith("gz")
    else:
        unzip = src_suffix == ".zip" and decompress
        gunzip = src_suffix == ".gz" and decompress
    if convert_html is None:
        html = download_url.endswith(("html", "htm")) and full_path.endswith(".csv")
    else:
        html = convert_html and src_suffix in (".html", ".htm") and output_suffix == ".csv"
    if html and max_bytes is not None:
        raise ValueError("max_bytes can't bound HTML-to-CSV conversion; use raw=True for the HTML itself")
    # expected_size=0 states that an empty file is the right result.
    reject_empty = not allow_empty and expected_size != 0
    try:
        tmp_path = download_temp_fn(
            download_url=download_url,
            timeout=timeout,
            base_name=".datacache-download-",
            directory=out_dir,
            chunk_size=chunk_size,
            progress_callback=progress_callback,
            max_retries=max_retries,
            retry_backoff=retry_backoff,
            retry_max_delay=retry_max_delay,
            show_progress=show_progress,
            allow_empty=not reject_empty,
            max_bytes=max_bytes,
            http_representation=http_representation,
            offline=offline,
            report_path=full_path,
            needed_bytes=None if (unzip or gunzip or html) else expected_size)
    except EmptyResponse as error:
        raise FileValidationError(full_path, "downloaded file is empty; pass allow_empty=True if an empty file is expected") from error
    except MaxBytesExceeded as error:
        raise FileValidationError(full_path, "download has %s" % error) from error

    staged_path = tmp_path
    needed_state = {"bytes": expected_size}
    try:
        try:
            if unzip or gunzip or html:
                with open_fn(directory=out_dir, prefix=".datacache-install-") as tmp:
                    staged_path = tmp.name
                _transform_staged_file(
                    tmp_path,
                    staged_path,
                    filename=filename,
                    unzip=unzip,
                    gunzip=gunzip,
                    explicit_output=explicit_output,
                    show_progress=show_progress,
                    max_bytes=max_bytes,
                    needed_state=needed_state,
                )
                if reject_empty and os.path.getsize(staged_path) == 0:
                    raise FileValidationError(full_path, "installed file is empty; pass allow_empty=True if an empty file is expected")
            try:
                if should_show_progress(show_progress):
                    validate_fn(staged_path, expected_sha256, expected_size, show_progress=show_progress)
                else:
                    validate_fn(staged_path, expected_sha256, expected_size)
            except FileValidationError as error:
                raise FileValidationError(full_path, "downloaded file " + error.reason) from error
            run_validator_fn(validator, staged_path, full_path, "downloaded file")
            record = None
            if record_provenance:
                # Describe the private staged bytes, not whatever is at full_path
                # after publication, which a concurrent writer may have replaced.
                # os.replace keeps their size and modification time.
                try:
                    record = provenance.describe(
                        download_url, os.stat(staged_path), expected_sha256,
                        http_representation=http_representation)
                except OSError as error:
                    logger.debug("Could not describe provenance for %s: %s", full_path, error)
            if needed_state["bytes"] is None:
                try:
                    needed_state["bytes"] = os.path.getsize(staged_path)
                except OSError:
                    pass
            publish_fn(staged_path, full_path, record)
        except MaxBytesExceeded as error:
            # Only decompression writes here; the download was limited above.
            raise FileValidationError(full_path, "decompressed file has %s" % error) from error
        finally:
            if staged_path != tmp_path:
                remove_fn(staged_path)
            remove_fn(tmp_path)
    except OSError as error:
        if is_enospc(error) and not isinstance(error, InsufficientSpaceError):
            raise InsufficientSpaceError(
                full_path,
                needed_bytes=needed_state["bytes"],
                free_bytes=free_disk_bytes(full_path),
            ) from error
        raise
