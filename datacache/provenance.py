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

"""Where a downloaded file came from, recorded beside it for offline inspection.

fetch_file(..., record_provenance=True) writes a small hidden record,
".<name>.datacache.json", beside the file it publishes. Any later replacement
of the file removes the record first, so a record never describes bytes it was
not written for. Inspection only reads records: a missing, unreadable, or
malformed record means no recorded provenance.
"""

from datetime import datetime, timezone
import errno
import json
import os
import re
from urllib.parse import urlsplit, urlunsplit

from .filesystem import path_present, read_json
from .integrity import FileValidationError

SUFFIX = ".datacache.json"
FORMAT = 1
# A record is a few hundred bytes; anything much larger is not one of ours.
_MAX_RECORD_BYTES = 64 * 1024


def sidecar_path(path):
    """Path of the provenance record kept for the file at path (str or bytes)."""
    directory, name = os.path.split(os.fspath(path))
    if isinstance(name, bytes):
        return os.path.join(directory, b"." + name + os.fsencode(SUFFIX))
    return os.path.join(directory, "." + name + SUFFIX)


_URL_IN_TEXT_RE = re.compile(r"https?://[^\s'\"<>]+")


def redact_url(url):
    """Drop the user name, password, query string, and fragment.

    Those are where URLs usually carry secrets, such as signed-URL signatures.
    The path is kept as is, so a secret embedded in the path, as in some share
    links, would be recorded.
    """
    parts = urlsplit(url)
    host = parts.hostname or ""
    if ":" in host:
        host = "[%s]" % host  # IPv6 literal
    if parts.port is not None:
        host = "%s:%d" % (host, parts.port)
    return urlunsplit((parts.scheme, host, parts.path, "", ""))


def redact_urls_in_text(text):
    """Redact credentials, query strings, and fragments from any HTTP(S) URLs in ``text``.

    Parameters
    ----------
    text : str
        Log line or exception message that may embed pre-signed HTTP(S) URLs.

    Returns
    -------
    str
        ``text`` with every embedded ``http://`` or ``https://`` URL passed
        through :func:`redact_url`.
    """
    return _URL_IN_TEXT_RE.sub(lambda match: redact_url(match.group(0)), str(text))


def describe(download_url, info, sha256=None, *, transport=None, http_representation="decoded"):
    """Provenance, as JSON text, for the bytes that stat info describes.

    info must come from the exact bytes being published (the staged file), not
    from whatever is at the destination afterwards, which a concurrent writer
    may have replaced. sha256 is recorded only when those bytes were verified
    against a trusted expectation: a digest of what a server sent proves nothing.
    transport optionally records the validator accepted by resumable transport;
    it is evidence of representation consistency, not a trusted content hash.
    http_representation records which HTTP body bytes the caller selected;
    file/FTP mirrors already contain those bytes and are copied unchanged.
    """
    record = {
        "format": FORMAT,
        "url": redact_url(download_url),
        "fetched_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "size": info.st_size,
        "mtime_ns": info.st_mtime_ns,
        "sha256": sha256.lower() if sha256 else None,
        "http_representation": http_representation,
    }
    if transport is not None:
        record['transport'] = transport
    return json.dumps(record, sort_keys=True)


def validate_destination(path):
    """Keep a download from claiming another file's provenance path."""
    directory, name = os.path.split(os.fsdecode(path))
    if name.startswith(".") and name.lower().endswith(SUFFIX):
        owner = name[1:-len(SUFFIX)]
        if owner and path_present(os.path.join(directory, owner)):
            raise FileValidationError(path, "destination conflicts with a provenance record")


def remove(path, *, reject_collision=False):
    """Remove only a recognized record, including a stale one.

    Leave unrelated neighbors alone on cleanup. During publication an
    ambiguous neighbor must stop the replacement before either file changes.
    """
    neighbor = sidecar_path(path)
    try:
        before = os.lstat(neighbor)
    except FileNotFoundError:
        return
    except OSError as error:
        if error.errno == errno.ENAMETOOLONG:
            return
        raise
    try:
        record = read_json(neighbor, limit=_MAX_RECORD_BYTES, unique_keys=True)
    except (OSError, ValueError, RecursionError):
        record = None
    if not _valid(record) or not os.path.samestat(before, os.lstat(neighbor)):
        if reject_collision:
            raise FileValidationError(neighbor, "refusing to replace an unrecognized provenance record")
        return
    os.remove(neighbor)


def _valid(record):
    def integer(value):
        return isinstance(value, int) and not isinstance(value, bool) and value >= 0
    return (isinstance(record, dict) and record.get("format") == FORMAT and
            record.get("http_representation", "decoded") in ("decoded", "encoded") and
            isinstance(record.get("url"), str) and isinstance(record.get("fetched_at"), str) and
            integer(record.get("size")) and integer(record.get("mtime_ns")) and
            (record.get("sha256") is None or (isinstance(record.get("sha256"), str) and
                                              re.fullmatch(r"[0-9a-f]{64}", record["sha256"]))))


def read(path, info):
    """The record for path if it still describes the file with stat info.

    Returns None when there is no usable record, or when the file's size or
    modification time changed since it was recorded. Never writes and never
    blocks; any problem with the record means no recorded provenance.
    """
    try:
        record = read_json(sidecar_path(path), limit=_MAX_RECORD_BYTES)
    except (OSError, ValueError, RecursionError):
        return None
    if not _valid(record) or record["size"] != info.st_size or record["mtime_ns"] != info.st_mtime_ns:
        return None
    return record
