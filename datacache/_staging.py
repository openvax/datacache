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

"""Private staging-file creation, permission handling, and atomic publication."""

import logging
import os
import stat
import sys
from tempfile import gettempdir
from uuid import uuid4

from . import provenance
from .integrity import FileValidationError

logger = logging.getLogger("datacache.download")


def _facade():
    return sys.modules.get("datacache.download")


def open_staging_file(directory=None, prefix=".datacache-", suffix="", mode=0o600):
    """Create a unique sibling staging file exclusively, honoring umask.

    Unlike calling ``chmod`` after ``NamedTemporaryFile``, exclusive creation
    with the desired ``mode`` lets the OS apply umask without reading or
    changing process-global state. Callers own cleanup after closing the
    returned binary file.

    Parameters
    ----------
    directory : str or os.PathLike or None, optional
        Directory in which to create the staging file. Defaults to the system
        temporary directory.
    prefix : str, optional
        Filename prefix for the staging file. Default is ``".datacache-"``.
    suffix : str, optional
        Filename suffix for the staging file. Default is ``""``.
    mode : int, optional
        File creation permission bits passed to ``os.open``. Default is
        ``0o600``.

    Returns
    -------
    io.BufferedRandom
        Open binary file object positioned at byte 0; its path is ``file.name``.

    Raises
    ------
    FileExistsError
        If a unique staging filename could not be allocated after 100 attempts.
    OSError
        If the staging file cannot be created in ``directory``.
    """
    directory = gettempdir() if directory is None else directory
    facade = _facade()
    uuid4_fn = getattr(facade, "uuid4", uuid4)
    for _ in range(100):
        path = os.path.join(directory, prefix + uuid4_fn().hex + suffix)
        try:
            return open(path, "x+b", opener=lambda name, flags: os.open(name, flags, mode))
        except FileExistsError:
            continue
    raise FileExistsError("Could not create a unique staging file in %s" % directory)


def remove_staging_file(path):
    """Remove a staging file if it exists, ignoring ``FileNotFoundError``.

    Parameters
    ----------
    path : str or os.PathLike
        Path to the staging file to unlink.
    """
    try:
        os.remove(path)
    except FileNotFoundError:
        pass


def normal_creation_mode(directory):
    """Measure ordinary creation permissions using an empty, disposable file.

    Never put data in this file: another user might open it before removal.
    Actual download/conversion files remain private through validation.
    """
    facade = _facade()
    open_fn = getattr(facade, "open_staging_file", open_staging_file)
    remove_fn = getattr(facade, "remove_staging_file", remove_staging_file)
    probe_path = None
    try:
        with open_fn(
                directory=directory, prefix=".datacache-mode-", mode=0o666) as probe:
            probe_path = probe.name
            return stat.S_IMODE(os.fstat(probe.fileno()).st_mode) & 0o777
    finally:
        if probe_path is not None:
            remove_fn(probe_path)


def publish_staged_file(staged_path, full_path, mode=None):
    """Apply normal creation or existing access permissions before publication.

    Call only after writing and validation, so staging data stays private until
    it is ready to publish. New files honor the destination's creation mode;
    replacements preserve the existing regular file's access permissions. An
    explicit mode overrides both. Returns the mode applied.
    """
    facade = _facade()
    mode_fn = getattr(facade, "normal_creation_mode", normal_creation_mode)
    try:
        existing = os.stat(full_path)
    except FileNotFoundError:
        if mode is None:
            mode = mode_fn(os.path.dirname(full_path) or ".")
    else:
        if not stat.S_ISREG(existing.st_mode):
            raise FileValidationError(full_path, "expected a regular file")
        if mode is None:
            # Preserve rwx permissions, not setuid/setgid/sticky bits on new content.
            mode = stat.S_IMODE(existing.st_mode) & 0o777
    os.chmod(staged_path, mode)
    os.replace(staged_path, full_path)
    return mode


def publish_file(staged_path, full_path, record=None):
    """Publish a validated staging file atomically, keeping its provenance record truthful.

    Any provenance record of the previous bytes is removed first, so an
    interruption leaves the new file unrecorded rather than misdescribed.
    ``record`` (JSON text from ``provenance.describe``) is then written with
    the file's own permissions without execute bits, so a private file keeps a
    private record. Provenance updates are best effort: failing to write or
    remove a sidecar never fails publication.

    Parameters
    ----------
    staged_path : str or os.PathLike
        Path to the validated private staging file to publish.
    full_path : str or os.PathLike
        Final destination path to replace atomically.
    record : str or None, optional
        Optional JSON provenance sidecar text to write after publication.
    """
    facade = _facade()
    publish_staged_fn = getattr(facade, "_publish_staged_file", publish_staged_file)
    open_fn = getattr(facade, "open_staging_file", open_staging_file)
    remove_fn = getattr(facade, "remove_staging_file", remove_staging_file)
    try:
        provenance.remove(full_path)
    except OSError as error:
        logger.warning("Could not remove the provenance record for %s: %s", full_path, error)
    mode = publish_staged_fn(staged_path, full_path)
    if record is None:
        return
    staged_record = None
    try:
        with open_fn(
                directory=os.path.dirname(full_path) or ".",
                prefix=".datacache-provenance-") as output:
            staged_record = output.name
            output.write(record.encode("utf-8"))
        publish_staged_fn(staged_record, provenance.sidecar_path(full_path), mode & 0o666)
    except (OSError, ValueError) as error:
        logger.debug("Could not record provenance for %s: %s", full_path, error)
    finally:
        if staged_record is not None:
            remove_fn(staged_record)
