"""Small local-filesystem primitives shared by resumable and bundle installs."""

from contextlib import contextmanager
import errno
import json
import os
from pathlib import Path
import stat
import sys
import tempfile

from .integrity import FileValidationError

CLONE_UNSUPPORTED_ERRNOS = frozenset(
    code for name in (
        'EXDEV', 'ENOTSUP', 'EOPNOTSUPP', 'EINVAL',
        'ENOTTY', 'ENOSYS', 'EPERM', 'ETXTBSY',
    )
    if (code := getattr(errno, name, None)) is not None
)

# Linux ioctl request code _IOW(0x94, 9, int) from <linux/fs.h>.
_LINUX_FICLONE = 0x40049409
# macOS <sys/clonefile.h> flag: create destination owned by the caller.
_DARWIN_CLONE_NOOWNERCOPY = 0x0002


def clone_file(source_fd, destination, *, mode=0o600):
    """Create a copy-on-write clone of open regular file ``source_fd`` at ``destination``.

    Uses macOS APFS ``fclonefileat(2)`` or Linux ``FICLONE`` ``ioctl(2)`` so
    staged files share on-disk data blocks with the source while keeping
    completely independent inodes and copy-on-write isolation. Never overwrites
    an existing destination entry.

    Parameters
    ----------
    source_fd : int
        Open file descriptor referring to a readable regular file.
    destination : str or os.PathLike
        Path to a non-existent destination file inside an existing directory.
    mode : int, optional
        POSIX permission bits applied to the newly cloned file so read-only,
        executable, or group/world bits from the source are not inherited into
        private staging. Default is ``0o600``.

    Raises
    ------
    ValueError
        If ``destination`` is empty or contains an embedded null byte.
    FileValidationError
        If ``source_fd`` does not refer to a regular file.
    FileExistsError
        If ``destination`` already exists.
    OSError
        With an errno in :data:`CLONE_UNSUPPORTED_ERRNOS` (such as
        ``EXDEV`` or ``ENOTSUP``) when copy-on-write cloning is unavailable,
        or another OS error (such as ``ENOSPC`` or ``EIO``) on failure.
    """
    destination = Path(destination)
    destination_bytes = os.fsencode(destination)
    name_bytes = os.fsencode(destination.name)
    if not name_bytes or b'\0' in destination_bytes:
        raise ValueError('embedded null byte or empty filename in destination path')
    if not stat.S_ISREG(os.fstat(source_fd).st_mode):
        raise FileValidationError(destination, 'expected a regular file descriptor')
    if sys.platform == 'darwin':
        import ctypes
        libc = ctypes.CDLL(None, use_errno=True)
        if not hasattr(libc, 'fclonefileat'):
            raise OSError(errno.ENOTSUP, 'copy-on-write cloning is unavailable', str(destination))
        clone = libc.fclonefileat
        clone.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint32]
        clone.restype = ctypes.c_int
        dir_fd = os.open(destination.parent, os.O_RDONLY | getattr(os, 'O_DIRECTORY', 0))
        try:
            result = clone(source_fd, dir_fd, name_bytes, _DARWIN_CLONE_NOOWNERCOPY)
        finally:
            os.close(dir_fd)
        if result != 0:
            code = ctypes.get_errno()
            raise OSError(code, os.strerror(code), str(destination))
        try:
            cloned_fd = open_regular(destination, os.O_RDONLY)
            try:
                os.fchmod(cloned_fd, mode)
                os.fsync(cloned_fd)
            finally:
                os.close(cloned_fd)
        except BaseException:
            destination.unlink(missing_ok=True)
            raise
        return
    if sys.platform.startswith('linux'):
        import fcntl
        dst_fd = os.open(
            destination,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, 'O_NOFOLLOW', 0),
            mode,
        )
        try:
            fcntl.ioctl(dst_fd, _LINUX_FICLONE, source_fd)
            os.fchmod(dst_fd, mode)
            os.fsync(dst_fd)
        except BaseException:
            os.close(dst_fd)
            destination.unlink(missing_ok=True)
            raise
        os.close(dst_fd)
        return
    raise OSError(errno.ENOTSUP, 'copy-on-write cloning is unavailable', str(destination))


def rename_noreplace(source, destination):
    """Atomically rename a file without replacing any destination entry.

    No check-then-rename emulation: writers outside DataCache must be protected
    too. The source and destination must be on the same filesystem.
    """
    if os.name == 'nt':
        # Unlike POSIX rename(), Windows rename() refuses existing destinations.
        os.rename(source, destination)
        return
    import ctypes
    libc = ctypes.CDLL(None, use_errno=True)
    source_bytes, destination_bytes = os.fsencode(source), os.fsencode(destination)
    if b'\0' in source_bytes or b'\0' in destination_bytes:
        raise ValueError('embedded null byte')
    if sys.platform.startswith('linux') and hasattr(libc, 'renameat2'):
        rename = libc.renameat2
        rename.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int,
                           ctypes.c_char_p, ctypes.c_uint]
        rename.restype = ctypes.c_int
        # Linux AT_FDCWD and RENAME_NOREPLACE (renameat2(2)).
        result = rename(-100, source_bytes, -100, destination_bytes, 1)
    elif sys.platform == 'darwin' and hasattr(libc, 'renamex_np'):
        rename = libc.renamex_np
        rename.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint]
        rename.restype = ctypes.c_int
        # Darwin RENAME_EXCL, from <sys/stdio.h>.
        result = rename(source_bytes, destination_bytes, 4)
    else:
        raise OSError(errno.ENOTSUP, 'atomic no-replace rename is unavailable', destination)
    if result != 0:
        code = ctypes.get_errno()
        raise OSError(code, os.strerror(code), destination)


def publish_noclobber(source, destination):
    """Publish a closed staged file atomically, never clobbering a creator.

    Prefer hard links, falling back only for unsupported-operation errors.
    The caller must remove the staging name if it still exists afterwards.
    """
    unsupported = {errno.EPERM, errno.ENOSYS, errno.ENOTSUP, errno.EOPNOTSUPP}
    try:
        os.link(source, destination)
        return
    except OSError as error:
        # Windows ERROR_INVALID_FUNCTION (1), ERROR_NOT_SUPPORTED (50), and
        # ERROR_CALL_NOT_IMPLEMENTED (120) map to EINVAL in CPython. Inspect
        # winerror so unrelated EINVAL failures still propagate unchanged.
        if (error.errno not in unsupported and
                getattr(error, 'winerror', None) not in (1, 50, 120)):
            raise
    try:
        rename_noreplace(source, destination)
    except OSError as error:
        if error.errno not in unsupported | {errno.EINVAL}:
            raise
        raise OSError(
            errno.ENOTSUP,
            'Cannot atomically publish file: hard links and atomic '
            'no-replace renames are unavailable. Build the artifact on local '
            'scratch and copy it into a materialize() bundle; '
            'see https://openvax.github.io/datacache/materialization/',
            destination) from error


def path_present(path):
    """Like lexists, but never turn permission errors into absence."""
    try:
        os.lstat(path)
    except FileNotFoundError:
        return False
    return True


def open_regular(path, flags=os.O_RDONLY, mode=0o600, *, private=False):
    """Open without following links or blocking on special files."""
    flags |= getattr(os, 'O_NOFOLLOW', 0) | getattr(os, 'O_NONBLOCK', 0)
    before = None
    try:
        before = os.lstat(path)
    except FileNotFoundError:
        pass
    if before is not None and not stat.S_ISREG(before.st_mode):
        raise FileValidationError(path, 'expected a regular file, not a link or special file')
    fd = os.open(path, flags, mode)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise FileValidationError(path, 'expected a regular file with a single link')
        if private and (info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) & 0o077):
            raise FileValidationError(path, 'resume state must be owner-only')
        return fd
    except BaseException:
        os.close(fd)
        raise


@contextmanager
def file_lock(path, *, private=False):
    """Advisory cross-platform file lock; never unlink a live lock file."""
    if private:
        if os.name != 'posix':
            raise NotImplementedError('Resumable installs require a POSIX local filesystem')
        # Ensure an existing or newly created lock file is a private, single-link regular file.
        os.close(open_regular(path, os.O_RDWR | os.O_CREAT, 0o600, private=True))
    from filelock import FileLock
    lock = FileLock(str(path), mode=0o600) if private else FileLock(str(path))
    with lock:
        yield


def unique_json_keys(pairs):
    """Build a dict from JSON object key/value pairs, rejecting duplicate keys.

    Intended for use as ``json.loads(..., object_pairs_hook=unique_json_keys)``.

    Parameters
    ----------
    pairs : iterable of tuple[str, object]
        Sequence of ``(key, value)`` pairs decoded from a JSON object.

    Returns
    -------
    dict
        Mapping constructed from ``pairs``.

    Raises
    ------
    ValueError
        If any key appears more than once in ``pairs``.
    """
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('duplicate JSON object key')
        result[key] = value
    return result


def read_json(path, limit=1024 * 1024, *, unique_keys=False):
    """Read a regular JSON file; ``limit=None`` permits growing tree manifests."""
    flags = os.O_RDONLY | getattr(os, 'O_BINARY', 0)
    with os.fdopen(open_regular(path, flags), 'rb') as handle:
        data = handle.read() if limit is None else handle.read(limit + 1)
    if limit is not None and len(data) > limit:
        raise ValueError('JSON record is too large')
    return json.loads(data, object_pairs_hook=unique_json_keys if unique_keys else None)


def write_json(path, value, mode=0o600):
    """Atomically serialize ``value`` as UTF-8 JSON to ``path`` with ``mode`` permissions."""
    path = Path(path)
    fd, temporary = tempfile.mkstemp(prefix='.datacache-json-', dir=path.parent)
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as handle:
            json.dump(value, handle, sort_keys=True)
            handle.write('\n')
            handle.flush()
            os.fsync(handle.fileno())
            if hasattr(os, 'fchmod'):
                os.fchmod(handle.fileno(), mode)
            else:  # Windows: no descriptor chmod; staging is still private.
                os.chmod(temporary, mode)
        os.replace(temporary, path)
    finally:
        Path(temporary).unlink(missing_ok=True)
