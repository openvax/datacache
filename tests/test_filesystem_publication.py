"""Atomic no-clobber file publication and portable bundle fallback tests."""

import errno
from hashlib import sha256
import os
from pathlib import Path
import shutil

import pytest

from datacache import filesystem, inspect_materialization, materialize


def no_links(*args, **kwargs):
    raise OSError(errno.EPERM, 'hard links unsupported')


@pytest.fixture
def without_links(monkeypatch):
    monkeypatch.setattr(os, 'link', no_links)


@pytest.mark.parametrize('kind', ['file', 'dangling_link', 'directory'])
def test_native_rename_never_clobbers_existing_entry(tmp_path, kind):
    source = tmp_path / 'staged'
    source.write_bytes(b'candidate')
    dest = tmp_path / 'winner'
    if kind == 'file':
        dest.write_bytes(b'winner')
    elif kind == 'dangling_link':
        dest.symlink_to('missing')
    else:
        dest.mkdir()
    before = dest.lstat()
    with pytest.raises(FileExistsError):
        filesystem.rename_noreplace(source, dest)
    assert dest.lstat() == before
    assert source.read_bytes() == b'candidate'


def test_native_rename_rejects_nul_without_truncating_destination(tmp_path):
    source = tmp_path / 'staged'
    source.write_bytes(b'candidate')
    dest = tmp_path / 'winner'
    with pytest.raises(ValueError, match='null'):
        filesystem.rename_noreplace(source, str(dest) + '\0ignored')
    assert not dest.exists()
    assert source.read_bytes() == b'candidate'


@pytest.mark.skipif(os.name != 'posix', reason='POSIX libc capability detection')
def test_libc_without_exclusive_rename_support_fails_cleanly(tmp_path, without_links, monkeypatch):
    import ctypes
    from types import SimpleNamespace

    source = tmp_path / 'staged'
    source.write_bytes(b'payload')
    dest = tmp_path / 'published'
    monkeypatch.setattr(ctypes, 'CDLL', lambda *args, **kwargs: SimpleNamespace())
    with pytest.raises(OSError, match='local scratch.*materialize') as error:
        filesystem.publish_noclobber(source, dest)
    assert error.value.errno == errno.ENOTSUP
    assert not dest.exists()


@pytest.mark.parametrize('code', [errno.EPERM, errno.ENOTSUP, errno.ENOSYS, errno.EOPNOTSUPP])
def test_unsupported_hardlink_errors_use_native_rename(tmp_path, monkeypatch, code):
    def reject(*args):
        raise OSError(code, 'unsupported')

    monkeypatch.setattr(os, 'link', reject)
    source = tmp_path / 'staged'
    source.write_bytes(b'payload')
    dest = tmp_path / 'published'
    filesystem.publish_noclobber(source, dest)
    assert dest.read_bytes() == b'payload'
    assert not source.exists()


def windows_error(winerror, expected_errno):
    if os.name == 'nt':
        import ctypes
        error = ctypes.WinError(winerror)
    else:
        error = OSError(expected_errno, 'Windows hard-link failure')
        error.winerror = winerror
    assert error.errno == expected_errno
    return error


@pytest.mark.parametrize('winerror', [1, 50, 120])
def test_windows_unsupported_links_use_native_rename(tmp_path, monkeypatch, winerror):
    failure = windows_error(winerror, errno.EINVAL)

    def reject(*args):
        raise failure

    monkeypatch.setattr(os, 'link', reject)
    source = tmp_path / 'staged'
    source.write_bytes(b'payload')
    dest = tmp_path / 'published'
    filesystem.publish_noclobber(source, dest)
    assert dest.read_bytes() == b'payload'


@pytest.mark.parametrize('winerror', [1, 50, 120])
def test_windows_unsupported_links_cannot_overwrite_a_winner(tmp_path, monkeypatch, winerror):
    failure = windows_error(winerror, errno.EINVAL)

    def reject(*args):
        raise failure

    monkeypatch.setattr(os, 'link', reject)
    source = tmp_path / 'staged'
    source.write_bytes(b'candidate')
    dest = tmp_path / 'winner'
    dest.write_bytes(b'winner')
    with pytest.raises(FileExistsError):
        filesystem.publish_noclobber(source, dest)
    assert source.read_bytes() == b'candidate'
    assert dest.read_bytes() == b'winner'


@pytest.mark.parametrize('winerror,code', [
    (5, errno.EACCES),
    (17, errno.EXDEV),
    (87, errno.EINVAL),
    (112, errno.ENOSPC),
])
def test_other_windows_link_errors_do_not_trigger_fallback(tmp_path, monkeypatch, winerror, code):
    failure = windows_error(winerror, code)

    def reject(*args):
        raise failure

    def forbidden(*args):
        raise AssertionError('must not try rename')

    monkeypatch.setattr(os, 'link', reject)
    monkeypatch.setattr(filesystem, 'rename_noreplace', forbidden)
    source = tmp_path / 'staged'
    source.write_bytes(b'payload')
    with pytest.raises(OSError) as error:
        filesystem.publish_noclobber(source, tmp_path / 'published')
    assert error.value is failure


@pytest.mark.parametrize('code', [errno.EACCES, errno.EIO, errno.ENOSPC, errno.EXDEV, errno.EINVAL])
def test_other_link_errors_propagate_without_fallback(tmp_path, monkeypatch, code):
    def reject(*args):
        raise OSError(code, 'failure')

    def forbidden(*args):
        raise AssertionError('must not try rename')

    monkeypatch.setattr(os, 'link', reject)
    monkeypatch.setattr(filesystem, 'rename_noreplace', forbidden)
    source = tmp_path / 'staged'
    source.write_bytes(b'payload')
    with pytest.raises(OSError) as error:
        filesystem.publish_noclobber(source, tmp_path / 'published')
    assert error.value.errno == code


@pytest.mark.parametrize('code', [errno.ENOTSUP, errno.EINVAL, errno.EPERM, errno.ENOSYS])
def test_no_atomic_primitive_reports_local_build_guidance(tmp_path, without_links, monkeypatch, code):
    def reject(*args):
        raise OSError(code, 'no exclusive rename')

    monkeypatch.setattr(filesystem, 'rename_noreplace', reject)
    source = tmp_path / 'staged'
    source.write_bytes(b'payload')
    with pytest.raises(OSError, match='local scratch.*materialize') as error:
        filesystem.publish_noclobber(source, tmp_path / 'published')
    assert error.value.errno == errno.ENOTSUP
    assert error.value.__cause__ is not None
    assert error.value.__cause__.errno == code


def test_local_build_publishes_portable_bundle_without_volume_links_or_exclusive_rename(tmp_path, monkeypatch):
    local = tmp_path / 'scratch'
    local.mkdir()
    volume = tmp_path / 'volume'
    volume.mkdir()
    real_link = os.link
    real_rename = filesystem.rename_noreplace

    def local_only(operation):
        def call(source, destination, *args, **kwargs):
            if Path(destination).is_relative_to(volume):
                raise OSError(errno.EPERM, 'unsupported on volume')
            return operation(source, destination, *args, **kwargs)
        return call

    monkeypatch.setattr(os, 'link', local_only(real_link))
    monkeypatch.setattr(filesystem, 'rename_noreplace', local_only(real_rename))
    source = local / 'records.csv'
    source.write_bytes(b'id\n42\n')
    sources = {'records.csv': {'path': source, 'sha256': sha256(source.read_bytes()).hexdigest()}}
    store = volume / 'annotation'
    outputs = {'annotation.bin': {}}
    transform = {'version': 'index-1'}

    def build(inputs, destinations):
        built = local / 'annotation.bin'
        built.write_bytes(Path(inputs['records.csv']).read_bytes().upper())
        shutil.copyfile(built, destinations['annotation.bin'])

    paths = materialize(store, sources, outputs=outputs, transform=transform, builder=build)
    state = inspect_materialization(store, sources, outputs=outputs, transform=transform)
    assert state.status == 'available'
    assert not state.verified
    assert state.sources['records.csv']['verified']
    assert Path(paths['annotation.bin']).read_bytes() == b'ID\n42\n'

    def no_rebuild(*args):
        raise AssertionError('verified bundle must be reused')

    assert materialize(store, sources, outputs=outputs, transform=transform, builder=no_rebuild) == paths
    output = Path(paths['annotation.bin'])
    content = output.read_bytes()
    output.write_bytes(content[:-1] + bytes([content[-1] ^ 1]))
    assert inspect_materialization(store, sources, outputs=outputs, transform=transform).status == 'invalid'
