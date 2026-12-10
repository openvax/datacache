"""Real local HTTP transfers, interrupted on deterministic byte boundaries."""

from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import os
import json
import socket
import threading

import pytest

from datacache import Cache, FileValidationError, discard_partial, fetch_file, inspect_file
from datacache.resume import state_directory

PAYLOAD = b'0123456789abcdef' * 8
DIGEST = sha256(PAYLOAD).hexdigest()
pytestmark = pytest.mark.skipif(os.name != 'posix', reason='POSIX resume locks')


@pytest.fixture
def server():
    servers = []

    def start(*actions):
        actions = list(actions)
        requests = []

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                requests.append(dict(self.headers))
                action = actions.pop(0) if actions else {}
                offset = int(self.headers.get('Range', 'bytes=0-')[6:-1])
                status = action.get('status', 206 if offset else 200)
                if status == 200:
                    offset = 0
                body = action.get('body', PAYLOAD)[offset:]
                self.send_response(status)
                self.send_header('Content-Length', str(len(body)))
                if action.get('etag', '"v1"') is not None:
                    self.send_header('ETag', action.get('etag', '"v1"'))
                if action.get('modified'):
                    self.send_header('Last-Modified', action['modified'])
                if status == 206:
                    self.send_header('Content-Range', action.get(
                        'range', 'bytes %d-%d/%d' % (offset, len(PAYLOAD) - 1, len(PAYLOAD))))
                if action.get('encoding'):
                    self.send_header('Content-Encoding', action['encoding'])
                self.end_headers()
                try:
                    self.wfile.write(body[:action.get('drop', len(body))])
                    self.wfile.flush()
                    if 'drop' in action:
                        self.connection.shutdown(socket.SHUT_RDWR)
                except (BrokenPipeError, ConnectionResetError, OSError):
                    pass

            def log_message(self, *args):
                pass

        srv = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        thread = threading.Thread(target=srv.serve_forever, daemon=True)
        thread.start()
        servers.append((srv, thread))
        return 'http://127.0.0.1:%d/data' % srv.server_port, requests

    yield start
    for srv, thread in servers:
        srv.shutdown()
        srv.server_close()
        thread.join()


def fetch(url, dest, **options):
    defaults = dict(resume=True, expected_sha256=DIGEST, expected_size=len(PAYLOAD),
                    chunk_size=8, retry_backoff=0)
    defaults.update(options)
    return fetch_file(url, destination=dest, **defaults)


def interrupt(url, dest, **options):
    def callback(done, total):
        if done >= 16:
            raise KeyboardInterrupt
    with pytest.raises(KeyboardInterrupt):
        fetch(url, dest, progress_callback=callback, **options)


@pytest.mark.parametrize('expected_sha256', [DIGEST, None])
def test_dropped_connection_resumes_and_records(server, tmp_path, expected_sha256):
    url, requests = server({'drop': 32})
    events = []
    dest = tmp_path / 'data'
    fetch(url, dest, progress_callback=lambda *args: events.append(args), record_provenance=True,
          expected_sha256=expected_sha256)
    assert requests[1]['Range'] == 'bytes=32-'
    assert requests[1]['If-Range'] == '"v1"'
    assert all(r['Accept-Encoding'] == 'identity' for r in requests)
    assert events[-1] == (len(PAYLOAD), len(PAYLOAD))
    assert [e[0] for e in events] == list(range(8, len(PAYLOAD) + 1, 8))
    assert dest.read_bytes() == PAYLOAD
    assert inspect_file(dest).recorded_sha256 == expected_sha256
    assert not (state_directory(dest) / 'partial').exists()


@pytest.mark.parametrize('action', [
    {'status': 200}, {'range': 'bytes 0-127/128'}, {'range': 'nonsense'},
    {'status': 416}, {'etag': '"v2"'},
])
@pytest.mark.parametrize('expected_sha256', [DIGEST, None])
def test_protocol_changes_restart_safely(server, tmp_path, action, expected_sha256):
    url, requests = server({}, action)
    dest = tmp_path / 'data'
    interrupt(url, dest, expected_sha256=expected_sha256)
    fetch(url, dest, max_retries=0, expected_sha256=expected_sha256)
    assert requests[1]['Range'] == 'bytes=16-'
    assert dest.read_bytes() == PAYLOAD
    if action.get('status') != 200:
        assert 'Range' not in requests[2]


@pytest.mark.parametrize('expected_sha256', [DIGEST, None])
def test_interruption_preserves_private_partial_and_old_destination(server, tmp_path, expected_sha256):
    url, requests = server()
    dest = tmp_path / 'data'
    dest.write_bytes(b'old')
    def callback(done, total):
        raise KeyboardInterrupt
    with pytest.raises(KeyboardInterrupt):
        fetch(url, dest, force=True, progress_callback=callback, expected_sha256=expected_sha256)
    assert dest.read_bytes() == b'old'
    partial = state_directory(dest) / 'partial'
    assert partial.read_bytes() == PAYLOAD[:8]
    assert partial.stat().st_mode & 0o077 == 0
    fetch(url, dest, force=True, expected_sha256=expected_sha256)
    assert requests[1]['Range'] == 'bytes=8-'
    assert dest.read_bytes() == PAYLOAD


def test_discard_is_explicit_and_does_not_touch_destination(server, tmp_path):
    dest = tmp_path / 'data'
    discard_partial(dest)
    assert list(tmp_path.iterdir()) == []
    url, requests = server()
    interrupt(url, dest)
    discard_partial(dest)
    fetch(url, dest)
    assert 'Range' not in requests[1]
    discard_partial(dest)
    assert dest.read_bytes() == PAYLOAD


@pytest.mark.parametrize('content', [PAYLOAD, b'x' * len(PAYLOAD), PAYLOAD + b'oversized'])
def test_complete_partials_validate_or_restart_without_range(server, tmp_path, content):
    url, requests = server()
    dest = tmp_path / 'data'
    interrupt(url, dest)
    (state_directory(dest) / 'partial').write_bytes(content)
    fetch(url, dest)
    assert len(requests) == (1 if content == PAYLOAD else 2)
    assert all('Range' not in request for request in requests)
    assert dest.read_bytes() == PAYLOAD


def test_integrity_failure_never_replaces_old_file(server, tmp_path):
    url, requests = server({'body': b'x' * len(PAYLOAD)})
    dest = tmp_path / 'data'
    dest.write_bytes(b'old')
    with pytest.raises(FileValidationError, match='SHA-256'):
        fetch(url, dest, force=True)
    assert dest.read_bytes() == b'old'
    assert (state_directory(dest) / 'partial').stat().st_size == 0
    assert len(requests) == 1


def test_partial_persists_after_exhausted_retries(server, tmp_path):
    url, requests = server({'drop': 24})
    dest = tmp_path / 'data'
    import requests as http
    with pytest.raises(http.exceptions.ChunkedEncodingError):
        fetch(url, dest, max_retries=0)
    assert not dest.exists()
    fetch(url, dest)
    assert requests[1]['Range'] == 'bytes=24-'


@pytest.mark.parametrize('expected_sha256', [DIGEST, None])
def test_concurrent_first_calls_download_once(server, tmp_path, expected_sha256):
    url, requests = server()
    dest = tmp_path / 'data'
    with ThreadPoolExecutor(max_workers=4) as pool:
        paths = list(pool.map(lambda _: fetch(url, dest, expected_sha256=expected_sha256), range(4)))
    assert paths == [str(dest)] * 4
    assert dest.read_bytes() == PAYLOAD
    assert len(requests) == 1


@pytest.mark.parametrize('kind', ['symlink', 'fifo', 'hardlink'])
def test_unsafe_partial_is_rejected(server, tmp_path, kind):
    url, requests = server()
    dest = tmp_path / 'data'
    interrupt(url, dest)
    partial = state_directory(dest) / 'partial'
    partial.unlink()
    target = tmp_path / 'precious'
    target.write_bytes(b'precious')
    if kind == 'symlink':
        partial.symlink_to(target)
    elif kind == 'fifo':
        os.mkfifo(partial)
    else:
        os.link(target, partial)
    with pytest.raises(FileValidationError):
        fetch(url, dest)
    assert target.read_bytes() == b'precious'
    assert len(requests) == 1


@pytest.mark.parametrize('options', [
    {'expected_size': None}, {'decompress': True},
    {'resume': 'yes'},
])
def test_invalid_resume_options_have_no_side_effects(tmp_path, options):
    dest = tmp_path / 'missing' / 'file'
    with pytest.raises(ValueError):
        fetch('https://example.test/file', dest, **options)
    assert not dest.parent.exists()


def test_cache_forwards_resume(server, tmp_path):
    url, requests = server({'drop': 16})
    path = Cache(cache_root=tmp_path).fetch(url, filename='data', resume=True,
          expected_sha256=DIGEST, expected_size=len(PAYLOAD), chunk_size=8, retry_backoff=0)
    assert Path(path).read_bytes() == PAYLOAD
    assert requests[1]['Range'] == 'bytes=16-'


def test_resumable_bundle_keeps_work_across_calls(server, tmp_path):
    from datacache import install_bundle, inspect_bundle
    url, requests = server()
    dest = tmp_path / 'bundle'
    assets = {'data': dict(url=url, sha256=DIGEST, size=len(PAYLOAD))}
    def callback(done, total):
        if done >= 16:
            raise KeyboardInterrupt
    with pytest.raises(KeyboardInterrupt):
        install_bundle(dest, assets, download_options=dict(
            resume=True, chunk_size=8, progress_callback=callback))
    assert inspect_bundle(dest, assets).status == 'missing'
    paths = install_bundle(dest, assets, download_options=dict(resume=True, chunk_size=8))
    assert requests[1]['Range'] == 'bytes=16-'
    assert Path(paths['data']).read_bytes() == PAYLOAD
    assert inspect_bundle(dest, assets).verified


@pytest.mark.parametrize('expected_sha256', [DIGEST, None])
def test_encoded_http_body_is_rejected(server, tmp_path, expected_sha256):
    url, _ = server({'encoding': 'gzip'})
    dest = tmp_path / 'data'
    with pytest.raises(FileValidationError, match='identity'):
        fetch(url, dest, expected_sha256=expected_sha256)
    assert not dest.exists()


def test_publication_failure_keeps_partial_private_and_reusable(server, tmp_path, monkeypatch):
    from datacache import resume as resume_mod
    url, requests = server()
    dest = tmp_path / 'data'
    original = resume_mod.publish_file
    def fail(*args, **kwargs):
        raise OSError('publication failure')
    monkeypatch.setattr(resume_mod, 'publish_file', fail)
    with pytest.raises(OSError):
        fetch(url, dest)
    partial = state_directory(dest) / 'partial'
    assert partial.read_bytes() == PAYLOAD
    assert partial.stat().st_mode & 0o077 == 0
    monkeypatch.setattr(resume_mod, 'publish_file', original)
    fetch(url, dest)
    assert len(requests) == 1
    assert dest.read_bytes() == PAYLOAD


def test_changed_integrity_metadata_discards_partial(server, tmp_path):
    url, requests = server()
    dest = tmp_path / 'data'
    interrupt(url, dest)
    with pytest.raises(FileValidationError):
        fetch(url, dest, expected_sha256='0' * 64)
    assert 'Range' not in requests[1]


def test_server_exceeding_size_keeps_disk_usage_bounded(server, tmp_path):
    url, requests = server({'body': PAYLOAD * 2})
    dest = tmp_path / 'data'
    with pytest.raises(FileValidationError, match='exceeds'):
        fetch(url, dest)
    assert not dest.exists()
    assert (state_directory(dest) / 'partial').stat().st_size == 0


def test_callback_transport_error_is_not_retried(server, tmp_path):
    import requests as http
    url, requests = server()
    def fail(done, total):
        raise http.ConnectionError('callback failed')
    with pytest.raises(http.ConnectionError, match='callback'):
        fetch(url, tmp_path / 'data', progress_callback=fail)
    assert len(requests) == 1


def test_transient_status_uses_bounded_retry_policy(server, tmp_path, monkeypatch):
    from datacache import resume
    url, requests = server({'status': 429}, {'status': 503})
    waits = []
    monkeypatch.setattr(resume.time, 'sleep', waits.append)
    fetch(url, tmp_path / 'data', retry_backoff=2, retry_max_delay=3)
    assert len(requests) == 3
    assert waits == [2, 3]


def test_repeated_wrong_range_is_rejected(server, tmp_path):
    url, requests = server({}, {'range': 'invalid'}, {'status': 206, 'range': 'invalid'})
    dest = tmp_path / 'data'
    interrupt(url, dest)
    with pytest.raises(FileValidationError, match='Content-Range'):
        fetch(url, dest)
    assert not dest.exists()
    assert len(requests) == 3


def test_changed_last_modified_restarts_without_using_a_weak_if_range(server, tmp_path):
    old = 'Tue, 01 Sep 2026 00:00:00 GMT'
    new = 'Wed, 02 Sep 2026 00:00:00 GMT'
    url, requests = server({'etag': None, 'modified': old},
                           {'etag': None, 'modified': new},
                           {'etag': None, 'modified': new})
    dest = tmp_path / 'data'
    interrupt(url, dest)
    fetch(url, dest)
    assert 'Range' in requests[1] and 'If-Range' not in requests[1]
    assert 'Range' not in requests[2]
    assert dest.read_bytes() == PAYLOAD


def test_resumable_bundle_repairs_corrupt_unpublished_asset(server, tmp_path):
    from datacache import install_bundle
    url, requests = server()
    dest = tmp_path / 'bundle'
    assets = {name: dict(url=url, sha256=DIGEST, size=len(PAYLOAD)) for name in ('first', 'second')}
    completed = []
    def callback(done, total):
        if completed:
            raise KeyboardInterrupt
        if done == total:
            completed.append(done)
    with pytest.raises(KeyboardInterrupt):
        install_bundle(dest, assets, download_options=dict(
            resume=True, chunk_size=8, progress_callback=callback))
    working = next(dest.glob('.staging-*'))
    (working / 'files' / 'first').write_bytes(b'corrupted private working state')
    paths = install_bundle(dest, assets, download_options=dict(resume=True, chunk_size=8))
    assert all(Path(path).read_bytes() == PAYLOAD for path in paths.values())
    assert len(requests) == 4
    assert requests[-1]['Range'] == 'bytes=8-'


def test_failed_bundle_rename_keeps_private_resumable_work(server, tmp_path, monkeypatch):
    from datacache import install_bundle
    url, requests = server()
    dest = tmp_path / 'bundle'
    assets = {'data': dict(url=url, sha256=DIGEST, size=len(PAYLOAD))}
    replace = os.replace

    def fail_bundle_rename(source, target):
        if Path(target).parent == dest / 'bundles':
            assert Path(source).parent.stat().st_mode & 0o077 == 0
            raise OSError('cannot publish bundle')
        return replace(source, target)

    monkeypatch.setattr(os, 'replace', fail_bundle_rename)
    with pytest.raises(OSError, match='cannot publish bundle'):
        install_bundle(dest, assets, download_options=dict(resume=True, chunk_size=8))
    working = next(dest.glob('.staging-*'))
    assert working.stat().st_mode & 0o077 == 0
    assert (working / 'files' / 'data').read_bytes() == PAYLOAD
    monkeypatch.setattr(os, 'replace', replace)
    paths = install_bundle(dest, assets, download_options=dict(resume=True, chunk_size=8))
    assert Path(paths['data']).read_bytes() == PAYLOAD
    assert len(requests) == 1
    assert not working.exists()
    # The private resume lock stays out of the shared bundle.
    assert not list(Path(paths['data']).parent.rglob('.datacache-resume-*'))


@pytest.mark.parametrize('etag', [None, 'W/"v1"', 'v1', '"v1", "v2"', '"has space"', '"has\ttab"'])
def test_size_only_requires_strong_etag_before_reading_body(server, tmp_path, etag):
    url, requests = server({'etag': etag, 'modified': 'Tue, 01 Sep 2026 00:00:00 GMT'})
    dest = tmp_path / 'data'
    dest.write_bytes(b'old')
    with pytest.raises(FileValidationError, match='requires a strong ETag'):
        fetch(url, dest, expected_sha256=None, force=True)
    assert dest.read_bytes() == b'old'
    assert len(requests) == 1
    assert (state_directory(dest) / 'partial').stat().st_size == 0


@pytest.mark.parametrize('status', [200, 206])
def test_size_only_changed_representation_restarts_with_new_bytes(server, tmp_path, status):
    new = b'x' * len(PAYLOAD)
    url, requests = server({}, {'status': status, 'etag': '"v2"', 'body': new},
                           {'etag': '"v2"', 'body': new})
    dest = tmp_path / 'data'
    interrupt(url, dest, expected_sha256=None)
    fetch(url, dest, expected_sha256=None, max_retries=0)
    assert requests[1]['If-Range'] == '"v1"'
    assert dest.read_bytes() == new
    if status == 206:
        assert 'Range' not in requests[2]


@pytest.mark.parametrize('etag', [None, 'W/"v1"'])
def test_size_only_missing_resumed_validator_restarts_then_rejects(server, tmp_path, etag):
    url, requests = server({}, {'etag': etag}, {'etag': etag})
    dest = tmp_path / 'data'
    dest.write_bytes(b'old')
    interrupt(url, dest, expected_sha256=None, force=True)
    with pytest.raises(FileValidationError, match='requires a strong ETag'):
        fetch(url, dest, expected_sha256=None, force=True, max_retries=0)
    assert requests[1]['If-Range'] == '"v1"'
    assert 'Range' not in requests[2]
    assert dest.read_bytes() == b'old'
    assert (state_directory(dest) / 'partial').stat().st_size == 0


@pytest.mark.parametrize('validator', [
    None, {}, 'not a validator',
    {'header': 'Last-Modified', 'value': 'Tue, 01 Sep 2026 00:00:00 GMT'},
    {'header': 'ETag', 'value': 'W/"v1"'},
    {'header': 'ETag', 'value': '"v1"\r\nInjected: yes'},
])
def test_size_only_unvalidated_saved_partial_restarts(server, tmp_path, validator):
    url, requests = server()
    dest = tmp_path / 'data'
    interrupt(url, dest, expected_sha256=None)
    state = state_directory(dest)
    metadata = json.loads((state / 'metadata.json').read_text())
    metadata['validator'] = validator
    (state / 'metadata.json').write_text(json.dumps(metadata))
    (state / 'partial').write_bytes(b'x' * 16)
    fetch(url, dest, expected_sha256=None)
    assert 'Range' not in requests[1]
    assert dest.read_bytes() == PAYLOAD


@pytest.mark.parametrize('content', [PAYLOAD, b'x' * len(PAYLOAD), PAYLOAD + b'oversized'])
def test_size_only_complete_partial_always_requests_fresh_bytes(server, tmp_path, content):
    new = b'y' * len(PAYLOAD)
    url, requests = server({}, {'etag': '"v2"', 'body': new})
    dest = tmp_path / 'data'
    interrupt(url, dest, expected_sha256=None)
    (state_directory(dest) / 'partial').write_bytes(content)
    fetch(url, dest, expected_sha256=None)
    assert len(requests) == 2
    assert 'Range' not in requests[1]
    assert dest.read_bytes() == new


@pytest.mark.parametrize('etag', ['"empty"', None])
def test_size_only_empty_download_still_requires_response_validator(server, tmp_path, etag):
    url, requests = server({'body': b'', 'etag': etag})
    dest = tmp_path / 'data'
    if etag is None:
        with pytest.raises(FileValidationError, match='strong ETag'):
            fetch(url, dest, expected_sha256=None, expected_size=0)
        assert not dest.exists()
    else:
        fetch(url, dest, expected_sha256=None, expected_size=0)
        assert dest.read_bytes() == b''
    assert len(requests) == 1


def test_hash_pinned_download_can_resume_without_validator(server, tmp_path):
    url, requests = server({'drop': 24, 'etag': None}, {'etag': None})
    dest = tmp_path / 'data'
    fetch(url, dest)
    assert requests[1]['Range'] == 'bytes=24-'
    assert 'If-Range' not in requests[1]
    assert dest.read_bytes() == PAYLOAD


@pytest.mark.parametrize('api', ['fetch_file', 'cache'])
@pytest.mark.parametrize('suffix', ['.gz', '.zip', '.html'])
@pytest.mark.parametrize('expected_sha256', [DIGEST, None])
def test_raw_resume_at_arbitrary_output_name(server, tmp_path, api, suffix, expected_sha256):
    url, requests = server({'drop': 16})
    url += suffix + '?token=secret'
    options = dict(raw=True, resume=True, expected_sha256=expected_sha256,
                   expected_size=len(PAYLOAD), chunk_size=8, retry_backoff=0,
                   record_provenance=True)
    if api == 'fetch_file':
        def call():
            return fetch_file(url, destination=tmp_path / 'data.csv', **options)
    else:
        cache = Cache(cache_root=tmp_path)

        def call():
            return cache.fetch(url, filename='data.csv', **options)
    path = Path(call())
    assert path.name == 'data.csv'
    assert path.read_bytes() == PAYLOAD
    assert requests[1]['Range'] == 'bytes=16-'
    assert requests[1]['If-Range'] == '"v1"'
    assert inspect_file(path).recorded_sha256 == expected_sha256
    assert call() == str(path)
    assert len(requests) == 2


def test_leftovers_from_an_interrupted_attempt_are_never_published(server, tmp_path, monkeypatch):
    from datacache import download, install_bundle
    url, requests = server()
    dest = tmp_path / 'bundle'
    assets = {'data': dict(url=url, sha256=DIGEST, size=len(PAYLOAD))}
    fetch_file = download.fetch_file

    def killed(url, *, destination, **options):
        (Path(destination).parent / '.datacache-install-deadbeef').write_bytes(b'partial')
        raise KeyboardInterrupt

    monkeypatch.setattr(download, 'fetch_file', killed)
    with pytest.raises(KeyboardInterrupt):
        install_bundle(dest, assets, download_options=dict(resume=True))
    monkeypatch.setattr(download, 'fetch_file', fetch_file)
    paths = install_bundle(dest, assets, download_options=dict(resume=True))
    bundle = Path(paths['data']).parent
    assert sorted(path.name for path in bundle.iterdir()) == ['.datacache-manifest.json', 'data']


def test_auto_resume_resumes_an_interrupted_transfer(server, tmp_path):
    url, requests = server({'drop': 10}, {})
    dest = tmp_path / 'data'
    fetch(url, dest, resume='auto')
    assert dest.read_bytes() == PAYLOAD
    assert requests[1]['Range'] == 'bytes=8-'  # The complete chunks before the drop.


def test_auto_resume_downloads_in_full_when_the_server_cant_resume(server, tmp_path):
    from datacache.resume import CannotResume
    url, requests = server({'etag': None}, {'etag': None})
    dest = tmp_path / 'data'
    # resume=True refuses; "auto" downloads the file in full instead.
    with pytest.raises(CannotResume, match='strong ETag'):
        fetch(url, dest, expected_sha256=None)
    fetch(url, dest, expected_sha256=None, resume='auto')
    assert dest.read_bytes() == PAYLOAD
    assert not (state_directory(dest) / 'partial').exists()


@pytest.mark.parametrize('options', [
    dict(expected_size=None),            # Size unknown.
    dict(validator=lambda path: True),   # Validators need the plain path.
])
def test_auto_resume_downloads_normally_when_resuming_is_impossible(server, tmp_path, options):
    url, requests = server({'etag': None})
    dest = tmp_path / 'data'
    fetch(url, dest, resume='auto', **options)
    assert dest.read_bytes() == PAYLOAD
    assert 'Range' not in requests[0]


def test_auto_resume_accepts_decompression_and_local_files(tmp_path):
    import gzip
    source = tmp_path / 'data.gz'
    source.write_bytes(gzip.compress(PAYLOAD, mtime=0))
    out = fetch_file(source.as_uri(), destination=tmp_path / 'data', decompress=True, resume='auto')
    assert Path(out).read_bytes() == PAYLOAD
    with pytest.raises(ValueError, match='resume must be True, False or "auto"'):
        fetch_file(source.as_uri(), destination=tmp_path / 'other', resume='yes')


def test_installs_accept_auto_resume_for_any_source(tmp_path):
    from hashlib import sha256
    from datacache import install_bundle
    source = tmp_path / 'local'
    source.write_bytes(PAYLOAD)
    assets = {'data': dict(url=source.as_uri(), sha256=sha256(PAYLOAD).hexdigest(), size=len(PAYLOAD))}
    paths = install_bundle(tmp_path / 'bundle', assets, download_options={'resume': 'auto'})
    assert Path(paths['data']).read_bytes() == PAYLOAD


def test_auto_resume_falls_back_when_this_filesystem_cant_hold_resume_state(server, tmp_path, monkeypatch):
    import errno
    from datacache import CannotResume, resume

    def no_locks(*args, **kwargs):
        raise OSError(errno.ENOLCK, 'No locks available')  # As on some NFS mounts.

    monkeypatch.setattr(resume, 'file_lock', no_locks)
    url, requests = server({}, {})
    with pytest.raises(CannotResume, match='cannot lock'):
        fetch(url, tmp_path / 'strict')
    fetch(url, tmp_path / 'data', resume='auto')
    assert (tmp_path / 'data').read_bytes() == PAYLOAD


def test_auto_resume_falls_back_on_unexpected_success_statuses(server, tmp_path):
    from datacache import CannotResume
    url, requests = server({'status': 203}, {'status': 203}, {'status': 203})
    with pytest.raises(CannotResume, match='200 or 206'):
        fetch(url, tmp_path / 'strict')
    fetch(url, tmp_path / 'data', resume='auto')
    assert (tmp_path / 'data').read_bytes() == PAYLOAD
