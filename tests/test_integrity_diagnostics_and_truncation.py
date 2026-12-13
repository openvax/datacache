"""Tests for combined byte/SHA-256 diagnostics, truncated-response retries, and URL redaction."""

import hashlib
import io
import logging

import pytest
import requests

import datacache
from datacache import FileValidationError, fetch_bytes, fetch_file, redact_url, redact_urls_in_text, validate_file
from datacache import streaming


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _response(url: str, body: bytes, *, content_length: int | None = None, status: int = 200):
    response = requests.Response()
    response.url = url
    response.status_code = status
    response.raw = io.BytesIO(body)
    if content_length is not None:
        response.headers["Content-Length"] = str(content_length)
    return response


def test_validate_file_reports_both_bytes_and_sha256_on_mismatch(tmp_path):
    payload = b"short-error-body"
    path = tmp_path / "payload.bin"
    path.write_bytes(payload)
    observed_sha = _sha256(payload)

    with pytest.raises(FileValidationError) as size_err:
        validate_file(path, expected_size=len(payload) + 10)
    assert f"expected {len(payload) + 10} bytes, found {len(payload)}" in str(size_err.value)
    assert observed_sha in str(size_err.value)

    with pytest.raises(FileValidationError) as sha_err:
        validate_file(path, expected_sha256="0" * 64)
    assert f"found {observed_sha}" in str(sha_err.value)
    assert f"({len(payload)} bytes)" in str(sha_err.value)


def test_truncated_content_length_response_is_retried_and_recovers(tmp_path, monkeypatch):
    full_body = b"complete-verified-payload"
    attempts = []

    def fake_get(url, **kwargs):
        attempts.append(url)
        if len(attempts) == 1:
            return _response(url, full_body[:5], content_length=len(full_body))
        return _response(url, full_body, content_length=len(full_body))

    monkeypatch.setattr(requests, "get", fake_get)
    monkeypatch.setattr(streaming.time, "sleep", lambda _delay: None)

    dest = tmp_path / "artifact.bin"
    out = fetch_file(
        "https://objects.example.test/artifact.bin?X-Amz-Signature=SECRET",
        destination=dest,
        raw=True,
        expected_sha256=_sha256(full_body),
        expected_size=len(full_body),
    )
    assert out == str(dest)
    assert dest.read_bytes() == full_body
    assert len(attempts) == 2
    assert list(tmp_path.iterdir()) == [dest]


def test_persistent_truncated_response_preserves_destination_and_raises_validation_error(
    tmp_path, monkeypatch
):
    dest = tmp_path / "artifact.bin"
    dest.write_bytes(b"previous-good")
    calls = []

    def fake_get(url, **kwargs):
        calls.append(url)
        return _response(url, b"short", content_length=100)

    monkeypatch.setattr(requests, "get", fake_get)
    monkeypatch.setattr(streaming.time, "sleep", lambda _delay: None)

    with pytest.raises(FileValidationError, match=r"truncated.*expected 100 bytes, received 5"):
        fetch_file(
            "https://objects.example.test/artifact.bin?sig=TOPSECRET",
            destination=dest,
            raw=True,
            force=True,
            max_retries=1,
        )
    assert len(calls) == 2
    assert dest.read_bytes() == b"previous-good"
    assert list(tmp_path.iterdir()) == [dest]

    with pytest.raises(ValueError, match=r"truncated body.*expected 100 bytes, received 5") as err:
        fetch_bytes("https://objects.example.test/artifact.bin?sig=TOPSECRET", max_retries=0)
    assert "TOPSECRET" not in str(err.value)


def test_redact_url_and_text_and_download_info_log_redaction(tmp_path, monkeypatch, caplog):
    signed = "https://user:pass@cdn.example.test:8443/path/file.tsv?X-Amz-Signature=SECRET#part"
    assert redact_url(signed) == "https://cdn.example.test:8443/path/file.tsv"
    assert datacache.redact_url is redact_url
    cleaned = redact_urls_in_text(f"failed fetching {signed} (status 503)")
    assert "SECRET" not in cleaned
    assert "user:pass" not in cleaned
    assert "https://cdn.example.test:8443/path/file.tsv" in cleaned

    monkeypatch.setattr(requests, "get", lambda url, **kwargs: _response(url, b"ok", content_length=2))
    with caplog.at_level(logging.INFO, logger="datacache.download"):
        fetch_file(signed, destination=tmp_path / "file.tsv", raw=True)
    assert "SECRET" not in caplog.text
    assert "user:pass" not in caplog.text
