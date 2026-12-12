"""Exercise bounded registry retries without network access or real credentials."""

import importlib.util
from pathlib import Path
import sys
import signal

import pytest


HELPER_PATH = Path(__file__).resolve().parents[2] / "scripts" / "retry_registry.py"
SPEC = importlib.util.spec_from_file_location("retry_registry", HELPER_PATH)
retry_registry = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(retry_registry)


@pytest.mark.parametrize(
    "error,failures,expected_status,expected_attempts",
    [
        (
            "ServerError: ('Service Unavailable: The server cannot process the request due to a high load "
            "([GET] https://api.anaconda.org/dist/mspass/mspasspy/example -> 503)', 503)",
            2,
            0,
            3,
        ),
        ("HTTP 500 Internal Server Error", 1, 0, 2),
        ("429 Client Error: Too Many Requests", 1, 0, 2),
        ("HTTP 502 Bad Gateway", 1, 0, 2),
        ("HTTP/1.1 504 Gateway Timeout", 1, 0, 2),
        ("context deadline exceeded", 3, 1, 3),
        ("HTTP 401 Unauthorized", 3, 1, 1),
        ("HTTP 403 Forbidden", 3, 1, 1),
        ("unauthorized: authentication required", 3, 1, 1),
        ("denied: requested access to the resource is denied", 3, 1, 1),
        ("Conflict: ('file already exists', 409)", 3, 1, 1),
        ("unknown error", 3, 1, 1),
    ],
)
def test_upload_retry_policy(
    error, failures, expected_status, expected_attempts, tmp_path, monkeypatch, capsys
):
    calls = tmp_path / "calls"
    fake = tmp_path / "upload.py"
    fake.write_text(
        """import os
from pathlib import Path
import sys

calls = Path(sys.argv[1])
count = len(calls.read_text().splitlines()) if calls.exists() else 0
with calls.open("a") as stream:
    stream.write(sys.argv[-1] + "\\n")
if count < int(sys.argv[2]):
    print(sys.argv[3], os.environ["ANACONDA_API_TOKEN"], file=sys.stderr)
    sys.exit(1)
"""
    )
    sentinel = "synthetic-registry-secret"
    monkeypatch.setenv("ANACONDA_API_TOKEN", sentinel)
    delays = []
    monkeypatch.setattr(retry_registry, "sleep", delays.append)
    result = retry_registry.run_with_retry(
        "Anaconda upload",
        [sys.executable, str(fake), str(calls), str(failures), error, "same.conda"],
        timeout=5,
    )
    assert result == expected_status
    assert calls.read_text().splitlines() == ["same.conda"] * expected_attempts
    assert len(delays) == expected_attempts - 1
    assert all(base <= delay <= base + 2 for base, delay in zip((10, 30), delays))
    output = capsys.readouterr()
    assert sentinel not in output.out + output.err


def test_registry_password_is_replayed_on_retry(tmp_path, monkeypatch, capsys):
    calls = tmp_path / "calls"
    fake = tmp_path / "login.py"
    fake.write_text(
        """import os
from pathlib import Path
import sys

assert "REGISTRY_PASSWORD" not in os.environ
assert sys.stdin.read() == "synthetic-registry-secret\\n"
calls = Path(sys.argv[1])
if not calls.exists():
    calls.touch()
    print("Get https://example.invalid/v2/: context deadline exceeded")
    sys.exit(1)
"""
    )
    monkeypatch.setattr(retry_registry, "sleep", lambda _: None)
    monkeypatch.setenv("REGISTRY_PASSWORD", "synthetic-registry-secret")
    monkeypatch.setattr(
        sys,
        "argv",
        [
            str(HELPER_PATH),
            "--timeout",
            "5",
            "--password-stdin-env",
            "REGISTRY_PASSWORD",
            "GHCR login",
            "--",
            sys.executable,
            str(fake),
            str(calls),
        ],
    )
    previous_handler = signal.getsignal(signal.SIGTERM)
    try:
        assert retry_registry.main() == 0
    finally:
        signal.signal(signal.SIGTERM, previous_handler)
    assert "Retrying" in capsys.readouterr().err


def test_timeout_is_transient_and_reaps_child():
    result = retry_registry.run_attempt(
        [sys.executable, "-c", "import time; time.sleep(30)"], timeout=0.1
    )
    assert result == (124, True, "attempt timed out")
