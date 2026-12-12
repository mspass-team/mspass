"""Retry a registry command on known transient failures, without logging its output."""

import argparse
import os
import random
import re
import signal
import subprocess
import sys
import tempfile
from time import sleep


HTTP_FAILURE = re.compile(
    rb"(?:->\s*|HTTP(?:/\d(?:\.\d)?)?\s+|status(?: code)?:?\s*|,\s*)"
    rb"(401|403|404|409|429|500|502|503|504)\b|"
    rb"\b(401|403|404|409|429|500|502|503|504)\s+(?:Client Error|Server Error|Too Many Requests|Bad Gateway|Service Unavailable|Gateway Timeout)",
    re.IGNORECASE,
)
NETWORK_FAILURE = re.compile(
    rb"context deadline exceeded|client\.timeout|i/o timeout|readtimedout|read timed out|"
    rb"connecttimeout|connection timed out|connection reset by peer|"
    rb"remote end closed connection|temporary failure in name resolution",
    re.IGNORECASE,
)
AUTH_FAILURE = re.compile(
    rb"unauthorized|authentication required|invalid (?:credentials|token)|"
    rb"requested access to the resource is denied|access denied",
    re.IGNORECASE,
)
TRANSIENT_HTTP = {429, 500, 502, 503, 504}


def classify_failure(output):
    statuses = [
        int(match.group(1) or match.group(2)) for match in HTTP_FAILURE.finditer(output)
    ]
    for status in statuses:
        if status not in TRANSIENT_HTTP:
            return False, f"HTTP {status}"
    if AUTH_FAILURE.search(output):
        return False, "authorization or authentication failure"
    if statuses:
        return True, f"HTTP {statuses[-1]}"
    if NETWORK_FAILURE.search(output):
        return True, "temporary network failure"
    return False, "unrecognized failure"


def run_attempt(command, timeout, stdin=None, env=None):
    # Capture log text only for classification. It may contain credential material.
    with tempfile.TemporaryFile() as log:
        proc = subprocess.Popen(
            command,
            stdin=subprocess.PIPE if stdin is not None else subprocess.DEVNULL,
            stdout=log,
            stderr=subprocess.STDOUT,
            env=env,
            start_new_session=True,
        )
        try:
            proc.communicate(input=stdin, timeout=timeout)
            status = proc.returncode
        except BaseException as exc:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            proc.wait()
            if isinstance(exc, subprocess.TimeoutExpired):
                return 124, True, "attempt timed out"
            raise
        if status == 0:
            return 0, False, ""
        log.seek(max(0, log.tell() - 65536))
        retry, reason = classify_failure(log.read())
        return status if status > 0 else 128 - status, retry, reason


def run_with_retry(label, command, timeout, stdin=None, env=None):
    backoffs = (10, 30)
    attempts = len(backoffs) + 1
    for attempt in range(1, attempts + 1):
        status, retry, reason = run_attempt(command, timeout, stdin, env)
        if status == 0:
            print(f"{label} succeeded")
            return 0
        message = (
            f"{label} attempt {attempt}/{attempts} failed: {reason} (exit {status})"
        )
        if not retry or attempt == attempts:
            print(message, file=sys.stderr)
            return status
        delay = backoffs[attempt - 1] + random.uniform(0, 2)
        print(f"{message}. Retrying in {delay:.1f}s", file=sys.stderr)
        sleep(delay)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--timeout", type=int, required=True)
    parser.add_argument("--password-stdin-env")
    parser.add_argument("label")
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if args.timeout < 1 or not args.command:
        parser.error("a positive timeout and command are required")
    env = os.environ.copy()
    stdin = None
    if args.password_stdin_env:
        password = env.pop(args.password_stdin_env, "")
        if not password:
            parser.error("the password environment variable must be set")
        stdin = (password + "\n").encode()

    # Unwind the attempt and reap its process group when CI cancels this job.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    try:
        return run_with_retry(args.label, args.command, args.timeout, stdin, env)
    except OSError as exc:
        print(f"{args.label} could not start (errno {exc.errno})", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
