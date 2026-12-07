"""Starts and stops real redis-lite server processes for the integration tests.

Every server gets its own temporary data directory and log file. Servers are killed at interpreter
exit even if a test crashes, so a failing run never leaves processes behind.
"""
from __future__ import annotations

import atexit
import os
import select
import shutil
import signal
import socket
import subprocess
import tempfile
import time

from rlclient import Client

BINARY = os.environ.get("RL_BINARY", os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "build", "redis-lite"))

_live: list["ServerProc"] = []


@atexit.register
def _cleanup() -> None:
    for s in list(_live):
        s.kill9()


def free_port() -> int:
    """A currently-unused TCP port (small race window between this call and the server binding it)."""
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class ServerProc:
    def __init__(self, args=(), port: int = 0, directory: str | None = None, binary: str | None = None):
        self.binary = binary or BINARY
        self.args = list(args)
        self.requested_port = port
        self.port = 0
        self.own_dir = directory is None
        self.dir = directory or tempfile.mkdtemp(prefix="rl_it_")
        self.log_path = os.path.join(self.dir, "server.log")
        self.proc: subprocess.Popen | None = None
        self.start_count = 0
        _live.append(self)

    # ---- lifecycle ---------------------------------------------------------------------------
    def start(self, extra_args=(), timeout: float = 10.0) -> "ServerProc":
        assert self.proc is None, "already running"
        argv = [self.binary, "--port", str(self.requested_port or 0), "--dir", self.dir, "--loglevel", "debug"] + self.args + list(extra_args)
        self.log = open(self.log_path, "ab")
        self.proc = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=self.log)
        self.start_count += 1
        # The server prints "LISTENING <port>" once it is ready to accept connections.
        ready, _, _ = select.select([self.proc.stdout], [], [], timeout)
        if not ready:
            self.kill9()
            raise RuntimeError(f"server did not start within {timeout}s\n{self.read_log()}")
        line = self.proc.stdout.readline().decode().strip()
        if not line.startswith("LISTENING "):
            code = self.proc.poll()
            self.kill9()
            raise RuntimeError(f"server failed to start (exit {code}): {line!r}\n{self.read_log()}")
        self.port = int(line.split()[1])
        self.requested_port = self.port  # restarts reuse the same port
        return self

    def exit_code(self) -> int | None:
        return None if self.proc is None else self.proc.poll()

    def wait_exit(self, timeout: float = 10.0) -> int:
        """Waits for the process to exit on its own (e.g. after SHUTDOWN) and releases its resources."""
        assert self.proc is not None
        code = self.proc.wait(timeout)
        self._closed()
        return code

    def stop(self, sig=signal.SIGTERM, timeout: float = 10.0) -> int:
        """Graceful stop; returns the exit code."""
        assert self.proc is not None
        self.proc.send_signal(sig)
        try:
            code = self.proc.wait(timeout)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            code = self.proc.wait()
        self._closed()
        return code

    def kill9(self) -> None:
        """Abrupt death (no chance to flush anything), like a crash or power cut of the process."""
        if self.proc is not None:
            try:
                self.proc.kill()
                self.proc.wait(5)
            except Exception:
                pass
            self._closed()

    def _closed(self) -> None:
        if self.proc is not None and self.proc.stdout:
            self.proc.stdout.close()
        self.proc = None
        try:
            self.log.close()
        except Exception:
            pass

    def restart(self, extra_args=(), kill: bool = False) -> "ServerProc":
        if self.proc is not None:
            self.kill9() if kill else self.stop()
        return self.start(extra_args)

    def cleanup(self) -> None:
        self.kill9()
        if self in _live:
            _live.remove(self)
        if self.own_dir:
            shutil.rmtree(self.dir, ignore_errors=True)

    # ---- helpers -----------------------------------------------------------------------------
    def client(self, **kw) -> Client:
        return Client("127.0.0.1", self.port, **kw)

    SANITIZER_MARKERS = ("AddressSanitizer", "UndefinedBehaviorSanitizer", "ThreadSanitizer", "LeakSanitizer", "runtime error:",
                         "SUMMARY:", "terminate called", "Assertion failed")

    def sanitizer_findings(self) -> list:
        """Lines of the server log that indicate a sanitizer report or a crash (UBSan keeps running
        after a violation, so its reports would otherwise go unnoticed in the log file)."""
        return [ln for ln in self.read_log().splitlines() if any(m in ln for m in self.SANITIZER_MARKERS)]

    def read_log(self) -> str:
        try:
            with open(self.log_path, "rb") as f:
                return f.read().decode(errors="replace")
        except FileNotFoundError:
            return ""

    def path(self, name: str) -> str:
        return os.path.join(self.dir, name)

    def __enter__(self):
        return self.start() if self.proc is None else self

    def __exit__(self, *exc):
        self.cleanup()
