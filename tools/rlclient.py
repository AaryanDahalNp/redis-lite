"""A small, dependency-free RESP client used by the integration tests and demos.

Reply decoding:
    +OK           -> "OK" (str)
    -ERR ...      -> ErrorReply("ERR ...")   (call() returns it; cmd() raises RespError)
    :42           -> 42 (int)
    $5\\r\\nhello   -> "hello" (str) or b"hello" with decode=False; $-1 -> None
    *2 ...        -> list; *-1 -> None
"""
from __future__ import annotations

import socket
import time


class RespError(Exception):
    """Raised by Client.cmd() when the server replies with an error."""


class ErrorReply:
    """An error reply as a value (so tests can compare error messages exactly)."""

    def __init__(self, message: str):
        self.message = message

    def __eq__(self, other):
        return isinstance(other, ErrorReply) and other.message == self.message

    def __hash__(self):
        return hash(self.message)

    def __repr__(self):
        return f"ErrorReply({self.message!r})"


def encode_command(*args) -> bytes:
    parts = [b"*%d\r\n" % len(args)]
    for a in args:
        if isinstance(a, str):
            a = a.encode("utf-8", "surrogateescape")
        elif isinstance(a, int):
            a = str(a).encode()
        elif not isinstance(a, (bytes, bytearray)):
            raise TypeError(f"cannot encode {type(a)}")
        parts.append(b"$%d\r\n%s\r\n" % (len(a), a))
    return b"".join(parts)


class Client:
    def __init__(self, host: str = "127.0.0.1", port: int = 6379, timeout: float = 10.0, decode: bool = True):
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.decode = decode
        self.buf = bytearray()

    # ---- low level ---------------------------------------------------------------------------
    def send_raw(self, data: bytes) -> None:
        self.sock.sendall(data)

    def _fill(self) -> None:
        chunk = self.sock.recv(65536)
        if not chunk:
            raise ConnectionError("server closed the connection")
        self.buf += chunk

    def _readline(self) -> bytes:
        while True:
            i = self.buf.find(b"\r\n")
            if i >= 0:
                line = bytes(self.buf[:i])
                del self.buf[: i + 2]
                return line
            self._fill()

    def _readexact(self, n: int) -> bytes:
        while len(self.buf) < n:
            self._fill()
        data = bytes(self.buf[:n])
        del self.buf[:n]
        return data

    def read_reply(self):
        line = self._readline()
        kind, rest = line[:1], line[1:]
        if kind == b"+":
            return rest.decode()
        if kind == b"-":
            return ErrorReply(rest.decode())
        if kind == b":":
            return int(rest)
        if kind == b"$":
            n = int(rest)
            if n < 0:
                return None
            data = self._readexact(n + 2)[:-2]
            return data.decode("utf-8", "surrogateescape") if self.decode else data
        if kind == b"*":
            n = int(rest)
            if n < 0:
                return None
            return [self.read_reply() for _ in range(n)]
        raise ValueError(f"bad reply type {line!r}")

    # ---- commands ----------------------------------------------------------------------------
    def call(self, *args):
        """Sends a command and returns its reply (ErrorReply for errors)."""
        self.send_raw(encode_command(*args))
        return self.read_reply()

    def cmd(self, *args):
        """Like call(), but raises RespError on an error reply."""
        r = self.call(*args)
        if isinstance(r, ErrorReply):
            raise RespError(r.message)
        return r

    def pipeline(self, commands):
        """Sends all commands at once, then reads all replies."""
        self.send_raw(b"".join(encode_command(*c) for c in commands))
        return [self.read_reply() for _ in commands]

    def wait_closed(self, timeout: float = 5.0) -> bool:
        """True if the server closes this connection within `timeout`."""
        self.sock.settimeout(timeout)
        try:
            while True:
                if not self.sock.recv(65536):
                    return True
        except socket.timeout:
            return False
        except (ConnectionError, OSError):
            return True

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


def wait_until(predicate, timeout: float = 10.0, interval: float = 0.02, message: str = "condition"):
    """Polls `predicate` until it returns a truthy value; raises TimeoutError otherwise."""
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            last = predicate()
            if last:
                return last
        except (ConnectionError, OSError, RespError):
            pass
        time.sleep(interval)
    raise TimeoutError(f"timed out waiting for {message}")


def info(client: Client, section: str = "") -> dict:
    """INFO as a dict of strings."""
    text = client.cmd("INFO", section) if section else client.cmd("INFO")
    out = {}
    for line in text.split("\r\n"):
        if line and not line.startswith("#") and ":" in line:
            k, v = line.split(":", 1)
            out[k] = v
    return out
