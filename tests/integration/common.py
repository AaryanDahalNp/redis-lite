"""Shared base class for the integration tests."""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), "tools"))

from harness import ServerProc, free_port  # noqa: E402,F401
from rlclient import Client, ErrorReply, RespError, encode_command, info, wait_until  # noqa: E402,F401


class ServerTestCase(unittest.TestCase):
    """Every server and client created through the helpers is torn down automatically."""

    def setUp(self):
        self._servers = []
        self._clients = []

    def tearDown(self):
        for c in self._clients:
            c.close()
        findings = []
        for s in self._servers:
            s.kill9()  # stop it first so its log is complete
            findings += s.sanitizer_findings()
            s.cleanup()
        if findings:  # e.g. an ASan/UBSan report from the server under test: always a failure
            self.fail("server log contains sanitizer/crash output:\n  " + "\n  ".join(findings[:10]))

    def server(self, *args, port=0, directory=None, start=True):
        s = ServerProc(args=args, port=port, directory=directory)
        self._servers.append(s)
        if start:
            s.start()
        return s

    def client(self, srv, **kw):
        c = srv.client(**kw)
        self._clients.append(c)
        return c

    def assertErr(self, reply, prefix):
        self.assertIsInstance(reply, ErrorReply, f"expected an error reply, got {reply!r}")
        self.assertTrue(reply.message.startswith(prefix), f"{reply.message!r} does not start with {prefix!r}")


# ---- helpers shared by several test files -----------------------------------------------------

def dump_db(c):
    """A normalised snapshot of the whole dataset: key -> (type, value, has_ttl)."""
    out = {}
    for k in c.cmd("KEYS", "*"):
        t = c.cmd("TYPE", k)
        if t == "string":
            v = c.cmd("GET", k)
        elif t == "list":
            v = tuple(c.cmd("LRANGE", k, 0, -1))
        elif t == "hash":
            flat = c.cmd("HGETALL", k)
            v = tuple(sorted(zip(flat[::2], flat[1::2])))
        elif t == "set":
            v = tuple(sorted(c.cmd("SMEMBERS", k)))
        else:
            continue  # expired between KEYS and TYPE
        out[k] = (t, v, c.cmd("PTTL", k) >= 0)
    return out


def populate(c, prefix=""):
    """A little of everything, including keys with and without TTLs."""
    c.cmd(f"SET", f"{prefix}str", "hello")
    c.cmd("SET", f"{prefix}bin", "line1\r\nline2")
    c.cmd("SET", f"{prefix}ttl", "x", "EX", 3600)
    c.cmd("INCR", f"{prefix}counter")
    c.cmd("INCRBY", f"{prefix}counter", 41)
    c.cmd("RPUSH", f"{prefix}list", "a", "b", "c")
    c.cmd("LPUSH", f"{prefix}list", "z")
    c.cmd("HSET", f"{prefix}hash", "f1", "v1", "f2", "v2")
    c.cmd("SADD", f"{prefix}set", "m1", "m2", "m3")
    c.cmd("EXPIRE", f"{prefix}set", 3600)
    c.cmd("MSET", f"{prefix}m1", "1", f"{prefix}m2", "2")
    c.cmd("APPEND", f"{prefix}str", " world")
    c.cmd("SET", f"{prefix}deleted", "x")
    c.cmd("DEL", f"{prefix}deleted")
