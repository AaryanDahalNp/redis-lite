"""An independent Python model of the deterministic commands, used as an oracle.

It is written from the Redis documentation's point of view (plain dicts and lists, no cleverness)
and shares no code with the C++ server, so a disagreement between the two means one of them has a
bug. The fuzz test sends the same random commands to both and compares every reply exactly.

Covered: strings (SET with NX/XX/EX/KEEPTTL, GET, INCR family, APPEND, STRLEN, MSET, MGET), keys (DEL,
EXISTS, TYPE, EXPIRE/PEXPIRE, PERSIST, KEYS, DBSIZE, FLUSHALL), lists, hashes and sets. Time is not
modelled: the generator only uses long TTLs, so the model only tracks WHETHER a key has a TTL.
"""
from __future__ import annotations

import re

from rlclient import ErrorReply

INT64_MIN, INT64_MAX = -(2**63), 2**63 - 1
_INT = re.compile(r"^(0|-?[1-9][0-9]*)$")

WRONGTYPE = ErrorReply("WRONGTYPE Operation against a key holding the wrong kind of value")
NOT_INT = ErrorReply("ERR value is not an integer or out of range")
SYNTAX = ErrorReply("ERR syntax error")


def parse_int(s: str):
    if not _INT.match(s):
        return None
    v = int(s)
    return v if INT64_MIN <= v <= INT64_MAX else None


def arity_error(name: str) -> ErrorReply:
    return ErrorReply(f"ERR wrong number of arguments for '{name.lower()}' command")


class Model:
    def __init__(self):
        self.data: dict[str, tuple[str, object]] = {}  # key -> (type, value)
        self.ttl: set[str] = set()

    # ---- helpers -----------------------------------------------------------------------------
    def _delete(self, key):
        existed = key in self.data
        self.data.pop(key, None)
        self.ttl.discard(key)
        return existed

    def _get(self, key, kind):
        """Returns (value, error). value is None if missing."""
        if key not in self.data:
            return None, None
        t, v = self.data[key]
        if t != kind:
            return None, WRONGTYPE
        return v, None

    def _store(self, key, kind, value, keep_ttl=False):
        self.data[key] = (kind, value)
        if not keep_ttl:
            self.ttl.discard(key)

    def _cleanup(self, key):
        if key in self.data and len(self.data[key][1]) == 0:
            self._delete(key)

    # ---- dispatch ----------------------------------------------------------------------------
    def execute(self, args):
        a = [str(x) for x in args]
        name = a[0].upper()
        fn = getattr(self, "cmd_" + name.lower(), None)
        if fn is None:
            raise NotImplementedError(name)
        return fn(a)

    # ---- keyspace ----------------------------------------------------------------------------
    def cmd_dbsize(self, a):
        return len(self.data)

    def cmd_flushall(self, a):
        self.data.clear()
        self.ttl.clear()
        return "OK"

    def cmd_keys(self, a):
        assert a[1] == "*"
        return sorted(self.data)

    def cmd_type(self, a):
        return self.data[a[1]][0] if a[1] in self.data else "none"

    def cmd_del(self, a):
        return sum(1 for k in a[1:] if self._delete(k))

    def cmd_exists(self, a):
        return sum(1 for k in a[1:] if k in self.data)

    def cmd_expire(self, a):
        n = parse_int(a[2])
        if n is None:
            return NOT_INT
        if a[1] not in self.data:
            return 0
        self.ttl.add(a[1])
        return 1

    cmd_pexpire = cmd_expire

    def cmd_persist(self, a):
        if a[1] in self.data and a[1] in self.ttl:
            self.ttl.discard(a[1])
            return 1
        return 0

    # ---- strings -----------------------------------------------------------------------------
    def cmd_set(self, a):
        key, value, opts = a[1], a[2], a[3:]
        nx = xx = keepttl = False
        expire = False
        i = 0
        while i < len(opts):
            o = opts[i].upper()
            if o == "NX" and not xx:
                nx = True
            elif o == "XX" and not nx:
                xx = True
            elif o == "KEEPTTL" and not expire:
                keepttl = True
            elif o == "EX" and not expire and not keepttl and i + 1 < len(opts):
                n = parse_int(opts[i + 1])
                if n is None:
                    return NOT_INT
                if n <= 0:
                    return ErrorReply("ERR invalid expire time in 'set' command")
                expire = True
                i += 1
            else:
                return SYNTAX
            i += 1
        exists = key in self.data
        if (nx and exists) or (xx and not exists):
            return None
        self._store(key, "string", value, keep_ttl=keepttl)
        if expire:
            self.ttl.add(key)
        return "OK"

    def cmd_get(self, a):
        v, err = self._get(a[1], "string")
        return err or v

    def _incr(self, key, delta):
        v, err = self._get(key, "string")
        if err:
            return err
        cur = 0
        if v is not None:
            cur = parse_int(v)
            if cur is None:
                return NOT_INT
        nxt = cur + delta
        if not INT64_MIN <= nxt <= INT64_MAX:
            return ErrorReply("ERR increment or decrement would overflow")
        self._store(key, "string", str(nxt), keep_ttl=True)
        return nxt

    def cmd_incr(self, a):
        return self._incr(a[1], 1)

    def cmd_decr(self, a):
        return self._incr(a[1], -1)

    def cmd_incrby(self, a):
        d = parse_int(a[2])
        return NOT_INT if d is None else self._incr(a[1], d)

    def cmd_decrby(self, a):
        d = parse_int(a[2])
        if d is None:
            return NOT_INT
        if d == INT64_MIN:
            return ErrorReply("ERR decrement would overflow")
        return self._incr(a[1], -d)

    def cmd_append(self, a):
        v, err = self._get(a[1], "string")
        if err:
            return err
        new = (v or "") + a[2]
        self._store(a[1], "string", new, keep_ttl=True)
        return len(new.encode())

    def cmd_strlen(self, a):
        v, err = self._get(a[1], "string")
        return err or (len(v.encode()) if v is not None else 0)

    def cmd_mset(self, a):
        if len(a) % 2 != 1:
            return arity_error("mset")
        for i in range(1, len(a), 2):
            self._store(a[i], "string", a[i + 1])
        return "OK"

    def cmd_mget(self, a):
        out = []
        for k in a[1:]:
            t = self.data.get(k)
            out.append(t[1] if t and t[0] == "string" else None)
        return out

    # ---- lists -------------------------------------------------------------------------------
    def _push(self, a, left):
        v, err = self._get(a[1], "list")
        if err:
            return err
        lst = list(v) if v is not None else []
        for x in a[2:]:
            lst.insert(0, x) if left else lst.append(x)
        self._store(a[1], "list", lst, keep_ttl=True)
        return len(lst)

    def cmd_lpush(self, a):
        return self._push(a, True)

    def cmd_rpush(self, a):
        return self._push(a, False)

    def _pop(self, a, left):
        if len(a) > 3:
            return arity_error(a[0])
        has_count = len(a) == 3
        count = 1
        if has_count:
            count = parse_int(a[2])
            if count is None or count < 0:
                return ErrorReply("ERR value is out of range, must be positive")
        v, err = self._get(a[1], "list")
        if err:
            return err
        if v is None:
            return None
        if has_count and count == 0:
            return []
        lst = list(v)
        n = min(count, len(lst)) if has_count else 1
        out = []
        for _ in range(n):
            out.append(lst.pop(0) if left else lst.pop())
        self._store(a[1], "list", lst, keep_ttl=True)
        self._cleanup(a[1])
        return out if has_count else out[0]

    def cmd_lpop(self, a):
        return self._pop(a, True)

    def cmd_rpop(self, a):
        return self._pop(a, False)

    def cmd_llen(self, a):
        v, err = self._get(a[1], "list")
        return err or (len(v) if v is not None else 0)

    def cmd_lrange(self, a):
        start, stop = parse_int(a[2]), parse_int(a[3])
        if start is None or stop is None:
            return NOT_INT
        v, err = self._get(a[1], "list")
        if err:
            return err
        if v is None:
            return []
        n = len(v)
        if start < 0:
            start += n
        start = max(start, 0)
        if stop < 0:
            stop += n
        if start > stop or start >= n:
            return []
        return list(v[start : min(stop, n - 1) + 1])

    def cmd_lindex(self, a):
        idx = parse_int(a[2])
        if idx is None:
            return NOT_INT
        v, err = self._get(a[1], "list")
        if err:
            return err
        if v is None:
            return None
        if idx < 0:
            idx += len(v)
        return v[idx] if 0 <= idx < len(v) else None

    # ---- hashes ------------------------------------------------------------------------------
    def cmd_hset(self, a):
        if len(a) < 4 or len(a) % 2 != 0:
            return arity_error("hset")
        v, err = self._get(a[1], "hash")
        if err:
            return err
        h = dict(v) if v is not None else {}
        created = 0
        for i in range(2, len(a), 2):
            created += a[i] not in h
            h[a[i]] = a[i + 1]
        self._store(a[1], "hash", h, keep_ttl=True)
        return created

    def cmd_hget(self, a):
        v, err = self._get(a[1], "hash")
        return err or (v.get(a[2]) if v is not None else None)

    def cmd_hdel(self, a):
        v, err = self._get(a[1], "hash")
        if err:
            return err
        if v is None:
            return 0
        h = dict(v)
        n = 0
        for f in a[2:]:
            if f in h:
                del h[f]
                n += 1
        self._store(a[1], "hash", h, keep_ttl=True)
        self._cleanup(a[1])
        return n

    def cmd_hlen(self, a):
        v, err = self._get(a[1], "hash")
        return err or (len(v) if v is not None else 0)

    def cmd_hexists(self, a):
        v, err = self._get(a[1], "hash")
        return err or (1 if v is not None and a[2] in v else 0)

    def cmd_hgetall(self, a):
        v, err = self._get(a[1], "hash")
        if err:
            return err
        return [x for kv in (v or {}).items() for x in kv]

    # ---- sets --------------------------------------------------------------------------------
    def cmd_sadd(self, a):
        v, err = self._get(a[1], "set")
        if err:
            return err
        s = set(v) if v is not None else set()
        added = len(set(a[2:]) - s)
        s |= set(a[2:])
        self._store(a[1], "set", s, keep_ttl=True)
        return added

    def cmd_srem(self, a):
        v, err = self._get(a[1], "set")
        if err:
            return err
        if v is None:
            return 0
        s = set(v)
        removed = len(s & set(a[2:]))
        s -= set(a[2:])
        self._store(a[1], "set", s, keep_ttl=True)
        self._cleanup(a[1])
        return removed

    def cmd_sismember(self, a):
        v, err = self._get(a[1], "set")
        return err or (1 if v is not None and a[2] in v else 0)

    def cmd_scard(self, a):
        v, err = self._get(a[1], "set")
        return err or (len(v) if v is not None else 0)

    def cmd_smembers(self, a):
        v, err = self._get(a[1], "set")
        return err or sorted(v or [])


def normalize(command, reply):
    """Canonical form for replies whose element order is unspecified."""
    name = str(command[0]).upper()
    if isinstance(reply, list) and name in ("SMEMBERS", "KEYS"):
        return sorted(reply)
    if isinstance(reply, list) and name == "HGETALL":
        return dict(zip(reply[::2], reply[1::2]))
    return reply
