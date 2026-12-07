"""Random command generator shared by the persistence, replication and model-based tests.

Keys come from per-type pools (s* strings, l* lists, h* hashes, z* sets). Most commands pick a key
of the matching type, so real work happens (pushes, pops that empty a list, hash fields coming and
going, ...); a small fraction deliberately picks a key of ANY type, to exercise WRONGTYPE errors,
overwrites across types and missing keys. The pools are small, so keys are hit repeatedly."""
import random

POOLS = {
    "s": [f"s{i}" for i in range(6)],
    "l": [f"l{i}" for i in range(4)],
    "h": [f"h{i}" for i in range(4)],
    "z": [f"z{i}" for i in range(4)],
}
ALL_KEYS = [k for pool in POOLS.values() for k in pool]
FIELDS = [f"f{i}" for i in range(6)]
VALUES = ["", "0", "1", "-7", "42", "hello", "a b", "x" * 40, "9223372036854775807", "-9223372036854775808", "007", "1.5", "line\r\nbreak"]
CROSS_TYPE = 0.08  # probability that a typed command gets a key of some other type


def random_command(rng: random.Random, allow_nondeterministic: bool = True):
    """One random command (an argument tuple).

    TTLs are always long (an hour) so that a test can compare two servers without clock effects;
    expiry itself is covered by dedicated tests."""

    def key(kind=None):
        if kind is None or rng.random() < CROSS_TYPE:
            return rng.choice(ALL_KEYS)
        return rng.choice(POOLS[kind])

    v, v2 = rng.choice(VALUES), rng.choice(VALUES)
    f, f2 = rng.choice(FIELDS), rng.choice(FIELDS)
    n = rng.randrange(-3, 6)

    if rng.random() < 0.002:
        return ("FLUSHALL",)

    choices = [
        # strings
        ("SET", key("s"), v),
        ("SET", key("s"), v, "NX"),
        ("SET", key("s"), v, "XX"),
        ("SET", key("s"), v, "EX", 3600),
        ("SET", key("s"), v, "KEEPTTL"),
        ("GET", key("s")),
        ("INCR", key("s")),
        ("DECR", key("s")),
        ("INCRBY", key("s"), n),
        ("DECRBY", key("s"), n),
        ("APPEND", key("s"), v),
        ("STRLEN", key("s")),
        ("MSET", key("s"), v, key("s"), v2),
        ("MGET", key("s"), key("s"), key()),
        # generic keyspace
        ("DEL", key()),
        ("DEL", key(), key()),
        ("EXISTS", key(), key()),
        ("TYPE", key()),
        ("EXPIRE", key(), 3600),
        ("PEXPIRE", key(), 3_600_000),
        ("PERSIST", key()),
        ("DBSIZE",),
        ("KEYS", "*"),
        # lists
        ("LPUSH", key("l"), v, v2),
        ("RPUSH", key("l"), v),
        ("RPUSH", key("l"), v, v2, v),
        ("LPOP", key("l")),
        ("RPOP", key("l")),
        ("LPOP", key("l"), abs(n)),
        ("RPOP", key("l"), abs(n)),
        ("LLEN", key("l")),
        ("LRANGE", key("l"), n - 3, n),
        ("LRANGE", key("l"), 0, -1),
        ("LINDEX", key("l"), n),
        # hashes
        ("HSET", key("h"), f, v),
        ("HSET", key("h"), f, v, f2, v2),
        ("HGET", key("h"), f),
        ("HDEL", key("h"), f),
        ("HDEL", key("h"), f, f2),
        ("HLEN", key("h")),
        ("HEXISTS", key("h"), f),
        ("HGETALL", key("h")),
        # sets
        ("SADD", key("z"), v, v2),
        ("SADD", key("z"), v),
        ("SREM", key("z"), v),
        ("SREM", key("z"), v, v2),
        ("SISMEMBER", key("z"), v),
        ("SCARD", key("z")),
        ("SMEMBERS", key("z")),
    ]
    if allow_nondeterministic:
        choices += [("SPOP", key("z")), ("SPOP", key("z"), abs(n))]
    return rng.choice(choices)
