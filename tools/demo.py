#!/usr/bin/env python3
"""A guided, self-contained demo: replication, crash recovery and failover with real processes."""
from __future__ import annotations

import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from harness import ServerProc  # noqa: E402
from rlclient import info, wait_until  # noqa: E402


def say(text=""):
    print(text, flush=True)


def step(title):
    say(f"\n\033[1m=== {title}\033[0m")


def main():
    step("1. Start a master with an append-only log, and a replica")
    master = ServerProc(args=["--appendonly", "yes", "--appendfsync", "always"]).start()
    replica = ServerProc(args=["--replicaof", "127.0.0.1", str(master.port)]).start()
    try:
        m, r = master.client(), replica.client()
        wait_until(lambda: info(r)["master_link_status"] == "up", message="replica link")
        say(f"master on port {master.port}, replica on port {replica.port}; link is up")

        step("2. Write to the master, read from the replica")
        m.cmd("SET", "user:1", "ada")
        m.cmd("RPUSH", "queue", "job1", "job2", "job3")
        m.cmd("HSET", "profile", "name", "Ada", "lang", "C++")
        m.cmd("SET", "session", "token", "EX", 60)
        say(f"WAIT 1 1000 -> {m.cmd('WAIT', 1, 1000)} replica(s) have everything we wrote")
        say(f"replica: GET user:1 = {r.cmd('GET', 'user:1')!r}, LRANGE queue = {r.cmd('LRANGE', 'queue', 0, -1)}")
        say(f"replica: TTL session = {r.cmd('TTL', 'session')}s (the replica got an absolute deadline, not '60s from whenever')")
        say(f"replica refuses writes: {r.call('SET', 'x', '1')}")

        step("3. The replication stream is just the deterministic commands")
        mi, ri = info(m), info(r)
        say(f"master_repl_offset={mi['master_repl_offset']} replica slave_repl_offset={ri['slave_repl_offset']}  (bytes of stream applied)")

        step("4. kill -9 the master: its log brings every acknowledged write back")
        master.restart(kill=True)
        m = master.client()
        say(f"after the crash: GET user:1 = {m.cmd('GET', 'user:1')!r}, LLEN queue = {m.cmd('LLEN', 'queue')}")
        wait_until(lambda: info(m)["connected_slaves"] == "1", timeout=15, message="replica to find the restarted master")
        wait_until(lambda: info(r)["master_link_status"] == "up", timeout=15, message="replica link")
        say("the replica reconnected; the restarted master has a new replication id, so it did a full resync")

        step("5. Failover: the master dies for good, promote the replica")
        m.cmd("SET", "after-restart", "1")
        m.cmd("WAIT", 1, 2000)
        master.kill9()
        say(f"replica role before: {info(r)['role']}; stale read still works: GET after-restart = {r.cmd('GET', 'after-restart')!r}")
        r.cmd("REPLICAOF", "NO", "ONE")
        say(f"replica role now: {info(r)['role']}; accepting writes: {r.cmd('SET', 'written-on-new-master', 'yes')}")

        step("6. The old master returns as a replica of the new one and catches up")
        master.args.extend(["--replicaof", "127.0.0.1", str(replica.port)])
        master.start()
        m = master.client()
        wait_until(lambda: info(m)["master_link_status"] == "up", timeout=15, message="old master to rejoin")
        wait_until(lambda: m.cmd("GET", "written-on-new-master") == "yes", message="old master to catch up")
        say(f"old master now: role={info(m)['role']}, GET written-on-new-master = {m.cmd('GET', 'written-on-new-master')!r}")
        say("\nDone.")
    finally:
        replica.cleanup()
        master.cleanup()


if __name__ == "__main__":
    main()
