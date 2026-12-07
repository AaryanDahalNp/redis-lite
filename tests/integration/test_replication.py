"""Replication: full and partial resync, failover, WAIT, expiry semantics, and network faults."""
import threading
import time
import unittest

from common import ErrorReply, ServerTestCase, dump_db, free_port, info, populate, wait_until
from proxy import Proxy


class ReplicationTestCase(ServerTestCase):
    def proxy(self, target_port):
        p = Proxy(target_port)
        self.addCleanup(p.close)
        return p

    def replica_of(self, master_or_port, *args, **kw):
        port = master_or_port if isinstance(master_or_port, int) else master_or_port.port
        r = self.server("--replicaof", "127.0.0.1", str(port), *args, **kw)
        return r

    def link_up(self, r, timeout=15):
        c = self.client(r)
        wait_until(lambda: info(c)["master_link_status"] == "up", timeout=timeout, message="replica link to come up")
        return c

    def converge(self, master, *replicas, timeout=20):
        mc = self.client(master)
        rcs = [self.client(r) for r in replicas]
        last = {}

        def same():
            nonlocal last
            last = dump_db(mc)
            return all(dump_db(rc) == last for rc in rcs)

        wait_until(same, timeout=timeout, interval=0.1, message="replicas to converge on the master's dataset")
        return last


class BasicReplicationTests(ReplicationTestCase):
    def test_full_sync_then_live_stream(self):
        m = self.server()
        mc = self.client(m)
        populate(mc)
        r = self.replica_of(m)
        rc = self.link_up(r)
        state = self.converge(m, r)
        self.assertGreater(len(state), 8)
        self.assertEqual(info(mc)["sync_full"], "1")
        self.assertEqual(info(rc)["sync_full"], "1")
        self.assertEqual(info(rc)["role"], "slave")
        mi = info(mc)
        self.assertEqual(mi["connected_slaves"], "1")
        self.assertIn(f"port={r.port}", mi["slave0"])
        # Live stream: every kind of write.
        populate(mc, "second:")
        mc.cmd("DEL", "str")
        mc.cmd("SPOP", "set")
        mc.cmd("LPOP", "list", 2)
        self.converge(m, r)
        wait_until(lambda: info(rc)["slave_repl_offset"] == info(mc)["master_repl_offset"], message="offsets to match")

    def test_replica_is_read_only(self):
        m = self.server()
        r = self.replica_of(m)
        rc = self.link_up(r)
        self.client(m).cmd("SET", "k", "v")
        self.converge(m, r)
        self.assertErr(rc.call("SET", "x", "1"), "READONLY")
        self.assertErr(rc.call("INCR", "k"), "READONLY")
        self.assertErr(rc.call("DEL", "k"), "READONLY")
        self.assertErr(rc.call("FLUSHALL"), "READONLY")
        self.assertEqual(rc.cmd("GET", "k"), "v")  # reads are fine
        self.assertErr(rc.call("WAIT", 1, 10), "ERR WAIT cannot be used with replica")
        self.assertErr(rc.call("PSYNC", "?", -1), "ERR this instance is a replica")
        self.assertEqual(self.client(m).cmd("GET", "x"), None)

    def test_multiple_replicas(self):
        m = self.server()
        mc = self.client(m)
        populate(mc)
        replicas = [self.replica_of(m) for _ in range(3)]
        for r in replicas:
            self.link_up(r)
        self.assertEqual(info(mc)["connected_slaves"], "3")
        for i in range(200):
            mc.cmd("SET", f"k{i}", i)
        self.converge(m, *replicas)
        self.assertEqual(mc.cmd("WAIT", 3, 5000), 3)
        replicas[0].kill9()
        mc.cmd("SET", "after", "kill")
        self.assertEqual(mc.cmd("WAIT", 2, 5000), 2)
        wait_until(lambda: info(mc)["connected_slaves"] == "2", message="dead replica to be dropped")

    def test_expiry_is_decided_by_the_master_only(self):
        m = self.server("--cron-ms", "10")
        mc = self.client(m)
        r = self.replica_of(m)
        rc = self.link_up(r)
        mc.cmd("SET", "k", "v", "PX", 400)
        mc.cmd("SET", "stays", "v")
        wait_until(lambda: rc.cmd("GET", "k") == "v", message="key to reach replica")
        self.assertGreater(rc.cmd("PTTL", "k"), 0)
        # After the deadline the replica hides the key at once, but only the master's DEL removes it.
        time.sleep(0.5)
        self.assertEqual(rc.cmd("GET", "k"), None)
        wait_until(lambda: rc.cmd("DBSIZE") == 1, message="master's DEL to arrive")
        self.converge(m, r)

    def test_lazy_expiry_on_master_reaches_replica_as_del(self):
        m = self.server("--cron-ms", "10")
        mc = self.client(m)
        mc.cmd("DEBUG", "SET-ACTIVE-EXPIRE", 0)  # only a read can delete the key on the master
        r = self.replica_of(m)
        rc = self.link_up(r)
        mc.cmd("SET", "k", "v", "PX", 100)
        wait_until(lambda: rc.cmd("DBSIZE") == 1, message="key to reach replica")
        time.sleep(0.25)
        self.assertEqual(rc.cmd("GET", "k"), None)   # hidden on the replica...
        self.assertEqual(rc.cmd("DBSIZE"), 1)        # ...but still stored: the replica never deletes by itself
        self.assertEqual(mc.cmd("GET", "k"), None)   # the master's read deletes it and replicates a DEL
        wait_until(lambda: rc.cmd("DBSIZE") == 0, message="lazy-expiry DEL to replicate")

    def test_spop_and_random_commands_replicate_their_outcome(self):
        m = self.server()
        mc = self.client(m)
        r = self.replica_of(m)
        self.link_up(r)
        mc.cmd("SADD", "s", *[f"member{i}" for i in range(300)])
        popped = set()
        for _ in range(100):
            popped.add(mc.cmd("SPOP", "s"))
        popped.update(mc.cmd("SPOP", "s", 50))
        self.assertEqual(len(popped), 150)
        self.converge(m, r)
        rc = self.client(r)
        self.assertEqual(rc.cmd("SCARD", "s"), 150)
        for member in popped:
            self.assertEqual(rc.cmd("SISMEMBER", "s", member), 0)  # the SAME members were removed, not random others

    def test_replica_applies_a_large_snapshot(self):
        m = self.server()
        mc = self.client(m)
        mc.pipeline([("SET", f"key{i}", "v" * 200) for i in range(100000)])
        mc.pipeline([("RPUSH", f"list{i}", *range(20)) for i in range(2000)])
        r = self.replica_of(m)
        rc = self.link_up(r, timeout=30)
        wait_until(lambda: rc.cmd("DBSIZE") == mc.cmd("DBSIZE"), timeout=30, message="large dataset to arrive")
        self.assertEqual(rc.cmd("GET", "key99999"), "v" * 200)
        self.assertEqual(rc.cmd("LLEN", "list1999"), 20)

    def test_replica_with_aof_persists_what_it_receives(self):
        m = self.server()
        mc = self.client(m)
        populate(mc)
        r = self.replica_of(m, "--appendonly", "yes", "--appendfsync", "always")
        self.link_up(r)
        mc.cmd("SET", "streamed", "later")
        mc.cmd("INCR", "counter")
        state = self.converge(m, r)
        r.kill9()
        # Restart the replica as a plain standalone server: everything must come from ITS OWN log.
        standalone = self.server("--appendonly", "yes", directory=r.dir)
        self.assertEqual(dump_db(self.client(standalone)), state)


class ResyncTests(ReplicationTestCase):
    def test_brief_disconnect_resumes_with_a_partial_resync(self):
        m = self.server()
        mc = self.client(m)
        populate(mc)
        r = self.replica_of(m)
        self.link_up(r)
        self.converge(m, r)
        mc.cmd("DEBUG", "DROP-REPLICAS")  # cut the link; the replica reconnects after ~1 s
        for i in range(100):               # writes made while the replica is away
            mc.cmd("SET", f"gap{i}", i)
        mc.cmd("INCR", "counter")
        self.converge(m, r)
        mi = info(mc)
        self.assertEqual(mi["sync_full"], "1", "only the initial sync may be a full one")
        self.assertEqual(mi["sync_partial_ok"], "1")
        self.assertEqual(mi["sync_partial_err"], "0")
        self.assertEqual(info(self.client(r))["sync_partial_ok"], "1")

    def test_falling_behind_the_backlog_forces_a_full_resync(self):
        m = self.server("--repl-backlog-size", "1024")
        mc = self.client(m)
        r = self.replica_of(m)
        self.link_up(r)
        mc.cmd("DEBUG", "DROP-REPLICAS")
        for i in range(300):  # ~10 KB of stream: far beyond the 1 KB backlog
            mc.cmd("SET", f"gap{i}", "x" * 20)
        self.converge(m, r)
        mi = info(mc)
        self.assertEqual(mi["sync_full"], "2")
        self.assertEqual(mi["sync_partial_err"], "1")
        self.assertEqual(mi["sync_partial_ok"], "0")

    def test_replica_replaying_its_own_drop_connection_repeatedly(self):
        m = self.server()
        mc = self.client(m)
        r = self.replica_of(m)
        rc = self.link_up(r)
        for round_ in range(4):
            rc.cmd("DEBUG", "DROP-MASTER-LINK")  # the replica cuts the link itself
            mc.cmd("SET", f"round{round_}", round_)
            wait_until(lambda: info(rc)["master_link_status"] == "up", message="relink")
        self.converge(m, r)
        self.assertEqual(info(mc)["sync_partial_ok"], "4")
        self.assertEqual(info(mc)["sync_full"], "1")

    def test_replica_restart_gets_a_full_resync(self):
        m = self.server()
        mc = self.client(m)
        populate(mc)
        r = self.replica_of(m)
        self.link_up(r)
        self.converge(m, r)
        r.restart(kill=True)
        mc.cmd("SET", "while-down", "1")
        self.link_up(r)
        self.converge(m, r)
        self.assertEqual(info(mc)["sync_full"], "2")

    def test_master_restart_means_new_history_and_full_resync(self):
        port = free_port()
        m = self.server("--appendonly", "yes", "--appendfsync", "always", port=port)
        mc = self.client(m)
        populate(mc)
        r = self.replica_of(port)
        rc = self.link_up(r)
        self.converge(m, r)
        old_id = info(mc)["master_replid"]
        m.restart(kill=True)  # same port, same data (from its AOF), but a brand-new replication id
        mc = self.client(m)
        self.assertNotEqual(info(mc)["master_replid"], old_id)
        wait_until(lambda: info(rc)["master_link_status"] == "up", timeout=15, message="replica to find the restarted master")
        mc.cmd("SET", "post-restart", "1")
        self.converge(m, r)
        self.assertEqual(info(mc)["sync_full"], "1")  # the restarted master has served exactly one full resync

    def test_replica_serves_stale_reads_while_master_is_down(self):
        m = self.server()
        mc = self.client(m)
        mc.cmd("SET", "k", "v")
        r = self.replica_of(m)
        rc = self.link_up(r)
        self.converge(m, r)
        m.kill9()
        wait_until(lambda: info(rc)["master_link_status"] == "down", message="link to be reported down")
        self.assertEqual(rc.cmd("GET", "k"), "v")
        self.assertErr(rc.call("SET", "x", "1"), "READONLY")


class WaitTests(ReplicationTestCase):
    def test_wait_returns_once_replicas_have_acknowledged(self):
        m = self.server()
        mc = self.client(m)
        r = self.replica_of(m)
        self.link_up(r)
        for i in range(500):
            mc.cmd("SET", f"k{i}", i)
        t0 = time.time()
        self.assertEqual(mc.cmd("WAIT", 1, 5000), 1)
        self.assertLess(time.time() - t0, 2.0)
        self.assertEqual(self.client(r).cmd("GET", "k499"), "499")  # acknowledged means applied
        self.assertEqual(mc.cmd("WAIT", 0, 0), 1)                   # nothing to wait for

    def test_wait_times_out_with_no_replicas(self):
        m = self.server()
        mc = self.client(m)
        mc.cmd("SET", "k", "v")
        t0 = time.time()
        self.assertEqual(mc.cmd("WAIT", 1, 300), 0)
        elapsed = time.time() - t0
        self.assertGreater(elapsed, 0.25)
        self.assertLess(elapsed, 1.5)
        self.assertEqual(mc.cmd("PING"), "PONG")

    def test_wait_blocks_through_a_stalled_link_then_succeeds_when_it_heals(self):
        m = self.server()
        mc = self.client(m)
        proxy = self.proxy(m.port)
        r = self.replica_of(proxy.port)
        self.link_up(r)
        mc.cmd("SET", "synced", "1")
        self.assertEqual(mc.cmd("WAIT", 1, 3000), 1)

        proxy.pause()  # the network freezes
        mc.cmd("SET", "unreplicated", "!")
        t0 = time.time()
        self.assertEqual(mc.cmd("WAIT", 1, 400), 0)  # honest answer: no replica has it
        self.assertGreater(time.time() - t0, 0.3)
        self.assertEqual(self.client(r).cmd("GET", "unreplicated"), None)

        # A client that pipelines behind a blocked WAIT is held back, not lost.
        blocked_client = self.client(m)
        blocked_client.send_raw(b"*3\r\n$4\r\nWAIT\r\n$1\r\n1\r\n$4\r\n3000\r\n*1\r\n$4\r\nPING\r\n")
        time.sleep(0.3)
        proxy.resume()
        self.assertEqual(blocked_client.read_reply(), 1)
        self.assertEqual(blocked_client.read_reply(), "PONG")
        self.assertEqual(self.client(r).cmd("GET", "unreplicated"), "!")

    def test_stalled_replica_is_declared_dead_and_resyncs_when_the_network_heals(self):
        m = self.server("--repl-timeout-ms", "2000", "--repl-ping-period-ms", "200")
        mc = self.client(m)
        proxy = self.proxy(m.port)
        r = self.replica_of(proxy.port, "--repl-timeout-ms", "2000")
        rc = self.link_up(r)
        mc.cmd("SET", "before", "1")
        self.converge(m, r)
        proxy.pause()
        wait_until(lambda: info(mc)["connected_slaves"] == "0", timeout=10, message="master to drop the silent replica")
        wait_until(lambda: info(rc)["master_link_status"] == "down", timeout=10, message="replica to drop the silent master")
        proxy.resume()
        mc.cmd("SET", "after", "2")
        self.link_up(r)
        self.converge(m, r)


class FailoverTests(ReplicationTestCase):
    def test_promotion_after_master_crash(self):
        m = self.server("--appendonly", "yes", "--appendfsync", "always")
        mc = self.client(m)
        populate(mc)
        r = self.replica_of(m)
        rc = self.link_up(r)
        self.converge(m, r)
        for i in range(50):
            mc.cmd("INCR", "counter")
        self.assertEqual(mc.cmd("WAIT", 1, 5000), 1)  # all of that is on the replica
        expected = dump_db(mc)
        old_replid = info(mc)["master_replid"]
        m.kill9()

        self.assertEqual(rc.cmd("REPLICAOF", "NO", "ONE"), "OK")
        i = info(rc)
        self.assertEqual(i["role"], "master")
        self.assertNotEqual(i["master_replid"], old_replid)  # a new history begins
        self.assertEqual(dump_db(rc), expected)               # nothing acknowledged-and-WAITed was lost
        rc.cmd("SET", "written-after-failover", "yes")
        self.assertEqual(rc.cmd("INCR", "counter"), 93)

        # The old master comes back (from its own AOF) as a replica of the new master and must
        # converge on it, discarding any history of its own.
        m.args.extend(["--replicaof", "127.0.0.1", str(r.port)])
        m.start()
        self.link_up(m)
        self.converge(r, m)
        self.assertEqual(self.client(m).cmd("GET", "written-after-failover"), "yes")
        self.assertErr(self.client(m).call("SET", "x", "1"), "READONLY")

    def test_unreplicated_writes_are_lost_on_failover_unless_you_wait(self):
        m = self.server()
        mc = self.client(m)
        proxy = self.proxy(m.port)
        r = self.replica_of(proxy.port)
        rc = self.link_up(r)
        mc.cmd("SET", "safe", "1")
        self.assertEqual(mc.cmd("WAIT", 1, 3000), 1)
        proxy.pause()
        mc.cmd("SET", "at-risk", "2")  # acknowledged to the client, but the replica never got it
        self.assertEqual(mc.cmd("WAIT", 1, 200), 0)  # WAIT tells the truth
        m.kill9()
        proxy.close()
        rc.cmd("REPLICAOF", "NO", "ONE")
        self.assertEqual(rc.cmd("GET", "safe"), "1")
        self.assertEqual(rc.cmd("GET", "at-risk"), None)  # asynchronous replication's honest cost

    def test_switching_master_replaces_the_dataset(self):
        a = self.server()
        b = self.server()
        self.client(a).cmd("SET", "from", "a")
        self.client(b).cmd("SET", "from", "b")
        self.client(b).cmd("SET", "only-b", "1")
        r = self.replica_of(a)
        rc = self.link_up(r)
        self.converge(a, r)
        self.assertEqual(rc.cmd("GET", "from"), "a")
        rc.cmd("REPLICAOF", "127.0.0.1", b.port)
        wait_until(lambda: rc.cmd("GET", "from") == "b", message="switch to the new master's data")
        self.converge(b, r)
        self.assertEqual(rc.cmd("EXISTS", "only-b"), 1)

    def test_replicaof_validation_and_idempotence(self):
        m = self.server()
        mc = self.client(m)
        self.assertErr(mc.call("REPLICAOF", "127.0.0.1", "notaport"), "ERR value is not an integer")
        self.assertErr(mc.call("REPLICAOF", "127.0.0.1", 70000), "ERR invalid port")
        self.assertEqual(mc.cmd("REPLICAOF", "NO", "ONE"), "OK")  # already a master: harmless
        r = self.replica_of(m)
        rc = self.link_up(r)
        self.assertEqual(rc.cmd("REPLICAOF", "127.0.0.1", m.port), "OK")  # same master again: no resync
        self.assertEqual(info(mc)["sync_full"], "1")

    def test_unreachable_master_keeps_retrying(self):
        port = free_port()
        r = self.replica_of(port)
        rc = self.client(r)
        time.sleep(1.5)
        self.assertEqual(info(rc)["master_link_status"], "down")
        m = self.server(port=port)  # the master finally appears
        self.client(m).cmd("SET", "k", "v")
        self.link_up(r, timeout=20)
        self.converge(m, r)


if __name__ == "__main__":
    unittest.main(verbosity=2)
