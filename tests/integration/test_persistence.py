"""Durability: AOF, snapshots, crash recovery and damaged files, using real processes and kill -9."""
import os
import subprocess
import threading
import time
import unittest

from common import ErrorReply, ServerTestCase, dump_db, encode_command, info, populate, wait_until
from harness import BINARY


def read_bytes(path):
    with open(path, "rb") as f:
        return f.read()


def run_expect_exit(args, directory, timeout=15):
    """Runs the server binary expecting it to REFUSE to start; returns (exit code, stderr)."""
    p = subprocess.run([BINARY, "--port", "0", "--dir", directory, *args], capture_output=True, text=True, timeout=timeout)
    return p.returncode, p.stderr


class AofTests(ServerTestCase):
    def test_kill9_loses_nothing_that_was_acknowledged(self):
        for policy in ("always", "everysec", "no"):
            with self.subTest(policy=policy):
                s = self.server("--appendonly", "yes", "--appendfsync", policy)
                c = self.client(s)
                populate(c)
                before = dump_db(c)
                self.assertGreater(len(before), 8)
                s.restart(kill=True)  # SIGKILL: no chance to flush anything
                after = dump_db(self.client(s))
                self.assertEqual(after, before)
                s.cleanup()

    def test_every_acked_write_survives_a_crash_under_concurrent_load(self):
        s = self.server("--appendonly", "yes", "--appendfsync", "always")
        acked = []
        stop = threading.Event()

        def writer(tid):
            c = s.client()
            i = 0
            try:
                while not stop.is_set():
                    if c.cmd("SET", f"t{tid}:{i}", i) == "OK":
                        acked.append((tid, i))
                    i += 1
            except Exception:
                pass  # the server was killed under us: expected
            finally:
                c.close()

        threads = [threading.Thread(target=writer, args=(t,)) for t in range(4)]
        for t in threads:
            t.start()
        time.sleep(1.0)
        s.kill9()  # crash while writers are mid-flight
        stop.set()
        for t in threads:
            t.join(10)
        self.assertGreater(len(acked), 50)
        s.start()
        c = self.client(s)
        present = set(c.cmd("KEYS", "*"))
        missing = [(t, i) for (t, i) in acked if f"t{t}:{i}" not in present]
        self.assertEqual(missing, [], f"{len(missing)} acknowledged writes were lost")

    def test_graceful_stop_syncs_everything_even_with_fsync_disabled(self):
        s = self.server("--appendonly", "yes", "--appendfsync", "no")
        c = self.client(s)
        populate(c)
        before = dump_db(c)
        s.restart()  # SIGTERM
        self.assertEqual(dump_db(self.client(s)), before)

    def test_a_torn_last_command_is_cut_off_and_the_rest_recovered(self):
        s = self.server("--appendonly", "yes", "--appendfsync", "always")
        c = self.client(s)
        c.cmd("SET", "a", "1")
        c.cmd("SET", "b", "2")
        c.cmd("SET", "c", "x" * 500)
        s.kill9()
        aof = s.path("appendonly.aof")
        size = os.path.getsize(aof)
        with open(aof, "r+b") as f:
            f.truncate(size - 40)  # the crash happened in the middle of writing the last command
        s.start()
        self.assertIn("incomplete command", s.read_log())
        c = self.client(s)
        self.assertEqual(c.cmd("GET", "a"), "1")
        self.assertEqual(c.cmd("GET", "b"), "2")
        self.assertEqual(c.cmd("GET", "c"), None)  # the torn command never happened
        c.cmd("SET", "d", "after-recovery")  # new writes must not be appended after garbage
        s.restart(kill=True)
        c = self.client(s)
        self.assertEqual([c.cmd("GET", k) for k in "abd"], ["1", "2", "after-recovery"])

    def test_every_possible_truncation_point_recovers_a_prefix(self):
        base = self.server("--appendonly", "yes", "--appendfsync", "always")
        c = self.client(base)
        for i in range(6):
            c.cmd("RPUSH", "l", f"element-{i}")
        base.kill9()
        aof = read_bytes(base.path("appendonly.aof"))
        for cut in range(0, len(aof) + 1, 7):
            with self.subTest(cut=cut):
                d = self.server("--appendonly", "yes", start=False)
                with open(d.path("appendonly.aof"), "wb") as f:
                    f.write(aof[:cut])
                d.start()
                got = self.client(d).cmd("LRANGE", "l", 0, -1)
                self.assertEqual(got, [f"element-{i}" for i in range(len(got))])  # always a clean prefix
                d.cleanup()

    def test_corruption_in_the_middle_refuses_to_start(self):
        s = self.server("--appendonly", "yes", "--appendfsync", "always")
        c = self.client(s)
        for i in range(5):
            c.cmd("SET", f"k{i}", i)
        s.kill9()
        aof = s.path("appendonly.aof")
        data = bytearray(read_bytes(aof))
        data[len(data) // 2] = ord("X")  # garbage where a RESP header should be
        with open(aof, "wb") as f:
            f.write(data)
        before = bytes(data)
        code, err = run_expect_exit(["--appendonly", "yes"], s.dir)
        self.assertEqual(code, 1)
        self.assertRegex(err, "FATAL")
        self.assertEqual(read_bytes(aof), before, "a refusing server must not touch the damaged file")

    def test_a_logged_command_that_fails_on_replay_refuses_to_start(self):
        s = self.server("--appendonly", "yes", start=False)
        with open(s.path("appendonly.aof"), "wb") as f:
            f.write(encode_command("SET", "a", "not-a-number") + encode_command("INCR", "a"))
        code, err = run_expect_exit(["--appendonly", "yes"], s.dir)
        self.assertEqual(code, 1)
        self.assertIn("failed on replay", err)

    def test_deadlines_that_passed_during_downtime_do_not_corrupt_replay(self):
        # Hand-written AOF: the list's deadline is already in the past while later commands still
        # extend it. Expiry must not interfere during loading, or "b" would be lost.
        s = self.server("--appendonly", "yes", start=False)
        past, future = int(time.time() * 1000) - 5000, int(time.time() * 1000) + 3_600_000
        with open(s.path("appendonly.aof"), "wb") as f:
            for cmd in (
                ("RPUSH", "l", "a"),
                ("PEXPIREAT", "l", past),
                ("RPUSH", "l", "b"),
                ("PEXPIREAT", "l", future),
                ("SET", "n", "5", "PXAT", past),
                ("INCR", "n"),
            ):
                f.write(encode_command(*cmd))
        s.start()
        c = self.client(s)
        self.assertEqual(c.cmd("LRANGE", "l", 0, -1), ["a", "b"])
        self.assertGreater(c.cmd("PTTL", "l"), 3_000_000)
        self.assertEqual(c.cmd("GET", "n"), None)  # expired for real once loading is over
        self.assertEqual(c.cmd("DBSIZE"), 1)

    def test_ttls_are_absolute_and_survive_restarts(self):
        s = self.server("--appendonly", "yes", "--appendfsync", "always")
        c = self.client(s)
        c.cmd("SET", "short", "v", "PX", 1500)
        c.cmd("SET", "long", "v", "EX", 3600)
        c.cmd("RPUSH", "l", "x")
        c.cmd("EXPIRE", "l", 3600)
        s.restart(kill=True)
        c = self.client(s)
        self.assertGreater(c.cmd("PTTL", "short"), 0)
        self.assertLessEqual(c.cmd("PTTL", "short"), 1500)  # the clock kept running while we were down
        time.sleep(1.6)
        self.assertEqual(c.cmd("GET", "short"), None)
        self.assertGreater(c.cmd("PTTL", "long"), 3_500_000)
        self.assertGreater(c.cmd("PTTL", "l"), 3_500_000)
        # An expiry that happened is itself logged (as DEL), so it stays deleted after another crash.
        s.restart(kill=True)
        c = self.client(s)
        self.assertEqual(c.cmd("EXISTS", "short"), 0)

    def test_randomized_workload_survives_crash_and_replay(self):
        import random

        from gen import random_command

        rng = random.Random(7)
        s = self.server("--appendonly", "yes", "--appendfsync", "no")
        c = self.client(s)
        for _ in range(4000):
            c.call(*random_command(rng))
        before = dump_db(c)
        self.assertGreater(len(before), 5)
        s.restart(kill=True)
        self.assertEqual(dump_db(self.client(s)), before)  # replaying the log reproduces the same dataset exactly


class RewriteTests(ServerTestCase):
    def test_bgrewriteaof_shrinks_the_log_and_keeps_concurrent_writes(self):
        s = self.server("--appendonly", "yes", "--appendfsync", "everysec", "--cron-ms", "10")
        c = self.client(s)
        # Distinct data the child must write (so it takes measurable time), plus heavy redundancy
        # (the same 50 keys overwritten 200k times) that the rewrite can squash away.
        c.pipeline([("SET", f"bulk{i}", "x" * 60) for i in range(100000)])
        for chunk in range(4):
            c.pipeline([("SET", f"hot{i % 50}", f"{chunk}-{i}") for i in range(50000)])
        c.pipeline([("INCR", "redundant") for _ in range(20000)])
        aof = s.path("appendonly.aof")
        size_before = os.path.getsize(aof)

        acked = []
        stop = threading.Event()

        def writer():
            wc = s.client()
            try:
                while not stop.is_set():
                    acked.append(wc.cmd("INCR", "live-counter"))
                    wc.cmd("RPUSH", "live-list", len(acked))
            finally:
                wc.close()

        t = threading.Thread(target=writer)
        t.start()
        time.sleep(0.2)
        self.assertEqual(c.cmd("BGREWRITEAOF"), "Background append only file rewriting started")
        self.assertErr(c.call("BGREWRITEAOF"), "ERR Background save or AOF rewrite already in progress")
        self.assertErr(c.call("BGSAVE"), "ERR Background save or AOF rewrite already in progress")
        wait_until(lambda: info(c)["aof_rewrite_in_progress"] == "0", timeout=30, message="rewrite to finish")
        time.sleep(0.3)
        stop.set()
        t.join(10)
        self.assertGreater(len(acked), 20)

        size_after = os.path.getsize(aof)
        self.assertLess(size_after, size_before * 0.7, f"the rewritten log should be much smaller ({size_before} -> {size_after})")
        self.assertIn("AOF rewrite finished", s.read_log())
        before = dump_db(c)
        s.restart(kill=True)
        c = self.client(s)
        after = dump_db(c)
        self.assertEqual(after, before)
        self.assertEqual(c.cmd("GET", "redundant"), "20000")
        self.assertEqual(c.cmd("GET", "live-counter"), str(len(acked)))  # nothing written during the rewrite was lost
        self.assertEqual(c.cmd("LLEN", "live-list"), len(acked))
        self.assertFalse(os.path.exists(aof + ".rewrite.tmp"))

    def test_rewrite_requires_aof_mode(self):
        s = self.server()
        self.assertErr(self.client(s).call("BGREWRITEAOF"), "ERR append only mode is not enabled")


class SnapshotTests(ServerTestCase):
    def test_save_and_restart_without_aof(self):
        s = self.server()
        c = self.client(s)
        populate(c)
        before = dump_db(c)
        self.assertEqual(c.cmd("SAVE"), "OK")
        self.assertGreater(int(info(c)["rdb_last_save_time"]), 0)
        self.assertEqual(info(c)["rdb_changes_since_last_save"], "0")
        c.cmd("SET", "after-save", "x")
        self.assertEqual(info(c)["rdb_changes_since_last_save"], "1")
        s.restart(kill=True)
        c = self.client(s)
        after = dump_db(c)
        self.assertEqual(c.cmd("EXISTS", "after-save"), 0)  # snapshots are point-in-time
        self.assertEqual(after, before)

    def test_bgsave_runs_in_a_child_while_the_server_keeps_serving(self):
        s = self.server("--cron-ms", "10")
        c = self.client(s)
        c.pipeline([("SET", f"k{i}", "v" * 100) for i in range(300000)])
        self.assertEqual(c.cmd("BGSAVE"), "Background saving started")
        self.assertErr(c.call("BGSAVE"), "ERR Background save or AOF rewrite already in progress")
        self.assertErr(c.call("SAVE"), "ERR Background save or AOF rewrite already in progress")
        saw_in_progress = info(c)["rdb_bgsave_in_progress"] == "1"
        # While the child works, the parent answers immediately and keeps accepting writes...
        worst = 0.0
        for i in range(200):
            t0 = time.time()
            c.cmd("SET", f"during{i}", i)
            worst = max(worst, time.time() - t0)
        self.assertLess(worst, 0.5)
        # ...and a closed connection is really closed (the child must not hold a copy of the socket open).
        if info(c)["rdb_bgsave_in_progress"] == "1":
            other = self.client(s)
            other.cmd("QUIT")
            self.assertTrue(other.wait_closed(2.0))
        wait_until(lambda: info(c)["rdb_bgsave_in_progress"] == "0", timeout=30, message="bgsave to finish")
        self.assertEqual(info(c)["rdb_last_bgsave_status"], "ok")
        s.restart(kill=True)
        c = self.client(s)
        self.assertEqual(c.cmd("GET", "k299999"), "v" * 100)
        self.assertEqual(c.cmd("DBSIZE") >= 300000, True)
        self.assertFalse([f for f in os.listdir(s.dir) if ".tmp" in f], "no temp snapshot files may be left behind")

    def test_shutdown_save_writes_a_snapshot(self):
        s = self.server()
        c = self.client(s)
        populate(c)
        before = dump_db(c)
        c.send_raw(encode_command("SHUTDOWN", "SAVE"))
        self.assertTrue(c.wait_closed())
        self.assertEqual(s.wait_exit(), 0)
        s.start()
        self.assertEqual(dump_db(self.client(s)), before)

    def test_corrupt_or_truncated_snapshot_refuses_to_start(self):
        s = self.server()
        c = self.client(s)
        populate(c)
        c.cmd("SAVE")
        s.stop()
        path = s.path("dump.rls")
        good = read_bytes(path)
        for label, bad in (
            ("flipped byte", good[:30] + bytes([good[30] ^ 0xFF]) + good[31:]),
            ("truncated", good[: len(good) // 2]),
            ("empty", b""),
            ("bad magic", b"GARBAGE!" + good[8:]),
        ):
            with self.subTest(label):
                with open(path, "wb") as f:
                    f.write(bad)
                code, err = run_expect_exit([], s.dir)
                self.assertEqual(code, 1)
                self.assertIn("FATAL", err)
                self.assertEqual(read_bytes(path), bad)

    def test_snapshot_then_aof_enabled_builds_a_base_log(self):
        s = self.server()
        c = self.client(s)
        populate(c)
        c.cmd("SAVE")
        before = dump_db(c)
        s.stop()
        # Restart WITH the AOF on but no AOF file yet: data comes from the snapshot, and the new AOF
        # must be seeded with it, otherwise the next restart (which prefers the AOF) would lose everything.
        s.args.extend(["--appendonly", "yes"])  # from now on every start of this server has the AOF on
        s.restart()
        c = self.client(s)
        self.assertEqual(dump_db(c), before)
        c.cmd("SET", "post", "1")
        s.restart(kill=True)
        c = self.client(s)
        expected = dict(before)
        expected["post"] = ("string", "1", False)
        self.assertEqual(dump_db(c), expected)


if __name__ == "__main__":
    unittest.main(verbosity=2)
