"""Chaos: random writes under fire. Whatever the network and the processes do, once the dust settles
every replica must hold EXACTLY the master's dataset. This is the property replication exists to provide."""
import random
import threading
import time
import unittest

from common import ErrorReply, dump_db, info, wait_until
from gen import random_command
from test_replication import ReplicationTestCase


class ChaosTests(ReplicationTestCase):
    def chaos_run(self, seconds, seed, extra_args=(), crash_replicas=False, n_replicas=2, backlog=32768):
        master = self.server("--appendonly", "yes", "--appendfsync", "everysec",
                             "--repl-backlog-size", str(backlog),  # tiny by default: under this load it forces full resyncs
                             "--cron-ms", "20", *extra_args)
        proxies = [self.proxy(master.port) for _ in range(n_replicas)]
        replicas = [self.replica_of(p.port, *extra_args) for p in proxies]
        for r in replicas:
            self.link_up(r)

        stop = threading.Event()
        counts = {"commands": 0, "errors": 0}
        problems = []

        def writer(wid):
            rng = random.Random(seed * 100 + wid)
            c = master.client()
            try:
                while not stop.is_set():
                    r = c.call(*random_command(rng))
                    counts["commands"] += 1
                    if isinstance(r, ErrorReply):
                        counts["errors"] += 1
            except Exception as e:  # the master must never fail
                problems.append(f"writer {wid}: {e!r}")
            finally:
                c.close()

        actions = []

        def chaos():
            rng = random.Random(seed)
            while not stop.is_set():
                time.sleep(rng.uniform(0.05, 0.35))
                a = rng.choice(["sever", "sever", "pause", "drop-replicas", "drop-link", "bgsave", "rewrite", "crash"] if crash_replicas
                               else ["sever", "sever", "pause", "drop-replicas", "drop-link", "bgsave", "rewrite"])
                i = rng.randrange(n_replicas)
                actions.append(a)
                try:
                    if a == "sever":
                        proxies[i].sever()
                    elif a == "pause":
                        proxies[i].pause()
                        time.sleep(rng.uniform(0.1, 0.5))
                        proxies[i].resume()
                    elif a == "drop-replicas":
                        with master.client() as mc:
                            mc.cmd("DEBUG", "DROP-REPLICAS")
                    elif a == "drop-link":
                        with replicas[i].client() as rc:
                            rc.cmd("DEBUG", "DROP-MASTER-LINK")
                    elif a == "bgsave":
                        with master.client() as mc:
                            mc.call("BGSAVE")  # an error reply ("already in progress") is fine
                    elif a == "rewrite":
                        with master.client() as mc:
                            mc.call("BGREWRITEAOF")
                    elif a == "crash":
                        replicas[i].kill9()
                        time.sleep(rng.uniform(0.05, 0.3))
                        replicas[i].start()
                except Exception:
                    pass  # a replica mid-restart refusing a connection is part of the chaos

        threads = [threading.Thread(target=writer, args=(w,)) for w in range(3)] + [threading.Thread(target=chaos)]
        for t in threads:
            t.start()
        time.sleep(seconds)
        stop.set()
        for t in threads:
            t.join(30)
        for p in proxies:
            p.resume()
        self.assertEqual(problems, [])
        self.assertGreater(counts["commands"], 3000, "the writers should have produced real load")

        # Calm: every replica reconnects and the datasets must become identical.
        for r in replicas:
            self.link_up(r, timeout=30)
        state = self.converge(master, *replicas, timeout=60)
        mc = self.client(master)
        mi = info(mc)
        reconnects = int(mi["sync_full"]) + int(mi["sync_partial_ok"])
        self.assertGreater(reconnects, n_replicas, f"the chaos should have caused reconnects (actions: {actions})")
        # And WAIT agrees that everyone has everything.
        self.assertEqual(mc.cmd("WAIT", n_replicas, 20000), n_replicas)
        return state, mi, counts, actions

    def test_network_chaos_two_replicas(self):
        state, mi, counts, actions = self.chaos_run(seconds=8, seed=1)
        self.assertIn("sever", actions)

    def test_network_chaos_with_the_poll_backend(self):
        self.chaos_run(seconds=5, seed=2, extra_args=("--poller", "poll"))

    def test_chaos_including_replica_crashes(self):
        self.chaos_run(seconds=8, seed=3, crash_replicas=True)

    def test_chaos_with_a_big_backlog_resumes_with_partial_resyncs(self):
        # With 32 KB of backlog and ~40k writes/s every reconnect falls too far behind and needs a
        # full snapshot. With 64 MB the replicas can resume from their offset: the partial path
        # must work under fire too.
        state, mi, counts, actions = self.chaos_run(seconds=8, seed=5, backlog=64 * 1024 * 1024)
        self.assertGreater(int(mi["sync_partial_ok"]), 0, f"expected partial resyncs, got {mi['sync_full']} full / {mi['sync_partial_ok']} partial")

    def test_chaos_with_many_replicas(self):
        self.chaos_run(seconds=5, seed=4, n_replicas=4)


if __name__ == "__main__":
    unittest.main(verbosity=2)
