"""Differential fuzzing: the C++ server and an independent Python model get the same random
commands and must give the same reply to every one (errors included)."""
import random
import unittest

from common import ServerTestCase, dump_db, encode_command
from gen import random_command
from model import Model, normalize


class ModelFuzzTests(ServerTestCase):
    def run_fuzz(self, seed, n, server_args=(), batch=50):
        rng = random.Random(seed)
        s = self.server(*server_args)
        c = self.client(s)
        model = Model()
        history = []
        for start in range(0, n, batch):
            cmds = [random_command(rng, allow_nondeterministic=False) for _ in range(batch)]
            c.send_raw(b"".join(encode_command(*cmd) for cmd in cmds))
            for cmd in cmds:
                got = normalize(cmd, c.read_reply())
                want = normalize(cmd, model.execute(cmd))
                history.append(cmd)
                if got != want:
                    recent = "\n".join(f"    {h}" for h in history[-8:])
                    self.fail(f"seed {seed}, command #{len(history)} {cmd}:\n  server: {got!r}\n  model:  {want!r}\n  recent commands:\n{recent}")
        # Final state agrees too.
        got_state = dump_db(c)
        want_state = {k: (t, tuple(v) if t == "list" else tuple(sorted(v.items())) if t == "hash" else tuple(sorted(v)) if t == "set" else v, k in model.ttl)
                      for k, (t, v) in model.data.items()}
        self.assertEqual(got_state, want_state)
        return len(model.data)

    def test_30000_random_commands_seed_1(self):
        self.assertGreater(self.run_fuzz(1, 30000) + 1, 0)

    def test_30000_random_commands_seed_2(self):
        self.run_fuzz(2, 30000)

    def test_30000_random_commands_seed_3_poll_backend(self):
        self.run_fuzz(3, 30000, server_args=("--poller", "poll"))

    def test_commands_replayed_through_the_aof_give_the_same_answers(self):
        # The same oracle, but the server is crash-restarted from its log several times mid-stream:
        # replay must reconstruct exactly the state the model has.
        rng = random.Random(11)
        s = self.server("--appendonly", "yes", "--appendfsync", "no")
        c = self.client(s)
        model = Model()
        for round_ in range(6):
            for _ in range(1500):
                cmd = random_command(rng, allow_nondeterministic=False)
                got, want = normalize(cmd, c.call(*cmd)), normalize(cmd, model.execute(cmd))
                self.assertEqual(got, want, f"round {round_}: {cmd}")
            s.restart(kill=True)
            c.close()
            c = self.client(s)
            self.assertEqual(sorted(c.cmd("KEYS", "*")), sorted(model.data), f"keyspace differs after restart {round_}")


if __name__ == "__main__":
    unittest.main(verbosity=2)
