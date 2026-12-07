"""Server behaviour over real TCP connections: protocol handling, concurrency, limits, expiry."""
import os
import random
import signal
import socket
import threading
import time
import unittest

from common import ErrorReply, ServerTestCase, encode_command, info, wait_until


class ProtocolTests(ServerTestCase):
    def test_basic_commands_and_errors_keep_the_connection_open(self):
        s = self.server()
        c = self.client(s)
        self.assertEqual(c.cmd("PING"), "PONG")
        self.assertEqual(c.cmd("SET", "a", "1"), "OK")
        self.assertEqual(c.cmd("GET", "a"), "1")
        self.assertErr(c.call("GET"), "ERR wrong number of arguments for 'get' command")
        self.assertErr(c.call("NOSUCHCOMMAND", "x"), "ERR unknown command 'NOSUCHCOMMAND'")
        self.assertErr(c.call("RPUSH", "a", "x"), "WRONGTYPE")
        self.assertEqual(c.cmd("GET", "a"), "1")  # still alive and consistent after the errors

    def test_pipelining_ten_thousand_commands_in_one_write(self):
        s = self.server()
        c = self.client(s)
        cmds = []
        for i in range(5000):
            cmds.append(("SET", f"k{i}", f"v{i}"))
            cmds.append(("GET", f"k{i}"))
        replies = c.pipeline(cmds)
        for i in range(5000):
            self.assertEqual(replies[2 * i], "OK")
            self.assertEqual(replies[2 * i + 1], f"v{i}")
        self.assertEqual(c.cmd("DBSIZE"), 5000)

    def test_binary_safe_values(self):
        s = self.server()
        c = self.client(s, decode=False)
        tricky = b"a\r\nb\x00c\xff\xfe$5\r\n*1\r\n" + bytes(range(256))
        self.assertEqual(c.cmd(b"SET", b"bin", tricky), "OK")
        self.assertEqual(c.cmd(b"GET", b"bin"), tricky)
        self.assertEqual(c.cmd(b"STRLEN", b"bin"), len(tricky))
        key = b"k\r\ney\x00"
        c.cmd(b"SET", key, b"v")
        self.assertEqual(c.cmd(b"GET", key), b"v")

    def test_large_values(self):
        s = self.server()
        c = self.client(s, decode=False)
        big = os.urandom(10 * 1024 * 1024)
        self.assertEqual(c.cmd(b"SET", b"big", big), "OK")
        self.assertEqual(c.cmd(b"GET", b"big"), big)
        c.cmd(b"RPUSH", b"biglist", *[b"x" * 1000] * 2000)
        self.assertEqual(len(c.cmd(b"LRANGE", b"biglist", 0, -1)), 2000)

    def test_a_command_sent_one_byte_at_a_time(self):
        s = self.server()
        c = self.client(s)
        for b in encode_command("SET", "slow", "drip\r\nfeed"):
            c.send_raw(bytes([b]))
            time.sleep(0.0005)
        self.assertEqual(c.read_reply(), "OK")
        self.assertEqual(c.cmd("GET", "slow"), "drip\r\nfeed")

    def test_random_packetization_of_many_commands(self):
        s = self.server()
        c = self.client(s)
        rng = random.Random(1)
        stream = b"".join(encode_command("SET", f"k{i}", "x" * rng.randrange(0, 300)) for i in range(400))
        pos = 0
        while pos < len(stream):
            n = rng.choice([1, 2, 3, 7, 50, 500, 3000])
            c.send_raw(stream[pos : pos + n])
            pos += n
        self.assertEqual([c.read_reply() for _ in range(400)], ["OK"] * 400)
        self.assertEqual(c.cmd("DBSIZE"), 400)

    def test_inline_commands_for_telnet_users(self):
        s = self.server()
        c = self.client(s)
        c.send_raw(b'SET greeting "hello world"\r\nGET greeting\r\nPING\r\n\r\n   \r\nECHO x\n')
        self.assertEqual([c.read_reply() for _ in range(4)], ["OK", "hello world", "PONG", "x"])

    def test_protocol_errors_close_only_that_connection(self):
        s = self.server()
        good = self.client(s)
        good.cmd("SET", "alive", "yes")
        bad_inputs = [
            b"*abc\r\n",
            b"*1\r\n$abc\r\n",
            b"*1\r\nfoo\r\n",
            b"*1\r\n$3\r\nabcde\r\n",
            b"*5000000\r\n",
            b"*1\r\n$-5\r\n",
            b'get "unbalanced\r\n',
            b"x" * 70000,
        ]
        for data in bad_inputs:
            c = self.client(s)
            c.send_raw(data)
            reply = c.read_reply()
            self.assertErr(reply, "ERR Protocol error")
            self.assertTrue(c.wait_closed(), f"connection should close after {data[:20]!r}")
            self.assertEqual(good.cmd("GET", "alive"), "yes")  # everyone else is unaffected

    def test_client_disconnecting_mid_command_is_harmless(self):
        s = self.server()
        c = self.client(s)
        for _ in range(20):
            sock = socket.create_connection(("127.0.0.1", s.port))
            sock.sendall(b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$100\r\nonly part of the value")
            sock.close()
        wait_until(lambda: int(info(c)["connected_clients"]) == 1, message="abandoned connections to be reaped")
        self.assertEqual(c.cmd("GET", "key"), None)  # the half-sent SET never ran
        self.assertEqual(c.cmd("PING"), "PONG")

    def test_quit_and_shutdown(self):
        s = self.server()
        c = self.client(s)
        self.assertEqual(c.cmd("QUIT"), "OK")
        self.assertTrue(c.wait_closed())
        c2 = self.client(s)
        c2.send_raw(encode_command("SHUTDOWN", "NOSAVE"))
        self.assertTrue(c2.wait_closed())
        wait_until(lambda: s.exit_code() is not None, message="server exit")
        self.assertEqual(s.exit_code(), 0)

    def test_sigterm_and_sigint_exit_cleanly(self):
        for sig in (signal.SIGTERM, signal.SIGINT):
            s = self.server()
            self.client(s).cmd("SET", "a", "1")
            self.assertEqual(s.stop(sig), 0)

    def test_max_bulk_len_limit(self):
        s = self.server("--max-bulk-len", "2048")
        c = self.client(s)
        self.assertEqual(c.cmd("SET", "ok", "x" * 1000), "OK")
        c2 = self.client(s)
        c2.send_raw(encode_command("SET", "toobig", "x" * 3000))
        self.assertErr(c2.read_reply(), "ERR Protocol error: invalid bulk length")
        self.assertTrue(c2.wait_closed())
        self.assertEqual(c.cmd("GET", "toobig"), None)

    def test_max_clients(self):
        s = self.server("--maxclients", "5")
        held = [self.client(s) for _ in range(5)]
        for c in held:
            self.assertEqual(c.cmd("PING"), "PONG")
        extra = socket.create_connection(("127.0.0.1", s.port))
        extra.settimeout(5)
        data = b""
        while not data.endswith(b"\r\n"):
            chunk = extra.recv(100)
            if not chunk:
                break
            data += chunk
        self.assertEqual(data, b"-ERR max number of clients reached\r\n")
        extra.close()
        held[0].close()  # a freed slot is usable again
        wait_until(lambda: self.client(s).call("PING") == "PONG", message="a slot to free up")

    def test_config_get_and_info(self):
        s = self.server("--appendonly", "yes", "--appendfsync", "always")
        c = self.client(s)
        self.assertEqual(c.cmd("CONFIG", "GET", "appendonly"), ["appendonly", "yes"])
        self.assertEqual(c.cmd("CONFIG", "GET", "appendfsync"), ["appendfsync", "always"])
        self.assertEqual(c.cmd("CONFIG", "GET", "save"), ["save", ""])
        self.assertEqual(c.cmd("CONFIG", "GET", "nonexistent"), [])
        self.assertEqual(len(c.cmd("CONFIG", "GET", "*")) % 2, 0)
        i = info(c)
        self.assertEqual(i["role"], "master")
        self.assertEqual(i["aof_enabled"], "1")
        self.assertEqual(i["tcp_port"], str(s.port))
        self.assertEqual(info(c, "replication").keys() >= {"role", "master_replid", "master_repl_offset"}, True)
        self.assertNotIn("tcp_port", info(c, "replication"))  # sections are filtered
        c.cmd("SET", "a", "1")
        self.assertEqual(info(c, "keyspace")["db0"], "keys=1,expires=0")
        n = int(info(c)["total_commands_processed"])
        c.cmd("PING")
        self.assertGreater(int(info(c)["total_commands_processed"]), n)


class ExpiryTests(ServerTestCase):
    def test_lazy_expiry(self):
        s = self.server("--active-expire", "no")
        c = self.client(s)
        c.cmd("SET", "k", "v", "PX", 150)
        self.assertEqual(c.cmd("GET", "k"), "v")
        self.assertTrue(0 < c.cmd("PTTL", "k") <= 150)
        time.sleep(0.25)
        self.assertEqual(c.cmd("DBSIZE"), 1)  # not deleted yet: nobody asked and the active sweep is off
        self.assertEqual(c.cmd("GET", "k"), None)  # asking deletes it
        self.assertEqual(c.cmd("DBSIZE"), 0)
        self.assertEqual(c.cmd("TTL", "k"), -2)

    def test_active_expiry_reclaims_keys_nobody_reads(self):
        s = self.server("--cron-ms", "10")
        c = self.client(s)
        for i in range(500):
            c.cmd("SET", f"k{i}", "v", "PX", 100 + (i % 5) * 20)
        c.cmd("SET", "forever", "v")
        wait_until(lambda: c.cmd("DBSIZE") == 1, timeout=5, message="active expiry to delete everything")
        self.assertEqual(c.cmd("GET", "forever"), "v")
        self.assertEqual(int(info(c)["expired_keys"]), 500)

    def test_debug_switch_disables_active_expiry(self):
        s = self.server("--cron-ms", "10")
        c = self.client(s)
        c.cmd("DEBUG", "SET-ACTIVE-EXPIRE", 0)
        c.cmd("SET", "k", "v", "PX", 50)
        time.sleep(0.3)
        self.assertEqual(c.cmd("DBSIZE"), 1)
        c.cmd("DEBUG", "SET-ACTIVE-EXPIRE", 1)
        wait_until(lambda: c.cmd("DBSIZE") == 0, message="active expiry after re-enabling")

    def test_expire_family_over_the_wire(self):
        s = self.server()
        c = self.client(s)
        c.cmd("SET", "k", "v")
        self.assertEqual(c.cmd("EXPIRE", "k", 100), 1)
        self.assertIn(c.cmd("TTL", "k"), (99, 100))
        self.assertEqual(c.cmd("PERSIST", "k"), 1)
        self.assertEqual(c.cmd("TTL", "k"), -1)
        self.assertEqual(c.cmd("PEXPIREAT", "k", int(time.time() * 1000) - 1), 1)  # in the past: deletes
        self.assertEqual(c.cmd("EXISTS", "k"), 0)


class ConcurrencyTests(ServerTestCase):
    def test_many_concurrent_clients_incrementing_one_counter(self):
        s = self.server()
        clients, per_client = 200, 25
        errors = []
        seen = [[] for _ in range(clients)]

        def work(i):
            try:
                c = s.client()
                for _ in range(per_client):
                    seen[i].append(c.cmd("INCR", "counter"))
                c.close()
            except Exception as e:  # pragma: no cover
                errors.append(repr(e))

        threads = [threading.Thread(target=work, args=(i,)) for i in range(clients)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(60)
        self.assertEqual(errors, [])
        c = self.client(s)
        self.assertEqual(c.cmd("GET", "counter"), str(clients * per_client))
        # Atomicity: every INCR returned a distinct value, and each client saw strictly increasing values.
        everything = [v for lst in seen for v in lst]
        self.assertEqual(sorted(everything), list(range(1, clients * per_client + 1)))
        for lst in seen:
            self.assertEqual(lst, sorted(lst))

    def test_a_slow_reader_does_not_block_other_clients_and_gets_every_byte(self):
        s = self.server()
        c = self.client(s, decode=False)
        value = os.urandom(256 * 1024)
        c.cmd(b"SET", b"v", value)
        slow = socket.create_connection(("127.0.0.1", s.port))
        slow.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        n = 120  # 120 x 256 KB = 30 MB of replies the slow client is not reading yet
        slow.sendall(b"".join(encode_command("GET", "v") for _ in range(n)))
        time.sleep(0.3)
        t0 = time.time()
        for _ in range(100):
            self.assertEqual(c.cmd(b"PING"), "PONG")  # the server is still responsive for everyone else
        self.assertLess(time.time() - t0, 2.0)
        # Now drain: every reply must arrive intact and in order.
        expected = b"$%d\r\n%s\r\n" % (len(value), value)
        slow.settimeout(20)
        got = bytearray()
        while len(got) < n * len(expected):
            chunk = slow.recv(1 << 20)
            self.assertTrue(chunk, "connection closed before all replies arrived")
            got += chunk
        self.assertEqual(bytes(got), expected * n)
        slow.close()

    def test_output_buffer_limit_disconnects_a_client_that_never_reads(self):
        s = self.server("--client-output-limit", "100000")
        c = self.client(s, decode=False)
        c.cmd(b"SET", b"big", b"x" * (3 * 1024 * 1024))
        slow = socket.create_connection(("127.0.0.1", s.port))
        slow.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        slow.sendall(encode_command("GET", "big"))
        slow.settimeout(10)
        received = 0
        try:
            while True:
                chunk = slow.recv(65536)
                if not chunk:
                    break
                received += len(chunk)
        except (ConnectionError, socket.timeout):
            pass
        self.assertLess(received, 3 * 1024 * 1024, "the oversized reply should have been cut off")
        self.assertEqual(c.cmd(b"PING"), "PONG")  # the server itself is fine
        slow.close()


class PollerBackendTests(ServerTestCase):
    def test_poll_backend_serves_requests(self):
        s = self.server("--poller", "poll")
        c = self.client(s)
        self.assertEqual(info(c)["io_multiplexing"], "poll")
        self.assertEqual(c.pipeline([("SET", "a", "1"), ("INCR", "a"), ("GET", "a")]), ["OK", 2, "2"])
        clients = [self.client(s) for _ in range(50)]
        for i, cl in enumerate(clients):
            self.assertEqual(cl.cmd("SET", f"k{i}", i), "OK")
        self.assertEqual(c.cmd("DBSIZE"), 51)

    def test_kqueue_backend_is_default_where_available(self):
        s = self.server()
        self.assertIn(info(self.client(s))["io_multiplexing"], ("kqueue", "poll"))


class StartupTests(ServerTestCase):
    def test_bad_options_are_rejected_with_exit_code_2(self):
        import subprocess

        from harness import BINARY

        for args in (["--port", "abc"], ["--appendonly", "maybe"], ["--bogus"], ["--port"], ["--port", "70000"], ["--replicaof", "h"]):
            p = subprocess.run([BINARY, *args], capture_output=True, text=True, timeout=10)
            self.assertEqual(p.returncode, 2, args)
            self.assertIn("error:", p.stderr)
        p = subprocess.run([BINARY, "--help"], capture_output=True, text=True, timeout=10)
        self.assertEqual(p.returncode, 0)
        self.assertIn("usage:", p.stdout)

    def test_port_already_in_use_is_a_clear_fatal_error(self):
        import subprocess

        from harness import BINARY

        s = self.server()
        p = subprocess.run([BINARY, "--port", str(s.port)], capture_output=True, text=True, timeout=10)
        self.assertEqual(p.returncode, 1)
        self.assertIn("cannot bind", p.stderr)


if __name__ == "__main__":
    unittest.main(verbosity=2)
