#!/usr/bin/env python3
"""Benchmarks for redis-lite, using the bundled rl-bench load generator.

Honest framing: the load generator runs on the SAME machine as the server (one thread per client),
so the numbers describe this machine and are lower than a dedicated client box would show. Real Redis
is not bundled, so nothing here compares against it; each section compares redis-lite against ITSELF
under different settings, which is what shows what each design decision costs.

Sections:
  1. every command, 50 clients, no pipelining
  2. pipelining depth
  3. number of concurrent clients
  4. persistence cost (no AOF / everysec / always)
  5. replication cost (0, 1, 3 replicas)
  6. kqueue vs poll with thousands of idle connections
  7. value size
  8. the stall caused by fork() during BGSAVE, vs dataset size
"""
from __future__ import annotations

import argparse
import json
import os
import socket
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from harness import ServerProc  # noqa: E402
from rlclient import Client, info, wait_until  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BENCH = os.path.join(ROOT, "build", "rl-bench")
results: dict = {}


def rl_bench(port, tests, clients=50, requests=200000, pipeline=1, size=64, keyspace=100000):
    out = subprocess.run([BENCH, "--port", str(port), "-c", str(clients), "-n", str(requests), "-P", str(pipeline), "-d", str(size),
                          "--keyspace", str(keyspace), "-t", ",".join(tests), "--csv"], capture_output=True, text=True, check=True).stdout
    rows = {}
    for line in out.splitlines():
        if line.startswith("CSV,"):
            _, name, n, secs, rps, avg, p50, p95, p99, mx, errs = line.split(",")
            rows[name] = dict(requests=int(n), rps=float(rps), avg_us=float(avg), p50_us=float(p50), p95_us=float(p95), p99_us=float(p99), max_us=float(mx), errors=int(errs))
            assert int(errs) == 0, f"{name}: {errs} error replies"
    return rows


def table(title, headers, rows):
    print(f"\n## {title}")
    widths = [max(len(str(h)), *(len(str(r[i])) for r in rows)) for i, h in enumerate(headers)]
    print("  " + "  ".join(str(h).ljust(w) for h, w in zip(headers, widths)))
    for r in rows:
        print("  " + "  ".join(str(c).ljust(w) for c, w in zip(r, widths)))


def fmt(n):
    return f"{n:,.0f}"


def section_commands(args):
    with ServerProc() as s:
        rows = rl_bench(s.port, ["ping", "set", "get", "incr", "lpush", "lpop", "sadd", "hset", "mset"], requests=args.n)
    results["commands"] = rows
    table("1. Every command (50 clients, no pipelining, 64-byte values)", ["command", "req/s", "avg us", "p50 us", "p99 us", "max us"],
          [[k.upper(), fmt(v["rps"]), f"{v['avg_us']:.0f}", f"{v['p50_us']:.0f}", f"{v['p99_us']:.0f}", f"{v['max_us']:.0f}"] for k, v in rows.items()])


def section_pipeline(args):
    out = []
    with ServerProc() as s:
        for p in (1, 4, 16, 64, 256):
            r = rl_bench(s.port, ["set", "get"], pipeline=p, requests=args.n * (2 if p > 1 else 1))
            out.append((p, r["set"]["rps"], r["get"]["rps"]))
    results["pipeline"] = out
    table("2. Pipelining (50 clients): requests per batch", ["pipeline", "SET req/s", "GET req/s"], [[p, fmt(a), fmt(b)] for p, a, b in out])


def section_clients(args):
    out = []
    with ServerProc() as s:
        rl_bench(s.port, ["set"], requests=50000)  # populate
        for c in (1, 10, 50, 200, 500):
            r = rl_bench(s.port, ["get"], clients=c, requests=args.n)["get"]
            out.append((c, r["rps"], r["p50_us"], r["p99_us"]))
    results["clients"] = out
    table("3. Concurrent clients (GET, no pipelining)", ["clients", "req/s", "p50 us", "p99 us"], [[c, fmt(r), f"{a:.0f}", f"{b:.0f}"] for c, r, a, b in out])


def section_persistence(args):
    out = []
    for label, extra, n in (("no persistence", [], args.n), ("AOF everysec", ["--appendonly", "yes", "--appendfsync", "everysec"], args.n),
                            ("AOF always (fsync per batch)", ["--appendonly", "yes", "--appendfsync", "always"], max(10000, args.n // 10))):
        with ServerProc(args=extra) as s:
            r = rl_bench(s.port, ["set"], requests=n)["set"]
            out.append((label, r["rps"], r["p50_us"], r["p99_us"]))
    results["persistence"] = out
    table("4. Persistence cost (SET, 50 clients)", ["mode", "req/s", "p50 us", "p99 us"], [[l, fmt(r), f"{a:.0f}", f"{b:.0f}"] for l, r, a, b in out])


def section_replication(args):
    out = []
    for n_rep in (0, 1, 3):
        with ServerProc() as m:
            reps = [ServerProc(args=["--replicaof", "127.0.0.1", str(m.port)]).start() for _ in range(n_rep)]
            try:
                mc = m.client()
                for r in reps:
                    rc = r.client()
                    wait_until(lambda: info(rc)["master_link_status"] == "up", timeout=15, message="replica link")
                    rc.close()
                res = rl_bench(m.port, ["set"], requests=args.n)["set"]
                t0 = time.time()
                acked = mc.cmd("WAIT", n_rep, 30000) if n_rep else 0
                lag_ms = (time.time() - t0) * 1000
                assert acked == n_rep
                out.append((n_rep, res["rps"], res["p99_us"], lag_ms))
                mc.close()
            finally:
                for r in reps:
                    r.cleanup()
    results["replication"] = out
    table("5. Replication cost (SET on the master, 50 clients)", ["replicas", "req/s", "p99 us", "time for replicas to catch up after the run (ms)"],
          [[n, fmt(r), f"{p:.0f}", f"{l:.0f}"] for n, r, p, l in out])


def section_pollers(args):
    out = []
    for idle in (0, 5000):
        for poller in ("kqueue", "poll"):
            with ServerProc(args=["--poller", poller]) as s:
                held = [socket.create_connection(("127.0.0.1", s.port)) for _ in range(idle)]
                r = rl_bench(s.port, ["get"], requests=args.n, clients=50)["get"]
                out.append((poller, idle, r["rps"], r["p50_us"], r["p99_us"]))
                for h in held:
                    h.close()
    results["pollers"] = out
    table("6. I/O notification backend vs idle connections (GET, 50 active clients)", ["backend", "idle connections", "req/s", "p50 us", "p99 us"],
          [[b, i, fmt(r), f"{a:.0f}", f"{p:.0f}"] for b, i, r, a, p in out])


def section_value_size(args):
    out = []
    with ServerProc() as s:
        for size in (16, 1024, 16 * 1024, 128 * 1024):
            n = args.n if size <= 1024 else max(5000, args.n // 10)
            r = rl_bench(s.port, ["set", "get"], requests=n, size=size, keyspace=2000)
            out.append((size, r["set"]["rps"], r["get"]["rps"], r["get"]["rps"] * size / 1e6))
    results["value_size"] = out
    table("7. Value size (50 clients)", ["bytes", "SET req/s", "GET req/s", "GET MB/s"], [[s, fmt(a), fmt(b), f"{c:,.0f}"] for s, a, b, c in out])


def section_fork(args):
    out = []
    for keys in (100000, 500000, 1000000):
        with ServerProc(args=["--cron-ms", "10"]) as s:
            c = s.client()
            for i in range(0, keys, 50000):
                c.pipeline([("SET", f"key:{j}", "v" * 100) for j in range(i, min(keys, i + 50000))])
            t0 = time.perf_counter()
            c.cmd("BGSAVE")
            fork_ms = (time.perf_counter() - t0) * 1000  # the event loop is blocked for exactly this long
            t1 = time.perf_counter()
            wait_until(lambda: info(c)["rdb_bgsave_in_progress"] == "0", timeout=60, interval=0.01, message="bgsave")
            total_ms = (time.perf_counter() - t1) * 1000 + fork_ms
            t2 = time.perf_counter()
            c.cmd("SAVE")
            sync_ms = (time.perf_counter() - t2) * 1000  # for contrast: a synchronous save blocks for its whole duration
            out.append((keys, fork_ms, total_ms, sync_ms))
            c.close()
    results["fork"] = out
    table("8. BGSAVE: how long the server is blocked (100-byte values)", ["keys", "BGSAVE stall (fork) ms", "BGSAVE total ms (in background)", "SAVE stall ms (synchronous)"],
          [[f"{k:,}", f"{f:.1f}", f"{t:.0f}", f"{y:.0f}"] for k, f, t, y in out])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=200000, help="requests per test")
    ap.add_argument("--only", help="comma-separated section names")
    args = ap.parse_args()
    if not os.path.exists(BENCH):
        sys.exit(f"{BENCH} not found; run `make` first")
    sections = {"commands": section_commands, "pipeline": section_pipeline, "clients": section_clients, "persistence": section_persistence,
                "replication": section_replication, "pollers": section_pollers, "value_size": section_value_size, "fork": section_fork}
    chosen = args.only.split(",") if args.only else list(sections)
    print(f"redis-lite benchmarks on {os.uname().sysname} {os.uname().machine}, {os.cpu_count()} cores; load generator shares the machine with the server")
    for name in chosen:
        sections[name](args)
    os.makedirs(os.path.join(ROOT, "out"), exist_ok=True)
    with open(os.path.join(ROOT, "out", "benchmark_results.json"), "w") as f:
        json.dump(results, f, indent=2)
    print("\nresults saved to out/benchmark_results.json")


if __name__ == "__main__":
    main()
