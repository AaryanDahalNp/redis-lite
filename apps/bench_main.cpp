// rl-bench: a load generator for Redis-protocol servers (works against redis-lite or any server
// that speaks RESP). One thread per client connection, blocking I/O, optional pipelining.
//
//   rl-bench [--host H] [--port P] [-c clients] [-n requests] [-P pipeline] [-d bytes]
//            [-t ping,set,get,incr,lpush,lpop,sadd,hset,mset] [--keyspace N] [--csv]
//
// Latency is measured per BATCH of `pipeline` requests (the time from sending the batch to receiving
// its last reply); with -P 1 that is the ordinary per-request round-trip time.
// Tests run in the order given. `get` and `lpop` find data only if `set` / `lpush` ran before them
// on the same keyspace (the default order does), otherwise they measure misses.

#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <string>
#include <thread>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;

struct Options {
    std::string host = "127.0.0.1";
    int port = 6379;
    int clients = 50;
    long requests = 100000;
    int pipeline = 1;
    int dataSize = 64;
    long keyspace = 100000;
    bool csv = false;
    std::vector<std::string> tests = {"ping", "set", "get", "incr", "lpush", "lpop", "sadd", "hset", "mset"};
};

[[noreturn]] void die(const std::string& msg) {
    std::fprintf(stderr, "rl-bench: %s\n", msg.c_str());
    std::exit(1);
}

struct Rng {  // xorshift64*: cheap and good enough to spread keys
    std::uint64_t s;
    explicit Rng(std::uint64_t seed) : s(seed * 0x9E3779B97F4A7C15ull + 1) {}
    std::uint64_t next() {
        s ^= s >> 12;
        s ^= s << 25;
        s ^= s >> 27;
        return s * 0x2545F4914F6CDD1Dull;
    }
};

void appendCommand(std::string& out, std::initializer_list<std::string> args) {
    out += '*';
    out += std::to_string(args.size());
    out += "\r\n";
    for (const auto& a : args) {
        out += '$';
        out += std::to_string(a.size());
        out += "\r\n";
        out += a;
        out += "\r\n";
    }
}

std::string keyName(const char* prefix, std::uint64_t n) {
    char buf[48];
    std::snprintf(buf, sizeof buf, "%s:%012llu", prefix, static_cast<unsigned long long>(n));
    return buf;
}

// Length in bytes of the complete reply starting at buf[pos], or 0 if it is not all there yet.
std::size_t replyLength(const std::string& buf, std::size_t pos) {
    if (pos >= buf.size()) return 0;
    const std::size_t eol = buf.find("\r\n", pos);
    if (eol == std::string::npos) return 0;
    const char type = buf[pos];
    const std::size_t headLen = eol + 2 - pos;
    if (type == '+' || type == '-' || type == ':') return headLen;
    const long n = std::strtol(buf.c_str() + pos + 1, nullptr, 10);
    if (type == '$') {
        if (n < 0) return headLen;
        const std::size_t total = headLen + static_cast<std::size_t>(n) + 2;
        return pos + total <= buf.size() ? total : 0;
    }
    if (type == '*') {
        if (n < 0) return headLen;
        std::size_t used = headLen;
        for (long i = 0; i < n; ++i) {
            const std::size_t r = replyLength(buf, pos + used);
            if (r == 0) return 0;
            used += r;
        }
        return used;
    }
    die("malformed reply from server");
}

int connectTo(const Options& o) {
    addrinfo hints{}, *res = nullptr;
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    if (getaddrinfo(o.host.c_str(), std::to_string(o.port).c_str(), &hints, &res) != 0 || !res) die("cannot resolve " + o.host);
    const int fd = socket(res->ai_family, res->ai_socktype, res->ai_protocol);
    if (fd < 0 || connect(fd, res->ai_addr, res->ai_addrlen) != 0) die("cannot connect to " + o.host + ":" + std::to_string(o.port));
    freeaddrinfo(res);
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    return fd;
}

struct Result {
    std::vector<std::uint32_t> batchNs;
    long errors = 0;
    long done = 0;
};

std::string buildRequest(const std::string& test, Rng& rng, const Options& o, const std::string& payload) {
    const std::uint64_t k = rng.next() % static_cast<std::uint64_t>(o.keyspace);
    std::string out;
    if (test == "ping") appendCommand(out, {"PING"});
    else if (test == "set") appendCommand(out, {"SET", keyName("key", k), payload});
    else if (test == "get") appendCommand(out, {"GET", keyName("key", k)});
    else if (test == "incr") appendCommand(out, {"INCR", keyName("counter", k % 1000)});
    else if (test == "lpush") appendCommand(out, {"LPUSH", keyName("list", k % 1000), payload});
    else if (test == "lpop") appendCommand(out, {"LPOP", keyName("list", k % 1000)});
    else if (test == "sadd") appendCommand(out, {"SADD", keyName("set", k % 1000), keyName("member", rng.next() % 100000)});
    else if (test == "hset") appendCommand(out, {"HSET", keyName("hash", k % 1000), keyName("field", rng.next() % 1000), payload});
    else if (test == "mset") appendCommand(out, {"MSET", keyName("key", k), payload, keyName("key", (k + 1) % static_cast<std::uint64_t>(o.keyspace)), payload});
    else die("unknown test '" + test + "'");
    return out;
}

void worker(const Options& o, const std::string& test, long quota, int id, Result& r) {
    const int fd = connectTo(o);
    Rng rng(static_cast<std::uint64_t>(id) + 17);
    const std::string payload(static_cast<std::size_t>(o.dataSize), 'x');
    std::string rx;
    rx.reserve(1 << 16);
    char chunk[65536];
    r.batchNs.reserve(static_cast<std::size_t>(quota / o.pipeline + 1));

    while (r.done < quota) {
        const int batch = static_cast<int>(std::min<long>(o.pipeline, quota - r.done));
        std::string req;
        for (int i = 0; i < batch; ++i) req += buildRequest(test, rng, o, payload);

        const auto t0 = Clock::now();
        for (std::size_t sent = 0; sent < req.size();) {
            const ssize_t n = send(fd, req.data() + sent, req.size() - sent, 0);
            if (n <= 0) die("send failed");
            sent += static_cast<std::size_t>(n);
        }
        std::size_t pos = 0;
        int replies = 0;
        while (replies < batch) {
            const std::size_t len = replyLength(rx, pos);
            if (len == 0) {
                const ssize_t n = recv(fd, chunk, sizeof chunk, 0);
                if (n <= 0) die("connection closed while waiting for replies");
                rx.append(chunk, static_cast<std::size_t>(n));
                continue;
            }
            if (rx[pos] == '-') ++r.errors;
            pos += len;
            ++replies;
        }
        rx.erase(0, pos);
        r.batchNs.push_back(static_cast<std::uint32_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - t0).count()));
        r.done += batch;
    }
    close(fd);
}

void runTest(const Options& o, const std::string& test) {
    std::vector<Result> results(static_cast<std::size_t>(o.clients));
    std::vector<std::thread> threads;
    const auto t0 = Clock::now();
    for (int i = 0; i < o.clients; ++i) {
        const long quota = o.requests / o.clients + (i < o.requests % o.clients ? 1 : 0);
        threads.emplace_back(worker, std::cref(o), std::cref(test), quota, i, std::ref(results[static_cast<std::size_t>(i)]));
    }
    for (auto& t : threads) t.join();
    const double secs = std::chrono::duration<double>(Clock::now() - t0).count();

    std::vector<std::uint32_t> all;
    long done = 0, errors = 0;
    for (auto& r : results) {
        all.insert(all.end(), r.batchNs.begin(), r.batchNs.end());
        done += r.done;
        errors += r.errors;
    }
    std::sort(all.begin(), all.end());
    auto pct = [&](double p) { return all.empty() ? 0.0 : all[std::min(all.size() - 1, static_cast<std::size_t>(p / 100.0 * static_cast<double>(all.size())))] / 1000.0; };
    double sum = 0;
    for (auto v : all) sum += v;
    const double avg = all.empty() ? 0 : sum / static_cast<double>(all.size()) / 1000.0;
    const double rps = static_cast<double>(done) / secs;

    if (o.csv) {
        std::printf("CSV,%s,%ld,%.4f,%.0f,%.1f,%.1f,%.1f,%.1f,%.1f,%ld\n", test.c_str(), done, secs, rps, avg, pct(50), pct(95), pct(99), all.empty() ? 0.0 : all.back() / 1000.0, errors);
    }
    std::printf("====== %s ======\n", test.c_str());
    std::printf("  %ld requests in %.2f s with %d clients, pipeline %d, %d-byte payload\n", done, secs, o.clients, o.pipeline, o.dataSize);
    std::printf("  throughput: %.0f requests/second\n", rps);
    std::printf("  latency per %s (us): avg %.1f  p50 %.1f  p95 %.1f  p99 %.1f  max %.1f\n", o.pipeline > 1 ? "batch" : "request", avg, pct(50),
                pct(95), pct(99), all.empty() ? 0.0 : all.back() / 1000.0);
    if (errors) std::printf("  WARNING: %ld error replies\n", errors);
    std::fflush(stdout);
}

}  // namespace

int main(int argc, char** argv) {
    Options o;
    auto need = [&](int& i) -> std::string {
        if (i + 1 >= argc) die(std::string(argv[i]) + " needs a value");
        return argv[++i];
    };
    for (int i = 1; i < argc; ++i) {
        const std::string a = argv[i];
        if (a == "--host") o.host = need(i);
        else if (a == "--port") o.port = std::atoi(need(i).c_str());
        else if (a == "-c") o.clients = std::atoi(need(i).c_str());
        else if (a == "-n") o.requests = std::atol(need(i).c_str());
        else if (a == "-P") o.pipeline = std::atoi(need(i).c_str());
        else if (a == "-d") o.dataSize = std::atoi(need(i).c_str());
        else if (a == "--keyspace") o.keyspace = std::atol(need(i).c_str());
        else if (a == "--csv") o.csv = true;
        else if (a == "-t") {
            o.tests.clear();
            std::string list = need(i);
            for (std::size_t p = 0; p <= list.size();) {
                const std::size_t c = list.find(',', p);
                o.tests.push_back(list.substr(p, c == std::string::npos ? std::string::npos : c - p));
                if (c == std::string::npos) break;
                p = c + 1;
            }
        } else if (a == "--help" || a == "-h") {
            std::puts("usage: rl-bench [--host H] [--port P] [-c clients] [-n requests] [-P pipeline] [-d bytes] [-t test,list] [--keyspace N] [--csv]");
            return 0;
        } else {
            die("unknown option " + a);
        }
    }
    if (o.clients < 1 || o.clients > 5000 || o.requests < 1 || o.pipeline < 1 || o.dataSize < 0 || o.keyspace < 1 || o.port < 1) die("invalid option value");
    for (const auto& t : o.tests) runTest(o, t);
    return 0;
}
