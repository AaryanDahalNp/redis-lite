#include <cstdlib>

#include "rl/server.hpp"

namespace rl {

std::string usageText() {
    return
        "redis-lite: an in-memory data store speaking the Redis protocol\n"
        "\n"
        "usage: redis-lite [options]\n"
        "  --port N                  TCP port (default 6379; 0 picks a free port and prints it)\n"
        "  --bind ADDR               IPv4 address to listen on (default 127.0.0.1)\n"
        "  --dir PATH                directory for the AOF and snapshot files (default .)\n"
        "  --appendonly yes|no       log every write to the AOF (default no)\n"
        "  --appendfsync always|everysec|no   AOF durability policy (default everysec)\n"
        "  --appendfilename NAME     default appendonly.aof\n"
        "  --dbfilename NAME         snapshot file name (default dump.rls)\n"
        "  --replicaof HOST PORT     start as a replica of another instance\n"
        "  --repl-backlog-size BYTES replication backlog size (default 1048576)\n"
        "  --repl-ping-period-ms N   master heartbeat interval (default 10000)\n"
        "  --repl-timeout-ms N       declare a peer dead after this much silence (default 60000)\n"
        "  --maxclients N            maximum simultaneous clients (default 10000)\n"
        "  --max-bulk-len BYTES      largest single argument accepted (default 536870912)\n"
        "  --client-output-limit BYTES   disconnect clients with more unsent output (default 67108864)\n"
        "  --cron-ms N               timer period in ms (default 100)\n"
        "  --active-expire yes|no    background expiry of unread keys (default yes)\n"
        "  --poller auto|kqueue|poll I/O notification backend (default auto)\n"
        "  --loglevel debug|info|warn|error\n"
        "  --help\n";
}

namespace {

std::int64_t intOpt(const std::string& opt, const std::string& text, std::int64_t lo, std::int64_t hi) {
    std::int64_t v = 0;
    if (!parseInt64(text, v)) throw Error(opt + " expects an integer, got '" + text + "'");
    if (v < lo || v > hi) throw Error(opt + " must be between " + std::to_string(lo) + " and " + std::to_string(hi));
    return v;
}

bool boolOpt(const std::string& opt, const std::string& text) {
    if (text == "yes") return true;
    if (text == "no") return false;
    throw Error(opt + " expects yes or no, got '" + text + "'");
}

}  // namespace

Config parseArgs(const std::vector<std::string>& args) {
    Config c;
    for (std::size_t i = 0; i < args.size(); ++i) {
        const std::string& a = args[i];
        auto value = [&]() -> const std::string& {
            if (i + 1 >= args.size()) throw Error(a + " needs a value");
            return args[++i];
        };
        if (a == "--port") c.port = static_cast<int>(intOpt(a, value(), 0, 65535));
        else if (a == "--bind") c.bind = value();
        else if (a == "--dir") c.dir = value();
        else if (a == "--appendonly") c.appendonly = boolOpt(a, value());
        else if (a == "--appendfsync") {
            const std::string& v = value();
            if (v == "always") c.appendfsync = AofFsync::Always;
            else if (v == "everysec") c.appendfsync = AofFsync::EverySec;
            else if (v == "no") c.appendfsync = AofFsync::No;
            else throw Error("--appendfsync expects always, everysec or no, got '" + v + "'");
        } else if (a == "--appendfilename") c.appendfilename = value();
        else if (a == "--dbfilename") c.dbfilename = value();
        else if (a == "--replicaof") {
            c.replicaHost = value();
            c.replicaPort = static_cast<int>(intOpt(a, value(), 1, 65535));
        } else if (a == "--repl-backlog-size") c.replBacklogSize = static_cast<std::size_t>(intOpt(a, value(), 1, std::int64_t{1} << 34));
        else if (a == "--repl-ping-period-ms") c.replPingPeriodMs = static_cast<int>(intOpt(a, value(), 10, 3600000));
        else if (a == "--repl-timeout-ms") c.replTimeoutMs = static_cast<int>(intOpt(a, value(), 1500, 3600000));  // must exceed the 1 s ACK period
        else if (a == "--maxclients") c.maxClients = static_cast<int>(intOpt(a, value(), 1, 1000000));
        else if (a == "--max-bulk-len") c.maxBulkLen = static_cast<std::size_t>(intOpt(a, value(), 1024, std::int64_t{1} << 31));
        else if (a == "--client-output-limit") c.clientOutputLimit = static_cast<std::size_t>(intOpt(a, value(), 1024, std::int64_t{1} << 34));
        else if (a == "--cron-ms") c.cronMs = static_cast<int>(intOpt(a, value(), 1, 10000));
        else if (a == "--active-expire") c.activeExpire = boolOpt(a, value());
        else if (a == "--poller") {
            c.poller = value();
            if (c.poller != "auto" && c.poller != "kqueue" && c.poller != "poll") throw Error("--poller expects auto, kqueue or poll");
        } else if (a == "--loglevel") {
            const std::string& v = value();
            if (v == "debug") c.logLevel = LogLevel::Debug;
            else if (v == "info") c.logLevel = LogLevel::Info;
            else if (v == "warn") c.logLevel = LogLevel::Warn;
            else if (v == "error") c.logLevel = LogLevel::Error;
            else throw Error("--loglevel expects debug, info, warn or error");
        } else {
            throw Error("unknown option '" + a + "' (try --help)");
        }
    }
    return c;
}

}  // namespace rl
