// Commands that act on the server rather than on the dataset: introspection, persistence control,
// replication control. They run inside the event loop like every other command.

#include <unistd.h>

#include <algorithm>
#include <cctype>
#include <cstring>

#include "rl/resp.hpp"
#include "rl/server.hpp"
#include "rl/util.hpp"

namespace rl {

namespace {

constexpr const char* kNotInt = "ERR value is not an integer or out of range";

void kv(std::string& o, const char* key, const std::string& value) {
    o += key;
    o += ':';
    o += value;
    o += "\r\n";
}
void kv(std::string& o, const char* key, std::uint64_t v) { kv(o, key, std::to_string(v)); }

std::string buildInfo(Server& s, const std::string& wanted) {
    const std::int64_t now = nowMs();
    std::vector<std::pair<std::string, std::string>> sections;
    auto section = [&](const char* name) -> std::string& {
        sections.emplace_back(name, std::string());
        return sections.back().second;
    };

    {
        std::string& o = section("server");
        kv(o, "redis_version", "1.0.0-lite");
        kv(o, "redis_mode", s.isReplica() ? "replica" : "standalone");
        kv(o, "process_id", static_cast<std::uint64_t>(::getpid()));
        kv(o, "tcp_port", static_cast<std::uint64_t>(s.boundPort));
        kv(o, "uptime_in_seconds", static_cast<std::uint64_t>((now - s.startMs) / 1000));
        kv(o, "io_multiplexing", s.poller ? s.poller->name() : "none");
    }
    {
        std::string& o = section("clients");
        kv(o, "connected_clients", s.connectedClients());
    }
    {
        std::string& o = section("stats");
        kv(o, "total_connections_received", s.stats.connections);
        kv(o, "total_commands_processed", s.stats.commands);
        kv(o, "expired_keys", s.db.expiredKeys());
        kv(o, "sync_full", s.stats.syncFull);
        kv(o, "sync_partial_ok", s.stats.syncPartialOk);
        kv(o, "sync_partial_err", s.stats.syncPartialErr);
    }
    {
        std::string& o = section("persistence");
        kv(o, "aof_enabled", s.aof.isOpen() ? "1" : "0");
        kv(o, "aof_fsync", s.cfg.appendonly ? fsyncName(s.cfg.appendfsync) : "n/a");
        kv(o, "aof_rewrite_in_progress", s.childKind == ChildKind::AofRewrite ? "1" : "0");
        kv(o, "rdb_changes_since_last_save", s.dirty);
        kv(o, "rdb_bgsave_in_progress", s.childKind == ChildKind::Snapshot ? "1" : "0");
        kv(o, "rdb_last_save_time", static_cast<std::uint64_t>(s.lastSaveMs / 1000));
        kv(o, "rdb_last_bgsave_status", s.lastBgSaveOk ? "ok" : "err");
    }
    {
        std::string& o = section("replication");
        if (s.isReplica()) {
            kv(o, "role", "slave");
            kv(o, "master_host", s.masterHost);
            kv(o, "master_port", static_cast<std::uint64_t>(s.masterPort));
            const bool up = s.masterLink && !s.masterLink->closing && s.masterLink->link == LinkState::Connected;
            kv(o, "master_link_status", up ? "up" : "down");
            kv(o, "master_last_io_seconds_ago", up ? std::to_string((now - s.masterLink->lastIoMs) / 1000) : std::string("-1"));
            kv(o, "master_sync_in_progress", s.masterLink && s.masterLink->link != LinkState::Connected ? "1" : "0");
            kv(o, "slave_repl_offset", s.replOffset);
            kv(o, "master_replid", s.replId);
        } else {
            kv(o, "role", "master");
            kv(o, "connected_slaves", static_cast<std::uint64_t>(s.replicas.size()));
            std::size_t i = 0;
            for (const Client* r : s.replicas) {
                o += "slave" + std::to_string(i++) + ":ip=" + r->ip + ",port=" + std::to_string(r->listeningPort) +
                     ",state=online,offset=" + std::to_string(r->ackOffset) + ",lag=" + std::to_string((now - r->lastAckMs) / 1000) + "\r\n";
            }
            kv(o, "master_replid", s.replId);
            kv(o, "master_repl_offset", s.backlog.offset());
            kv(o, "repl_backlog_size", static_cast<std::uint64_t>(s.backlog.capacity()));
            kv(o, "repl_backlog_histlen", static_cast<std::uint64_t>(s.backlog.historyBytes()));
        }
    }
    {
        std::string& o = section("keyspace");
        if (s.db.size() > 0) o += "db0:keys=" + std::to_string(s.db.size()) + ",expires=" + std::to_string(s.db.expiresCount()) + "\r\n";
    }

    const std::string w = wanted.empty() ? "default" : [&] {
        std::string l = wanted;
        for (char& ch : l) ch = static_cast<char>(std::tolower(static_cast<unsigned char>(ch)));
        return l;
    }();
    std::string out;
    for (const auto& [name, body] : sections) {
        if (w == "default" || w == "all" || w == "everything" || w == name) {
            if (!out.empty()) out += "\r\n";
            out += "# " + std::string(1, static_cast<char>(std::toupper(static_cast<unsigned char>(name[0])))) + name.substr(1) + "\r\n" + body;
        }
    }
    return out;
}

void cmdInfo(CmdContext& c) {
    if (c.argv.size() > 2) return addError(c.out, "ERR syntax error");
    addBulk(c.out, buildInfo(*c.server, c.argv.size() == 2 ? c.argv[1] : ""));
}

void cmdConfig(CmdContext& c) {
    if (upper(c.argv[1]) != "GET" || c.argv.size() != 3) return addError(c.out, "ERR only CONFIG GET <pattern> is supported");
    Server& s = *c.server;
    const std::pair<const char*, std::string> params[] = {
        {"save", ""},
        {"appendonly", s.cfg.appendonly ? "yes" : "no"},
        {"appendfsync", fsyncName(s.cfg.appendfsync)},
        {"dir", s.cfg.dir},
        {"port", std::to_string(s.boundPort)},
        {"bind", s.cfg.bind},
        {"dbfilename", s.cfg.dbfilename},
        {"appendfilename", s.cfg.appendfilename},
        {"maxclients", std::to_string(s.cfg.maxClients)},
        {"repl-backlog-size", std::to_string(s.cfg.replBacklogSize)},
        {"repl-timeout", std::to_string(s.cfg.replTimeoutMs)},
        {"proto-max-bulk-len", std::to_string(s.cfg.maxBulkLen)},
    };
    std::vector<const std::pair<const char*, std::string>*> hits;
    for (const auto& p : params)
        if (globMatch(c.argv[2], p.first)) hits.push_back(&p);
    addArrayHeader(c.out, hits.size() * 2);
    for (const auto* p : hits) {
        addBulk(c.out, p->first);
        addBulk(c.out, p->second);
    }
}

void cmdSave(CmdContext& c) {
    Server& s = *c.server;
    if (s.childPid != -1) return addError(c.out, "ERR Background save or AOF rewrite already in progress");
    try {
        s.saveSnapshotSync();
        addSimple(c.out, "OK");
    } catch (const Error& e) {
        addError(c.out, std::string("ERR ") + e.what());
    }
}

void cmdBgsave(CmdContext& c) {
    const std::string err = c.server->startBgSave();
    if (err.empty()) addSimple(c.out, "Background saving started");
    else addError(c.out, "ERR " + err);
}

void cmdBgrewriteaof(CmdContext& c) {
    const std::string err = c.server->startAofRewrite();
    if (err.empty()) addSimple(c.out, "Background append only file rewriting started");
    else addError(c.out, "ERR " + err);
}

void cmdLastsave(CmdContext& c) { addInt(c.out, c.server->lastSaveMs / 1000); }

void cmdShutdown(CmdContext& c) {
    bool save = false;
    if (c.argv.size() == 2) {
        const std::string o = upper(c.argv[1]);
        if (o == "SAVE") save = true;
        else if (o != "NOSAVE") return addError(c.out, "ERR syntax error");
    } else if (c.argv.size() > 2) {
        return addError(c.out, "ERR syntax error");
    }
    c.server->shutdownSave = save;
    c.server->requestStop();
    c.closeAfterReply = true;  // like Redis: no reply, the connection just closes
}

void cmdReplicaof(CmdContext& c) {
    Server& s = *c.server;
    if (upper(c.argv[1]) == "NO" && upper(c.argv[2]) == "ONE") {
        s.promoteToMaster();
        return addSimple(c.out, "OK");
    }
    std::int64_t port = 0;
    if (!parseInt64(c.argv[2], port)) return addError(c.out, kNotInt);
    if (port < 1 || port > 65535) return addError(c.out, "ERR invalid port");
    s.setReplicaOf(c.argv[1], static_cast<int>(port));
    addSimple(c.out, "OK");
}

void cmdWait(CmdContext& c) {
    Server& s = *c.server;
    if (s.isReplica()) return addError(c.out, "ERR WAIT cannot be used with replica instances");
    std::int64_t needed = 0, timeout = 0;
    if (!parseInt64(c.argv[1], needed) || !parseInt64(c.argv[2], timeout)) return addError(c.out, kNotInt);
    if (needed < 0 || timeout < 0) return addError(c.out, "ERR value is out of range, must be positive");
    const std::uint64_t target = c.client->writeOffset;  // the point reached by this client's own last write
    const std::int64_t acked = s.replicasAcked(target);
    if (acked >= needed) return addInt(c.out, acked);  // already satisfied (includes WAIT 0 ...)
    s.blockForWait(*c.client, static_cast<int>(std::min<std::int64_t>(needed, 1 << 30)), timeout);
    c.blocked = true;  // the reply is produced later
}

void cmdReplconf(CmdContext& c) {
    Server& s = *c.server;
    const std::string sub = upper(c.argv[1]);
    if (sub == "LISTENING-PORT") {
        std::int64_t p = 0;
        if (c.argv.size() != 3 || !parseInt64(c.argv[2], p) || p < 0 || p > 65535) return addError(c.out, kNotInt);
        if (c.client) c.client->listeningPort = static_cast<int>(p);
        return addSimple(c.out, "OK");
    }
    if (sub == "ACK") {  // replica -> master progress report: no reply
        std::int64_t off = 0;
        if (c.client && c.client->kind == ClientKind::Replica && c.argv.size() == 3 && parseInt64(c.argv[2], off) && off >= 0) {
            c.client->ackOffset = std::max(c.client->ackOffset, static_cast<std::uint64_t>(off));
            c.client->lastAckMs = nowMs();
            s.checkBlockedClients();
        }
        return;
    }
    if (sub == "GETACK") {  // master -> replica: report your offset now (no reply on this channel)
        if (c.fromMaster) s.sendAckToMaster();
        return;
    }
    addSimple(c.out, "OK");  // capa, ... : accepted and ignored
}

void cmdPsync(CmdContext& c) { c.server->handlePsync(c); }

void cmdDebug(CmdContext& c) {
    Server& s = *c.server;
    const std::string sub = upper(c.argv[1]);
    if (sub == "DROP-REPLICAS") {
        const std::vector<Client*> all = s.replicas;
        for (Client* r : all) s.closeClient(*r, "DEBUG DROP-REPLICAS");
        return addSimple(c.out, "OK");
    }
    if (sub == "DROP-MASTER-LINK") {
        if (s.masterLink) s.closeClient(*s.masterLink, "DEBUG DROP-MASTER-LINK");
        return addSimple(c.out, "OK");
    }
    if (sub == "SET-ACTIVE-EXPIRE" && c.argv.size() == 3) {
        s.cfg.activeExpire = c.argv[2] != "0";
        return addSimple(c.out, "OK");
    }
    addError(c.out, "ERR unknown DEBUG subcommand");
}

}  // namespace

void registerServerCommands(CommandTable& t) {
    const Command cmds[] = {
        {"info", cmdInfo, -1, 0},       {"config", cmdConfig, -2, 0},   {"save", cmdSave, 1, 0},
        {"bgsave", cmdBgsave, -1, 0},   {"bgrewriteaof", cmdBgrewriteaof, 1, 0}, {"lastsave", cmdLastsave, 1, 0},
        {"shutdown", cmdShutdown, -1, 0}, {"replicaof", cmdReplicaof, 3, 0}, {"slaveof", cmdReplicaof, 3, 0},
        {"wait", cmdWait, 3, 0},        {"replconf", cmdReplconf, -2, 0}, {"psync", cmdPsync, 3, 0},
        {"debug", cmdDebug, -2, 0},
    };
    for (const Command& c : cmds) t.add(c);
}

}  // namespace rl
