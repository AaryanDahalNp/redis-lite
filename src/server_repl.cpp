// Replication: one master, any number of read-only replicas, asynchronous by default.
//
// THE STREAM. Every command that changes data is also appended (in its deterministic form, see
// commands.hpp) to the master's replication stream, a byte sequence numbered from 0. Each replica
// applies the same commands in the same order, so it converges to the same dataset.
//
// THE HANDSHAKE (replica -> master):
//   PING                                 are you there?              -> +PONG
//   REPLCONF listening-port <port>       who am I?                   -> +OK
//   PSYNC <replid> <offset>              "I have your history <replid> up to byte <offset>; continue"
//        -> +CONTINUE <replid>           offset still in the backlog: just the missing bytes follow
//        -> +FULLRESYNC <replid> <off>   too far behind (or first contact): a snapshot of the dataset
//                                        as of byte <off> follows as "$<len>\r\n<bytes>", then the stream
// After the handshake the master streams commands; the replica sends REPLCONF ACK <offset> every
// second so the master knows how far it has got (needed for WAIT and for spotting dead replicas).
//
// FAILURE. If the link drops, the replica reconnects after a second and asks to continue from its
// offset. Because the master keeps the last N bytes in a ring buffer (ReplBacklog), a brief
// disconnection costs only the missing bytes. A long one forces a full snapshot.
//
// CONSISTENCY. Replication is ASYNCHRONOUS: the master acknowledges a write before any replica has
// it. If the master dies at that moment, the write is lost on failover. WAIT <n> <ms> lets a client
// block until n replicas have acknowledged everything it wrote so far (tunable durability).
// Replicas never expire keys themselves: they hide expired keys from reads, but wait for the
// master's explicit DEL, so they can never diverge because of clock differences.

#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstring>

#include "rl/server.hpp"
#include "rl/snapshot.hpp"

namespace rl {

namespace {

// Extracts one line (without its CR/LF) from the client's input buffer, if a whole line is there.
bool takeLine(Client& c, std::string& line) {
    const std::size_t nl = c.inbuf.find('\n', c.inPos);
    if (nl == std::string::npos) {
        if (c.inbuf.size() - c.inPos > 8192) throw Error("replication handshake line is too long");
        return false;
    }
    line.assign(c.inbuf, c.inPos, nl - c.inPos);
    if (!line.empty() && line.back() == '\r') line.pop_back();
    c.inPos = nl + 1;
    return true;
}

}  // namespace

// ---------------------------------------------------------------------------------------------
// Master side
// ---------------------------------------------------------------------------------------------

void Server::replicate(const std::string& enc) {
    backlog.append(enc.data(), enc.size());  // always: so a replica joining later can still resume
    if (replicas.empty()) return;
    const std::vector<Client*> snapshot = replicas;  // closeClient() edits `replicas`
    for (Client* r : snapshot) {
        if (r->closing) continue;
        r->outbuf += enc;
        scheduleFlush(*r);
        if (r->pendingOut() > cfg.replicaOutputLimit) closeClient(*r, "replica output buffer limit reached");
    }
}

void Server::handlePsync(CmdContext& ctx) {
    Client& c = *ctx.client;
    if (isReplica()) return addError(ctx.out, "ERR this instance is a replica; chained replication is not supported");
    if (c.kind != ClientKind::Normal) return addError(ctx.out, "ERR already a replica");
    std::int64_t off = 0;
    if (!parseInt64(ctx.argv[2], off)) return addError(ctx.out, "ERR value is not an integer or out of range");

    const bool partial = ctx.argv[1] == replId && off >= 0 && backlog.canServe(static_cast<std::uint64_t>(off));
    c.kind = ClientKind::Replica;
    c.lastAckMs = nowMs();
    replicas.push_back(&c);

    if (partial) {
        ctx.out += "+CONTINUE " + replId + "\r\n";
        ctx.out += backlog.readFrom(static_cast<std::uint64_t>(off));  // exactly the bytes it missed
        c.ackOffset = static_cast<std::uint64_t>(off);
        ++stats.syncPartialOk;
        logf(LogLevel::Info, "partial resync accepted for replica (port %d) from offset %lld, current offset %llu", c.listeningPort,
             static_cast<long long>(off), static_cast<unsigned long long>(backlog.offset()));
    } else {
        if (ctx.argv[1] != "?") ++stats.syncPartialErr;  // it asked to continue but we could not
        // The dataset is serialized right here, between two commands, so the snapshot corresponds
        // to exactly one stream offset. (A large dataset makes this a visible pause; real Redis
        // forks a child instead.) Everything propagated after this point queues behind it.
        const std::string snap = serializeSnapshot(db);
        ctx.out += "+FULLRESYNC " + replId + " " + toStr(static_cast<std::int64_t>(backlog.offset())) + "\r\n";
        ctx.out += "$" + toStr(static_cast<std::int64_t>(snap.size())) + "\r\n";
        ctx.out += snap;
        c.ackOffset = backlog.offset();
        ++stats.syncFull;
        logf(LogLevel::Info, "full resync started for replica (port %d): %zu keys, offset %llu", c.listeningPort, db.size(),
             static_cast<unsigned long long>(backlog.offset()));
    }
}

std::int64_t Server::replicasAcked(std::uint64_t target) const {
    std::int64_t n = 0;
    for (const Client* r : replicas)
        if (!r->closing && r->ackOffset >= target) ++n;
    return n;
}

void Server::blockForWait(Client& c, int needed, std::int64_t timeoutMs) {
    Blocked b;
    b.clientId = c.id;
    b.fd = c.fd;
    b.target = c.writeOffset;  // "everything THIS client has written so far" (not other clients' writes)
    b.needed = needed;
    b.deadlineMs = timeoutMs > 0 ? nowMs() + timeoutMs : 0;
    blockedWait.push_back(b);
    c.blocked = true;
    replicate(encodeCommand({"REPLCONF", "GETACK", "*"}));  // ask replicas to report their offset right now
}

void Server::checkBlockedClients() {
    if (blockedWait.empty()) return;
    const std::int64_t now = nowMs();
    std::vector<Blocked> still;
    std::vector<Client*> resume;
    for (const Blocked& b : blockedWait) {
        Client* c = clientById(b.clientId, b.fd);
        if (!c) continue;  // disconnected meanwhile
        const std::int64_t acked = replicasAcked(b.target);
        if (acked >= b.needed || (b.deadlineMs != 0 && now >= b.deadlineMs)) {
            addInt(c->outbuf, acked);
            c->blocked = false;
            resume.push_back(c);
        } else {
            still.push_back(b);
        }
    }
    blockedWait = std::move(still);
    for (Client* c : resume) {  // the client may have pipelined more commands behind WAIT
        scheduleFlush(*c);
        processInput(*c);
    }
}

void Server::failAllBlockedClients() {
    for (Blocked& b : blockedWait) b.deadlineMs = 1;  // 1 = long past: answer with whatever has been acknowledged
    checkBlockedClients();
}

// ---------------------------------------------------------------------------------------------
// Role changes
// ---------------------------------------------------------------------------------------------

void Server::setReplicaOf(const std::string& host, int port) {
    if (isReplica() && masterHost == host && masterPort == port) return;
    const std::vector<Client*> downstream = replicas;
    for (Client* r : downstream) closeClient(*r, "this instance is becoming a replica");
    failAllBlockedClients();
    if (masterLink) closeClient(*masterLink, "switching master");
    masterHost = host;
    masterPort = port;
    db.setReplicaMode(true);
    replId.clear();  // a different master has a different history: start from a full sync
    replOffset = 0;
    nextConnectAtMs = 0;
    logf(LogLevel::Info, "now a replica of %s:%d", host.c_str(), port);
}

void Server::promoteToMaster() {
    if (!isReplica()) return;
    if (masterLink) closeClient(*masterLink, "promoted to master");
    masterHost.clear();
    masterPort = 0;
    db.setReplicaMode(false);
    // A new history begins here: a fresh id means nobody can mistake it for the old master's stream.
    replId = randomHex(40);
    backlog.reset(replOffset);
    logf(LogLevel::Info, "promoted to master (replication id %s, offset %llu)", replId.c_str(), static_cast<unsigned long long>(replOffset));
}

// ---------------------------------------------------------------------------------------------
// Replica side: connection and handshake
// ---------------------------------------------------------------------------------------------

void Server::connectToMaster() {
    nextConnectAtMs = nowMs() + 1000;  // if anything below fails, retry in a second
    addrinfo hints{};
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    addrinfo* res = nullptr;
    const int rc = ::getaddrinfo(masterHost.c_str(), std::to_string(masterPort).c_str(), &hints, &res);
    if (rc != 0 || !res) {
        logf(LogLevel::Warn, "cannot resolve master %s: %s", masterHost.c_str(), ::gai_strerror(rc));
        return;
    }
    const int fd = ::socket(res->ai_family, res->ai_socktype, res->ai_protocol);
    if (fd < 0) {
        ::freeaddrinfo(res);
        logf(LogLevel::Warn, "socket failed: %s", std::strerror(errno));
        return;
    }
    const int flags = ::fcntl(fd, F_GETFL, 0);
    ::fcntl(fd, F_SETFL, flags | O_NONBLOCK);
    int one = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
    const int cr = ::connect(fd, res->ai_addr, res->ai_addrlen);
    const int err = errno;
    ::freeaddrinfo(res);
    if (cr != 0 && err != EINPROGRESS) {
        ::close(fd);
        logf(LogLevel::Warn, "cannot connect to master %s:%d: %s", masterHost.c_str(), masterPort, std::strerror(err));
        return;
    }
    Client& c = addClient(fd, ClientKind::MasterLink);
    c.link = LinkState::Connecting;
    c.linkSinceMs = nowMs();
    masterLink = &c;
    poller->set(fd, false, true);  // writability signals that the connect finished (or failed)
    c.regRead = false;
    c.regWrite = true;
    logf(LogLevel::Info, "connecting to master %s:%d", masterHost.c_str(), masterPort);
}

void Server::onMasterConnected(Client& c) {
    int soerr = 0;
    socklen_t len = sizeof soerr;
    ::getsockopt(c.fd, SOL_SOCKET, SO_ERROR, &soerr, &len);
    if (soerr != 0) return closeClient(c, std::strerror(soerr));
    c.link = LinkState::WaitPong;
    c.linkSinceMs = nowMs();
    c.lastIoMs = nowMs();
    c.outbuf += encodeCommand({"PING"});
    c.regWrite = false;  // force updateInterest to re-register with read interest
    c.regRead = false;
    updateInterest(c);
    scheduleFlush(c);
}

void Server::onMasterLinkData(Client& c) {
    try {
        bool more = true;
        while (more && !c.closing) {
            switch (c.link) {
                case LinkState::Connecting:
                    more = false;
                    break;

                case LinkState::WaitPong:
                case LinkState::WaitReplconf:
                case LinkState::WaitPsync:
                case LinkState::WaitBulkHeader: {
                    std::string line;
                    if (!takeLine(c, line)) {
                        more = false;
                        break;
                    }
                    if (c.link == LinkState::WaitPong) {
                        if (line != "+PONG") throw Error("unexpected reply to PING: " + line);
                        c.outbuf += encodeCommand({"REPLCONF", "listening-port", toStr(boundPort)});
                        c.link = LinkState::WaitReplconf;
                    } else if (c.link == LinkState::WaitReplconf) {
                        if (line.empty() || line[0] != '+') throw Error("unexpected reply to REPLCONF: " + line);
                        // Ask to continue where we left off (or, with no history yet, for a full sync).
                        c.outbuf += encodeCommand({"PSYNC", replId.empty() ? "?" : replId, replId.empty() ? "-1" : toStr(static_cast<std::int64_t>(replOffset))});
                        c.link = LinkState::WaitPsync;
                    } else if (c.link == LinkState::WaitPsync) {
                        if (line.rfind("+FULLRESYNC ", 0) == 0) {
                            const std::size_t sp = line.find(' ', 12);
                            std::int64_t off = 0;
                            if (sp == std::string::npos || !parseInt64(line.substr(sp + 1), off) || off < 0) throw Error("malformed FULLRESYNC: " + line);
                            c.pendingReplId = line.substr(12, sp - 12);
                            c.pendingOffset = static_cast<std::uint64_t>(off);
                            c.link = LinkState::WaitBulkHeader;
                        } else if (line.rfind("+CONTINUE", 0) == 0) {
                            if (line.size() > 10) replId = line.substr(10);
                            c.link = LinkState::Connected;
                            ++stats.syncPartialOk;
                            logf(LogLevel::Info, "partial resynchronization with master accepted (offset %llu)", static_cast<unsigned long long>(replOffset));
                            sendAckToMaster();
                        } else {
                            throw Error("master refused to synchronize: " + line);
                        }
                    } else {  // WaitBulkHeader: "$<len>"
                        std::int64_t n = 0;
                        if (line.size() < 2 || line[0] != '$' || !parseInt64(std::string_view(line).substr(1), n) || n < 0 || n > (std::int64_t{1} << 32))
                            throw Error("malformed snapshot header from master: " + line);
                        c.payloadLen = static_cast<std::size_t>(n);
                        c.link = LinkState::WaitBulkPayload;
                    }
                    scheduleFlush(c);
                    break;
                }

                case LinkState::WaitBulkPayload: {
                    if (c.inbuf.size() - c.inPos < c.payloadLen) {
                        more = false;
                        break;
                    }
                    // All-or-nothing: a damaged payload throws and leaves our current dataset untouched.
                    loadSnapshot(std::string_view(c.inbuf.data() + c.inPos, c.payloadLen), db);
                    killChild();  // any snapshot/rewrite in flight describes the dataset we just discarded
                    db.takeLazyExpired();
                    replId = c.pendingReplId;
                    replOffset = c.pendingOffset;
                    c.inPos += c.payloadLen;
                    if (aof.isOpen()) rewriteAofSync();  // our own log must describe the new dataset
                    c.link = LinkState::Connected;
                    ++stats.syncFull;
                    logf(LogLevel::Info, "full synchronization with master complete: %zu keys, offset %llu", db.size(),
                         static_cast<unsigned long long>(replOffset));
                    sendAckToMaster();
                    break;
                }

                case LinkState::Connected:
                    processMasterStream(c);
                    more = false;
                    break;
            }
        }
        if (!c.closing) {
            if (c.inPos >= c.inbuf.size()) {
                c.inbuf.clear();
                c.inPos = 0;
            } else if (c.inPos > 0) {
                c.inbuf.erase(0, c.inPos);
                c.inPos = 0;
            }
        }
    } catch (const Error& e) {
        logf(LogLevel::Error, "replication error: %s", e.what());
        closeClient(c, e.what());
    }
}

void Server::processMasterStream(Client& c) {
    while (!c.closing && c.inPos < c.inbuf.size()) {
        std::string_view view(c.inbuf.data() + c.inPos, c.inbuf.size() - c.inPos);
        Argv argv;
        const auto st = c.parser.parse(view, argv);
        c.inPos = c.inbuf.size() - view.size();
        if (st == RespParser::Status::NeedMore) break;
        if (st == RespParser::Status::Error) throw Error("protocol error in the replication stream: " + c.parser.error());
        executeCommand(c, argv);
        // The offset advances only AFTER the command ran, by the exact byte length of the command
        // as it appeared in the stream. (REPLCONF GETACK therefore reports the offset BEFORE itself.)
        replOffset += c.parser.commandBytes();
    }
}

void Server::onMasterLinkClosed() {
    masterLink = nullptr;
    nextConnectAtMs = nowMs() + 1000;
}

void Server::sendAckToMaster() {
    if (!masterLink || masterLink->closing || masterLink->link != LinkState::Connected) return;
    masterLink->outbuf += encodeCommand({"REPLCONF", "ACK", toStr(static_cast<std::int64_t>(replOffset))});
    scheduleFlush(*masterLink);
    lastAckSentMs = nowMs();
}

// ---------------------------------------------------------------------------------------------
// Periodic work
// ---------------------------------------------------------------------------------------------

void Server::replicationCron() {
    const std::int64_t now = nowMs();
    if (isReplica()) {
        if (!masterLink) {
            if (now >= nextConnectAtMs) connectToMaster();
        } else if (masterLink->link != LinkState::Connected) {
            if (now - masterLink->linkSinceMs > cfg.replTimeoutMs) closeClient(*masterLink, "handshake timed out");
        } else if (now - masterLink->lastIoMs > cfg.replTimeoutMs) {
            closeClient(*masterLink, "no data from master (timeout)");
        } else if (now - lastAckSentMs >= 1000) {
            sendAckToMaster();  // heartbeat + progress report
        }
        return;
    }
    if (replicas.empty()) return;
    if (now - lastPingMs >= cfg.replPingPeriodMs) {  // lets replicas tell "quiet master" from "dead master"
        lastPingMs = now;
        replicate(encodeCommand({"PING"}));
    }
    const std::vector<Client*> snapshot = replicas;
    for (Client* r : snapshot)
        if (!r->closing && now - r->lastAckMs > cfg.replTimeoutMs) closeClient(*r, "replica timed out");
}

}  // namespace rl
