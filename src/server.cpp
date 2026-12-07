#include "rl/server.hpp"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <filesystem>

namespace rl {

namespace {

std::atomic<bool> g_stop{false};

constexpr std::size_t kReadChunk = 64 * 1024;
constexpr std::size_t kPauseOutput = std::size_t{1} << 20;    // stop executing a client's pipeline above this much unsent output
constexpr std::size_t kResumeOutput = std::size_t{256} << 10;
constexpr std::size_t kMaxBlockedInput = std::size_t{1} << 20;

void setNonBlocking(int fd) {
    const int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags < 0 || ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0)
        throw Error(std::string("fcntl(O_NONBLOCK) failed: ") + std::strerror(errno));
}

void setNoDelay(int fd) {
    // Disable Nagle's algorithm: send small replies immediately instead of waiting to batch them.
    int one = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
}

}  // namespace

void Server::signalStop() noexcept { g_stop.store(true); }
bool Server::stopRequested() const noexcept { return stopFlag || g_stop.load(); }

Server::Server(Config c) : cfg(std::move(c)), backlog(cfg.replBacklogSize) {}

Server::~Server() {
    killChild();
    for (auto& [fd, c] : clients) ::close(fd);
    clients.clear();
    if (listenFd >= 0) ::close(listenFd);
}

// ---------------------------------------------------------------------------------------------
// Startup and the main loop
// ---------------------------------------------------------------------------------------------

void Server::setup() {
    setLogLevel(cfg.logLevel);
    std::error_code ec;
    std::filesystem::create_directories(cfg.dir, ec);
    if (!std::filesystem::is_directory(cfg.dir)) throw Error(cfg.dir + ": data directory is not usable");

    poller = Poller::create(cfg.poller.c_str());
    startMs = nowMs();
    replId = randomHex(40);
    backlog.reset(0);

    loadDataFromDisk();
    if (cfg.appendonly) aof.open(aofPath(), cfg.appendfsync);
    createListener();

    if (!cfg.replicaHost.empty()) {
        masterHost = cfg.replicaHost;
        masterPort = cfg.replicaPort;
        db.setReplicaMode(true);
        replId.clear();  // we follow the master's history, not our own
        nextConnectAtMs = 0;
    }
    logf(LogLevel::Info, "redis-lite ready: port %d, io=%s, appendonly=%s, role=%s, keys=%zu", boundPort, poller->name(),
         cfg.appendonly ? fsyncName(cfg.appendfsync) : "no", isReplica() ? "replica" : "master", db.size());
}

void Server::createListener() {
    listenFd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listenFd < 0) throw Error(std::string("socket failed: ") + std::strerror(errno));
    int one = 1;
    ::setsockopt(listenFd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);  // allow quick restarts

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<std::uint16_t>(cfg.port));
    const std::string host = cfg.bind == "localhost" ? "127.0.0.1" : cfg.bind;
    if (::inet_pton(AF_INET, host.c_str(), &addr.sin_addr) != 1) throw Error("cannot parse bind address '" + cfg.bind + "' (IPv4 only)");
    if (::bind(listenFd, reinterpret_cast<sockaddr*>(&addr), sizeof addr) != 0)
        throw Error("cannot bind " + cfg.bind + ":" + std::to_string(cfg.port) + ": " + std::strerror(errno));
    if (::listen(listenFd, 511) != 0) throw Error(std::string("listen failed: ") + std::strerror(errno));
    setNonBlocking(listenFd);

    socklen_t len = sizeof addr;
    ::getsockname(listenFd, reinterpret_cast<sockaddr*>(&addr), &len);
    boundPort = ntohs(addr.sin_port);
    poller->set(listenFd, true, false);
}

void Server::run() {
    std::vector<PollEvent> events;
    nextCronMs = nowMs() + cfg.cronMs;
    while (!stopRequested()) {
        const std::int64_t now = nowMs();
        const int timeout = static_cast<int>(std::max<std::int64_t>(0, nextCronMs - now));
        poller->wait(timeout, events);
        for (const PollEvent& ev : events) dispatch(ev);
        const std::int64_t after = nowMs();
        if (after >= nextCronMs) {
            serverCron();
            nextCronMs = after + cfg.cronMs;
        }
        beforeSleep();
        freeClosedClients();
    }
    logf(LogLevel::Info, "shutting down");
    beforeSleep();  // make sure everything executed so far is in the log
    shutdownPersist();
}

void Server::dispatch(const PollEvent& ev) {
    if (ev.fd == listenFd) {
        if (ev.readable) acceptClients();
        return;
    }
    auto it = clients.find(ev.fd);
    if (it == clients.end()) return;
    Client& c = *it->second;
    if (c.closing) return;
    if (c.kind == ClientKind::MasterLink && c.link == LinkState::Connecting) {
        if (ev.writable || ev.error) onMasterConnected(c);
        return;
    }
    if (ev.readable) handleReadable(c);
    if (!c.closing && ev.writable) flushClient(c);
}

// ---------------------------------------------------------------------------------------------
// Connections
// ---------------------------------------------------------------------------------------------

void Server::acceptClients() {
    for (int i = 0; i < 256; ++i) {  // bounded, so a connection flood cannot starve everyone else
        sockaddr_in peer{};
        socklen_t peerLen = sizeof peer;
        const int fd = ::accept(listenFd, reinterpret_cast<sockaddr*>(&peer), &peerLen);
        if (fd < 0) {
            if (errno == EINTR) continue;
            if (errno != EAGAIN && errno != EWOULDBLOCK) logf(LogLevel::Warn, "accept failed: %s", std::strerror(errno));
            return;
        }
        try {
            setNonBlocking(fd);
        } catch (const Error& e) {
            logf(LogLevel::Warn, "%s", e.what());
            ::close(fd);
            continue;
        }
        setNoDelay(fd);
        ++stats.connections;
        if (static_cast<int>(clients.size()) >= cfg.maxClients) {
            static const char msg[] = "-ERR max number of clients reached\r\n";
            [[maybe_unused]] const ssize_t n = ::write(fd, msg, sizeof msg - 1);
            ::close(fd);
            continue;
        }
        Client& c = addClient(fd, ClientKind::Normal);
        char ipbuf[INET_ADDRSTRLEN] = {0};
        if (::inet_ntop(AF_INET, &peer.sin_addr, ipbuf, sizeof ipbuf)) c.ip = ipbuf;
        poller->set(c.fd, true, false);  // start listening for its first request
        c.regRead = true;
    }
}

Client& Server::addClient(int fd, ClientKind kind) {
    auto c = std::make_unique<Client>(nextClientId++, fd, kind, cfg.maxBulkLen);
    c->lastIoMs = nowMs();
    Client& ref = *c;
    clients[fd] = std::move(c);
    return ref;
}

void Server::handleReadable(Client& c) {
    char buf[kReadChunk];
    const ssize_t n = ::read(c.fd, buf, sizeof buf);
    if (n > 0) {
        c.lastIoMs = nowMs();
        c.inbuf.append(buf, static_cast<std::size_t>(n));
        if (c.kind == ClientKind::MasterLink) onMasterLinkData(c);
        else processInput(c);
    } else if (n == 0) {
        closeClient(c, "connection closed by peer");
    } else if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
        closeClient(c, std::strerror(errno));
    }
}

void Server::updateInterest(Client& c) {
    if (c.closing) return;
    const bool wantRead = !c.readPaused && !(c.blocked && c.inbuf.size() > kMaxBlockedInput);
    const bool wantWrite = c.pendingOut() > 0;
    if (wantRead != c.regRead || wantWrite != c.regWrite) {
        poller->set(c.fd, wantRead, wantWrite);
        c.regRead = wantRead;
        c.regWrite = wantWrite;
    }
}

void Server::scheduleFlush(Client& c) {
    if (c.pendingFlush || c.closing) return;
    c.pendingFlush = true;
    pendingWrite.push_back(c.fd);
}

void Server::flushClient(Client& c) {
    c.pendingFlush = false;
    while (c.pendingOut() > 0) {
        const ssize_t n = ::write(c.fd, c.outbuf.data() + c.outPos, c.pendingOut());
        if (n > 0) {
            c.outPos += static_cast<std::size_t>(n);
            continue;
        }
        if (n < 0 && errno == EINTR) continue;
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) break;  // socket buffer full: wait for writability
        closeClient(c, n < 0 ? std::strerror(errno) : "write returned 0");
        return;
    }
    if (c.pendingOut() == 0) {
        c.outbuf.clear();
        c.outPos = 0;
        if (c.closeAfterWrite) {
            closeClient(c, "closing after reply");
            return;
        }
    } else if (c.outPos >= (std::size_t{1} << 20) && c.outPos * 2 > c.outbuf.size()) {
        c.outbuf.erase(0, c.outPos);  // drop the already-sent prefix so a slow reader cannot make us hold it forever
        c.outPos = 0;
    }
    if (c.kind != ClientKind::Replica && c.kind != ClientKind::MasterLink && c.pendingOut() > cfg.clientOutputLimit) {
        closeClient(c, "output buffer limit reached");
        return;
    }
    updateInterest(c);
    if (c.readPaused && c.pendingOut() < kResumeOutput) {  // backpressure released: continue the pipeline
        c.readPaused = false;
        processInput(c);
        if (!c.closing && c.pendingOut() > 0) scheduleFlush(c);
    }
}

void Server::closeClient(Client& c, const char* reason) {
    if (c.closing) return;
    c.closing = true;
    logf(LogLevel::Debug, "closing client %llu (fd %d): %s", static_cast<unsigned long long>(c.id), c.fd, reason);
    poller->remove(c.fd);
    if (c.kind == ClientKind::Replica) {
        replicas.erase(std::remove(replicas.begin(), replicas.end(), &c), replicas.end());
        logf(LogLevel::Info, "replica %d disconnected (%s)", c.listeningPort, reason);
    } else if (c.kind == ClientKind::MasterLink) {
        logf(LogLevel::Warn, "connection with master lost (%s)", reason);
        onMasterLinkClosed();
    }
    blockedWait.erase(std::remove_if(blockedWait.begin(), blockedWait.end(), [&](const Blocked& b) { return b.clientId == c.id; }),
                      blockedWait.end());
    closeQueue.push_back(c.fd);  // the fd itself stays open until the iteration ends: no reuse mid-batch
}

void Server::freeClosedClients() {
    for (int fd : closeQueue) {
        auto it = clients.find(fd);
        if (it == clients.end()) continue;
        ::close(fd);
        clients.erase(it);
    }
    closeQueue.clear();
}

Client* Server::clientById(std::uint64_t id, int fd) {
    auto it = clients.find(fd);
    if (it == clients.end() || it->second->id != id || it->second->closing) return nullptr;
    return it->second.get();
}

std::size_t Server::connectedClients() const {
    std::size_t n = 0;
    for (const auto& [fd, c] : clients)
        if (c->kind == ClientKind::Normal && !c->closing) ++n;
    return n;
}

// ---------------------------------------------------------------------------------------------
// Requests
// ---------------------------------------------------------------------------------------------

void Server::processInput(Client& c) {
    while (!c.closing && !c.closeAfterWrite && !c.blocked && c.inPos < c.inbuf.size()) {
        if (c.pendingOut() > kPauseOutput) {  // the client is not reading its replies: stop producing more
            c.readPaused = true;
            break;
        }
        std::string_view view(c.inbuf.data() + c.inPos, c.inbuf.size() - c.inPos);
        Argv argv;
        const auto st = c.parser.parse(view, argv);
        c.inPos = c.inbuf.size() - view.size();
        if (st == RespParser::Status::NeedMore) break;
        if (st == RespParser::Status::Error) {
            addError(c.outbuf, "ERR Protocol error: " + c.parser.error());
            c.closeAfterWrite = true;
            scheduleFlush(c);
            break;
        }
        executeCommand(c, argv);
    }
    if (c.inPos >= c.inbuf.size()) {
        c.inbuf.clear();
        c.inPos = 0;
    } else if (c.inPos > 0) {
        c.inbuf.erase(0, c.inPos);
        c.inPos = 0;
    }
    if (!c.closing) updateInterest(c);
}

void Server::executeCommand(Client& c, Argv& argv) {
    ++stats.commands;
    const bool fromMaster = c.kind == ClientKind::MasterLink;
    std::string& out = fromMaster ? scratchReply : c.outbuf;
    if (fromMaster) scratchReply.clear();

    const Command* cmd = resolveCommand(argv, out);
    if (!cmd) {
        if (fromMaster) logf(LogLevel::Warn, "master sent an unknown or malformed command: %s", argv[0].c_str());
    } else if ((cmd->flags & kWrite) && isReplica() && !fromMaster) {
        addError(out, "READONLY You can't write against a read only replica.");
    } else {
        CmdContext ctx(db, argv, out);
        ctx.server = this;
        ctx.client = &c;
        ctx.fromMaster = fromMaster;
        if (fromMaster) db.setIgnoreExpiry(true);  // the master decides what has expired, not our clock
        cmd->fn(ctx);
        if (fromMaster) db.setIgnoreExpiry(false);
        dirty += static_cast<std::uint64_t>(ctx.dirty);
        const auto prop = collectPropagation(*cmd, ctx);
        if (!prop.empty()) {
            propagate(prop);
            if (!isReplica()) c.writeOffset = backlog.offset();  // WAIT will wait for replicas to reach exactly this point
        }
        if (ctx.closeAfterReply) c.closeAfterWrite = true;
    }
    if (!fromMaster && (c.pendingOut() > 0 || c.closeAfterWrite)) scheduleFlush(c);
}

void Server::propagate(const std::vector<Argv>& cmds) {
    for (const Argv& a : cmds) {
        const std::string enc = encodeCommand(a);
        if (aof.isOpen()) aof.append(enc);
        if (childKind == ChildKind::AofRewrite) rewriteBuf += enc;
        if (!isReplica()) replicate(enc);
    }
}

// ---------------------------------------------------------------------------------------------
// Per-iteration housekeeping
// ---------------------------------------------------------------------------------------------

void Server::beforeSleep() {
    for (int round = 0; round < 64; ++round) {
        if (aof.isOpen()) {
            aof.flush();              // 1. commands reach the log (and the disk, under appendfsync always)...
            aof.maybeSync(nowMs());
        }
        if (pendingWrite.empty()) break;
        std::vector<int> fds;
        fds.swap(pendingWrite);
        for (int fd : fds) {          // 2. ...and only then do clients hear about them.
            auto it = clients.find(fd);
            if (it == clients.end()) continue;
            Client& c = *it->second;
            c.pendingFlush = false;
            if (!c.closing) flushClient(c);
        }
    }
}

void Server::serverCron() {
    const std::int64_t now = nowMs();

    // Active expiry: delete keys nobody is reading, in bounded slices so the loop never stalls.
    if (cfg.activeExpire && !isReplica()) {
        std::vector<std::string> expired;
        for (int pass = 0; pass < 8; ++pass) {
            const std::size_t n = db.activeExpire(1000, &expired);
            if (n < 1000 || nowMs() - now > 2) break;
        }
        if (!expired.empty()) {
            std::vector<Argv> dels;
            dels.reserve(expired.size());
            for (auto& k : expired) dels.push_back(Argv{"DEL", std::move(k)});  // replicas never expire on their own
            dirty += dels.size();
            propagate(dels);
        }
    }

    reapChild();
    replicationCron();
    checkBlockedClients();
}

}  // namespace rl
