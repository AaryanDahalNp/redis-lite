#pragma once
// The server: one thread, one event loop.
//
// All commands from all clients run one at a time on a single thread, exactly like Redis. That
// choice is deliberate: no locks on the data, every command is trivially atomic, and the order in
// which commands run is the order they are logged and replicated. The price is that one slow
// command (KEYS on a huge database) stalls everyone, and a single core is the ceiling. For an
// in-memory store the bottleneck is usually the network, not the CPU.
//
// Loop, one iteration:
//   1. poller.wait()         sleep until some socket is ready (or the next timer is due)
//   2. dispatch events       accept connections; read request bytes; parse; execute; buffer replies
//   3. serverCron()          timers: expire keys, reap child processes, replication housekeeping
//   4. beforeSleep()         flush the AOF, THEN write buffered replies to sockets
// Step 4's order is what makes "appendfsync always" meaningful: a reply is only sent after the
// command it acknowledges is in the log.
//
// Long jobs that would stall the loop (writing a snapshot, rewriting the AOF) run in a forked child
// process, which sees a frozen copy of memory thanks to the operating system's copy-on-write.

#include <sys/types.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "rl/aof.hpp"
#include "rl/backlog.hpp"
#include "rl/commands.hpp"
#include "rl/poller.hpp"
#include "rl/resp.hpp"
#include "rl/store.hpp"
#include "rl/util.hpp"

namespace rl {

struct Config {
    std::string bind = "127.0.0.1";
    int port = 6379;  // 0 = pick a free port (printed on startup)
    std::string dir = ".";
    bool appendonly = false;
    AofFsync appendfsync = AofFsync::EverySec;
    std::string appendfilename = "appendonly.aof";
    std::string dbfilename = "dump.rls";
    std::string replicaHost;  // non-empty: start as a replica of replicaHost:replicaPort
    int replicaPort = 0;
    std::size_t replBacklogSize = std::size_t{1} << 20;
    int replPingPeriodMs = 10000;  // master -> replica heartbeat
    int replTimeoutMs = 60000;     // declare the peer dead after this much silence
    int maxClients = 10000;
    std::size_t maxBulkLen = std::size_t{512} << 20;
    std::size_t clientOutputLimit = std::size_t{64} << 20;   // disconnect a client that lets this much pile up
    std::size_t replicaOutputLimit = std::size_t{256} << 20;
    int cronMs = 100;
    bool activeExpire = true;
    std::string poller = "auto";
    LogLevel logLevel = LogLevel::Info;
};

// Parses command-line options (see usageText()). Throws rl::Error on bad input.
Config parseArgs(const std::vector<std::string>& args);
std::string usageText();

enum class ClientKind {
    Normal,
    Replica,     // a replica connected to us (we are its master)
    MasterLink,  // our own connection to our master (we are the replica)
};

// Replica-side handshake with the master (a non-blocking state machine).
enum class LinkState { Connecting, WaitPong, WaitReplconf, WaitPsync, WaitBulkHeader, WaitBulkPayload, Connected };

struct Client {
    Client(std::uint64_t id_, int fd_, ClientKind kind_, std::size_t maxBulk) : id(id_), fd(fd_), kind(kind_), parser(maxBulk) {}

    std::uint64_t id;
    int fd;
    ClientKind kind;
    std::string inbuf;
    std::size_t inPos = 0;  // bytes of inbuf already consumed
    RespParser parser;
    std::string outbuf;
    std::size_t outPos = 0;  // bytes of outbuf already written
    bool closing = false;
    bool closeAfterWrite = false;
    bool blocked = false;     // parked by WAIT: its further commands wait
    bool readPaused = false;  // backpressure: too many unsent replies, stop reading requests
    bool pendingFlush = false;
    bool regRead = false, regWrite = false;  // what we told the poller
    std::int64_t lastIoMs = 0;
    std::string ip;  // peer address, for INFO
    std::uint64_t writeOffset = 0;  // replication offset right after this client's most recent write (what WAIT waits for)

    // kind == Replica
    std::uint64_t ackOffset = 0;
    std::int64_t lastAckMs = 0;
    int listeningPort = 0;

    // kind == MasterLink
    LinkState link = LinkState::Connecting;
    std::int64_t linkSinceMs = 0;
    std::string pendingReplId;
    std::uint64_t pendingOffset = 0;
    std::size_t payloadLen = 0;

    std::size_t pendingOut() const noexcept { return outbuf.size() - outPos; }
};

enum class ChildKind { None, Snapshot, AofRewrite };

struct Stats {
    std::uint64_t commands = 0;
    std::uint64_t connections = 0;
    std::uint64_t syncFull = 0;
    std::uint64_t syncPartialOk = 0;
    std::uint64_t syncPartialErr = 0;
};

// Everything is public: command handlers need to reach into the server, and splitting the class
// across files (core, persistence, replication, commands) is simpler than a web of friends.
class Server {
public:
    explicit Server(Config cfg);
    ~Server();
    Server(const Server&) = delete;
    Server& operator=(const Server&) = delete;

    // Loads data from disk, opens the listening socket. Throws rl::Error (refusing to start is
    // better than serving an empty database because a file was damaged).
    void setup();
    void run();  // until stop is requested; then shuts down cleanly
    int port() const noexcept { return boundPort; }
    void requestStop() noexcept { stopFlag = true; }
    static void signalStop() noexcept;  // async-signal-safe: for SIGINT/SIGTERM handlers
    bool stopRequested() const noexcept;

    // ---------------- core (server.cpp) ----------------
    void createListener();
    void acceptClients();
    Client& addClient(int fd, ClientKind kind);
    void dispatch(const PollEvent& ev);
    void handleReadable(Client& c);
    void processInput(Client& c);
    void executeCommand(Client& c, Argv& argv);
    void flushClient(Client& c);
    void updateInterest(Client& c);
    void scheduleFlush(Client& c);
    void closeClient(Client& c, const char* reason);
    void freeClosedClients();
    Client* clientById(std::uint64_t id, int fd);
    void propagate(const std::vector<Argv>& cmds);
    void beforeSleep();
    void serverCron();
    std::size_t connectedClients() const;

    // ---------------- persistence (server_persist.cpp) ----------------
    std::string aofPath() const;
    std::string snapshotPath() const;
    void loadDataFromDisk();
    void replayAofCommand(Argv& argv);
    void saveSnapshotSync();
    std::string startBgSave();       // returns "" on success, else an error message
    std::string startAofRewrite();   // same
    void rewriteAofSync();
    void reapChild();
    void finishAofRewrite();
    void killChild();
    void closeInheritedFds();
    void shutdownPersist();

    // ---------------- replication (server_repl.cpp) ----------------
    bool isReplica() const noexcept { return !masterHost.empty(); }
    std::uint64_t replicationOffset() const noexcept { return isReplica() ? replOffset : backlog.offset(); }
    void replicate(const std::string& encoded);
    void handlePsync(CmdContext& ctx);
    void setReplicaOf(const std::string& host, int port);
    void promoteToMaster();
    void connectToMaster();
    void onMasterConnected(Client& c);
    void onMasterLinkData(Client& c);
    void processMasterStream(Client& c);
    void onMasterLinkClosed();
    void sendAckToMaster();
    void replicationCron();
    std::int64_t replicasAcked(std::uint64_t target) const;
    void blockForWait(Client& c, int needed, std::int64_t timeoutMs);
    void checkBlockedClients();
    void failAllBlockedClients();

    // ---------------- state ----------------
    Config cfg;
    Database db;
    std::unique_ptr<Poller> poller;
    int listenFd = -1;
    int boundPort = 0;
    std::unordered_map<int, std::unique_ptr<Client>> clients;  // by fd
    std::vector<int> closeQueue;    // fds closed at the end of the iteration (so fd numbers are not reused mid-batch)
    std::vector<int> pendingWrite;  // clients with replies waiting to be written
    std::uint64_t nextClientId = 1;
    std::string scratchReply;       // replies to the master are discarded here
    std::int64_t nextCronMs = 0;
    std::int64_t startMs = 0;
    bool stopFlag = false;
    bool shutdownSave = false;
    Stats stats;

    // persistence
    AofWriter aof;
    std::uint64_t dirty = 0;  // changes since the last snapshot
    std::int64_t lastSaveMs = 0;
    bool lastBgSaveOk = true;
    pid_t childPid = -1;
    ChildKind childKind = ChildKind::None;
    std::uint64_t childDirtyAtFork = 0;
    std::string rewriteBuf;  // commands executed since an AOF rewrite began (appended to the new file)

    // replication
    std::string replId;            // master: its own id; replica: the id of the history it follows
    std::string masterHost;
    int masterPort = 0;
    ReplBacklog backlog;
    std::uint64_t replOffset = 0;  // replica: bytes of the master's stream applied so far
    Client* masterLink = nullptr;
    std::int64_t nextConnectAtMs = 0;
    std::int64_t lastAckSentMs = 0;
    std::int64_t lastPingMs = 0;
    std::vector<Client*> replicas;  // online replicas (master side)
    struct Blocked {
        std::uint64_t clientId;
        int fd;
        std::uint64_t target;
        int needed;
        std::int64_t deadlineMs;  // 0 = wait forever
    };
    std::vector<Blocked> blockedWait;
};

}  // namespace rl
