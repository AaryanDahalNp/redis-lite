// Persistence: loading at startup, snapshots, AOF rewrite, and the forked child processes.
//
// Why fork? Writing a snapshot of a 10 GB dataset takes many seconds; doing it on the event-loop
// thread would freeze every client. fork() creates a child process whose memory is, as far as the
// child can tell, a frozen copy of the parent's at that instant. The OS achieves this without copying:
// parent and child share the same physical pages, marked read-only; the first time either WRITES to a
// page, the OS silently gives it a private copy ("copy-on-write"). So the child can write out a
// perfectly consistent snapshot at leisure while the parent keeps serving requests, and memory only
// grows in proportion to how much data the parent changes meanwhile.

#include <fcntl.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <csignal>
#include <cstdio>
#include <cstring>

#include "rl/server.hpp"
#include "rl/snapshot.hpp"

namespace rl {

std::string Server::aofPath() const { return joinPath(cfg.dir, cfg.appendfilename); }
std::string Server::snapshotPath() const { return joinPath(cfg.dir, cfg.dbfilename); }

// ---------------------------------------------------------------------------------------------
// Startup
// ---------------------------------------------------------------------------------------------

void Server::replayAofCommand(Argv& argv) {
    std::string out;
    const Command* cmd = resolveCommand(argv, out);
    if (!cmd) throw Error(aofPath() + ": the AOF contains an invalid command: " + out);
    CmdContext ctx(db, argv, out);
    ctx.server = this;
    ctx.loading = true;
    cmd->fn(ctx);
    if (!out.empty() && out[0] == '-') throw Error(aofPath() + ": a logged command failed on replay (" + argv[0] + "): " + out);
}

void Server::loadDataFromDisk() {
    bool needBaseAof = false;
    // While loading, no key may expire: a deadline that passed during downtime must not delete a key
    // that later logged commands still refer to. (Normal expiry resumes right after the load.)
    db.setIgnoreExpiry(true);
    try {
        if (cfg.appendonly && fileExists(aofPath()) && fileSize(aofPath()) > 0) {
            const std::int64_t t0 = nowMs();
            const AofLoadResult r = loadAof(aofPath(), [&](Argv&& a) { replayAofCommand(a); });
            if (r.truncatedTail) {
                // The process died while appending the last command. Everything before it is intact:
                // cut the torn tail off so new commands are not appended after garbage.
                logf(LogLevel::Warn, "AOF ends with an incomplete command (crash while writing?): truncating to %llu bytes",
                     static_cast<unsigned long long>(r.validBytes));
                if (::truncate(aofPath().c_str(), static_cast<off_t>(r.validBytes)) != 0)
                    throw Error(aofPath() + ": cannot truncate: " + std::strerror(errno));
            }
            logf(LogLevel::Info, "loaded %llu commands from the AOF in %lld ms", static_cast<unsigned long long>(r.commands),
                 static_cast<long long>(nowMs() - t0));
        } else if (fileExists(snapshotPath())) {
            const std::int64_t t0 = nowMs();
            loadSnapshot(readFile(snapshotPath()), db);
            logf(LogLevel::Info, "loaded %zu keys from the snapshot in %lld ms", db.size(), static_cast<long long>(nowMs() - t0));
            if (cfg.appendonly) needBaseAof = true;  // the (empty/new) AOF must start from this data, or a restart would lose it
        }
    } catch (...) {
        db.setIgnoreExpiry(false);
        throw;
    }
    db.setIgnoreExpiry(false);
    db.takeLazyExpired();
    if (needBaseAof) rewriteAofSync();
}

// ---------------------------------------------------------------------------------------------
// Snapshots
// ---------------------------------------------------------------------------------------------

void Server::saveSnapshotSync() {
    writeSnapshotFile(db, snapshotPath());
    dirty = 0;
    lastSaveMs = nowMs();
}

void Server::closeInheritedFds() {
    // A forked child inherits every open socket. If it kept them, a client we close would not see
    // end-of-file until the child exits, because the child still holds the connection open.
    for (const auto& [fd, c] : clients) ::close(fd);
    if (listenFd >= 0) ::close(listenFd);
}

std::string Server::startBgSave() {
    if (childPid != -1) return "Background save or AOF rewrite already in progress";
    childDirtyAtFork = dirty;
    const pid_t pid = ::fork();
    if (pid < 0) return std::string("fork failed: ") + std::strerror(errno);
    if (pid == 0) {  // ---- child: sees a frozen copy of the dataset ----
        closeInheritedFds();
        int code = 0;
        try {
            writeSnapshotFile(db, snapshotPath());
        } catch (const std::exception& e) {
            std::fprintf(stderr, "background save failed: %s\n", e.what());
            code = 1;
        }
        ::_exit(code);  // _exit: skip destructors/atexit handlers that belong to the parent
    }
    childPid = pid;
    childKind = ChildKind::Snapshot;
    logf(LogLevel::Info, "background saving started (pid %d)", static_cast<int>(pid));
    return "";
}

// ---------------------------------------------------------------------------------------------
// AOF rewrite
// ---------------------------------------------------------------------------------------------
//
// The log only grows, so periodically we replace it with the shortest log that rebuilds the CURRENT
// data (1000 INCRs of a counter become one SET). The child writes that from its frozen copy, but the
// parent keeps taking writes meanwhile. So from the moment of the fork the parent ALSO collects every
// command into rewriteBuf. When the child finishes, the new file = child's rebuild + rewriteBuf, which
// is exactly "state at fork time" followed by "everything since", and it atomically replaces the old log.

std::string Server::startAofRewrite() {
    if (!aof.isOpen()) return "append only mode is not enabled (start with --appendonly yes)";
    if (childPid != -1) return "Background save or AOF rewrite already in progress";
    aof.flush();
    rewriteBuf.clear();
    const std::string tmp = aofPath() + ".rewrite.tmp";
    const pid_t pid = ::fork();
    if (pid < 0) return std::string("fork failed: ") + std::strerror(errno);
    if (pid == 0) {
        closeInheritedFds();
        int code = 0;
        try {
            writeAofRewriteFile(db, tmp);
        } catch (const std::exception& e) {
            std::fprintf(stderr, "AOF rewrite failed: %s\n", e.what());
            code = 1;
        }
        ::_exit(code);
    }
    childPid = pid;
    childKind = ChildKind::AofRewrite;
    logf(LogLevel::Info, "background AOF rewrite started (pid %d)", static_cast<int>(pid));
    return "";
}

void Server::finishAofRewrite() {
    const std::string tmp = aofPath() + ".rewrite.tmp";
    try {
        aof.flush();  // bytes already buffered go to the OLD file; they are also in rewriteBuf
        const int fd = ::open(tmp.c_str(), O_WRONLY | O_APPEND);
        if (fd < 0) throw Error(tmp + ": cannot reopen: " + std::strerror(errno));
        try {
            writeAll(fd, rewriteBuf.data(), rewriteBuf.size());
            if (::fsync(fd) != 0) throw Error(tmp + ": fsync failed: " + std::strerror(errno));
        } catch (...) {
            ::close(fd);
            throw;
        }
        ::close(fd);
        if (::rename(tmp.c_str(), aofPath().c_str()) != 0) throw Error(aofPath() + ": rename failed: " + std::strerror(errno));
        fsyncDirOf(aofPath());
        aof.reopen();  // from now on append to the new file
        logf(LogLevel::Info, "AOF rewrite finished (%zu bytes of changes made meanwhile)", rewriteBuf.size());
    } catch (const Error& e) {
        logf(LogLevel::Error, "AOF rewrite could not be installed: %s (the old AOF is still valid)", e.what());
        ::unlink(tmp.c_str());
    }
    rewriteBuf.clear();
}

void Server::rewriteAofSync() {
    const std::string tmp = aofPath() + ".rewrite.tmp";
    writeAofRewriteFile(db, tmp);
    if (::rename(tmp.c_str(), aofPath().c_str()) != 0) throw Error(aofPath() + ": rename failed: " + std::strerror(errno));
    fsyncDirOf(aofPath());
    if (aof.isOpen()) aof.reopen();
}

// ---------------------------------------------------------------------------------------------
// Child management
// ---------------------------------------------------------------------------------------------

void Server::reapChild() {
    if (childPid == -1) return;
    int status = 0;
    const pid_t r = ::waitpid(childPid, &status, WNOHANG);
    if (r == 0) return;  // still running
    const ChildKind kind = childKind;
    childPid = -1;
    childKind = ChildKind::None;
    if (r < 0) {
        logf(LogLevel::Error, "waitpid failed: %s", std::strerror(errno));
        rewriteBuf.clear();
        return;
    }
    const bool ok = WIFEXITED(status) && WEXITSTATUS(status) == 0;
    if (kind == ChildKind::Snapshot) {
        if (ok) {
            lastSaveMs = nowMs();
            dirty -= std::min(dirty, childDirtyAtFork);
            lastBgSaveOk = true;
            logf(LogLevel::Info, "background saving terminated with success");
        } else {
            lastBgSaveOk = false;
            logf(LogLevel::Error, "background saving failed");
        }
    } else if (kind == ChildKind::AofRewrite) {
        if (ok) {
            finishAofRewrite();
        } else {
            logf(LogLevel::Error, "background AOF rewrite failed");
            ::unlink((aofPath() + ".rewrite.tmp").c_str());
            rewriteBuf.clear();
        }
    }
}

void Server::killChild() {
    if (childPid == -1) return;
    ::kill(childPid, SIGKILL);
    ::waitpid(childPid, nullptr, 0);
    if (childKind == ChildKind::AofRewrite) ::unlink((aofPath() + ".rewrite.tmp").c_str());
    childPid = -1;
    childKind = ChildKind::None;
    rewriteBuf.clear();
}

void Server::shutdownPersist() {
    killChild();
    if (shutdownSave) {
        try {
            saveSnapshotSync();
            logf(LogLevel::Info, "snapshot saved before exit");
        } catch (const Error& e) {
            logf(LogLevel::Error, "could not save snapshot on shutdown: %s", e.what());
        }
    }
    if (aof.isOpen()) {
        try {
            aof.syncNow();  // everything acknowledged is on disk before we exit, whatever the fsync policy
        } catch (const Error& e) {
            logf(LogLevel::Error, "final AOF sync failed: %s", e.what());
        }
    }
}

}  // namespace rl
