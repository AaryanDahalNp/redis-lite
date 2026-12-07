#pragma once
// Append-only file (AOF): a log of every write command, in the RESP format clients use.
//
// To recover after a crash the server replays the log from the start and ends up with the same
// dataset. Commands are logged in their deterministic form (see commands.hpp): relative TTLs
// become absolute deadlines, SPOP becomes the SREM of what was actually popped, and so on.
//
// DURABILITY is a policy choice, because "written" does not mean "safe":
//   write(2) hands bytes to the operating system's page cache. That survives the PROCESS being
//   killed (kill -9) but not the MACHINE losing power; only fsync(2) forces the bytes to disk.
//   fsync is slow (milliseconds), hence three policies:
//     always    fsync before replying to the client: no acknowledged write is ever lost, slowest
//     everysec  fsync at most once per second: lose up to ~1 s of writes on power loss (default)
//     no        never fsync; the OS decides: fastest
//   (On macOS plain fsync does not flush the drive's own cache; fcntl F_FULLFSYNC would. Not used.)
//
// The log grows forever, so it is periodically REWRITTEN: a new, minimal log that rebuilds the
// current dataset is produced (see Server::startAofRewrite) and atomically swapped in.

#include <cstdint>
#include <functional>
#include <string>
#include <string_view>

#include "rl/common.hpp"
#include "rl/store.hpp"

namespace rl {

enum class AofFsync { Always, EverySec, No };
const char* fsyncName(AofFsync p) noexcept;

class AofWriter {
public:
    AofWriter() = default;
    ~AofWriter();
    AofWriter(const AofWriter&) = delete;
    AofWriter& operator=(const AofWriter&) = delete;

    void open(const std::string& path, AofFsync policy);  // append mode; creates the file
    bool isOpen() const noexcept { return fd_ >= 0; }
    void close() noexcept;
    // After a rewrite replaced the file at `path`, switch to appending to the new one.
    void reopen();

    void append(std::string_view encodedCommand) { buf_.append(encodedCommand); }
    // Writes buffered bytes to the file; with policy Always also fsyncs. Throws rl::Error on failure
    // (a server that can no longer honour its durability promise must not carry on silently).
    void flush();
    // everysec: fsync if >= 1 s passed since the last one and there is unsynced data.
    void maybeSync(std::int64_t nowMs);
    void syncNow();  // flush + fsync unconditionally (shutdown, rewrite)

    std::size_t pendingBytes() const noexcept { return buf_.size(); }

private:
    std::string path_;
    AofFsync policy_ = AofFsync::EverySec;
    int fd_ = -1;
    std::string buf_;
    bool unsynced_ = false;
    std::int64_t lastSyncMs_ = 0;
};

struct AofLoadResult {
    std::uint64_t commands = 0;
    std::uint64_t validBytes = 0;   // length of the well-formed prefix
    bool truncatedTail = false;     // the file ended in the middle of a command (crash while writing)
};

// Reads the AOF at `path` and calls apply(command) for each complete command in order.
// A final PARTIAL command (typical after a crash) is not an error: it is reported via
// truncatedTail/validBytes so the caller can cut the file back to the last good command.
// Garbage in the middle of the file IS an error (rl::Error): the log cannot be trusted.
AofLoadResult loadAof(const std::string& path, const std::function<void(Argv&&)>& apply);

// Writes the minimal command log that recreates `db` (SET / RPUSH / HSET / SADD, plus PEXPIREAT for
// keys with a TTL) to `path`, fsynced. Throws rl::Error. Safe to call from a forked child.
void writeAofRewriteFile(const Database& db, const std::string& path);

}  // namespace rl
