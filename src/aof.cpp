#include "rl/aof.hpp"

#include <fcntl.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>

#include "rl/resp.hpp"
#include "rl/util.hpp"

namespace rl {

const char* fsyncName(AofFsync p) noexcept {
    switch (p) {
        case AofFsync::Always:   return "always";
        case AofFsync::EverySec: return "everysec";
        case AofFsync::No:       return "no";
    }
    return "?";
}

AofWriter::~AofWriter() { close(); }

void AofWriter::open(const std::string& path, AofFsync policy) {
    close();
    path_ = path;
    policy_ = policy;
    fd_ = ::open(path.c_str(), O_WRONLY | O_APPEND | O_CREAT, 0644);
    if (fd_ < 0) throw Error(path + ": cannot open AOF: " + std::strerror(errno));
    buf_.clear();
    unsynced_ = false;
    lastSyncMs_ = nowMs();
}

void AofWriter::close() noexcept {
    if (fd_ >= 0) {
        try {
            if (!buf_.empty()) writeAll(fd_, buf_.data(), buf_.size());
            ::fsync(fd_);
        } catch (...) {
        }
        ::close(fd_);
        fd_ = -1;
    }
    buf_.clear();
}

void AofWriter::reopen() { open(path_, policy_); }

void AofWriter::flush() {
    if (fd_ < 0 || buf_.empty()) {
        if (fd_ >= 0 && policy_ == AofFsync::Always && unsynced_) syncNow();
        return;
    }
    writeAll(fd_, buf_.data(), buf_.size());
    buf_.clear();
    unsynced_ = true;
    if (policy_ == AofFsync::Always) syncNow();
}

void AofWriter::syncNow() {
    if (fd_ < 0) return;
    if (!buf_.empty()) {
        writeAll(fd_, buf_.data(), buf_.size());
        buf_.clear();
    }
    if (::fsync(fd_) != 0) throw Error(path_ + ": fsync failed: " + std::strerror(errno));
    unsynced_ = false;
    lastSyncMs_ = nowMs();
}

void AofWriter::maybeSync(std::int64_t now) {
    if (fd_ < 0 || policy_ != AofFsync::EverySec || !unsynced_) return;
    if (now - lastSyncMs_ >= 1000) syncNow();
}

AofLoadResult loadAof(const std::string& path, const std::function<void(Argv&&)>& apply) {
    const int fd = ::open(path.c_str(), O_RDONLY);
    if (fd < 0) throw Error(path + ": cannot open AOF: " + std::strerror(errno));
    AofLoadResult res;
    RespParser parser;
    std::string chunk(1 << 20, '\0');
    std::uint64_t fed = 0;
    try {
        for (;;) {
            const ssize_t n = ::read(fd, chunk.data(), chunk.size());
            if (n < 0) {
                if (errno == EINTR) continue;
                throw Error(path + ": read error: " + std::strerror(errno));
            }
            if (n == 0) break;
            std::string_view view(chunk.data(), static_cast<std::size_t>(n));
            fed += static_cast<std::uint64_t>(n);
            for (;;) {
                Argv cmd;
                const auto st = parser.parse(view, cmd);
                if (st == RespParser::Status::NeedMore) break;
                if (st == RespParser::Status::Error)
                    throw Error(path + ": AOF is corrupt near byte " + std::to_string(fed - view.size()) + ": " + parser.error());
                apply(std::move(cmd));
                ++res.commands;
                res.validBytes = fed - view.size();  // everything up to here is whole commands
            }
        }
    } catch (...) {
        ::close(fd);
        throw;
    }
    ::close(fd);
    res.truncatedTail = !parser.idle();
    return res;
}

namespace {

class BufferedFile {
public:
    explicit BufferedFile(int fd) : fd_(fd) {}
    void add(const Argv& argv) {
        buf_ += encodeCommand(argv);
        if (buf_.size() >= (std::size_t{1} << 20)) flush();
    }
    void flush() {
        writeAll(fd_, buf_.data(), buf_.size());
        buf_.clear();
    }

private:
    int fd_;
    std::string buf_;
};

}  // namespace

void writeAofRewriteFile(const Database& db, const std::string& path) {
    const int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) throw Error(path + ": cannot create: " + std::strerror(errno));
    try {
        BufferedFile out(fd);
        constexpr std::size_t kBatch = 64;  // elements per command: keeps each command a sane size
        db.forEachLive([&](const std::string& key, const Value& value, std::optional<std::int64_t> expire) {
            switch (typeOf(value)) {
                case Type::String:
                    out.add({"SET", key, std::get<std::string>(value)});
                    break;
                case Type::List: {
                    const auto& l = std::get<ListT>(value);
                    Argv cmd = {"RPUSH", key};
                    for (const auto& e : l) {
                        cmd.push_back(e);
                        if (cmd.size() == 2 + kBatch) {
                            out.add(cmd);
                            cmd.resize(2);
                        }
                    }
                    if (cmd.size() > 2) out.add(cmd);
                    break;
                }
                case Type::Hash: {
                    const auto& h = std::get<HashT>(value);
                    Argv cmd = {"HSET", key};
                    for (const auto& [f, v] : h) {
                        cmd.push_back(f);
                        cmd.push_back(v);
                        if (cmd.size() == 2 + 2 * (kBatch / 2)) {
                            out.add(cmd);
                            cmd.resize(2);
                        }
                    }
                    if (cmd.size() > 2) out.add(cmd);
                    break;
                }
                case Type::Set: {
                    const auto& s = std::get<SetT>(value);
                    Argv cmd = {"SADD", key};
                    for (const auto& m : s) {
                        cmd.push_back(m);
                        if (cmd.size() == 2 + kBatch) {
                            out.add(cmd);
                            cmd.resize(2);
                        }
                    }
                    if (cmd.size() > 2) out.add(cmd);
                    break;
                }
            }
            if (expire) out.add({"PEXPIREAT", key, toStr(*expire)});
        });
        out.flush();
        if (::fsync(fd) != 0) throw Error(path + ": fsync failed: " + std::strerror(errno));
    } catch (...) {
        ::close(fd);
        ::unlink(path.c_str());
        throw;
    }
    if (::close(fd) != 0) throw Error(path + ": close failed: " + std::strerror(errno));
}

}  // namespace rl
