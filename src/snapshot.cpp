#include "rl/snapshot.hpp"

#include <fcntl.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <functional>
#include <limits>

#include "rl/util.hpp"

namespace rl {

namespace {

constexpr char kMagic[8] = {'R', 'L', 'S', 'N', 'A', 'P', '0', '1'};
constexpr unsigned char kEntry = 0x01;
constexpr unsigned char kEnd = 0xFF;

// Accumulates bytes, maintains the running checksum, and hands full buffers to a sink.
class Writer {
public:
    using Sink = std::function<void(const char*, std::size_t)>;
    explicit Writer(Sink sink, std::size_t flushAt) : sink_(std::move(sink)), flushAt_(flushAt) {}

    void raw(const void* p, std::size_t n) {
        buf_.append(static_cast<const char*>(p), n);
        if (buf_.size() >= flushAt_) flush();
    }
    template <class T>
    void pod(T v) {
        raw(&v, sizeof v);
    }
    void str(const std::string& s) {
        if (s.size() > std::numeric_limits<std::uint32_t>::max()) throw Error("value too large for the snapshot format");
        pod(static_cast<std::uint32_t>(s.size()));
        raw(s.data(), s.size());
    }
    void count(std::size_t n) {
        if (n > std::numeric_limits<std::uint32_t>::max()) throw Error("collection too large for the snapshot format");
        pod(static_cast<std::uint32_t>(n));
    }
    void flush() {
        if (buf_.empty()) return;
        crc_ = crc32(buf_.data(), buf_.size(), crc_);
        sink_(buf_.data(), buf_.size());
        buf_.clear();
    }
    // Writes the trailing checksum, which covers everything written so far.
    void finish() {
        flush();
        const std::uint32_t crc = crc_;
        sink_(reinterpret_cast<const char*>(&crc), sizeof crc);
    }

private:
    Sink sink_;
    std::size_t flushAt_;
    std::string buf_;
    std::uint32_t crc_ = 0;
};

void writeDataset(const Database& db, Writer& w) {
    w.raw(kMagic, sizeof kMagic);
    db.forEachLive([&](const std::string& key, const Value& value, std::optional<std::int64_t> expire) {
        w.pod(kEntry);
        w.pod(static_cast<std::uint8_t>(typeOf(value)));
        w.pod(static_cast<std::uint8_t>(expire ? 1 : 0));
        if (expire) w.pod(*expire);
        w.str(key);
        switch (typeOf(value)) {
            case Type::String:
                w.str(std::get<std::string>(value));
                break;
            case Type::List: {
                const auto& l = std::get<ListT>(value);
                w.count(l.size());
                for (const auto& e : l) w.str(e);
                break;
            }
            case Type::Hash: {
                const auto& h = std::get<HashT>(value);
                w.count(h.size());
                for (const auto& [f, v] : h) {
                    w.str(f);
                    w.str(v);
                }
                break;
            }
            case Type::Set: {
                const auto& s = std::get<SetT>(value);
                w.count(s.size());
                for (const auto& m : s) w.str(m);
                break;
            }
        }
    });
    w.pod(kEnd);
    w.finish();
}

// Bounds-checked reader: any read past the end throws instead of touching invalid memory.
class Reader {
public:
    explicit Reader(std::string_view d) : d_(d) {}
    std::size_t remaining() const { return d_.size() - pos_; }
    void skip(std::size_t n) {
        need(n);
        pos_ += n;
    }
    template <class T>
    T pod() {
        need(sizeof(T));
        T v;
        std::memcpy(&v, d_.data() + pos_, sizeof(T));
        pos_ += sizeof(T);
        return v;
    }
    std::string str() {
        const auto len = pod<std::uint32_t>();
        need(len);
        std::string s(d_.data() + pos_, len);
        pos_ += len;
        return s;
    }
    // A collection of `n` elements needs at least n * minBytes bytes; reject impossible counts so a
    // forged header cannot make us loop or allocate wildly.
    std::uint32_t count(std::size_t minBytesPerElement) {
        const auto n = pod<std::uint32_t>();
        if (static_cast<std::uint64_t>(n) * minBytesPerElement > remaining()) throw Error("snapshot is corrupt (impossible element count)");
        return n;
    }

private:
    void need(std::size_t n) const {
        if (n > remaining()) throw Error("snapshot is truncated or corrupt");
    }
    std::string_view d_;
    std::size_t pos_ = 0;
};

}  // namespace

std::string serializeSnapshot(const Database& db) {
    std::string out;
    Writer w([&](const char* p, std::size_t n) { out.append(p, n); }, std::size_t{1} << 20);
    writeDataset(db, w);
    return out;
}

void writeSnapshotFile(const Database& db, const std::string& path) {
    const std::string tmp = path + ".tmp." + std::to_string(static_cast<long>(::getpid()));
    const int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) throw Error(tmp + ": cannot create: " + std::strerror(errno));
    try {
        Writer w([&](const char* p, std::size_t n) { writeAll(fd, p, n); }, std::size_t{1} << 20);
        writeDataset(db, w);
        if (::fsync(fd) != 0) throw Error(tmp + ": fsync failed: " + std::strerror(errno));
    } catch (...) {
        ::close(fd);
        ::unlink(tmp.c_str());
        throw;
    }
    if (::close(fd) != 0) {
        ::unlink(tmp.c_str());
        throw Error(tmp + ": close failed: " + std::strerror(errno));
    }
    if (::rename(tmp.c_str(), path.c_str()) != 0) {
        const int e = errno;
        ::unlink(tmp.c_str());
        throw Error(path + ": rename failed: " + std::strerror(e));
    }
    fsyncDirOf(path);
}

void loadSnapshot(std::string_view data, Database& db) {
    constexpr std::size_t kMinSize = sizeof kMagic + 1 + sizeof(std::uint32_t);
    if (data.size() < kMinSize) throw Error("snapshot is too small");
    if (std::memcmp(data.data(), kMagic, sizeof kMagic) != 0) throw Error("not a redis-lite snapshot (bad magic/version)");

    // Verify the checksum over the whole body first: a damaged file is rejected before any parsing.
    const std::size_t bodyLen = data.size() - sizeof(std::uint32_t);
    std::uint32_t stored;
    std::memcpy(&stored, data.data() + bodyLen, sizeof stored);
    if (crc32(data.data(), bodyLen) != stored) throw Error("snapshot checksum mismatch (file is corrupt)");

    // The checksum only proves the file is what was written; still validate the structure, since
    // the data may come from a buggy or hostile peer (e.g. a replication payload).
    Reader r(data.substr(0, bodyLen));
    r.skip(sizeof kMagic);  // magic, already checked
    Database tmp;
    for (;;) {
        const auto marker = r.pod<unsigned char>();
        if (marker == kEnd) break;
        if (marker != kEntry) throw Error("snapshot is corrupt (bad entry marker)");
        const auto type = r.pod<std::uint8_t>();
        const auto hasExpire = r.pod<std::uint8_t>();
        if (type > 3 || hasExpire > 1) throw Error("snapshot is corrupt (bad type or flag)");
        std::int64_t expireAt = 0;
        if (hasExpire) expireAt = r.pod<std::int64_t>();
        std::string key = r.str();
        switch (static_cast<Type>(type)) {
            case Type::String:
                tmp.put(key, Value(r.str()));
                break;
            case Type::List: {
                ListT l;
                for (auto n = r.count(4); n > 0; --n) l.push_back(r.str());
                tmp.put(key, Value(std::move(l)));
                break;
            }
            case Type::Hash: {
                HashT h;
                for (auto n = r.count(8); n > 0; --n) {
                    std::string f = r.str();
                    std::string v = r.str();
                    h[std::move(f)] = std::move(v);
                }
                tmp.put(key, Value(std::move(h)));
                break;
            }
            case Type::Set: {
                SetT s;
                for (auto n = r.count(4); n > 0; --n) s.insert(r.str());
                tmp.put(key, Value(std::move(s)));
                break;
            }
        }
        if (hasExpire) tmp.setExpire(key, expireAt);
    }
    if (r.remaining() != 0) throw Error("snapshot is corrupt (trailing bytes after end marker)");
    db.swap(tmp);  // commit: only now does the live dataset change
}

}  // namespace rl
