#pragma once
// Replication backlog: a fixed-size ring buffer holding the most recent bytes of the replication
// stream.
//
// The master numbers every byte it ever sends to replicas ("replication offset"). A replica that
// loses its connection remembers the offset it had reached. On reconnecting it says "I have
// everything up to offset X". If the bytes after X are still in this ring buffer the master just
// sends them (a cheap PARTIAL resync); if X has already been overwritten the replica has fallen too
// far behind and must receive a full snapshot (FULL resync).
//
//        oldest byte still held                          offset()  (newest byte)
//              v                                              v
//   stream: ... [ ----------- historyBytes() ---------------- ]
//   canServe(x)  <=>  offset() - historyBytes() <= x <= offset()

#include <cstddef>
#include <cstdint>
#include <string>

namespace rl {

class ReplBacklog {
public:
    explicit ReplBacklog(std::size_t capacity = std::size_t{1} << 20) : ring_(capacity == 0 ? 1 : capacity, '\0') {}

    // Empties the buffer; the next appended byte will have offset `offset + 1`.
    void reset(std::uint64_t offset) noexcept {
        offset_ = offset;
        head_ = 0;
        hist_ = 0;
    }

    void append(const char* data, std::size_t n);

    std::uint64_t offset() const noexcept { return offset_; }       // total bytes ever appended
    std::size_t historyBytes() const noexcept { return hist_; }
    std::size_t capacity() const noexcept { return ring_.size(); }

    bool canServe(std::uint64_t from) const noexcept { return from <= offset_ && offset_ - from <= hist_; }
    // The bytes after `from`, i.e. stream positions (from, offset()]. Precondition: canServe(from).
    std::string readFrom(std::uint64_t from) const;

private:
    std::string ring_;
    std::size_t head_ = 0;   // where the next byte will be written
    std::size_t hist_ = 0;   // how many valid bytes precede head_ (<= capacity)
    std::uint64_t offset_ = 0;
};

}  // namespace rl
