#include "rl/backlog.hpp"

#include <algorithm>
#include <cstring>

namespace rl {

void ReplBacklog::append(const char* data, std::size_t n) {
    offset_ += n;
    const std::size_t cap = ring_.size();
    if (n >= cap) {  // only the last `cap` bytes can possibly be kept
        std::memcpy(ring_.data(), data + (n - cap), cap);
        head_ = 0;
        hist_ = cap;
        return;
    }
    const std::size_t first = std::min(n, cap - head_);  // up to the end of the ring...
    std::memcpy(ring_.data() + head_, data, first);
    std::memcpy(ring_.data(), data + first, n - first);  // ...then wrap to the start
    head_ = (head_ + n) % cap;
    hist_ = std::min(cap, hist_ + n);
}

std::string ReplBacklog::readFrom(std::uint64_t from) const {
    const std::size_t count = static_cast<std::size_t>(offset_ - from);
    std::string out;
    out.reserve(count);
    const std::size_t cap = ring_.size();
    std::size_t start = (head_ + cap - count % cap) % cap;  // position of byte (from+1)
    std::size_t left = count;
    while (left > 0) {
        const std::size_t chunk = std::min(left, cap - start);
        out.append(ring_.data() + start, chunk);
        start = (start + chunk) % cap;
        left -= chunk;
    }
    return out;
}

}  // namespace rl
