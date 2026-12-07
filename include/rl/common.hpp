#pragma once
// Shared basics for redis-lite.

#include <bit>
#include <chrono>
#include <cstdint>
#include <functional>
#include <stdexcept>
#include <string>
#include <vector>

namespace rl {

// Recoverable failures (bad file, bad config, corrupt snapshot) are reported by throwing
// rl::Error with a message a human can act on. Bugs are asserts, not Errors.
class Error : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

// Snapshot/AOF integers are stored in native byte order, which we declare to be little-endian.
static_assert(std::endian::native == std::endian::little, "redis-lite assumes a little-endian host");

// A command is its name followed by its arguments, all binary-safe strings.
using Argv = std::vector<std::string>;

// Wall-clock milliseconds since the Unix epoch. Key expiry uses wall-clock time (not a
// monotonic clock) because expiry times are persisted in the AOF/snapshots and replicated.
inline std::int64_t nowMs() noexcept {
    using namespace std::chrono;
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}
using ClockFn = std::function<std::int64_t()>;

}  // namespace rl
