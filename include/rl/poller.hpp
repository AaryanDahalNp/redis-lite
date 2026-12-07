#pragma once
// I/O readiness notification: "which of my sockets can I read from / write to right now?"
//
// A server with thousands of connections cannot dedicate a thread to each, nor ask the kernel about
// every socket one by one. Instead it hands the kernel the whole set and blocks until some are
// ready. Two backends are provided:
//   * kqueue (macOS / BSD): the kernel keeps the interest set; wait() cost is proportional to the
//     number of READY sockets, not the number of open ones.
//   * poll() (any POSIX system): the whole set is passed on every call, O(open sockets). Simple,
//     portable, and the fallback on Linux, where epoll (the equivalent of kqueue) is a natural next step.
// Both are level-triggered: a socket with unread data is reported again on the next wait().

#include <memory>
#include <vector>

namespace rl {

struct PollEvent {
    int fd = -1;
    bool readable = false;
    bool writable = false;
    bool error = false;  // error or hang-up; reading/writing will reveal the details
};

class Poller {
public:
    virtual ~Poller() = default;

    // Sets the full interest of `fd` (adds it if new). Interest {false,false} is allowed and means
    // "registered but ignored".
    virtual void set(int fd, bool wantRead, bool wantWrite) = 0;
    // Forgets `fd`. Call this BEFORE closing the descriptor.
    virtual void remove(int fd) = 0;
    // Blocks up to timeoutMs (negative = forever) and fills `out`. May return empty (timeout, signal).
    virtual void wait(int timeoutMs, std::vector<PollEvent>& out) = 0;
    virtual const char* name() const = 0;

    // kind: "auto" (kqueue when available, else poll), "kqueue" or "poll". Throws rl::Error if
    // kqueue is requested but unavailable.
    static std::unique_ptr<Poller> create(const char* kind = "auto");
};

}  // namespace rl
