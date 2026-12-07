#include <fcntl.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <vector>

#include "rl/poller.hpp"
#include "test.hpp"

using namespace rl;

namespace {

struct Pair {
    int a = -1, b = -1;
    Pair() {
        int sv[2];
        if (::socketpair(AF_UNIX, SOCK_STREAM, 0, sv) != 0) std::abort();
        a = sv[0];
        b = sv[1];
        ::fcntl(a, F_SETFL, ::fcntl(a, F_GETFL) | O_NONBLOCK);
        ::fcntl(b, F_SETFL, ::fcntl(b, F_GETFL) | O_NONBLOCK);
    }
    ~Pair() {
        if (a >= 0) ::close(a);
        if (b >= 0) ::close(b);
    }
};

const PollEvent* find(const std::vector<PollEvent>& evs, int fd, bool wantReadable) {
    for (const auto& e : evs)
        if (e.fd == fd && (wantReadable ? e.readable : e.writable)) return &e;
    return nullptr;
}

void exercise(const char* kind) {
    auto p = Poller::create(kind);
    CHECK_EQ(std::string(p->name()), std::string(kind));
    Pair s;
    std::vector<PollEvent> evs;

    // Nothing ready: wait times out and returns no events, in roughly the time asked.
    p->set(s.a, true, false);
    const auto t0 = std::chrono::steady_clock::now();
    p->wait(30, evs);
    const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count();
    CHECK(evs.empty());
    CHECK(ms >= 20 && ms < 1000);

    // Data written by the peer makes `a` readable; level-triggered, so it is reported again until read.
    CHECK_EQ(::write(s.b, "hi", 2), 2);
    p->wait(1000, evs);
    CHECK(find(evs, s.a, true) != nullptr);
    p->wait(1000, evs);
    CHECK(find(evs, s.a, true) != nullptr);
    char buf[8];
    CHECK_EQ(::read(s.a, buf, sizeof buf), 2);
    p->wait(20, evs);
    CHECK(evs.empty());

    // Write interest: an idle socket is immediately writable; dropping the interest silences it.
    p->set(s.a, true, true);
    p->wait(1000, evs);
    CHECK(find(evs, s.a, false) != nullptr);
    p->set(s.a, true, false);
    p->wait(20, evs);
    CHECK(evs.empty());

    // Two sockets at once.
    Pair s2;
    p->set(s2.a, true, false);
    CHECK_EQ(::write(s.b, "x", 1), 1);
    CHECK_EQ(::write(s2.b, "y", 1), 1);
    p->wait(1000, evs);
    CHECK(find(evs, s.a, true) != nullptr);
    CHECK(find(evs, s2.a, true) != nullptr);
    ::read(s.a, buf, sizeof buf);
    ::read(s2.a, buf, sizeof buf);

    // Removed sockets produce no more events, even with data pending.
    CHECK_EQ(::write(s.b, "z", 1), 1);
    p->remove(s.a);
    p->wait(30, evs);
    CHECK(find(evs, s.a, true) == nullptr);
    p->remove(s.a);       // removing twice is harmless
    p->remove(12345);     // removing an unknown fd is harmless

    // Peer hang-up is reported as readable (so the next read() returns 0) or as an error.
    ::close(s2.b);
    s2.b = -1;
    p->wait(1000, evs);
    bool hup = false;
    for (const auto& e : evs)
        if (e.fd == s2.a && (e.readable || e.error)) hup = true;
    CHECK(hup);
    p->remove(s2.a);

    // set() with no interest at all registers nothing.
    p->set(s.a, false, false);
    p->wait(20, evs);
    CHECK(evs.empty());
}

}  // namespace

TEST(poller_poll_backend) { exercise("poll"); }

TEST(poller_auto_backend_and_kqueue_when_available) {
    auto p = Poller::create("auto");
    const std::string name = p->name();
    CHECK(name == "kqueue" || name == "poll");
    if (name == "kqueue") exercise("kqueue");
    CHECK_THROWS(Poller::create("epoll-nope"), "unknown poller");
}
