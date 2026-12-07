#include "rl/poller.hpp"

#include <poll.h>

#include <cerrno>
#include <cstring>
#include <string>
#include <unordered_map>

#include "rl/common.hpp"

#if defined(__APPLE__) || defined(__FreeBSD__) || defined(__NetBSD__) || defined(__OpenBSD__)
#define RL_HAVE_KQUEUE 1
#include <sys/event.h>
#include <sys/time.h>
#include <sys/types.h>
#include <unistd.h>
#endif

namespace rl {

namespace {

class PollPoller final : public Poller {
public:
    void set(int fd, bool r, bool w) override {
        interest_[fd] = static_cast<short>((r ? POLLIN : 0) | (w ? POLLOUT : 0));
    }
    void remove(int fd) override { interest_.erase(fd); }
    const char* name() const override { return "poll"; }

    void wait(int timeoutMs, std::vector<PollEvent>& out) override {
        out.clear();
        fds_.clear();
        for (const auto& [fd, ev] : interest_) fds_.push_back(pollfd{fd, ev, 0});
        const int n = ::poll(fds_.data(), static_cast<nfds_t>(fds_.size()), timeoutMs);
        if (n < 0) {
            if (errno == EINTR) return;
            throw Error(std::string("poll failed: ") + std::strerror(errno));
        }
        for (const pollfd& p : fds_) {
            if (p.revents == 0) continue;
            PollEvent e;
            e.fd = p.fd;
            e.readable = (p.revents & (POLLIN | POLLHUP | POLLERR)) != 0;  // a read will report EOF/error
            e.writable = (p.revents & POLLOUT) != 0;
            e.error = (p.revents & (POLLERR | POLLHUP | POLLNVAL)) != 0;
            out.push_back(e);
        }
    }

private:
    std::unordered_map<int, short> interest_;
    std::vector<pollfd> fds_;
};

#ifdef RL_HAVE_KQUEUE

class KqueuePoller final : public Poller {
public:
    KqueuePoller() {
        kq_ = ::kqueue();
        if (kq_ < 0) throw Error(std::string("kqueue failed: ") + std::strerror(errno));
    }
    ~KqueuePoller() override { ::close(kq_); }
    const char* name() const override { return "kqueue"; }

    void set(int fd, bool r, bool w) override {
        State& st = state_[fd];
        struct kevent ch[2];
        int n = 0;
        if (r != st.read) {
            EV_SET(&ch[n++], static_cast<uintptr_t>(fd), EVFILT_READ, r ? EV_ADD : EV_DELETE, 0, 0, nullptr);
            st.read = r;
        }
        if (w != st.write) {
            EV_SET(&ch[n++], static_cast<uintptr_t>(fd), EVFILT_WRITE, w ? EV_ADD : EV_DELETE, 0, 0, nullptr);
            st.write = w;
        }
        if (!st.read && !st.write) state_.erase(fd);
        if (n > 0 && ::kevent(kq_, ch, n, nullptr, 0, nullptr) < 0)
            throw Error(std::string("kevent (register) failed: ") + std::strerror(errno));
    }

    void remove(int fd) override {
        auto it = state_.find(fd);
        if (it == state_.end()) return;
        struct kevent ch[2];
        int n = 0;
        if (it->second.read) EV_SET(&ch[n++], static_cast<uintptr_t>(fd), EVFILT_READ, EV_DELETE, 0, 0, nullptr);
        if (it->second.write) EV_SET(&ch[n++], static_cast<uintptr_t>(fd), EVFILT_WRITE, EV_DELETE, 0, 0, nullptr);
        state_.erase(it);
        if (n > 0) ::kevent(kq_, ch, n, nullptr, 0, nullptr);  // best effort: closing the fd removes it anyway
    }

    void wait(int timeoutMs, std::vector<PollEvent>& out) override {
        out.clear();
        struct kevent evs[512];
        timespec ts{};
        if (timeoutMs >= 0) {
            ts.tv_sec = timeoutMs / 1000;
            ts.tv_nsec = static_cast<long>(timeoutMs % 1000) * 1000000L;
        }
        const int n = ::kevent(kq_, nullptr, 0, evs, 512, timeoutMs >= 0 ? &ts : nullptr);
        if (n < 0) {
            if (errno == EINTR) return;
            throw Error(std::string("kevent (wait) failed: ") + std::strerror(errno));
        }
        for (int i = 0; i < n; ++i) {
            const struct kevent& e = evs[i];
            PollEvent pe;
            pe.fd = static_cast<int>(e.ident);
            if (e.filter == EVFILT_READ) pe.readable = true;  // includes EOF: the read returns 0
            if (e.filter == EVFILT_WRITE) pe.writable = true;
            if (e.flags & EV_ERROR) pe.error = true;
            if ((e.flags & EV_EOF) && e.filter == EVFILT_WRITE) pe.error = true;
            out.push_back(pe);
        }
    }

private:
    struct State {
        bool read = false, write = false;
    };
    int kq_ = -1;
    std::unordered_map<int, State> state_;
};

#endif  // RL_HAVE_KQUEUE

}  // namespace

std::unique_ptr<Poller> Poller::create(const char* kind) {
    const std::string k = kind ? kind : "auto";
    if (k == "poll") return std::make_unique<PollPoller>();
#ifdef RL_HAVE_KQUEUE
    if (k == "auto" || k == "kqueue") return std::make_unique<KqueuePoller>();
#else
    if (k == "auto") return std::make_unique<PollPoller>();
    if (k == "kqueue") throw Error("kqueue is not available on this platform");
#endif
    throw Error("unknown poller '" + k + "' (use auto, kqueue or poll)");
}

}  // namespace rl
