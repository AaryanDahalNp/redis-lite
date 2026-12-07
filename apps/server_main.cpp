// redis-lite: process entry point.

#include <signal.h>

#include <cstdio>
#include <string>
#include <vector>

#include "rl/server.hpp"

namespace {
extern "C" void onSignal(int) { rl::Server::signalStop(); }
}  // namespace

int main(int argc, char** argv) {
    std::vector<std::string> args(argv + 1, argv + argc);
    for (const auto& a : args) {
        if (a == "--help" || a == "-h") {
            std::fputs(rl::usageText().c_str(), stdout);
            return 0;
        }
    }

    rl::Config cfg;
    try {
        cfg = rl::parseArgs(args);
    } catch (const rl::Error& e) {
        std::fprintf(stderr, "error: %s\n", e.what());
        return 2;
    }

    // SIGINT/SIGTERM request a graceful stop. No SA_RESTART: we want the blocked poll() to be
    // interrupted so the loop notices the flag promptly. SIGPIPE is ignored: writing to a socket
    // the peer closed must give an error code, not kill the whole server.
    struct sigaction sa {};
    sa.sa_handler = onSignal;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, nullptr);
    sigaction(SIGTERM, &sa, nullptr);
    signal(SIGPIPE, SIG_IGN);

    try {
        rl::Server server(cfg);
        server.setup();
        std::printf("LISTENING %d\n", server.port());  // machine-readable: tests and scripts wait for this line
        std::fflush(stdout);
        server.run();
    } catch (const rl::Error& e) {
        std::fprintf(stderr, "FATAL: %s\n", e.what());
        return 1;
    }
    return 0;
}
