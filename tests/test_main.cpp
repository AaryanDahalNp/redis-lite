#include <cstring>
#include <iostream>

#include "test.hpp"

// Usage: rl_tests [substring]   (runs only tests whose name contains the substring)
int main(int argc, char** argv) {
    const char* filter = argc > 1 ? argv[1] : nullptr;
    int ran = 0, failedTests = 0;
    for (const auto& c : testing::registry()) {
        if (filter && !std::strstr(c.name, filter)) continue;
        const int before = testing::failures();
        c.fn();
        ++ran;
        const bool ok = testing::failures() == before;
        if (!ok) ++failedTests;
        std::cout << (ok ? "[ ok ] " : "[FAIL] ") << c.name << "\n";
    }
    std::cout << "\n" << ran << " tests, " << failedTests << " failed, " << testing::failures()
              << " failed checks\n";
    return (testing::failures() == 0 && ran > 0) ? 0 : 1;
}
