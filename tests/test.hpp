#pragma once
// Minimal dependency-free test harness (the project builds with nothing but a compiler).

#include <unistd.h>

#include <cmath>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <string>
#include <type_traits>
#include <vector>

#include "rl/common.hpp"

namespace testing {

struct Case {
    const char* name;
    void (*fn)();
};

inline std::vector<Case>& registry() {
    static std::vector<Case> r;
    return r;
}
inline int& failures() {
    static int f = 0;
    return f;
}
struct Registrar {
    Registrar(const char* n, void (*f)()) { registry().push_back({n, f}); }
};

template <class T>
void show(std::ostream& os, const T& v) {
    if constexpr (std::is_enum_v<T>) os << static_cast<long long>(v);
    else if constexpr (requires { os << v; }) os << v;
    else os << "<unprintable>";
}

// Shows control characters visibly so RESP replies are readable in failure messages.
inline std::string visible(const std::string& s) {
    std::string r;
    for (char c : s) {
        if (c == '\r') r += "\\r";
        else if (c == '\n') r += "\\n";
        else if (static_cast<unsigned char>(c) < 32) r += "\\x" + std::to_string(static_cast<int>(static_cast<unsigned char>(c)));
        else r.push_back(c);
    }
    return r;
}

class TempDir {
public:
    TempDir() {
        std::string tmpl = (std::filesystem::temp_directory_path() / "rl_test_XXXXXX").string();
        if (!mkdtemp(tmpl.data())) {
            std::cerr << "mkdtemp failed\n";
            std::abort();
        }
        path_ = tmpl;
    }
    ~TempDir() {
        std::error_code ec;
        std::filesystem::remove_all(path_, ec);
    }
    TempDir(const TempDir&) = delete;
    TempDir& operator=(const TempDir&) = delete;
    std::string file(const std::string& name) const { return (path_ / name).string(); }
    const std::filesystem::path& path() const { return path_; }

private:
    std::filesystem::path path_;
};

}  // namespace testing

#define TEST(name)                                             \
    static void name();                                        \
    static ::testing::Registrar registrar_##name(#name, name); \
    static void name()

#define CHECK(cond)                                                                   \
    do {                                                                              \
        if (!(cond)) {                                                                \
            ++::testing::failures();                                                  \
            std::cerr << "  FAIL " << __FILE__ << ":" << __LINE__ << "  " #cond "\n"; \
        }                                                                             \
    } while (0)

#define CHECK_EQ(a, b)                                                                 \
    do {                                                                               \
        const auto va_ = (a);                                                          \
        const auto vb_ = (b);                                                          \
        if (!(va_ == vb_)) {                                                           \
            ++::testing::failures();                                                   \
            std::cerr << "  FAIL " << __FILE__ << ":" << __LINE__ << "  " #a " == " #b \
                      << "  (";                                                        \
            ::testing::show(std::cerr, va_);                                           \
            std::cerr << " vs ";                                                       \
            ::testing::show(std::cerr, vb_);                                           \
            std::cerr << ")\n";                                                        \
        }                                                                              \
    } while (0)

// Compares RESP reply strings, printing \r\n visibly on failure.
#define CHECK_REPLY(actual, expected)                                                       \
    do {                                                                                    \
        const std::string va_ = (actual);                                                   \
        const std::string vb_ = (expected);                                                 \
        if (va_ != vb_) {                                                                   \
            ++::testing::failures();                                                        \
            std::cerr << "  FAIL " << __FILE__ << ":" << __LINE__ << "  reply\n      got: "   \
                      << ::testing::visible(va_) << "\n expected: " << ::testing::visible(vb_) << "\n"; \
        }                                                                                   \
    } while (0)

// Expects `expr` to throw rl::Error whose message contains `needle`.
#define CHECK_THROWS(expr, needle)                                                                \
    do {                                                                                          \
        bool threw_ = false;                                                                      \
        try {                                                                                     \
            (void)(expr);                                                                         \
        } catch (const ::rl::Error& e_) {                                                         \
            threw_ = true;                                                                        \
            if (std::string(e_.what()).find(needle) == std::string::npos) {                       \
                ++::testing::failures();                                                          \
                std::cerr << "  FAIL " << __FILE__ << ":" << __LINE__ << "  message '"            \
                          << e_.what() << "' lacks '" << (needle) << "'\n";                       \
            }                                                                                     \
        } catch (...) {                                                                           \
            threw_ = true;                                                                        \
            ++::testing::failures();                                                              \
            std::cerr << "  FAIL " << __FILE__ << ":" << __LINE__ << "  wrong exception type\n";  \
        }                                                                                         \
        if (!threw_) {                                                                            \
            ++::testing::failures();                                                              \
            std::cerr << "  FAIL " << __FILE__ << ":" << __LINE__ << "  expected throw: " #expr "\n"; \
        }                                                                                         \
    } while (0)
