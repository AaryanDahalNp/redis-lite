#include "rl/util.hpp"

#include <fcntl.h>
#include <sys/time.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <cstdarg>
#include <cstdio>
#include <cstring>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <random>

namespace rl {

std::uint32_t crc32(const void* data, std::size_t n, std::uint32_t crc) noexcept {
    static const auto table = [] {
        std::array<std::uint32_t, 256> t{};
        for (std::uint32_t i = 0; i < 256; ++i) {
            std::uint32_t c = i;
            for (int k = 0; k < 8; ++k) c = (c & 1u) ? 0xEDB88320u ^ (c >> 1) : c >> 1;
            t[i] = c;
        }
        return t;
    }();
    const auto* p = static_cast<const unsigned char*>(data);
    crc = ~crc;
    for (std::size_t i = 0; i < n; ++i) crc = table[(crc ^ p[i]) & 0xFFu] ^ (crc >> 8);
    return ~crc;
}

bool parseInt64(std::string_view s, std::int64_t& out) noexcept {
    if (s.empty() || s.size() > 20) return false;
    std::size_t i = 0;
    bool neg = false;
    if (s[0] == '-') {
        neg = true;
        i = 1;
        if (s.size() == 1) return false;
    }
    if (s[i] == '0') {  // only the single digit "0" may start with zero ("-0" and "012" are invalid)
        if (!neg && s.size() == 1) {
            out = 0;
            return true;
        }
        return false;
    }
    std::uint64_t v = 0;
    for (; i < s.size(); ++i) {
        const char c = s[i];
        if (c < '0' || c > '9') return false;
        if (__builtin_mul_overflow(v, std::uint64_t{10}, &v)) return false;
        if (__builtin_add_overflow(v, static_cast<std::uint64_t>(c - '0'), &v)) return false;
    }
    constexpr std::uint64_t kMinMagnitude = std::uint64_t{1} << 63;
    if (neg) {
        if (v > kMinMagnitude) return false;
        out = v == kMinMagnitude ? INT64_MIN : -static_cast<std::int64_t>(v);
    } else {
        if (v > static_cast<std::uint64_t>(INT64_MAX)) return false;
        out = static_cast<std::int64_t>(v);
    }
    return true;
}

std::string toStr(std::int64_t v) { return std::to_string(v); }

std::string upper(std::string_view s) {
    std::string r(s);
    for (char& c : r)
        if (c >= 'a' && c <= 'z') c = static_cast<char>(c - 'a' + 'A');
    return r;
}

// ---- glob ----------------------------------------------------------------------------------
namespace {

// Matches `ch` against the class starting at p[pi] == '['. Sets `next` to the index after the
// closing ']' (or the pattern end if the class is unterminated, as Redis does).
bool matchClass(std::string_view p, std::size_t pi, unsigned char ch, std::size_t& next) noexcept {
    std::size_t i = pi + 1;
    bool negate = false;
    if (i < p.size() && p[i] == '^') {
        negate = true;
        ++i;
    }
    bool matched = false;
    while (i < p.size() && p[i] != ']') {
        if (p[i] == '\\' && i + 1 < p.size()) {
            ++i;
            if (static_cast<unsigned char>(p[i]) == ch) matched = true;
            ++i;
        } else if (i + 2 < p.size() && p[i + 1] == '-' && p[i + 2] != ']') {
            unsigned char lo = static_cast<unsigned char>(p[i]);
            unsigned char hi = static_cast<unsigned char>(p[i + 2]);
            if (lo > hi) std::swap(lo, hi);
            if (ch >= lo && ch <= hi) matched = true;
            i += 3;
        } else {
            if (static_cast<unsigned char>(p[i]) == ch) matched = true;
            ++i;
        }
    }
    next = i < p.size() ? i + 1 : i;
    return matched != negate;
}

}  // namespace

bool globMatch(std::string_view p, std::string_view s) noexcept {
    constexpr std::size_t kNone = static_cast<std::size_t>(-1);
    std::size_t pi = 0, si = 0, starPi = kNone, starSi = 0;
    while (si < s.size()) {
        if (pi < p.size()) {
            const char c = p[pi];
            if (c == '*') {  // remember where the star is; first try matching it against nothing
                starPi = pi++;
                starSi = si;
                continue;
            }
            if (c == '?') {
                ++pi;
                ++si;
                continue;
            }
            if (c == '[') {
                std::size_t next = 0;
                if (matchClass(p, pi, static_cast<unsigned char>(s[si]), next)) {
                    pi = next;
                    ++si;
                    continue;
                }
            } else if (c == '\\' && pi + 1 < p.size()) {
                if (p[pi + 1] == s[si]) {
                    pi += 2;
                    ++si;
                    continue;
                }
            } else if (c == s[si]) {
                ++pi;
                ++si;
                continue;
            }
        }
        if (starPi != kNone) {  // mismatch: let the last star swallow one more character and retry
            pi = starPi + 1;
            si = ++starSi;
            continue;
        }
        return false;
    }
    while (pi < p.size() && p[pi] == '*') ++pi;
    return pi == p.size();
}

std::string randomHex(std::size_t chars) {
    static thread_local std::mt19937_64 rng{std::random_device{}()};
    static const char* digits = "0123456789abcdef";
    std::string s;
    s.reserve(chars);
    for (std::size_t i = 0; i < chars; ++i) s.push_back(digits[rng() & 15u]);
    return s;
}

// ---- files ---------------------------------------------------------------------------------
bool fileExists(const std::string& path) {
    std::error_code ec;
    return std::filesystem::is_regular_file(path, ec);
}

std::uint64_t fileSize(const std::string& path) {
    std::error_code ec;
    const auto n = std::filesystem::file_size(path, ec);
    if (ec) throw Error(path + ": cannot stat: " + ec.message());
    return n;
}

std::string readFile(const std::string& path) {
    std::ifstream f(path, std::ios::binary);
    if (!f) throw Error(path + ": cannot open for reading");
    std::string data((std::istreambuf_iterator<char>(f)), std::istreambuf_iterator<char>());
    if (f.bad()) throw Error(path + ": read error");
    return data;
}

void writeAll(int fd, const char* data, std::size_t n) {
    while (n > 0) {
        const ssize_t w = ::write(fd, data, n);
        if (w < 0) {
            if (errno == EINTR) continue;
            throw Error(std::string("write failed: ") + std::strerror(errno));
        }
        data += w;
        n -= static_cast<std::size_t>(w);
    }
}

void fsyncDirOf(const std::string& path) {
    auto dir = std::filesystem::path(path).parent_path();
    if (dir.empty()) dir = ".";
    const int fd = ::open(dir.c_str(), O_RDONLY);
    if (fd >= 0) {
        ::fsync(fd);
        ::close(fd);
    }
}

std::string joinPath(const std::string& dir, const std::string& name) {
    if (dir.empty() || dir == ".") return name;
    return (std::filesystem::path(dir) / name).string();
}

// ---- logging -------------------------------------------------------------------------------
namespace {
LogLevel g_level = LogLevel::Info;
}

void setLogLevel(LogLevel level) { g_level = level; }

void logf(LogLevel level, const char* fmt, ...) {
    if (level < g_level) return;
    char msg[2048];
    va_list ap;
    va_start(ap, fmt);
    std::vsnprintf(msg, sizeof msg, fmt, ap);
    va_end(ap);

    timeval tv{};
    gettimeofday(&tv, nullptr);
    const std::time_t secs = tv.tv_sec;
    std::tm tm{};
    localtime_r(&secs, &tm);
    char ts[32];
    std::strftime(ts, sizeof ts, "%H:%M:%S", &tm);
    const char tag = level == LogLevel::Debug ? 'D' : level == LogLevel::Info ? 'I' : level == LogLevel::Warn ? 'W' : 'E';
    std::fprintf(stderr, "%d %s.%03d %c %s\n", static_cast<int>(getpid()), ts, static_cast<int>(tv.tv_usec / 1000), tag, msg);
}

}  // namespace rl
