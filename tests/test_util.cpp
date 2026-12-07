#include <cstdint>
#include <fstream>
#include <random>
#include <string>

#include "rl/util.hpp"
#include "test.hpp"

using namespace rl;

TEST(crc32_known_vector_and_incremental) {
    const std::string s = "123456789";
    CHECK_EQ(crc32(s.data(), s.size()), 0xCBF43926u);
    const auto part = crc32(s.data(), 4);
    CHECK_EQ(crc32(s.data() + 4, 5, part), 0xCBF43926u);
    CHECK_EQ(crc32("", 0), 0u);
}

TEST(parse_int64_matches_redis_strictness) {
    struct Case {
        const char* text;
        bool ok;
        std::int64_t value;
    };
    const Case cases[] = {
        {"0", true, 0},
        {"1", true, 1},
        {"-1", true, -1},
        {"123456789", true, 123456789},
        {"9223372036854775807", true, INT64_MAX},
        {"-9223372036854775808", true, INT64_MIN},
        {"9223372036854775808", false, 0},
        {"-9223372036854775809", false, 0},
        {"99999999999999999999", false, 0},
        {"", false, 0},
        {"-", false, 0},
        {"+1", false, 0},
        {"01", false, 0},
        {"-0", false, 0},
        {"00", false, 0},
        {" 1", false, 0},
        {"1 ", false, 0},
        {"1.5", false, 0},
        {"1e3", false, 0},
        {"0x10", false, 0},
        {"--1", false, 0},
        {"abc", false, 0},
    };
    for (const auto& c : cases) {
        std::int64_t v = 12345;
        const bool ok = parseInt64(c.text, v);
        CHECK_EQ(ok, c.ok);
        if (c.ok) CHECK_EQ(v, c.value);
    }
    std::int64_t v = 0;
    CHECK(!parseInt64(std::string("1\0" "2", 3), v));  // embedded NUL
}

TEST(to_str_and_upper) {
    CHECK_EQ(toStr(0), std::string("0"));
    CHECK_EQ(toStr(-77), std::string("-77"));
    CHECK_EQ(toStr(INT64_MIN), std::string("-9223372036854775808"));
    CHECK_EQ(upper("SeT mIxEd 12"), std::string("SET MIXED 12"));
}

TEST(glob_known_cases) {
    struct Case {
        const char* pattern;
        const char* text;
        bool match;
    };
    const Case cases[] = {
        {"*", "", true},          {"*", "anything", true},     {"", "", true},        {"", "a", false},
        {"a", "a", true},         {"a", "b", false},           {"a?c", "abc", true},  {"a?c", "ac", false},
        {"a*c", "ac", true},      {"a*c", "abbbc", true},      {"a*c", "abbbd", false}, {"*a*b*", "xxaxxbxx", true},
        {"*a*b*", "xxbxxaxx", false}, {"h[ae]llo", "hello", true}, {"h[ae]llo", "hallo", true}, {"h[ae]llo", "hillo", false},
        {"h[^e]llo", "hallo", true}, {"h[^e]llo", "hello", false}, {"h[a-c]llo", "hbllo", true}, {"h[a-c]llo", "hdllo", false},
        {"h[c-a]llo", "hbllo", true},  // reversed range is swapped
        {"a\\*b", "a*b", true},   {"a\\*b", "aXb", false},     {"a\\?", "a?", true},  {"a\\?", "ab", false},
        {"[a\\]]", "]", true},    {"[a-]", "-", true},         {"user:*:name", "user:42:name", true},
        {"user:*:name", "user:42:nam", false}, {"**", "x", true}, {"a**b", "ab", true}, {"?", "", false},
        {"[", "[", false},        {"[a", "a", true},           {"a\\", "a\\", true},
    };
    for (const auto& c : cases) {
        CHECK_EQ(globMatch(c.pattern, c.text), c.match);
        if (globMatch(c.pattern, c.text) != c.match)
            std::cerr << "   pattern='" << c.pattern << "' text='" << c.text << "'\n";
    }
}

namespace {
// Straightforward recursive reference with the same syntax, to cross-check the iterative matcher.
bool refClass(const std::string& p, std::size_t& pi, unsigned char ch) {
    std::size_t i = pi + 1;
    bool neg = false;
    if (i < p.size() && p[i] == '^') { neg = true; ++i; }
    bool matched = false;
    while (i < p.size() && p[i] != ']') {
        if (p[i] == '\\' && i + 1 < p.size()) {
            ++i;
            if (static_cast<unsigned char>(p[i]) == ch) matched = true;
            ++i;
        } else if (i + 2 < p.size() && p[i + 1] == '-' && p[i + 2] != ']') {
            unsigned char lo = static_cast<unsigned char>(p[i]), hi = static_cast<unsigned char>(p[i + 2]);
            if (lo > hi) std::swap(lo, hi);
            if (ch >= lo && ch <= hi) matched = true;
            i += 3;
        } else {
            if (static_cast<unsigned char>(p[i]) == ch) matched = true;
            ++i;
        }
    }
    pi = i < p.size() ? i + 1 : i;
    return matched != neg;
}

bool refMatch(const std::string& p, std::size_t pi, const std::string& s, std::size_t si) {
    if (pi == p.size()) return si == s.size();
    const char c = p[pi];
    if (c == '*') {
        for (std::size_t k = si; k <= s.size(); ++k)
            if (refMatch(p, pi + 1, s, k)) return true;
        return false;
    }
    if (si == s.size()) return false;
    if (c == '?') return refMatch(p, pi + 1, s, si + 1);
    if (c == '[') {
        std::size_t next = pi;
        return refClass(p, next, static_cast<unsigned char>(s[si])) && refMatch(p, next, s, si + 1);
    }
    if (c == '\\' && pi + 1 < p.size()) return p[pi + 1] == s[si] && refMatch(p, pi + 2, s, si + 1);
    return c == s[si] && refMatch(p, pi + 1, s, si + 1);
}
}  // namespace

TEST(glob_matches_a_recursive_reference_on_random_input) {
    std::mt19937 rng(4242);
    const std::string patAlphabet = "ab*?[]^-\\";
    const std::string txtAlphabet = "ab-]^\\";
    int matches = 0;
    for (int iter = 0; iter < 60000; ++iter) {
        std::string p, s;
        for (std::size_t i = 0, n = rng() % 8; i < n; ++i) p.push_back(patAlphabet[rng() % patAlphabet.size()]);
        for (std::size_t i = 0, n = rng() % 8; i < n; ++i) s.push_back(txtAlphabet[rng() % txtAlphabet.size()]);
        const bool want = refMatch(p, 0, s, 0);
        const bool got = globMatch(p, s);
        matches += want;
        if (want != got) {
            CHECK_EQ(got, want);
            std::cerr << "   pattern='" << p << "' text='" << s << "'\n";
            return;
        }
    }
    CHECK(matches > 3000);  // the random cases are not all trivially false
}

TEST(glob_is_not_exponential_on_adversarial_patterns) {
    const std::string text(5000, 'a');
    const std::string pattern = std::string(40, '*') + "b";  // classic catastrophic-backtracking shape
    CHECK(!globMatch(pattern, text));
    const std::string p2 = "a*a*a*a*a*a*a*a*a*a*a*a*b";
    CHECK(!globMatch(p2, text));
}

TEST(file_helpers) {
    testing::TempDir dir;
    const std::string path = dir.file("f.bin");
    const std::string data("x\0y\r\n", 5);
    {
        std::ofstream(path, std::ios::binary) << data;
    }
    CHECK(fileExists(path));
    CHECK(!fileExists(dir.file("nope")));
    CHECK(!fileExists(dir.path().string()));  // a directory is not a regular file
    CHECK_EQ(fileSize(path), 5u);
    CHECK_EQ(readFile(path), data);
    CHECK_THROWS(readFile(dir.file("nope")), "cannot open");
    CHECK_THROWS(fileSize(dir.file("nope")), "cannot stat");
    CHECK_EQ(joinPath(".", "a"), std::string("a"));
    CHECK_EQ(joinPath("", "a"), std::string("a"));
    CHECK_EQ(joinPath("/tmp/x", "a"), std::string("/tmp/x/a"));
    CHECK_EQ(randomHex(40).size(), 40u);
    CHECK(randomHex(40) != randomHex(40));
}
