#include <random>
#include <string>
#include <vector>

#include "rl/resp.hpp"
#include "rl/util.hpp"
#include "test.hpp"

using namespace rl;

namespace {

// Feeds `stream` to a parser in the given chunk sizes; collects every command and its byte count.
struct Parsed {
    std::vector<Argv> commands;
    std::vector<std::size_t> bytes;
    RespParser::Status last = RespParser::Status::NeedMore;
    std::string error;
};

Parsed feedChunks(const std::string& stream, const std::vector<std::size_t>& chunks, std::size_t maxBulk = std::size_t{512} << 20) {
    RespParser p(maxBulk);
    Parsed r;
    std::size_t pos = 0, ci = 0;
    while (pos < stream.size()) {
        const std::size_t n = std::min(stream.size() - pos, chunks.empty() ? stream.size() : chunks[ci++ % chunks.size()]);
        std::string_view view(stream.data() + pos, n);
        pos += n;
        for (;;) {
            Argv a;
            const auto st = p.parse(view, a);
            r.last = st;
            if (st == RespParser::Status::Ok) {
                r.commands.push_back(std::move(a));
                r.bytes.push_back(p.commandBytes());
                continue;
            }
            break;
        }
        if (r.last == RespParser::Status::Error) {
            r.error = p.error();
            return r;
        }
    }
    return r;
}

Parsed feedWhole(const std::string& s) { return feedChunks(s, {}); }

}  // namespace

TEST(resp_parses_a_multibulk_command) {
    const auto r = feedWhole("*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n");
    CHECK_EQ(r.commands.size(), 1u);
    CHECK((r.commands[0] == Argv{"SET", "key", "value"}));
    CHECK_EQ(r.bytes[0], 33u);
}

TEST(resp_bulk_strings_are_binary_safe) {
    const std::string payload = std::string("a\r\nb\0c", 6) + "\r\n$99\r\n*1\r\n";
    const std::string req = encodeCommand({"SET", "k", payload});
    const auto r = feedWhole(req);
    CHECK_EQ(r.commands.size(), 1u);
    CHECK_EQ(r.commands[0][2], payload);
    CHECK_EQ(r.bytes[0], req.size());
}

TEST(resp_empty_bulk_string_and_empty_requests) {
    const auto r = feedWhole("*2\r\n$4\r\nECHO\r\n$0\r\n\r\n");
    CHECK_EQ(r.commands.size(), 1u);
    CHECK_EQ(r.commands[0][1], std::string());
    const auto e = feedWhole("*0\r\n*-1\r\n\r\n\r\n   \r\n*1\r\n$4\r\nPING\r\n");  // ignored, then one real command
    CHECK_EQ(e.commands.size(), 1u);
    CHECK((e.commands[0] == Argv{"PING"}));
}

TEST(resp_inline_commands) {
    const auto r = feedWhole("SET   a  1\r\nget a\nPING\r\n");
    CHECK_EQ(r.commands.size(), 3u);
    CHECK((r.commands[0] == Argv{"SET", "a", "1"}));
    CHECK((r.commands[1] == Argv{"get", "a"}));
    CHECK_EQ(r.bytes[0], 12u);
    CHECK_EQ(r.bytes[1], 6u);  // bare "\n" terminator
}

TEST(resp_split_inline_quotes_and_escapes) {
    Argv a;
    CHECK(splitInline("set \"hello world\" 'it\\'s'", a));
    CHECK((a == Argv{"set", "hello world", "it's"}));
    CHECK(splitInline("echo \"a\\nb\\x41\\\\\\\"\"", a));
    CHECK_EQ(a[1], std::string("a\nbA\\\""));
    CHECK(splitInline("   ", a));
    CHECK(a.empty());
    CHECK(!splitInline("\"unterminated", a));
    CHECK(!splitInline("'unterminated", a));
    CHECK(!splitInline("\"ab\"cd", a));  // closing quote must be followed by a space
    CHECK(!splitInline("'ab'cd", a));
}

TEST(resp_chunking_never_changes_the_result_fuzz) {
    std::mt19937 rng(777);
    for (int iter = 0; iter < 300; ++iter) {
        std::string stream;
        std::vector<Argv> expected;
        const int ncmd = 1 + static_cast<int>(rng() % 8);
        for (int i = 0; i < ncmd; ++i) {
            Argv cmd;
            const int nargs = 1 + static_cast<int>(rng() % 6);
            for (int j = 0; j < nargs; ++j) {
                std::string arg;
                const std::size_t len = rng() % 40;
                for (std::size_t k = 0; k < len; ++k) arg.push_back(rng() % 5 == 0 ? "\r\n$*"[rng() % 4] : static_cast<char>(rng() & 0xFF));
                cmd.push_back(arg);
            }
            expected.push_back(cmd);
            stream += encodeCommand(cmd);
        }
        // Random chunking, including 1-byte chunks (the worst case: split inside "\r\n").
        std::vector<std::size_t> chunks;
        const int mode = iter % 3;
        for (int i = 0; i < 64; ++i) chunks.push_back(mode == 0 ? 1 : mode == 1 ? 1 + rng() % 7 : 1 + rng() % 200);
        const auto r = feedChunks(stream, chunks);
        CHECK(r.commands == expected);
        std::size_t total = 0;
        for (auto b : r.bytes) total += b;
        CHECK_EQ(total, stream.size());  // byte accounting is exact even across chunks
    }
}

TEST(resp_protocol_errors) {
    auto err = [](const std::string& req, const char* needle) {
        const auto r = feedWhole(req);
        CHECK(r.last == RespParser::Status::Error);
        CHECK(r.error.find(needle) != std::string::npos);
    };
    err("*abc\r\n", "invalid multibulk length");
    err("*2000000\r\n", "invalid multibulk length");
    err("*1\r\nfoo\r\n", "expected '$'");
    err("*1\r\n\r\n", "expected '$'");
    err("*1\r\n$abc\r\n", "invalid bulk length");
    err("*1\r\n$-1\r\n", "invalid bulk length");
    err("*1\r\n$2\r\nabcd\r\n", "bad bulk string terminator");
    err("*1\r\n$3\r\nabc\n\n", "bad bulk string terminator");
    err("*1\r\n$600000000\r\n", "invalid bulk length");  // above the default 512 MB cap
    err(std::string("*") + std::string(300, '1'), "too big");
    err(std::string(70000, 'x'), "too big inline");
    err("get \"unbalanced\r\n", "unbalanced");

    // After an error the parser stays failed.
    RespParser p;
    std::string_view v("*x\r\n");
    Argv a;
    CHECK(p.parse(v, a) == RespParser::Status::Error);
    std::string_view v2("*1\r\n$4\r\nPING\r\n");
    CHECK(p.parse(v2, a) == RespParser::Status::Error);
}

TEST(resp_respects_a_custom_bulk_limit) {
    const auto ok = feedChunks(encodeCommand({"SET", "k", std::string(100, 'x')}), {}, 100);
    CHECK_EQ(ok.commands.size(), 1u);
    const auto bad = feedChunks(encodeCommand({"SET", "k", std::string(101, 'x')}), {}, 100);
    CHECK(bad.last == RespParser::Status::Error);
}

TEST(resp_a_large_bulk_arriving_in_pieces) {
    const std::string big(3 * 1024 * 1024, 'z');
    const auto r = feedChunks(encodeCommand({"SET", "big", big}), {65536});
    CHECK_EQ(r.commands.size(), 1u);
    CHECK_EQ(r.commands[0][2].size(), big.size());
}

TEST(resp_header_claiming_a_huge_bulk_does_not_allocate_it) {
    // The header says 400 MB but we only send the header: the parser must wait, not allocate 400 MB.
    RespParser p;
    std::string_view v("*1\r\n$400000000\r\nabc");
    Argv a;
    CHECK(p.parse(v, a) == RespParser::Status::NeedMore);
    CHECK(!p.idle());
}

TEST(resp_reply_builders) {
    std::string o;
    addSimple(o, "OK");
    addError(o, "ERR bad\r\nthing");
    addInt(o, -42);
    addBulk(o, "hello");
    addBulk(o, "");
    addNull(o);
    addArrayHeader(o, 2);
    addNullArray(o);
    CHECK_REPLY(o, "+OK\r\n-ERR bad  thing\r\n:-42\r\n$5\r\nhello\r\n$0\r\n\r\n$-1\r\n*2\r\n*-1\r\n");
    CHECK_REPLY(encodeCommand({"GET", "k"}), "*2\r\n$3\r\nGET\r\n$1\r\nk\r\n");
}
