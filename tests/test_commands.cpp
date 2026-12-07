#include <algorithm>
#include <map>
#include <set>
#include <string>
#include <vector>

#include "rl/commands.hpp"
#include "rl/resp.hpp"
#include "rl/util.hpp"
#include "test.hpp"

using namespace rl;

namespace {

// Runs commands against a database with a controllable clock and records what each command
// would append to the AOF / replication stream.
struct H {
    std::int64_t t = 1'000'000;
    Database db{[this] { return t; }};
    std::vector<Argv> propagated;  // propagation of the most recent command
    int dirty = 0;

    std::string run(Argv argv) {
        std::string out;
        const Command* cmd = resolveCommand(argv, out);
        propagated.clear();
        dirty = 0;
        if (!cmd) return out;
        CmdContext ctx(db, argv, out);
        cmd->fn(ctx);
        dirty = ctx.dirty;
        propagated = collectPropagation(*cmd, ctx);
        return out;
    }
};

// Decodes a flat array reply of bulk strings / ints into strings; "(nil)" for null bulks.
std::vector<std::string> arrayOf(const std::string& reply) {
    std::vector<std::string> out;
    std::size_t i = 0;
    auto line = [&]() {
        const std::size_t e = reply.find("\r\n", i);
        std::string l = reply.substr(i, e - i);
        i = e + 2;
        return l;
    };
    std::string head = line();
    if (head == "*-1") return {"(nil-array)"};
    const long n = std::stol(head.substr(1));
    for (long k = 0; k < n; ++k) {
        std::string l = line();
        if (l[0] == '$') {
            const long len = std::stol(l.substr(1));
            if (len < 0) {
                out.push_back("(nil)");
            } else {
                out.push_back(reply.substr(i, static_cast<std::size_t>(len)));
                i += static_cast<std::size_t>(len) + 2;
            }
        } else {
            out.push_back(l.substr(1));
        }
    }
    return out;
}

std::set<std::string> setOf(const std::string& reply) {
    auto v = arrayOf(reply);
    return {v.begin(), v.end()};
}

const char* WT = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
const char* NOTINT = "-ERR value is not an integer or out of range\r\n";

}  // namespace

TEST(cmd_dispatch_errors_and_case_insensitivity) {
    H h;
    CHECK_REPLY(h.run({"PING"}), "+PONG\r\n");
    CHECK_REPLY(h.run({"pInG", "hi"}), "$2\r\nhi\r\n");
    CHECK_REPLY(h.run({"ping", "a", "b"}), "-ERR wrong number of arguments for 'ping' command\r\n");
    CHECK_REPLY(h.run({"get"}), "-ERR wrong number of arguments for 'get' command\r\n");
    CHECK_REPLY(h.run({"get", "a", "b"}), "-ERR wrong number of arguments for 'get' command\r\n");
    CHECK_REPLY(h.run({"set", "a"}), "-ERR wrong number of arguments for 'set' command\r\n");
    CHECK_REPLY(h.run({"frobnicate", "x", "y"}), "-ERR unknown command 'frobnicate', with args beginning with: 'x' 'y' \r\n");
    CHECK_REPLY(h.run({std::string(100, 'q')}).substr(0, 25), "-ERR unknown command 'qqq");
    CHECK_REPLY(h.run({"ECHO", "hello"}), "$5\r\nhello\r\n");
    CHECK_REPLY(h.run({"SELECT", "0"}), "+OK\r\n");
    CHECK_REPLY(h.run({"SELECT", "3"}), "-ERR DB index is out of range\r\n");
    CHECK_REPLY(h.run({"SELECT", "x"}), NOTINT);
    CHECK_REPLY(h.run({"COMMAND"}), "*0\r\n");
    CHECK(h.run({"TIME"}).rfind("*2\r\n", 0) == 0);
}

TEST(cmd_set_get_basic_and_options) {
    H h;
    CHECK_REPLY(h.run({"GET", "a"}), "$-1\r\n");
    CHECK_REPLY(h.run({"SET", "a", "1"}), "+OK\r\n");
    CHECK((h.propagated == std::vector<Argv>{{"SET", "a", "1"}}));
    CHECK_REPLY(h.run({"GET", "a"}), "$1\r\n1\r\n");
    CHECK(h.propagated.empty());  // reads replicate nothing

    CHECK_REPLY(h.run({"SET", "a", "2", "NX"}), "$-1\r\n");  // exists
    CHECK(h.propagated.empty());
    CHECK_REPLY(h.run({"SET", "b", "x", "XX"}), "$-1\r\n");  // missing
    CHECK_REPLY(h.run({"SET", "b", "x", "NX"}), "+OK\r\n");
    CHECK((h.propagated == std::vector<Argv>{{"SET", "b", "x"}}));  // NX is not replicated
    CHECK_REPLY(h.run({"SET", "b", "y", "xx"}), "+OK\r\n");         // options are case-insensitive
    CHECK_REPLY(h.run({"GET", "b"}), "$1\r\ny\r\n");

    CHECK_REPLY(h.run({"SET", "a", "1", "NX", "XX"}), "-ERR syntax error\r\n");
    CHECK_REPLY(h.run({"SET", "a", "1", "XX", "NX"}), "-ERR syntax error\r\n");
    CHECK_REPLY(h.run({"SET", "a", "1", "BOGUS"}), "-ERR syntax error\r\n");
    CHECK_REPLY(h.run({"SET", "a", "1", "EX"}), "-ERR syntax error\r\n");
    CHECK_REPLY(h.run({"SET", "a", "1", "EX", "5", "PX", "5"}), "-ERR syntax error\r\n");
    CHECK_REPLY(h.run({"SET", "a", "1", "EX", "5", "KEEPTTL"}), "-ERR syntax error\r\n");
    CHECK_REPLY(h.run({"SET", "a", "1", "KEEPTTL", "EX", "5"}), "-ERR syntax error\r\n");
    CHECK_REPLY(h.run({"SET", "a", "1", "EX", "abc"}), NOTINT);
    CHECK_REPLY(h.run({"SET", "a", "1", "EX", "0"}), "-ERR invalid expire time in 'set' command\r\n");
    CHECK_REPLY(h.run({"SET", "a", "1", "PX", "-5"}), "-ERR invalid expire time in 'set' command\r\n");
    CHECK_REPLY(h.run({"SET", "a", "1", "EX", "9223372036854775807"}), "-ERR invalid expire time in 'set' command\r\n");
    CHECK_REPLY(h.run({"GET", "a"}), "$1\r\n1\r\n");  // none of the failures touched the value
}

TEST(cmd_set_ttl_variants_are_rewritten_to_absolute_deadlines) {
    H h;  // t = 1,000,000
    CHECK_REPLY(h.run({"SET", "a", "1", "EX", "10"}), "+OK\r\n");
    CHECK((h.propagated == std::vector<Argv>{{"SET", "a", "1", "PXAT", "1010000"}}));
    CHECK_REPLY(h.run({"TTL", "a"}), ":10\r\n");
    CHECK_REPLY(h.run({"PTTL", "a"}), ":10000\r\n");
    h.t += 5400;
    CHECK_REPLY(h.run({"PTTL", "a"}), ":4600\r\n");
    CHECK_REPLY(h.run({"TTL", "a"}), ":5\r\n");  // 4.6 s rounds to 5

    CHECK_REPLY(h.run({"SET", "b", "1", "PX", "1500"}), "+OK\r\n");
    CHECK((h.propagated == std::vector<Argv>{{"SET", "b", "1", "PXAT", "1006900"}}));
    CHECK_REPLY(h.run({"SET", "c", "1", "EXAT", "1100"}), "+OK\r\n");
    CHECK((h.propagated == std::vector<Argv>{{"SET", "c", "1", "PXAT", "1100000"}}));
    CHECK_REPLY(h.run({"SET", "d", "1", "PXAT", "1234567"}), "+OK\r\n");
    CHECK_REPLY(h.run({"PTTL", "d"}), ":" + toStr(1234567 - h.t) + "\r\n");

    // A plain SET removes the TTL; KEEPTTL preserves it.
    CHECK_REPLY(h.run({"SET", "a", "2", "KEEPTTL"}), "+OK\r\n");
    CHECK((h.propagated == std::vector<Argv>{{"SET", "a", "2", "KEEPTTL"}}));
    CHECK_REPLY(h.run({"PTTL", "a"}), ":4600\r\n");
    CHECK_REPLY(h.run({"SET", "a", "3"}), "+OK\r\n");
    CHECK_REPLY(h.run({"TTL", "a"}), ":-1\r\n");
}

TEST(cmd_set_with_a_deadline_in_the_past_deletes_the_key) {
    H h;
    h.run({"SET", "a", "old"});
    CHECK_REPLY(h.run({"SET", "a", "new", "PXAT", "999000"}), "+OK\r\n");  // 1,000 ms in the past
    CHECK_REPLY(h.run({"GET", "a"}), "$-1\r\n");
    CHECK_REPLY(h.run({"EXISTS", "a"}), ":0\r\n");
    h.run({"SET", "a", "new", "PXAT", "999000"});
    CHECK((h.propagated == std::vector<Argv>{{"DEL", "a"}}));
}

TEST(cmd_lazy_expiry_replicates_an_explicit_del) {
    H h;
    h.run({"SET", "a", "1", "PX", "1000"});
    h.t += 1000;  // deadline reached
    CHECK_REPLY(h.run({"GET", "a"}), "$-1\r\n");
    CHECK((h.propagated == std::vector<Argv>{{"DEL", "a"}}));  // even though GET is a read

    // DEL must come BEFORE the command's own effect, or replicas would end up without the new key.
    h.run({"SET", "b", "1", "PX", "10"});
    h.t += 10;
    CHECK_REPLY(h.run({"INCR", "b"}), ":1\r\n");  // the expired key is gone, so INCR starts from 0
    CHECK_EQ(h.propagated.size(), 2u);
    CHECK((h.propagated[0] == Argv{"DEL", "b"}));
    CHECK((h.propagated[1] == Argv{"INCR", "b"}));
}

TEST(cmd_incr_family) {
    H h;
    CHECK_REPLY(h.run({"INCR", "n"}), ":1\r\n");
    CHECK_REPLY(h.run({"INCR", "n"}), ":2\r\n");
    CHECK_REPLY(h.run({"DECR", "n"}), ":1\r\n");
    CHECK_REPLY(h.run({"INCRBY", "n", "10"}), ":11\r\n");
    CHECK_REPLY(h.run({"DECRBY", "n", "20"}), ":-9\r\n");
    CHECK_REPLY(h.run({"INCRBY", "n", "abc"}), NOTINT);
    CHECK_REPLY(h.run({"GET", "n"}), "$2\r\n-9\r\n");

    h.run({"SET", "s", "abc"});
    CHECK_REPLY(h.run({"INCR", "s"}), NOTINT);
    h.run({"SET", "s", " 5"});
    CHECK_REPLY(h.run({"INCR", "s"}), NOTINT);  // surrounding spaces are not integers
    h.run({"SET", "big", "9223372036854775807"});
    CHECK_REPLY(h.run({"INCR", "big"}), "-ERR increment or decrement would overflow\r\n");
    CHECK_REPLY(h.run({"GET", "big"}), "$19\r\n9223372036854775807\r\n");
    h.run({"SET", "small", "-9223372036854775808"});
    CHECK_REPLY(h.run({"DECR", "small"}), "-ERR increment or decrement would overflow\r\n");
    CHECK_REPLY(h.run({"DECRBY", "n", "-9223372036854775808"}), "-ERR decrement would overflow\r\n");
    CHECK(h.dirty == 0);

    h.run({"RPUSH", "l", "x"});
    CHECK_REPLY(h.run({"INCR", "l"}), WT);

    // Modifying a number keeps its TTL.
    h.run({"SET", "t", "5", "EX", "100"});
    h.run({"INCR", "t"});
    CHECK_REPLY(h.run({"TTL", "t"}), ":100\r\n");
}

TEST(cmd_append_strlen_mset_mget) {
    H h;
    CHECK_REPLY(h.run({"APPEND", "a", "hello"}), ":5\r\n");
    CHECK_REPLY(h.run({"APPEND", "a", " world"}), ":11\r\n");
    CHECK_REPLY(h.run({"GET", "a"}), "$11\r\nhello world\r\n");
    CHECK_REPLY(h.run({"STRLEN", "a"}), ":11\r\n");
    CHECK_REPLY(h.run({"STRLEN", "missing"}), ":0\r\n");
    CHECK_REPLY(h.run({"MSET", "x", "1", "y", "2"}), "+OK\r\n");
    CHECK_REPLY(h.run({"MSET", "x", "1", "y"}), "-ERR wrong number of arguments for 'mset' command\r\n");
    h.run({"RPUSH", "l", "e"});
    CHECK_REPLY(h.run({"MGET", "x", "nope", "y", "l"}), "*4\r\n$1\r\n1\r\n$-1\r\n$1\r\n2\r\n$-1\r\n");  // wrong type -> nil
    CHECK_REPLY(h.run({"APPEND", "l", "z"}), WT);
    CHECK_REPLY(h.run({"STRLEN", "l"}), WT);
    CHECK_REPLY(h.run({"GET", "l"}), WT);
}

TEST(cmd_del_exists_type_dbsize_flush) {
    H h;
    h.run({"SET", "a", "1"});
    h.run({"RPUSH", "l", "1"});
    h.run({"HSET", "h", "f", "v"});
    h.run({"SADD", "s", "m"});
    CHECK_REPLY(h.run({"TYPE", "a"}), "+string\r\n");
    CHECK_REPLY(h.run({"TYPE", "l"}), "+list\r\n");
    CHECK_REPLY(h.run({"TYPE", "h"}), "+hash\r\n");
    CHECK_REPLY(h.run({"TYPE", "s"}), "+set\r\n");
    CHECK_REPLY(h.run({"TYPE", "zz"}), "+none\r\n");
    CHECK_REPLY(h.run({"EXISTS", "a", "a", "zz", "l"}), ":3\r\n");  // repeats count each time
    CHECK_REPLY(h.run({"DBSIZE"}), ":4\r\n");
    CHECK_REPLY(h.run({"DEL", "a", "zz", "l"}), ":2\r\n");
    CHECK(h.dirty == 1);
    CHECK_REPLY(h.run({"DEL", "zz"}), ":0\r\n");
    CHECK(h.propagated.empty());  // deleting nothing replicates nothing
    CHECK_REPLY(h.run({"FLUSHALL"}), "+OK\r\n");
    CHECK_REPLY(h.run({"DBSIZE"}), ":0\r\n");
    h.run({"SET", "a", "1"});
    CHECK_REPLY(h.run({"FLUSHDB", "ASYNC"}), "+OK\r\n");
    CHECK_REPLY(h.run({"FLUSHDB", "WHATEVER"}), "-ERR syntax error\r\n");
}

TEST(cmd_keys_glob) {
    H h;
    for (const char* k : {"a", "ab", "abc", "b", "user:1:name", "user:22:name"}) h.run({"SET", k, "v"});
    CHECK((setOf(h.run({"KEYS", "*"})) == std::set<std::string>{"a", "ab", "abc", "b", "user:1:name", "user:22:name"}));
    CHECK((setOf(h.run({"KEYS", "a*"})) == std::set<std::string>{"a", "ab", "abc"}));
    CHECK((setOf(h.run({"KEYS", "a?"})) == std::set<std::string>{"ab"}));
    CHECK((setOf(h.run({"KEYS", "user:*:name"})) == std::set<std::string>{"user:1:name", "user:22:name"}));
    CHECK((setOf(h.run({"KEYS", "[ab]"})) == std::set<std::string>{"a", "b"}));
    CHECK_REPLY(h.run({"KEYS", "zzz*"}), "*0\r\n");
    h.run({"SET", "gone", "v", "PX", "5"});
    h.t += 5;
    CHECK(setOf(h.run({"KEYS", "gone"})).empty());  // expired keys are not listed
}

TEST(cmd_expire_family) {
    H h;  // t = 1,000,000
    h.run({"SET", "a", "1"});
    CHECK_REPLY(h.run({"EXPIRE", "a", "100"}), ":1\r\n");
    CHECK((h.propagated == std::vector<Argv>{{"PEXPIREAT", "a", "1100000"}}));
    CHECK_REPLY(h.run({"TTL", "a"}), ":100\r\n");
    CHECK_REPLY(h.run({"PEXPIRE", "a", "2500"}), ":1\r\n");
    CHECK((h.propagated == std::vector<Argv>{{"PEXPIREAT", "a", "1002500"}}));
    CHECK_REPLY(h.run({"EXPIREAT", "a", "1200"}), ":1\r\n");
    CHECK_REPLY(h.run({"PTTL", "a"}), ":200000\r\n");
    CHECK_REPLY(h.run({"PEXPIREAT", "a", "1050000"}), ":1\r\n");
    CHECK_REPLY(h.run({"PTTL", "a"}), ":50000\r\n");
    CHECK_REPLY(h.run({"PERSIST", "a"}), ":1\r\n");
    CHECK_REPLY(h.run({"PERSIST", "a"}), ":0\r\n");
    CHECK_REPLY(h.run({"TTL", "a"}), ":-1\r\n");
    CHECK_REPLY(h.run({"TTL", "missing"}), ":-2\r\n");
    CHECK_REPLY(h.run({"PTTL", "missing"}), ":-2\r\n");
    CHECK_REPLY(h.run({"EXPIRE", "missing", "10"}), ":0\r\n");
    CHECK(h.propagated.empty());

    // A deadline that is not in the future deletes the key immediately and replicates DEL.
    CHECK_REPLY(h.run({"EXPIRE", "a", "0"}), ":1\r\n");
    CHECK((h.propagated == std::vector<Argv>{{"DEL", "a"}}));
    CHECK_REPLY(h.run({"EXISTS", "a"}), ":0\r\n");
    h.run({"SET", "b", "1"});
    CHECK_REPLY(h.run({"EXPIREAT", "b", "1000"}), ":1\r\n");  // exactly now: expired
    CHECK_REPLY(h.run({"EXISTS", "b"}), ":0\r\n");
    h.run({"SET", "c", "1"});
    CHECK_REPLY(h.run({"EXPIRE", "c", "-5"}), ":1\r\n");
    CHECK_REPLY(h.run({"GET", "c"}), "$-1\r\n");

    h.run({"SET", "d", "1"});
    CHECK_REPLY(h.run({"EXPIRE", "d", "x"}), NOTINT);
    CHECK_REPLY(h.run({"EXPIRE", "d", "9223372036854775807"}), "-ERR invalid expire time in 'expire' command\r\n");
    CHECK_REPLY(h.run({"PEXPIRE", "d", "9223372036854775807"}), "-ERR invalid expire time in 'pexpire' command\r\n");
    CHECK_REPLY(h.run({"EXPIREAT", "d", "9223372036854775807"}), "-ERR invalid expire time in 'expireat' command\r\n");
    CHECK_REPLY(h.run({"TTL", "d"}), ":-1\r\n");  // failures changed nothing
}

TEST(cmd_ttl_survives_value_type_changes_correctly) {
    H h;
    h.run({"RPUSH", "l", "a", "b"});
    h.run({"EXPIRE", "l", "50"});
    CHECK_REPLY(h.run({"RPUSH", "l", "c"}), ":3\r\n");
    CHECK_REPLY(h.run({"TTL", "l"}), ":50\r\n");  // pushing keeps the TTL
    h.run({"LPOP", "l", "3"});                    // emptying the list removes the key and its TTL
    CHECK_REPLY(h.run({"TTL", "l"}), ":-2\r\n");
    CHECK_REPLY(h.run({"RPUSH", "l", "x"}), ":1\r\n");
    CHECK_REPLY(h.run({"TTL", "l"}), ":-1\r\n");  // a re-created key has no stale TTL
}

TEST(cmd_lists) {
    H h;
    CHECK_REPLY(h.run({"RPUSH", "l", "a", "b", "c"}), ":3\r\n");
    CHECK_REPLY(h.run({"LPUSH", "l", "z", "y"}), ":5\r\n");  // y z a b c (each pushed to the head in turn)
    CHECK((arrayOf(h.run({"LRANGE", "l", "0", "-1"})) == std::vector<std::string>{"y", "z", "a", "b", "c"}));
    CHECK((arrayOf(h.run({"LRANGE", "l", "-2", "-1"})) == std::vector<std::string>{"b", "c"}));
    CHECK((arrayOf(h.run({"LRANGE", "l", "1", "2"})) == std::vector<std::string>{"z", "a"}));
    CHECK((arrayOf(h.run({"LRANGE", "l", "-100", "100"})).size() == 5));
    CHECK_REPLY(h.run({"LRANGE", "l", "5", "10"}), "*0\r\n");
    CHECK_REPLY(h.run({"LRANGE", "l", "3", "1"}), "*0\r\n");
    CHECK_REPLY(h.run({"LRANGE", "missing", "0", "-1"}), "*0\r\n");
    CHECK_REPLY(h.run({"LRANGE", "l", "x", "1"}), NOTINT);
    CHECK_REPLY(h.run({"LLEN", "l"}), ":5\r\n");
    CHECK_REPLY(h.run({"LLEN", "missing"}), ":0\r\n");
    CHECK_REPLY(h.run({"LINDEX", "l", "0"}), "$1\r\ny\r\n");
    CHECK_REPLY(h.run({"LINDEX", "l", "-1"}), "$1\r\nc\r\n");
    CHECK_REPLY(h.run({"LINDEX", "l", "9"}), "$-1\r\n");
    CHECK_REPLY(h.run({"LINDEX", "l", "-9"}), "$-1\r\n");

    CHECK_REPLY(h.run({"LPOP", "l"}), "$1\r\ny\r\n");
    CHECK_REPLY(h.run({"RPOP", "l"}), "$1\r\nc\r\n");
    CHECK((arrayOf(h.run({"LPOP", "l", "2"})) == std::vector<std::string>{"z", "a"}));
    CHECK_REPLY(h.run({"LPOP", "l", "0"}), "*0\r\n");
    CHECK(h.dirty == 0);
    CHECK_REPLY(h.run({"LPOP", "l", "-1"}), "-ERR value is out of range, must be positive\r\n");
    CHECK((arrayOf(h.run({"RPOP", "l", "10"})) == std::vector<std::string>{"b"}));  // asks for more than exist
    CHECK_REPLY(h.run({"EXISTS", "l"}), ":0\r\n");                                  // an emptied list is deleted
    CHECK_REPLY(h.run({"LPOP", "l"}), "$-1\r\n");
    CHECK_REPLY(h.run({"LPOP", "l", "2"}), "*-1\r\n");
    CHECK_REPLY(h.run({"LPOP", "l", "1", "2"}), "-ERR wrong number of arguments for 'lpop' command\r\n");

    h.run({"SET", "str", "v"});
    for (auto cmd : std::vector<Argv>{{"LPUSH", "str", "x"}, {"RPOP", "str"}, {"LLEN", "str"}, {"LRANGE", "str", "0", "1"}, {"LINDEX", "str", "0"}})
        CHECK_REPLY(h.run(cmd), WT);
}

TEST(cmd_hashes) {
    H h;
    CHECK_REPLY(h.run({"HSET", "h", "a", "1", "b", "2"}), ":2\r\n");
    CHECK_REPLY(h.run({"HSET", "h", "a", "9", "c", "3"}), ":1\r\n");  // only c is new
    CHECK_REPLY(h.run({"HGET", "h", "a"}), "$1\r\n9\r\n");
    CHECK_REPLY(h.run({"HGET", "h", "zz"}), "$-1\r\n");
    CHECK_REPLY(h.run({"HGET", "missing", "a"}), "$-1\r\n");
    CHECK_REPLY(h.run({"HLEN", "h"}), ":3\r\n");
    CHECK_REPLY(h.run({"HEXISTS", "h", "b"}), ":1\r\n");
    CHECK_REPLY(h.run({"HEXISTS", "h", "zz"}), ":0\r\n");
    auto all = arrayOf(h.run({"HGETALL", "h"}));
    CHECK_EQ(all.size(), 6u);
    std::map<std::string, std::string> m;
    for (std::size_t i = 0; i + 1 < all.size(); i += 2) m[all[i]] = all[i + 1];
    CHECK((m == std::map<std::string, std::string>{{"a", "9"}, {"b", "2"}, {"c", "3"}}));
    CHECK_REPLY(h.run({"HDEL", "h", "a", "zz"}), ":1\r\n");
    CHECK_REPLY(h.run({"HDEL", "h", "b", "c"}), ":2\r\n");
    CHECK_REPLY(h.run({"EXISTS", "h"}), ":0\r\n");  // last field removed => key removed
    CHECK_REPLY(h.run({"HGETALL", "h"}), "*0\r\n");
    CHECK_REPLY(h.run({"HDEL", "h", "a"}), ":0\r\n");
    CHECK_REPLY(h.run({"HMSET", "h2", "x", "1", "y", "2"}), "+OK\r\n");
    CHECK_REPLY(h.run({"HSET", "h2", "x"}), "-ERR wrong number of arguments for 'hset' command\r\n");
    CHECK_REPLY(h.run({"HSET", "h2", "x", "1", "y"}), "-ERR wrong number of arguments for 'hset' command\r\n");
    h.run({"SET", "str", "v"});
    for (auto cmd : std::vector<Argv>{{"HSET", "str", "a", "1"}, {"HGET", "str", "a"}, {"HDEL", "str", "a"}, {"HGETALL", "str"}, {"HLEN", "str"}, {"HEXISTS", "str", "a"}})
        CHECK_REPLY(h.run(cmd), WT);
}

TEST(cmd_sets_and_spop_replicates_the_outcome) {
    H h;
    CHECK_REPLY(h.run({"SADD", "s", "a", "b", "a"}), ":2\r\n");
    CHECK_REPLY(h.run({"SADD", "s", "a"}), ":0\r\n");
    CHECK(h.propagated.empty());  // nothing added => nothing replicated
    CHECK_REPLY(h.run({"SCARD", "s"}), ":2\r\n");
    CHECK_REPLY(h.run({"SISMEMBER", "s", "a"}), ":1\r\n");
    CHECK_REPLY(h.run({"SISMEMBER", "s", "q"}), ":0\r\n");
    CHECK((setOf(h.run({"SMEMBERS", "s"})) == std::set<std::string>{"a", "b"}));
    CHECK_REPLY(h.run({"SREM", "s", "a", "q"}), ":1\r\n");
    CHECK_REPLY(h.run({"SREM", "s", "b"}), ":1\r\n");
    CHECK_REPLY(h.run({"EXISTS", "s"}), ":0\r\n");
    CHECK_REPLY(h.run({"SMEMBERS", "s"}), "*0\r\n");

    h.run({"SADD", "p", "x", "y", "z"});
    const std::string r = h.run({"SPOP", "p"});
    CHECK(r[0] == '$');
    const std::string popped = arrayOf("*1\r\n" + r)[0];
    CHECK_EQ(h.propagated.size(), 1u);
    CHECK((h.propagated[0] == Argv{"SREM", "p", popped}));  // replicas remove the SAME member
    CHECK_REPLY(h.run({"SCARD", "p"}), ":2\r\n");
    CHECK_REPLY(h.run({"SISMEMBER", "p", popped}), ":0\r\n");

    h.run({"SADD", "q", "1", "2", "3", "4", "5"});
    const auto many = arrayOf(h.run({"SPOP", "q", "3"}));
    CHECK_EQ(many.size(), 3u);
    CHECK_EQ(h.propagated.size(), 1u);
    CHECK_EQ(h.propagated[0].size(), 5u);  // SREM q m1 m2 m3
    CHECK((std::set<std::string>(many.begin(), many.end()) == std::set<std::string>(h.propagated[0].begin() + 2, h.propagated[0].end())));
    CHECK((arrayOf(h.run({"SPOP", "q", "100"})).size() == 2));  // more than exist: returns what is left
    CHECK_REPLY(h.run({"EXISTS", "q"}), ":0\r\n");
    CHECK_REPLY(h.run({"SPOP", "q"}), "$-1\r\n");
    CHECK_REPLY(h.run({"SPOP", "q", "2"}), "*0\r\n");

    h.run({"SET", "str", "v"});
    for (auto cmd : std::vector<Argv>{{"SADD", "str", "a"}, {"SREM", "str", "a"}, {"SISMEMBER", "str", "a"}, {"SMEMBERS", "str"}, {"SCARD", "str"}, {"SPOP", "str"}})
        CHECK_REPLY(h.run(cmd), WT);
}

TEST(cmd_spop_is_roughly_uniform_and_survives_sparse_tables) {
    H h;
    std::map<std::string, int> hits;
    for (int i = 0; i < 4000; ++i) {
        h.run({"DEL", "s"});
        h.run({"SADD", "s", "a", "b", "c", "d"});
        hits[arrayOf("*1\r\n" + h.run({"SPOP", "s"}))[0]]++;
    }
    CHECK_EQ(hits.size(), 4u);
    for (auto& [k, n] : hits) CHECK(n > 700 && n < 1300);  // expected 1000 each

    // Grow a big set, remove almost everything, then SPOP: the sparse bucket array must not make it crawl.
    Argv add = {"SADD", "big"};
    for (int i = 0; i < 20000; ++i) add.push_back("m" + std::to_string(i));
    h.run(add);
    Argv rem = {"SREM", "big"};
    for (int i = 1; i < 20000; ++i) rem.push_back("m" + std::to_string(i));
    h.run(rem);
    CHECK_REPLY(h.run({"SPOP", "big"}), "$2\r\nm0\r\n");
}

TEST(cmd_only_dirty_write_commands_replicate) {
    H h;
    h.run({"SET", "a", "1"});
    h.run({"GET", "a"});
    CHECK(h.propagated.empty());
    h.run({"LPUSH", "l", "x"});
    CHECK((h.propagated == std::vector<Argv>{{"LPUSH", "l", "x"}}));  // default: replicate the original
    h.run({"EXISTS", "a"});
    CHECK(h.propagated.empty());
    h.run({"INCR", "a"});
    CHECK((h.propagated == std::vector<Argv>{{"INCR", "a"}}));
    h.run({"INCR", "l"});  // wrong type: failed, so nothing changes and nothing replicates
    CHECK(h.propagated.empty());
}
