#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <filesystem>
#include <fstream>
#include <map>
#include <random>
#include <string>
#include <vector>

#include "rl/aof.hpp"
#include "rl/backlog.hpp"
#include "rl/commands.hpp"
#include "rl/resp.hpp"
#include "rl/snapshot.hpp"
#include "rl/util.hpp"
#include "test.hpp"

using namespace rl;

namespace {

// A canonical text dump of a database for equality checks (hash/set order normalised).
std::map<std::string, std::string> dump(const Database& db) {
    std::map<std::string, std::string> out;
    db.forEachLive([&](const std::string& k, const Value& v, std::optional<std::int64_t> e) {
        std::string d = std::string(typeName(typeOf(v))) + ":";
        switch (typeOf(v)) {
            case Type::String: d += std::get<std::string>(v); break;
            case Type::List:
                for (const auto& x : std::get<ListT>(v)) d += x + "|";
                break;
            case Type::Hash: {
                std::map<std::string, std::string> m(std::get<HashT>(v).begin(), std::get<HashT>(v).end());
                for (const auto& [f, x] : m) d += f + "=" + x + "|";
                break;
            }
            case Type::Set: {
                std::vector<std::string> m(std::get<SetT>(v).begin(), std::get<SetT>(v).end());
                std::sort(m.begin(), m.end());
                for (const auto& x : m) d += x + "|";
                break;
            }
        }
        d += e ? " @" + std::to_string(*e) : " no-ttl";
        out[k] = d;
    });
    return out;
}

void fill(Database& db, std::int64_t t) {
    db.put("str", Value(std::string("hello")));
    db.put("bin", Value(std::string("a\r\n\0b", 5)));
    db.put("empty-string", Value(std::string()));
    db.put("ttl", Value(std::string("x")));
    db.setExpire("ttl", t + 60000);
    db.put("list", Value(ListT{"a", "b", "", "c"}));
    db.put("hash", Value(HashT{{"f1", "v1"}, {"f2", ""}, {"", "empty-field"}}));
    db.put("set", Value(SetT{"m1", "m2", "m3"}));
    db.setExpire("set", t + 1000);
    db.put("dead", Value(std::string("gone")));
    db.setExpire("dead", t - 1);  // already expired: must not be persisted
}

// Replays commands into a database through the real command table.
void replay(Database& db, const Argv& argv) {
    std::string out;
    const Command* cmd = resolveCommand(argv, out);
    if (!cmd) throw Error("replay: bad command " + argv[0]);
    CmdContext ctx(db, argv, out);
    ctx.loading = true;
    cmd->fn(ctx);
    if (!out.empty() && out[0] == '-') throw Error("replay: command failed: " + out);
}

std::string withCrc(std::string body) {
    const std::uint32_t c = crc32(body.data(), body.size());
    body.append(reinterpret_cast<const char*>(&c), 4);
    return body;
}

const std::string kMagic = "RLSNAP01";

}  // namespace

TEST(snapshot_round_trip_preserves_everything) {
    std::int64_t t = 5'000'000;
    Database a([&] { return t; });
    fill(a, t);
    const std::string snap = serializeSnapshot(a);
    Database b([&] { return t; });
    b.put("old", Value(std::string("will be replaced")));
    loadSnapshot(snap, b);
    CHECK(dump(a) == dump(b));
    CHECK(b.peek("old") == nullptr);
    CHECK(b.peek("dead") == nullptr);
    CHECK_EQ(dump(b).size(), 7u);  // str, bin, empty-string, ttl, list, hash, set (not "dead")
    CHECK_EQ(*b.getExpire("ttl"), t + 60000);

    Database empty([&] { return t; });
    Database c([&] { return t; });
    c.put("x", Value(std::string("y")));
    loadSnapshot(serializeSnapshot(empty), c);
    CHECK_EQ(c.size(), 0u);
}

TEST(snapshot_large_dataset_round_trip) {
    std::int64_t t = 1;
    Database a([&] { return t; });
    std::mt19937 rng(5);
    for (int i = 0; i < 3000; ++i) {
        const std::string k = "key" + std::to_string(i);
        switch (i % 4) {
            case 0: a.put(k, Value(std::string(rng() % 3000, 'x'))); break;
            case 1: {
                ListT l;
                for (int j = 0; j < 50; ++j) l.push_back(std::to_string(rng()));
                a.put(k, Value(std::move(l)));
                break;
            }
            case 2: {
                HashT h;
                for (int j = 0; j < 30; ++j) h[std::to_string(rng())] = std::to_string(rng());
                a.put(k, Value(std::move(h)));
                break;
            }
            default: {
                SetT s;
                for (int j = 0; j < 40; ++j) s.insert(std::to_string(rng()));
                a.put(k, Value(std::move(s)));
            }
        }
        if (i % 7 == 0) a.setExpire(k, 1'000'000 + i);
    }
    Database b([&] { return t; });
    loadSnapshot(serializeSnapshot(a), b);
    CHECK(dump(a) == dump(b));
}

TEST(snapshot_file_is_written_atomically) {
    testing::TempDir dir;
    std::int64_t t = 100;
    Database a([&] { return t; });
    fill(a, t);
    const std::string path = dir.file("dump.rls");
    writeSnapshotFile(a, path);
    Database b([&] { return t; });
    loadSnapshot(readFile(path), b);
    CHECK(dump(a) == dump(b));
    std::size_t files = 0;
    for ([[maybe_unused]] auto& e : std::filesystem::directory_iterator(dir.path())) ++files;
    CHECK_EQ(files, 1u);  // no temp file left behind
    CHECK_THROWS(writeSnapshotFile(a, dir.file("no_such_dir/x.rls")), "cannot create");
}

TEST(snapshot_every_single_byte_corruption_is_detected) {
    std::int64_t t = 1000;
    Database a([&] { return t; });
    fill(a, t);
    const std::string good = serializeSnapshot(a);
    Database victim([&] { return t; });
    victim.put("precious", Value(std::string("data")));
    const auto before = dump(victim);
    for (std::size_t i = 0; i < good.size(); ++i) {
        std::string bad = good;
        bad[i] = static_cast<char>(bad[i] ^ 0x5A);
        bool threw = false;
        try {
            loadSnapshot(bad, victim);
        } catch (const Error&) {
            threw = true;
        }
        if (!threw) {
            CHECK(threw);
            std::cerr << "   undetected corruption at byte " << i << "\n";
            return;
        }
        if (dump(victim) != before) {  // a failed load must leave the database untouched
            CHECK(false);
            return;
        }
    }
}

TEST(snapshot_every_truncation_is_detected) {
    std::int64_t t = 1000;
    Database a([&] { return t; });
    fill(a, t);
    const std::string good = serializeSnapshot(a);
    Database victim([&] { return t; });
    for (std::size_t n = 0; n < good.size(); ++n) {
        bool threw = false;
        try {
            loadSnapshot(std::string_view(good).substr(0, n), victim);
        } catch (const Error&) {
            threw = true;
        }
        if (!threw) {
            CHECK(threw);
            std::cerr << "   truncation to " << n << " bytes was accepted\n";
            return;
        }
    }
}

TEST(snapshot_structurally_invalid_but_checksummed_input_is_rejected) {
    Database db;
    db.put("keep", Value(std::string("me")));
    auto rejects = [&](const std::string& body, const char* needle) {
        CHECK_THROWS(loadSnapshot(withCrc(body), db), needle);
        CHECK(db.peek("keep") != nullptr);
    };
    auto u32 = [](std::uint32_t v) { return std::string(reinterpret_cast<const char*>(&v), 4); };
    const std::string entryHeader = std::string("\x01\x00\x00", 3);  // marker, string type, no expire

    rejects(kMagic + std::string("\x07", 1), "bad entry marker");
    rejects(kMagic + std::string("\x01\x09\x00", 3) + u32(1) + "k", "bad type");
    rejects(kMagic + std::string("\x01\x00\x02", 3) + u32(1) + "k", "bad type or flag");
    rejects(kMagic + entryHeader + u32(1000) + "short", "truncated");        // key length lies
    rejects(kMagic + entryHeader + u32(1) + "k" + u32(0xFFFFFFF0u), "truncated");  // value length lies
    rejects(kMagic + std::string("\x01\x01\x00", 3) + u32(1) + "k" + u32(0x7FFFFFFFu), "impossible element count");
    rejects(kMagic + std::string("\x01\x02\x00", 3) + u32(1) + "k" + u32(1000000), "impossible element count");
    rejects(kMagic + entryHeader + u32(1) + "k" + u32(1) + "v" + std::string("\xFF", 1) + "trailing", "trailing bytes");
    rejects(kMagic, "too small");
    rejects(kMagic + entryHeader + u32(1) + "k" + u32(1) + "v", "truncated");  // no end marker
    CHECK_THROWS(loadSnapshot("NOTMAGIC" + std::string(20, '\0'), db), "bad magic");
    CHECK_THROWS(loadSnapshot("", db), "too small");

    // And a well-formed hand-built snapshot loads.
    const std::string ok = withCrc(kMagic + entryHeader + u32(1) + "k" + u32(2) + "vv" + std::string("\xFF", 1));
    loadSnapshot(ok, db);
    CHECK_EQ(std::get<std::string>(*db.find("k")), std::string("vv"));
    CHECK(db.peek("keep") == nullptr);
}

TEST(snapshot_random_garbage_with_a_valid_checksum_never_crashes) {
    std::mt19937 rng(31);
    Database db;
    int accepted = 0;
    for (int iter = 0; iter < 20000; ++iter) {
        std::string body = kMagic;
        const std::size_t n = rng() % 60;
        for (std::size_t i = 0; i < n; ++i) {
            // Bias toward interesting bytes so the parser gets deep into entries.
            static const unsigned char interesting[] = {0x00, 0x01, 0x02, 0x03, 0xFF, 0x04, 0x05};
            body.push_back(rng() % 2 ? static_cast<char>(interesting[rng() % sizeof interesting]) : static_cast<char>(rng() & 0xFF));
        }
        try {
            loadSnapshot(withCrc(body), db);
            ++accepted;
        } catch (const Error&) {
        }
    }
    CHECK(accepted >= 0);  // reaching here without a crash/sanitizer report is the real assertion
}

TEST(aof_load_reports_commands_and_detects_a_truncated_tail) {
    testing::TempDir dir;
    const std::string path = dir.file("a.aof");
    std::string body;
    body += encodeCommand({"SET", "a", "1"});
    body += encodeCommand({"RPUSH", "l", "x", "y"});
    const std::size_t good = body.size();
    const std::string last = encodeCommand({"SET", "b", std::string(1000, 'z')});

    auto load = [&](const std::string& content) {
        {
            std::ofstream(path, std::ios::binary | std::ios::trunc) << content;
        }
        std::vector<Argv> cmds;
        auto r = loadAof(path, [&](Argv&& a) { cmds.push_back(std::move(a)); });
        return std::make_pair(r, cmds);
    };

    {
        auto [r, cmds] = load(body);
        CHECK_EQ(r.commands, 2u);
        CHECK_EQ(r.validBytes, good);
        CHECK(!r.truncatedTail);
        CHECK((cmds[1] == Argv{"RPUSH", "l", "x", "y"}));
    }
    for (std::size_t cut : {std::size_t{1}, std::size_t{4}, std::size_t{10}, last.size() / 2, last.size() - 1}) {
        auto [r, cmds] = load(body + last.substr(0, cut));
        CHECK_EQ(r.commands, 2u);
        CHECK_EQ(r.validBytes, good);  // the file can be cut back to here
        CHECK(r.truncatedTail);
    }
    {
        auto [r, cmds] = load(body + last);
        CHECK_EQ(r.commands, 3u);
        CHECK(!r.truncatedTail);
    }
    {
        auto [r, cmds] = load("");
        CHECK_EQ(r.commands, 0u);
        CHECK(!r.truncatedTail);
    }
    CHECK_THROWS(load(body + "*2\r\n$3\r\nGET\r\nXXXX\r\n"), "corrupt");  // damage in the middle is not a clean crash tail
    CHECK_THROWS(loadAof(dir.file("missing.aof"), [](Argv&&) {}), "cannot open");
    // An exception thrown by the apply callback propagates.
    {
        std::ofstream(path, std::ios::binary | std::ios::trunc) << body;
    }
    CHECK_THROWS(loadAof(path, [](Argv&&) { throw Error("rejected by caller"); }), "rejected by caller");
}

TEST(aof_writer_policies_and_reopen) {
    testing::TempDir dir;
    const std::string path = dir.file("w.aof");
    AofWriter w;
    CHECK(!w.isOpen());
    w.open(path, AofFsync::Always);
    w.append(encodeCommand({"SET", "a", "1"}));
    CHECK(w.pendingBytes() > 0);
    CHECK_EQ(fileSize(path), 0u);  // buffered, not yet written
    w.flush();
    CHECK_EQ(w.pendingBytes(), 0u);
    CHECK_EQ(readFile(path), encodeCommand({"SET", "a", "1"}));

    w.open(path, AofFsync::EverySec);  // reopening appends, never truncates
    w.append(encodeCommand({"SET", "b", "2"}));
    w.flush();
    w.maybeSync(nowMs());  // too soon: must be a harmless no-op
    w.maybeSync(nowMs() + 5000);
    CHECK_EQ(readFile(path), encodeCommand({"SET", "a", "1"}) + encodeCommand({"SET", "b", "2"}));

    // Simulate a rewrite swapping the file, then reopen onto the new one.
    {
        std::ofstream(dir.file("new.aof"), std::ios::binary) << encodeCommand({"SET", "z", "9"});
    }
    std::filesystem::rename(dir.file("new.aof"), path);
    w.reopen();
    w.append(encodeCommand({"SET", "c", "3"}));
    w.syncNow();
    CHECK_EQ(readFile(path), encodeCommand({"SET", "z", "9"}) + encodeCommand({"SET", "c", "3"}));
    w.close();
    CHECK(!w.isOpen());
    CHECK_THROWS(w.open(dir.file("no_dir/x.aof"), AofFsync::No), "cannot open");
}

TEST(aof_rewrite_file_recreates_the_dataset_when_replayed) {
    testing::TempDir dir;
    std::int64_t t = 7'000'000;
    Database a([&] { return t; });
    fill(a, t);
    ListT big;
    for (int i = 0; i < 1000; ++i) big.push_back("e" + std::to_string(i));  // forces several batched RPUSH commands
    a.put("biglist", Value(big));
    HashT bigh;
    for (int i = 0; i < 500; ++i) bigh["f" + std::to_string(i)] = "v" + std::to_string(i);
    a.put("bighash", Value(bigh));
    a.setExpire("bighash", t + 12345);
    SetT bigs;
    for (int i = 0; i < 700; ++i) bigs.insert("m" + std::to_string(i));
    a.put("bigset", Value(bigs));

    const std::string path = dir.file("rewrite.aof");
    writeAofRewriteFile(a, path);
    Database b([&] { return t; });
    const auto res = loadAof(path, [&](Argv&& cmd) { replay(b, cmd); });
    CHECK(!res.truncatedTail);
    CHECK(res.commands > 20);
    CHECK(dump(a) == dump(b));
    CHECK_THROWS(writeAofRewriteFile(a, dir.file("no_dir/x")), "cannot create");
}

TEST(backlog_matches_a_simple_model_under_random_appends) {
    std::mt19937 rng(8);
    for (std::size_t cap : {std::size_t{1}, std::size_t{7}, std::size_t{16}, std::size_t{100}}) {
        ReplBacklog b(cap);
        std::string stream;  // model: every byte ever appended
        std::uint64_t base = 0;
        for (int step = 0; step < 400; ++step) {
            if (rng() % 50 == 0) {
                base = stream.size() + 1000;  // reset(offset): pretend the stream continues from here
                stream.assign(static_cast<std::size_t>(0), 'x');
                b.reset(base);
            }
            std::string chunk(rng() % (cap * 3 + 1), '\0');
            for (auto& c : chunk) c = static_cast<char>('a' + rng() % 26);
            b.append(chunk.data(), chunk.size());
            stream += chunk;
            const std::uint64_t offset = base + stream.size();
            CHECK_EQ(b.offset(), offset);
            const std::size_t hist = std::min(cap, stream.size());
            CHECK_EQ(b.historyBytes(), hist);
            for (std::uint64_t from = base; from <= offset; ++from) {
                const bool should = offset - from <= hist;
                if (b.canServe(from) != should) {
                    CHECK_EQ(b.canServe(from), should);
                    return;
                }
                if (should && b.readFrom(from) != stream.substr(static_cast<std::size_t>(from - base))) {
                    CHECK(false);
                    std::cerr << "   cap=" << cap << " step=" << step << " from=" << from << "\n";
                    return;
                }
            }
            CHECK(!b.canServe(offset + 1));                    // cannot serve bytes that do not exist yet
            if (offset > base + hist) CHECK(!b.canServe(base + (offset - base - hist) - 1));  // just overwritten
        }
    }
}
