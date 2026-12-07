#include "rl/commands.hpp"

#include <sys/time.h>

#include <algorithm>
#include <iterator>
#include <random>

#include "rl/resp.hpp"
#include "rl/util.hpp"

namespace rl {

namespace {

constexpr const char* kWrongType = "WRONGTYPE Operation against a key holding the wrong kind of value";
constexpr const char* kNotInt = "ERR value is not an integer or out of range";
constexpr const char* kSyntax = "ERR syntax error";

std::string lowerName(const std::string& s) {
    std::string r = s;
    for (char& ch : r)
        if (ch >= 'A' && ch <= 'Z') ch = static_cast<char>(ch - 'A' + 'a');
    return r;
}

enum class Got { Missing, Ok, WrongType };

// Looks up `key` expecting alternative T of the Value variant.
template <class T>
Got getAs(Database& db, const std::string& key, T*& out) {
    out = nullptr;
    Value* v = db.find(key);
    if (!v) return Got::Missing;
    out = std::get_if<T>(v);
    return out ? Got::Ok : Got::WrongType;
}

bool wrongType(Got g, CmdContext& c) {
    if (g != Got::WrongType) return false;
    addError(c.out, kWrongType);
    return true;
}

void wrongArity(CmdContext& c) {
    addError(c.out, "ERR wrong number of arguments for '" + lowerName(c.argv[0]) + "' command");
}

// ---- generic / keyspace ------------------------------------------------------------------------

void cmdPing(CmdContext& c) {
    if (c.argv.size() > 2) return wrongArity(c);
    if (c.argv.size() == 2) addBulk(c.out, c.argv[1]);
    else addSimple(c.out, "PONG");
}

void cmdEcho(CmdContext& c) { addBulk(c.out, c.argv[1]); }

void cmdQuit(CmdContext& c) {
    addSimple(c.out, "OK");
    c.closeAfterReply = true;  // reply first, then hang up
}

void cmdSelect(CmdContext& c) {
    std::int64_t n = 0;
    if (!parseInt64(c.argv[1], n)) return addError(c.out, kNotInt);
    if (n != 0) return addError(c.out, "ERR DB index is out of range");  // redis-lite has a single database
    addSimple(c.out, "OK");
}

void cmdCommand(CmdContext& c) { addArrayHeader(c.out, 0); }  // enough for clients that probe on connect

void cmdTime(CmdContext& c) {
    timeval tv{};
    gettimeofday(&tv, nullptr);
    addArrayHeader(c.out, 2);
    addBulk(c.out, toStr(tv.tv_sec));
    addBulk(c.out, toStr(tv.tv_usec));
}

void cmdDel(CmdContext& c) {
    std::int64_t n = 0;
    for (std::size_t i = 1; i < c.argv.size(); ++i)
        if (c.db.find(c.argv[i]) && c.db.erase(c.argv[i])) ++n;
    if (n > 0) ++c.dirty;
    addInt(c.out, n);
}

void cmdExists(CmdContext& c) {
    std::int64_t n = 0;
    for (std::size_t i = 1; i < c.argv.size(); ++i)
        if (c.db.find(c.argv[i])) ++n;  // a repeated key counts each time, like Redis
    addInt(c.out, n);
}

void cmdType(CmdContext& c) {
    const Value* v = c.db.find(c.argv[1]);
    addSimple(c.out, v ? typeName(typeOf(*v)) : "none");
}

void cmdKeys(CmdContext& c) {
    std::vector<const std::string*> hits;
    const std::string& pattern = c.argv[1];
    c.db.forEachLive([&](const std::string& k, const Value&, std::optional<std::int64_t>) {
        if (pattern == "*" || globMatch(pattern, k)) hits.push_back(&k);
    });
    addArrayHeader(c.out, hits.size());
    for (const std::string* k : hits) addBulk(c.out, *k);
}

void cmdDbsize(CmdContext& c) { addInt(c.out, static_cast<std::int64_t>(c.db.size())); }

void cmdFlush(CmdContext& c) {
    if (c.argv.size() == 2) {
        const std::string o = upper(c.argv[1]);
        if (o != "ASYNC" && o != "SYNC") return addError(c.out, kSyntax);
    } else if (c.argv.size() > 2) {
        return addError(c.out, kSyntax);
    }
    c.db.clear();
    ++c.dirty;
    addSimple(c.out, "OK");
}

// ---- expiry ------------------------------------------------------------------------------------

// EXPIRE / PEXPIRE (relative) and EXPIREAT / PEXPIREAT (absolute). unitMs is 1000 for the
// seconds variants and 1 for the millisecond variants.
void expireGeneric(CmdContext& c, std::int64_t unitMs, bool absolute) {
    std::int64_t n = 0;
    if (!parseInt64(c.argv[2], n)) return addError(c.out, kNotInt);
    std::int64_t at = 0;
    bool bad = __builtin_mul_overflow(n, unitMs, &at);
    if (!bad && !absolute) bad = __builtin_add_overflow(at, c.db.now(), &at);
    if (bad) return addError(c.out, "ERR invalid expire time in '" + lowerName(c.argv[0]) + "' command");

    const std::string& key = c.argv[1];
    if (!c.db.find(key)) return addInt(c.out, 0);
    if (at <= c.db.now() && !c.db.ignoreExpiry()) {  // deadline already passed: delete right away
        c.db.erase(key);
        ++c.dirty;
        c.replacePropagation({{"DEL", key}});
        return addInt(c.out, 1);
    }
    c.db.setExpire(key, at);
    ++c.dirty;
    c.replacePropagation({{"PEXPIREAT", key, toStr(at)}});  // always an absolute time
    addInt(c.out, 1);
}
void cmdExpire(CmdContext& c) { expireGeneric(c, 1000, false); }
void cmdPexpire(CmdContext& c) { expireGeneric(c, 1, false); }
void cmdExpireat(CmdContext& c) { expireGeneric(c, 1000, true); }
void cmdPexpireat(CmdContext& c) { expireGeneric(c, 1, true); }

void ttlGeneric(CmdContext& c, bool millis) {
    const std::string& key = c.argv[1];
    if (!c.db.find(key)) return addInt(c.out, -2);
    const auto e = c.db.getExpire(key);
    if (!e) return addInt(c.out, -1);
    std::int64_t remaining = *e - c.db.now();
    if (remaining < 0) remaining = 0;
    addInt(c.out, millis ? remaining : (remaining + 500) / 1000);  // seconds are rounded, as in Redis
}
void cmdTtl(CmdContext& c) { ttlGeneric(c, false); }
void cmdPttl(CmdContext& c) { ttlGeneric(c, true); }

void cmdPersist(CmdContext& c) {
    if (c.db.find(c.argv[1]) && c.db.clearExpire(c.argv[1])) {
        ++c.dirty;
        return addInt(c.out, 1);
    }
    addInt(c.out, 0);
}

// ---- strings -----------------------------------------------------------------------------------

void cmdSet(CmdContext& c) {
    const std::string& key = c.argv[1];
    const std::string& val = c.argv[2];
    bool nx = false, xx = false, keepTtl = false, haveExpire = false;
    std::int64_t expireAt = 0;

    for (std::size_t i = 3; i < c.argv.size(); ++i) {
        const std::string opt = upper(c.argv[i]);
        if (opt == "NX" && !xx) {
            nx = true;
        } else if (opt == "XX" && !nx) {
            xx = true;
        } else if (opt == "KEEPTTL" && !haveExpire) {
            keepTtl = true;
        } else if ((opt == "EX" || opt == "PX" || opt == "EXAT" || opt == "PXAT") && !haveExpire && !keepTtl &&
                   i + 1 < c.argv.size()) {
            std::int64_t n = 0;
            if (!parseInt64(c.argv[i + 1], n)) return addError(c.out, kNotInt);
            ++i;
            haveExpire = true;
            const bool relative = opt == "EX" || opt == "PX";
            const std::int64_t unit = (opt == "EX" || opt == "EXAT") ? 1000 : 1;
            bool bad = n <= 0 || __builtin_mul_overflow(n, unit, &expireAt);
            if (!bad && relative) bad = __builtin_add_overflow(expireAt, c.db.now(), &expireAt);
            if (bad) return addError(c.out, "ERR invalid expire time in 'set' command");
        } else {
            return addError(c.out, kSyntax);
        }
    }

    const bool exists = c.db.find(key) != nullptr;
    if ((nx && exists) || (xx && !exists)) return addNull(c.out);

    if (haveExpire && expireAt <= c.db.now() && !c.db.ignoreExpiry()) {  // deadline already in the past
        c.db.erase(key);
        ++c.dirty;
        c.replacePropagation({{"DEL", key}});
        return addSimple(c.out, "OK");
    }
    c.db.put(key, Value(val), keepTtl);
    if (haveExpire) c.db.setExpire(key, expireAt);
    ++c.dirty;

    Argv p = {"SET", key, val};  // NX/XX are dropped: the decision was already made
    if (keepTtl) p.push_back("KEEPTTL");
    if (haveExpire) {
        p.push_back("PXAT");  // one atomic command with an absolute deadline
        p.push_back(toStr(expireAt));
    }
    c.replacePropagation({std::move(p)});
    addSimple(c.out, "OK");
}

void cmdGet(CmdContext& c) {
    std::string* s;
    const Got g = getAs(c.db, c.argv[1], s);
    if (wrongType(g, c)) return;
    if (g == Got::Missing) addNull(c.out);
    else addBulk(c.out, *s);
}

void incrCore(CmdContext& c, std::int64_t delta) {
    const std::string& key = c.argv[1];
    std::string* s;
    const Got g = getAs(c.db, key, s);
    if (wrongType(g, c)) return;
    std::int64_t cur = 0;
    if (g == Got::Ok && !parseInt64(*s, cur)) return addError(c.out, kNotInt);
    std::int64_t next = 0;
    if (__builtin_add_overflow(cur, delta, &next)) return addError(c.out, "ERR increment or decrement would overflow");
    if (g == Got::Ok) *s = toStr(next);  // modifying in place keeps the TTL
    else c.db.put(key, Value(toStr(next)));
    ++c.dirty;
    addInt(c.out, next);
}
void cmdIncr(CmdContext& c) { incrCore(c, 1); }
void cmdDecr(CmdContext& c) { incrCore(c, -1); }
void cmdIncrby(CmdContext& c) {
    std::int64_t d = 0;
    if (!parseInt64(c.argv[2], d)) return addError(c.out, kNotInt);
    incrCore(c, d);
}
void cmdDecrby(CmdContext& c) {
    std::int64_t d = 0;
    if (!parseInt64(c.argv[2], d)) return addError(c.out, kNotInt);
    if (d == INT64_MIN) return addError(c.out, "ERR decrement would overflow");
    incrCore(c, -d);
}

void cmdAppend(CmdContext& c) {
    std::string* s;
    const Got g = getAs(c.db, c.argv[1], s);
    if (wrongType(g, c)) return;
    if (g == Got::Missing) {
        c.db.put(c.argv[1], Value(c.argv[2]));
        addInt(c.out, static_cast<std::int64_t>(c.argv[2].size()));
    } else {
        s->append(c.argv[2]);
        addInt(c.out, static_cast<std::int64_t>(s->size()));
    }
    ++c.dirty;
}

void cmdStrlen(CmdContext& c) {
    std::string* s;
    const Got g = getAs(c.db, c.argv[1], s);
    if (wrongType(g, c)) return;
    addInt(c.out, g == Got::Ok ? static_cast<std::int64_t>(s->size()) : 0);
}

void cmdMset(CmdContext& c) {
    if (c.argv.size() % 2 != 1) return wrongArity(c);
    for (std::size_t i = 1; i + 1 < c.argv.size(); i += 2) c.db.put(c.argv[i], Value(c.argv[i + 1]));
    ++c.dirty;
    addSimple(c.out, "OK");
}

void cmdMget(CmdContext& c) {
    addArrayHeader(c.out, c.argv.size() - 1);
    for (std::size_t i = 1; i < c.argv.size(); ++i) {
        Value* v = c.db.find(c.argv[i]);
        if (v && std::holds_alternative<std::string>(*v)) addBulk(c.out, std::get<std::string>(*v));
        else addNull(c.out);  // missing, or not a string: null, never an error
    }
}

// ---- lists -------------------------------------------------------------------------------------

void pushGeneric(CmdContext& c, bool left) {
    const std::string& key = c.argv[1];
    ListT* l;
    const Got g = getAs(c.db, key, l);
    if (wrongType(g, c)) return;
    if (g == Got::Missing) l = &std::get<ListT>(c.db.put(key, Value(ListT{})));
    for (std::size_t i = 2; i < c.argv.size(); ++i) {
        if (left) l->push_front(c.argv[i]);
        else l->push_back(c.argv[i]);
    }
    ++c.dirty;
    addInt(c.out, static_cast<std::int64_t>(l->size()));
}
void cmdLpush(CmdContext& c) { pushGeneric(c, true); }
void cmdRpush(CmdContext& c) { pushGeneric(c, false); }

void popGeneric(CmdContext& c, bool left) {
    if (c.argv.size() > 3) return wrongArity(c);
    const bool hasCount = c.argv.size() == 3;
    std::int64_t count = 1;
    if (hasCount && (!parseInt64(c.argv[2], count) || count < 0))
        return addError(c.out, "ERR value is out of range, must be positive");

    const std::string& key = c.argv[1];
    ListT* l;
    const Got g = getAs(c.db, key, l);
    if (wrongType(g, c)) return;
    if (g == Got::Missing) return hasCount ? addNullArray(c.out) : addNull(c.out);
    if (hasCount && count == 0) return addArrayHeader(c.out, 0);

    const std::size_t n = hasCount ? std::min<std::size_t>(static_cast<std::size_t>(count), l->size()) : 1;
    if (hasCount) addArrayHeader(c.out, n);
    for (std::size_t i = 0; i < n; ++i) {
        if (left) {
            addBulk(c.out, l->front());
            l->pop_front();
        } else {
            addBulk(c.out, l->back());
            l->pop_back();
        }
    }
    if (l->empty()) c.db.erase(key);  // a key never holds an empty container
    ++c.dirty;
}
void cmdLpop(CmdContext& c) { popGeneric(c, true); }
void cmdRpop(CmdContext& c) { popGeneric(c, false); }

void cmdLlen(CmdContext& c) {
    ListT* l;
    const Got g = getAs(c.db, c.argv[1], l);
    if (wrongType(g, c)) return;
    addInt(c.out, g == Got::Ok ? static_cast<std::int64_t>(l->size()) : 0);
}

void cmdLrange(CmdContext& c) {
    std::int64_t start = 0, stop = 0;
    if (!parseInt64(c.argv[2], start) || !parseInt64(c.argv[3], stop)) return addError(c.out, kNotInt);
    ListT* l;
    const Got g = getAs(c.db, c.argv[1], l);
    if (wrongType(g, c)) return;
    if (g == Got::Missing) return addArrayHeader(c.out, 0);
    const auto len = static_cast<std::int64_t>(l->size());
    if (start < 0) start += len;
    if (start < 0) start = 0;
    if (stop < 0) stop += len;
    if (start > stop || start >= len) return addArrayHeader(c.out, 0);
    if (stop >= len) stop = len - 1;
    addArrayHeader(c.out, static_cast<std::size_t>(stop - start + 1));
    for (std::int64_t i = start; i <= stop; ++i) addBulk(c.out, (*l)[static_cast<std::size_t>(i)]);
}

void cmdLindex(CmdContext& c) {
    std::int64_t idx = 0;
    if (!parseInt64(c.argv[2], idx)) return addError(c.out, kNotInt);
    ListT* l;
    const Got g = getAs(c.db, c.argv[1], l);
    if (wrongType(g, c)) return;
    if (g == Got::Missing) return addNull(c.out);
    const auto len = static_cast<std::int64_t>(l->size());
    if (idx < 0) idx += len;
    if (idx < 0 || idx >= len) return addNull(c.out);
    addBulk(c.out, (*l)[static_cast<std::size_t>(idx)]);
}

// ---- hashes ------------------------------------------------------------------------------------

void hsetGeneric(CmdContext& c, bool legacyReply) {
    if (c.argv.size() < 4 || c.argv.size() % 2 != 0) return wrongArity(c);
    const std::string& key = c.argv[1];
    HashT* h;
    const Got g = getAs(c.db, key, h);
    if (wrongType(g, c)) return;
    if (g == Got::Missing) h = &std::get<HashT>(c.db.put(key, Value(HashT{})));
    std::int64_t created = 0;
    for (std::size_t i = 2; i + 1 < c.argv.size(); i += 2) created += h->insert_or_assign(c.argv[i], c.argv[i + 1]).second ? 1 : 0;
    ++c.dirty;
    if (legacyReply) addSimple(c.out, "OK");
    else addInt(c.out, created);
}
void cmdHset(CmdContext& c) { hsetGeneric(c, false); }
void cmdHmset(CmdContext& c) { hsetGeneric(c, true); }

void cmdHget(CmdContext& c) {
    HashT* h;
    const Got g = getAs(c.db, c.argv[1], h);
    if (wrongType(g, c)) return;
    if (g == Got::Missing) return addNull(c.out);
    auto it = h->find(c.argv[2]);
    if (it == h->end()) addNull(c.out);
    else addBulk(c.out, it->second);
}

void cmdHdel(CmdContext& c) {
    HashT* h;
    const Got g = getAs(c.db, c.argv[1], h);
    if (wrongType(g, c)) return;
    if (g == Got::Missing) return addInt(c.out, 0);
    std::int64_t n = 0;
    for (std::size_t i = 2; i < c.argv.size(); ++i) n += static_cast<std::int64_t>(h->erase(c.argv[i]));
    if (h->empty()) c.db.erase(c.argv[1]);
    if (n > 0) ++c.dirty;
    addInt(c.out, n);
}

void cmdHgetall(CmdContext& c) {
    HashT* h;
    const Got g = getAs(c.db, c.argv[1], h);
    if (wrongType(g, c)) return;
    if (g == Got::Missing) return addArrayHeader(c.out, 0);
    addArrayHeader(c.out, h->size() * 2);
    for (const auto& [f, v] : *h) {
        addBulk(c.out, f);
        addBulk(c.out, v);
    }
}

void cmdHlen(CmdContext& c) {
    HashT* h;
    const Got g = getAs(c.db, c.argv[1], h);
    if (wrongType(g, c)) return;
    addInt(c.out, g == Got::Ok ? static_cast<std::int64_t>(h->size()) : 0);
}

void cmdHexists(CmdContext& c) {
    HashT* h;
    const Got g = getAs(c.db, c.argv[1], h);
    if (wrongType(g, c)) return;
    addInt(c.out, g == Got::Ok && h->count(c.argv[2]) ? 1 : 0);
}

// ---- sets --------------------------------------------------------------------------------------

void cmdSadd(CmdContext& c) {
    const std::string& key = c.argv[1];
    SetT* s;
    const Got g = getAs(c.db, key, s);
    if (wrongType(g, c)) return;
    if (g == Got::Missing) s = &std::get<SetT>(c.db.put(key, Value(SetT{})));
    std::int64_t added = 0;
    for (std::size_t i = 2; i < c.argv.size(); ++i) added += s->insert(c.argv[i]).second ? 1 : 0;
    if (added > 0) ++c.dirty;
    addInt(c.out, added);
}

void cmdSrem(CmdContext& c) {
    SetT* s;
    const Got g = getAs(c.db, c.argv[1], s);
    if (wrongType(g, c)) return;
    if (g == Got::Missing) return addInt(c.out, 0);
    std::int64_t n = 0;
    for (std::size_t i = 2; i < c.argv.size(); ++i) n += static_cast<std::int64_t>(s->erase(c.argv[i]));
    if (s->empty()) c.db.erase(c.argv[1]);
    if (n > 0) ++c.dirty;
    addInt(c.out, n);
}

void cmdSismember(CmdContext& c) {
    SetT* s;
    const Got g = getAs(c.db, c.argv[1], s);
    if (wrongType(g, c)) return;
    addInt(c.out, g == Got::Ok && s->count(c.argv[2]) ? 1 : 0);
}

void cmdSmembers(CmdContext& c) {
    SetT* s;
    const Got g = getAs(c.db, c.argv[1], s);
    if (wrongType(g, c)) return;
    if (g == Got::Missing) return addArrayHeader(c.out, 0);
    addArrayHeader(c.out, s->size());
    for (const auto& m : *s) addBulk(c.out, m);
}

void cmdScard(CmdContext& c) {
    SetT* s;
    const Got g = getAs(c.db, c.argv[1], s);
    if (wrongType(g, c)) return;
    addInt(c.out, g == Got::Ok ? static_cast<std::int64_t>(s->size()) : 0);
}

// Removes and returns a random member in O(1) expected time, uniformly (up to a negligible bias).
//
// Naive idea: pick a random non-empty bucket, then a random element of it. That is NOT uniform:
// an element sharing a bucket with another is half as likely to be chosen as one sitting alone.
// Fix by rejection sampling: pick a random bucket b and a random slot r in [0, kSlots); accept only
// if the bucket really has an r-th element. Every element then has exactly the same chance
// 1 / (bucket_count * kSlots) per trial, so accepted draws are uniform. (A bucket holding more than
// kSlots elements -- vanishingly rare at load factor <= 1 -- cannot expose its extras; that is the
// only bias.) An unordered_set never shrinks its bucket array, so after many removals most trials
// would hit empty buckets; rehashing when the table is sparse keeps the expected trials small.
std::string popRandomMember(SetT& s) {
    static thread_local std::mt19937_64 rng{std::random_device{}()};
    constexpr std::size_t kSlots = 8;
    if (s.bucket_count() > 64 && s.size() * 4 < s.bucket_count()) s.rehash(0);
    for (;;) {
        const std::size_t b = static_cast<std::size_t>(rng() % s.bucket_count());
        const std::size_t r = static_cast<std::size_t>(rng() % kSlots);
        if (r >= s.bucket_size(b)) continue;
        auto it = s.begin(b);
        std::advance(it, static_cast<std::ptrdiff_t>(r));
        std::string member = *it;
        s.erase(member);
        return member;
    }
}

void cmdSpop(CmdContext& c) {
    if (c.argv.size() > 3) return wrongArity(c);
    const bool hasCount = c.argv.size() == 3;
    std::int64_t count = 1;
    if (hasCount && (!parseInt64(c.argv[2], count) || count < 0))
        return addError(c.out, "ERR value is out of range, must be positive");
    const std::string& key = c.argv[1];
    SetT* s;
    const Got g = getAs(c.db, key, s);
    if (wrongType(g, c)) return;
    if (g == Got::Missing) return hasCount ? addArrayHeader(c.out, 0) : addNull(c.out);
    if (hasCount && count == 0) return addArrayHeader(c.out, 0);

    const std::size_t n = hasCount ? std::min<std::size_t>(static_cast<std::size_t>(count), s->size()) : 1;
    Argv removed = {"SREM", key};  // replicate the *outcome*, not the random choice
    for (std::size_t i = 0; i < n; ++i) removed.push_back(popRandomMember(*s));
    if (hasCount) addArrayHeader(c.out, n);
    for (std::size_t i = 2; i < removed.size(); ++i) addBulk(c.out, removed[i]);
    if (s->empty()) c.db.erase(key);
    ++c.dirty;
    c.replacePropagation({std::move(removed)});
}

}  // namespace

// ---- registry ----------------------------------------------------------------------------------

void registerDataCommands(CommandTable& t) {
    const Command cmds[] = {
        {"ping", cmdPing, -1, 0},       {"echo", cmdEcho, 2, 0},        {"quit", cmdQuit, -1, 0},        {"select", cmdSelect, 2, 0},
        {"command", cmdCommand, -1, 0}, {"time", cmdTime, 1, 0},        {"del", cmdDel, -2, kWrite},
        {"exists", cmdExists, -2, 0},   {"type", cmdType, 2, 0},        {"keys", cmdKeys, 2, 0},
        {"dbsize", cmdDbsize, 1, 0},    {"flushall", cmdFlush, -1, kWrite}, {"flushdb", cmdFlush, -1, kWrite},
        {"expire", cmdExpire, 3, kWrite},     {"pexpire", cmdPexpire, 3, kWrite},
        {"expireat", cmdExpireat, 3, kWrite}, {"pexpireat", cmdPexpireat, 3, kWrite},
        {"ttl", cmdTtl, 2, 0},          {"pttl", cmdPttl, 2, 0},        {"persist", cmdPersist, 2, kWrite},
        {"set", cmdSet, -3, kWrite},    {"get", cmdGet, 2, 0},          {"incr", cmdIncr, 2, kWrite},
        {"decr", cmdDecr, 2, kWrite},   {"incrby", cmdIncrby, 3, kWrite}, {"decrby", cmdDecrby, 3, kWrite},
        {"append", cmdAppend, 3, kWrite}, {"strlen", cmdStrlen, 2, 0},  {"mset", cmdMset, -3, kWrite},
        {"mget", cmdMget, -2, 0},
        {"lpush", cmdLpush, -3, kWrite}, {"rpush", cmdRpush, -3, kWrite},
        {"lpop", cmdLpop, -2, kWrite},  {"rpop", cmdRpop, -2, kWrite},  {"llen", cmdLlen, 2, 0},
        {"lrange", cmdLrange, 4, 0},    {"lindex", cmdLindex, 3, 0},
        {"hset", cmdHset, -4, kWrite},  {"hmset", cmdHmset, -4, kWrite}, {"hget", cmdHget, 3, 0},
        {"hdel", cmdHdel, -3, kWrite},  {"hgetall", cmdHgetall, 2, 0},  {"hlen", cmdHlen, 2, 0},
        {"hexists", cmdHexists, 3, 0},
        {"sadd", cmdSadd, -3, kWrite},  {"srem", cmdSrem, -3, kWrite},  {"sismember", cmdSismember, 3, 0},
        {"smembers", cmdSmembers, 2, 0}, {"scard", cmdScard, 2, 0},     {"spop", cmdSpop, -2, kWrite},
    };
    for (const Command& c : cmds) t.add(c);
}

CommandTable::CommandTable() {
    registerDataCommands(*this);
    registerServerCommands(*this);
}

CommandTable& CommandTable::instance() {
    static CommandTable table;
    return table;
}

void CommandTable::add(const Command& c) { table_[c.name] = c; }

const Command* CommandTable::lookup(std::string_view name) const {
    char buf[32];
    if (name.size() >= sizeof buf) return nullptr;
    for (std::size_t i = 0; i < name.size(); ++i) {
        const char ch = name[i];
        buf[i] = (ch >= 'A' && ch <= 'Z') ? static_cast<char>(ch - 'A' + 'a') : ch;
    }
    auto it = table_.find(std::string(buf, name.size()));
    return it == table_.end() ? nullptr : &it->second;
}

const Command* resolveCommand(const Argv& argv, std::string& out) {
    const Command* cmd = CommandTable::instance().lookup(argv[0]);
    if (!cmd) {
        std::string msg = "ERR unknown command '" + argv[0].substr(0, 128) + "', with args beginning with: ";
        for (std::size_t i = 1; i < argv.size() && msg.size() < 256; ++i) msg += "'" + argv[i].substr(0, 64) + "' ";
        addError(out, msg);
        return nullptr;
    }
    const int n = static_cast<int>(argv.size());
    if ((cmd->arity > 0 && n != cmd->arity) || (cmd->arity < 0 && n < -cmd->arity)) {
        addError(out, std::string("ERR wrong number of arguments for '") + cmd->name + "' command");
        return nullptr;
    }
    return cmd;
}

std::vector<Argv> collectPropagation(const Command& cmd, CmdContext& ctx) {
    std::vector<Argv> out;
    for (auto& k : ctx.db.takeLazyExpired()) out.push_back(Argv{"DEL", std::move(k)});  // must precede the command's own effect
    if ((cmd.flags & kWrite) && ctx.dirty > 0) {
        if (ctx.customPropagate) {
            for (auto& a : ctx.propagate) out.push_back(std::move(a));
        } else {
            out.push_back(ctx.argv);
        }
    }
    return out;
}

}  // namespace rl
