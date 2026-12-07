#pragma once
// The keyspace: a hash table from key to typed value, plus per-key expiry.
//
// Values are one of four types (string, list, hash, set), held in a std::variant so a key costs
// only as much memory as its actual type needs.
//
// Expiry works two ways, like Redis:
//   * lazy:   every lookup checks whether the key's deadline has passed and, if so, deletes it
//             on the spot ("find() == nullptr");
//   * active: a periodic sweep (activeExpire) deletes expired keys nobody is asking about, so
//             memory is eventually reclaimed. It pops from a time-ordered set, so each sweep
//             touches only keys that are actually due (never the whole keyspace), and is capped
//             per call so a mass-expiry cannot stall the event loop.
// Expiry deadlines are absolute Unix times in milliseconds.
//
// Each deletion done by expiry is recorded (see takeLazyExpired / activeExpire) so the server can
// replicate it as an explicit DEL: replicas never decide on their own that a key expired.

#include <cstddef>
#include <cstdint>
#include <deque>
#include <optional>
#include <set>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>

#include "rl/common.hpp"

namespace rl {

using ListT = std::deque<std::string>;
using HashT = std::unordered_map<std::string, std::string>;
using SetT = std::unordered_set<std::string>;
using Value = std::variant<std::string, ListT, HashT, SetT>;

enum class Type : std::uint8_t { String = 0, List = 1, Hash = 2, Set = 3 };
inline Type typeOf(const Value& v) noexcept { return static_cast<Type>(v.index()); }
const char* typeName(Type t) noexcept;

class Database {
public:
    explicit Database(ClockFn clock = nowMs) : clock_(std::move(clock)) {}

    // Lookup honoring expiry: returns nullptr for a missing OR expired key (an expired key is
    // deleted as a side effect, unless expiry is currently ignored or this is a replica).
    Value* find(const std::string& key);

    // Same, without side effects (never deletes).
    const Value* peek(const std::string& key) const;

    // Inserts or overwrites. Clears any TTL unless keepTtl.
    Value& put(const std::string& key, Value value, bool keepTtl = false);

    bool erase(const std::string& key);  // removes the key and its TTL; false if absent

    // TTL management. Deadlines are absolute ms since the epoch. setExpire/clearExpire return
    // false if the key does not exist / has no TTL.
    bool setExpire(const std::string& key, std::int64_t atMs);
    bool clearExpire(const std::string& key);
    std::optional<std::int64_t> getExpire(const std::string& key) const;

    // Deletes up to maxKeys keys whose deadline has passed; their names are appended to `deleted`.
    // Does nothing on a replica or while expiry is ignored.
    std::size_t activeExpire(std::size_t maxKeys, std::vector<std::string>* deleted);

    // Keys deleted lazily since the last call (so the server can replicate them as DEL).
    std::vector<std::string> takeLazyExpired();

    // Replica mode: never delete on expiry (wait for the master's DEL) but still *hide* expired
    // keys from reads. ignoreExpiry: used while loading from disk and while applying the
    // master's stream, when every key must be treated as alive.
    void setReplicaMode(bool on) noexcept { replica_ = on; }
    bool replicaMode() const noexcept { return replica_; }
    void setIgnoreExpiry(bool on) noexcept { ignoreExpiry_ = on; }
    bool ignoreExpiry() const noexcept { return ignoreExpiry_; }

    void clear();
    void swap(Database& other) noexcept;  // exchanges contents (not the clock or modes)

    std::size_t size() const noexcept { return map_.size(); }
    std::size_t expiresCount() const noexcept { return expires_.size(); }
    std::uint64_t expiredKeys() const noexcept { return expiredKeys_; }
    std::int64_t now() const { return clock_(); }

    // Calls f(key, value, expireAtMs-or-nullopt) for every key that is not expired right now.
    template <class F>
    void forEachLive(F&& f) const {
        const std::int64_t t = clock_();
        for (const auto& [key, value] : map_) {
            std::optional<std::int64_t> exp;
            if (!expires_.empty()) {
                auto it = expires_.find(key);
                if (it != expires_.end()) exp = it->second;
            }
            if (exp && *exp <= t) continue;
            f(key, value, exp);
        }
    }

private:
    bool isExpired(const std::string& key) const;
    void removeKey(std::unordered_map<std::string, Value>::iterator it);

    std::unordered_map<std::string, Value> map_;
    std::unordered_map<std::string, std::int64_t> expires_;
    std::set<std::pair<std::int64_t, std::string>> queue_;  // (deadline, key), soonest first
    std::vector<std::string> lazyExpired_;
    ClockFn clock_;
    bool replica_ = false;
    bool ignoreExpiry_ = false;
    std::uint64_t expiredKeys_ = 0;
};

}  // namespace rl
