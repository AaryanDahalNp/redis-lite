#include <map>
#include <optional>
#include <random>
#include <string>

#include "rl/store.hpp"
#include "test.hpp"

using namespace rl;

namespace {
struct Fixture {
    std::int64_t t = 1'000'000;
    Database db{[this] { return t; }};
};
Value str(const char* s) { return Value(std::string(s)); }
}  // namespace

TEST(store_put_find_erase_and_types) {
    Fixture f;
    CHECK(f.db.find("k") == nullptr);
    f.db.put("k", str("v"));
    CHECK_EQ(std::get<std::string>(*f.db.find("k")), std::string("v"));
    f.db.put("l", Value(ListT{"a", "b"}));
    f.db.put("h", Value(HashT{{"f", "1"}}));
    f.db.put("s", Value(SetT{"m"}));
    CHECK(typeOf(*f.db.find("k")) == Type::String);
    CHECK(typeOf(*f.db.find("l")) == Type::List);
    CHECK(typeOf(*f.db.find("h")) == Type::Hash);
    CHECK(typeOf(*f.db.find("s")) == Type::Set);
    CHECK_EQ(f.db.size(), 4u);
    CHECK(f.db.erase("k"));
    CHECK(!f.db.erase("k"));
    CHECK_EQ(f.db.size(), 3u);
    CHECK_EQ(std::string(typeName(Type::Hash)), std::string("hash"));
}

TEST(store_lazy_expiry_deletes_and_records_the_key) {
    Fixture f;
    f.db.put("a", str("1"));
    f.db.setExpire("a", f.t + 1000);
    CHECK(f.db.find("a") != nullptr);
    f.t += 999;
    CHECK(f.db.find("a") != nullptr);  // one millisecond before the deadline
    f.t += 1;
    CHECK(f.db.find("a") == nullptr);  // deadline reached: expired (<=)
    CHECK_EQ(f.db.size(), 0u);
    CHECK_EQ(f.db.expiresCount(), 0u);
    const auto gone = f.db.takeLazyExpired();
    CHECK_EQ(gone.size(), 1u);
    CHECK_EQ(gone[0], std::string("a"));
    CHECK(f.db.takeLazyExpired().empty());  // drained
    CHECK_EQ(f.db.expiredKeys(), 1u);
}

TEST(store_overwrite_clears_ttl_unless_keepttl) {
    Fixture f;
    f.db.put("a", str("1"));
    f.db.setExpire("a", f.t + 5000);
    f.db.put("a", str("2"), /*keepTtl=*/true);
    CHECK(f.db.getExpire("a").has_value());
    f.db.put("a", str("3"));
    CHECK(!f.db.getExpire("a").has_value());
    CHECK_EQ(f.db.expiresCount(), 0u);
    CHECK(!f.db.setExpire("missing", 5));
    CHECK(!f.db.clearExpire("a"));
}

TEST(store_active_expire_is_ordered_capped_and_reports_keys) {
    Fixture f;
    for (int i = 0; i < 10; ++i) {
        const std::string k = "k" + std::to_string(i);
        f.db.put(k, str("x"));
        f.db.setExpire(k, f.t + 100 + i);  // expire in order k0, k1, ...
    }
    f.db.put("forever", str("x"));
    std::vector<std::string> deleted;
    CHECK_EQ(f.db.activeExpire(100, &deleted), 0u);  // nothing due yet
    f.t += 105;                                      // k0..k5 are due
    CHECK_EQ(f.db.activeExpire(4, &deleted), 4u);    // capped per call
    CHECK_EQ(deleted.size(), 4u);
    CHECK_EQ(deleted[0], std::string("k0"));         // soonest first
    CHECK_EQ(deleted[3], std::string("k3"));
    CHECK_EQ(f.db.activeExpire(100, &deleted), 2u);
    CHECK_EQ(deleted.size(), 6u);
    f.t += 1000;
    CHECK_EQ(f.db.activeExpire(100, &deleted), 4u);
    CHECK_EQ(f.db.size(), 1u);  // only "forever" is left
    CHECK_EQ(f.db.expiredKeys(), 10u);
    CHECK(f.db.activeExpire(100, nullptr) == 0u);
}

TEST(store_replica_mode_hides_but_does_not_delete_expired_keys) {
    Fixture f;
    f.db.put("a", str("1"));
    f.db.setExpire("a", f.t + 10);
    f.db.setReplicaMode(true);
    f.t += 50;
    CHECK(f.db.find("a") == nullptr);  // hidden from reads
    CHECK_EQ(f.db.size(), 1u);         // but still stored: only the master's DEL removes it
    CHECK(f.db.takeLazyExpired().empty());
    CHECK_EQ(f.db.activeExpire(100, nullptr), 0u);
    f.db.setReplicaMode(false);
    CHECK(f.db.find("a") == nullptr);  // as a master it now expires normally
    CHECK_EQ(f.db.size(), 0u);
}

TEST(store_ignore_expiry_treats_every_key_as_alive) {
    Fixture f;
    f.db.put("a", str("1"));
    f.db.setExpire("a", f.t - 1000);  // already past
    f.db.setIgnoreExpiry(true);
    CHECK(f.db.find("a") != nullptr);
    CHECK(f.db.peek("a") != nullptr);
    CHECK_EQ(f.db.activeExpire(10, nullptr), 0u);
    f.db.setIgnoreExpiry(false);
    CHECK(f.db.peek("a") == nullptr);
}

TEST(store_for_each_live_skips_expired_and_reports_ttl) {
    Fixture f;
    f.db.put("live", str("1"));
    f.db.put("ttl", str("2"));
    f.db.setExpire("ttl", f.t + 500);
    f.db.put("dead", str("3"));
    f.db.setExpire("dead", f.t - 1);
    std::map<std::string, std::optional<std::int64_t>> seen;
    f.db.forEachLive([&](const std::string& k, const Value&, std::optional<std::int64_t> e) { seen[k] = e; });
    CHECK_EQ(seen.size(), 2u);
    CHECK(!seen.at("live").has_value());
    CHECK_EQ(*seen.at("ttl"), f.t + 500);
}

TEST(store_swap_and_clear) {
    Fixture f, g;
    f.db.put("a", str("1"));
    f.db.setExpire("a", f.t + 100);
    g.db.put("b", str("2"));
    f.db.swap(g.db);
    CHECK(f.db.peek("b") != nullptr && f.db.peek("a") == nullptr);
    CHECK(g.db.getExpire("a").has_value());
    g.db.clear();
    CHECK_EQ(g.db.size(), 0u);
    CHECK_EQ(g.db.expiresCount(), 0u);
}

TEST(store_matches_a_simple_model_under_random_operations) {
    std::mt19937 rng(99);
    Fixture f;
    std::map<std::string, std::optional<std::int64_t>> model;  // key -> deadline
    for (int step = 0; step < 40000; ++step) {
        const std::string key = "k" + std::to_string(rng() % 40);
        switch (rng() % 7) {
            case 0:
                f.db.put(key, str("v"));
                model[key] = std::nullopt;
                break;
            case 1:
                f.db.erase(key);
                model.erase(key);
                break;
            case 2:
                if (f.db.setExpire(key, f.t + static_cast<std::int64_t>(rng() % 300))) model.at(key) = f.db.getExpire(key);
                break;
            case 3:
                f.db.clearExpire(key);
                if (model.count(key)) model.at(key) = std::nullopt;
                break;
            case 4:
                f.t += static_cast<std::int64_t>(rng() % 120);
                break;
            case 5: {
                std::vector<std::string> del;
                f.db.activeExpire(1 + rng() % 5, &del);
                for (const auto& k : del) model.erase(k);
                break;
            }
            default:
                f.db.find(key);  // lazy expiry
                break;
        }
        // Reconcile the model with lazy expirations the store reported.
        for (const auto& k : f.db.takeLazyExpired()) model.erase(k);

        // Every key the model considers alive must be visible and vice-versa.
        for (int i = 0; i < 40; ++i) {
            const std::string k = "k" + std::to_string(i);
            auto it = model.find(k);
            const bool alive = it != model.end() && !(it->second && *it->second <= f.t);
            if ((f.db.peek(k) != nullptr) != alive) {
                CHECK_EQ(f.db.peek(k) != nullptr, alive);
                std::cerr << "   step " << step << " key " << k << "\n";
                return;
            }
        }
    }
}
