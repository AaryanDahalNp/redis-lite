#include "rl/store.hpp"

namespace rl {

const char* typeName(Type t) noexcept {
    switch (t) {
        case Type::String: return "string";
        case Type::List:   return "list";
        case Type::Hash:   return "hash";
        case Type::Set:    return "set";
    }
    return "none";
}

bool Database::isExpired(const std::string& key) const {
    if (expires_.empty() || ignoreExpiry_) return false;
    auto it = expires_.find(key);
    return it != expires_.end() && it->second <= clock_();
}

void Database::removeKey(std::unordered_map<std::string, Value>::iterator it) {
    if (!expires_.empty()) {
        auto e = expires_.find(it->first);
        if (e != expires_.end()) {
            queue_.erase({e->second, e->first});
            expires_.erase(e);
        }
    }
    map_.erase(it);
}

Value* Database::find(const std::string& key) {
    auto it = map_.find(key);
    if (it == map_.end()) return nullptr;
    if (isExpired(key)) {
        if (replica_) return nullptr;  // hide it, but let the master's DEL remove it
        removeKey(it);
        ++expiredKeys_;
        lazyExpired_.push_back(key);
        return nullptr;
    }
    return &it->second;
}

const Value* Database::peek(const std::string& key) const {
    auto it = map_.find(key);
    if (it == map_.end() || isExpired(key)) return nullptr;
    return &it->second;
}

Value& Database::put(const std::string& key, Value value, bool keepTtl) {
    auto it = map_.find(key);
    if (it == map_.end()) {
        it = map_.emplace(key, std::move(value)).first;
    } else {
        it->second = std::move(value);
        if (!keepTtl) clearExpire(key);
    }
    return it->second;
}

bool Database::erase(const std::string& key) {
    auto it = map_.find(key);
    if (it == map_.end()) return false;
    removeKey(it);
    return true;
}

bool Database::setExpire(const std::string& key, std::int64_t atMs) {
    if (map_.find(key) == map_.end()) return false;
    auto it = expires_.find(key);
    if (it != expires_.end()) {
        queue_.erase({it->second, key});
        it->second = atMs;
    } else {
        expires_.emplace(key, atMs);
    }
    queue_.emplace(atMs, key);
    return true;
}

bool Database::clearExpire(const std::string& key) {
    auto it = expires_.find(key);
    if (it == expires_.end()) return false;
    queue_.erase({it->second, key});
    expires_.erase(it);
    return true;
}

std::optional<std::int64_t> Database::getExpire(const std::string& key) const {
    auto it = expires_.find(key);
    if (it == expires_.end()) return std::nullopt;
    return it->second;
}

std::size_t Database::activeExpire(std::size_t maxKeys, std::vector<std::string>* deleted) {
    if (replica_ || ignoreExpiry_) return 0;
    const std::int64_t t = clock_();
    std::size_t n = 0;
    while (n < maxKeys && !queue_.empty() && queue_.begin()->first <= t) {
        std::string key = queue_.begin()->second;
        auto it = map_.find(key);
        // queue_ and expires_ always mirror each other and the key must exist; erase via the
        // common path so all three structures stay consistent.
        if (it != map_.end()) removeKey(it);
        else queue_.erase(queue_.begin());
        ++expiredKeys_;
        ++n;
        if (deleted) deleted->push_back(std::move(key));
    }
    return n;
}

std::vector<std::string> Database::takeLazyExpired() {
    std::vector<std::string> out;
    out.swap(lazyExpired_);
    return out;
}

void Database::clear() {
    map_.clear();
    expires_.clear();
    queue_.clear();
    lazyExpired_.clear();
}

void Database::swap(Database& other) noexcept {
    map_.swap(other.map_);
    expires_.swap(other.expires_);
    queue_.swap(other.queue_);
    lazyExpired_.swap(other.lazyExpired_);
}

}  // namespace rl
