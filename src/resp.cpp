#include "rl/resp.hpp"

#include <algorithm>
#include <charconv>

#include "rl/util.hpp"

namespace rl {

RespParser::Status RespParser::fail(std::string msg) {
    state_ = State::Failed;
    error_ = std::move(msg);
    return Status::Error;
}

// Accumulates input into line_ up to and including '\n'. On Done, line_ holds the line without
// its "\r\n" (a bare "\n" is tolerated too).
RespParser::Line RespParser::readLine(std::string_view& in, std::size_t limit) {
    const std::size_t nl = in.find('\n');
    const std::size_t take = nl == std::string_view::npos ? in.size() : nl + 1;
    line_.append(in.data(), take);
    in.remove_prefix(take);
    cmdBytes_ += take;
    if (line_.size() > limit + 2) return Line::TooLong;
    if (nl == std::string_view::npos) return Line::NeedMore;
    line_.pop_back();  // '\n'
    if (!line_.empty() && line_.back() == '\r') line_.pop_back();
    if (line_.size() > limit) return Line::TooLong;
    return Line::Done;
}

RespParser::Status RespParser::parse(std::string_view& in, Argv& out) {
    for (;;) {
        switch (state_) {
            case State::Failed:
                return Status::Error;

            case State::Idle:
                if (in.empty()) return Status::NeedMore;
                state_ = in[0] == '*' ? State::MultibulkHeader : State::Inline;
                line_.clear();
                cmdBytes_ = 0;
                queryBytes_ = 0;
                break;

            case State::MultibulkHeader: {
                switch (readLine(in, kMaxHeaderLine)) {
                    case Line::NeedMore: return Status::NeedMore;
                    case Line::TooLong: return fail("too big multibulk count string");
                    case Line::Done: break;
                }
                std::int64_t n = 0;
                if (!parseInt64(std::string_view(line_).substr(1), n) || n > static_cast<std::int64_t>(kMaxArgs))
                    return fail("invalid multibulk length");
                line_.clear();
                if (n <= 0) {  // "*0" / "*-1": an empty request, ignored
                    state_ = State::Idle;
                    break;
                }
                remaining_ = static_cast<std::size_t>(n);
                args_.clear();
                args_.reserve(std::min<std::size_t>(remaining_, 1024));
                state_ = State::BulkHeader;
                break;
            }

            case State::BulkHeader: {
                if (in.empty()) return Status::NeedMore;
                switch (readLine(in, kMaxHeaderLine)) {
                    case Line::NeedMore: return Status::NeedMore;
                    case Line::TooLong: return fail("too big bulk count string");
                    case Line::Done: break;
                }
                if (line_.empty() || line_[0] != '$') {
                    return fail(std::string("expected '$', got '") + (line_.empty() ? std::string() : line_.substr(0, 1)) + "'");
                }
                std::int64_t len = 0;
                if (!parseInt64(std::string_view(line_).substr(1), len) || len < 0 ||
                    static_cast<std::uint64_t>(len) > maxBulk_)
                    return fail("invalid bulk length");
                line_.clear();
                bulkLen_ = static_cast<std::size_t>(len);
                if (queryBytes_ + bulkLen_ > kMaxQueryBytes) return fail("query too big");
                queryBytes_ += bulkLen_;
                body_.clear();
                body_.reserve(std::min<std::size_t>(bulkLen_ + 2, 64 * 1024));  // never trust a header for a big allocation
                state_ = State::BulkBody;
                break;
            }

            case State::BulkBody: {
                const std::size_t need = bulkLen_ + 2 - body_.size();  // payload + "\r\n"
                const std::size_t take = std::min(need, in.size());
                body_.append(in.data(), take);
                in.remove_prefix(take);
                cmdBytes_ += take;
                if (body_.size() < bulkLen_ + 2) return Status::NeedMore;
                if (body_[bulkLen_] != '\r' || body_[bulkLen_ + 1] != '\n') return fail("bad bulk string terminator");
                body_.resize(bulkLen_);
                args_.push_back(std::move(body_));
                body_ = std::string();
                if (--remaining_ > 0) {
                    state_ = State::BulkHeader;
                    break;
                }
                out = std::move(args_);
                args_.clear();
                lastBytes_ = cmdBytes_;
                cmdBytes_ = 0;
                state_ = State::Idle;
                return Status::Ok;
            }

            case State::Inline: {
                switch (readLine(in, kMaxInlineLine)) {
                    case Line::NeedMore: return Status::NeedMore;
                    case Line::TooLong: return fail("too big inline request");
                    case Line::Done: break;
                }
                Argv tokens;
                if (!splitInline(line_, tokens)) return fail("unbalanced quotes in request");
                line_.clear();
                if (tokens.empty()) {  // blank line: ignore
                    state_ = State::Idle;
                    break;
                }
                out = std::move(tokens);
                lastBytes_ = cmdBytes_;
                cmdBytes_ = 0;
                state_ = State::Idle;
                return Status::Ok;
            }
        }
    }
}

bool splitInline(std::string_view line, Argv& out) {
    out.clear();
    std::size_t i = 0;
    const std::size_t n = line.size();
    auto isSpace = [](char c) { return c == ' ' || c == '\t' || c == '\r' || c == '\n'; };
    auto hexVal = [](char c) -> int {
        if (c >= '0' && c <= '9') return c - '0';
        if (c >= 'a' && c <= 'f') return c - 'a' + 10;
        if (c >= 'A' && c <= 'F') return c - 'A' + 10;
        return -1;
    };
    while (i < n) {
        while (i < n && isSpace(line[i])) ++i;
        if (i >= n) break;
        std::string tok;
        if (line[i] == '"') {
            ++i;
            bool closed = false;
            while (i < n) {
                const char c = line[i];
                if (c == '\\' && i + 1 < n) {
                    const char e = line[i + 1];
                    if (e == 'x' && i + 3 < n + 0 && hexVal(line[i + 2]) >= 0 && hexVal(line[i + 3]) >= 0) {
                        tok.push_back(static_cast<char>(hexVal(line[i + 2]) * 16 + hexVal(line[i + 3])));
                        i += 4;
                        continue;
                    }
                    switch (e) {
                        case 'n': tok.push_back('\n'); break;
                        case 'r': tok.push_back('\r'); break;
                        case 't': tok.push_back('\t'); break;
                        case 'b': tok.push_back('\b'); break;
                        case 'a': tok.push_back('\a'); break;
                        default: tok.push_back(e); break;  // \\ \" and unknown escapes: the char itself
                    }
                    i += 2;
                } else if (c == '"') {
                    ++i;
                    if (i < n && !isSpace(line[i])) return false;  // closing quote must end the token
                    closed = true;
                    break;
                } else {
                    tok.push_back(c);
                    ++i;
                }
            }
            if (!closed) return false;
        } else if (line[i] == '\'') {
            ++i;
            bool closed = false;
            while (i < n) {
                const char c = line[i];
                if (c == '\\' && i + 1 < n && line[i + 1] == '\'') {
                    tok.push_back('\'');
                    i += 2;
                } else if (c == '\'') {
                    ++i;
                    if (i < n && !isSpace(line[i])) return false;
                    closed = true;
                    break;
                } else {
                    tok.push_back(c);
                    ++i;
                }
            }
            if (!closed) return false;
        } else {
            while (i < n && !isSpace(line[i])) tok.push_back(line[i++]);
        }
        out.push_back(std::move(tok));
    }
    return true;
}

// ---- builders ------------------------------------------------------------------------------
void addSimple(std::string& out, std::string_view s) {
    out.push_back('+');
    out.append(s);
    out.append("\r\n");
}

void addError(std::string& out, std::string_view msg) {
    out.push_back('-');
    for (char c : msg) out.push_back(c == '\r' || c == '\n' ? ' ' : c);
    out.append("\r\n");
}

static void addNumberLine(std::string& out, char prefix, std::int64_t v) {
    char buf[24];
    auto [end, ec] = std::to_chars(buf, buf + sizeof buf, v);
    (void)ec;
    out.push_back(prefix);
    out.append(buf, static_cast<std::size_t>(end - buf));
    out.append("\r\n");
}

void addInt(std::string& out, std::int64_t v) { addNumberLine(out, ':', v); }

void addBulk(std::string& out, std::string_view s) {
    addNumberLine(out, '$', static_cast<std::int64_t>(s.size()));
    out.append(s);
    out.append("\r\n");
}

void addNull(std::string& out) { out.append("$-1\r\n"); }
void addArrayHeader(std::string& out, std::size_t n) { addNumberLine(out, '*', static_cast<std::int64_t>(n)); }
void addNullArray(std::string& out) { out.append("*-1\r\n"); }

std::string encodeCommand(const Argv& argv) {
    std::string out;
    std::size_t total = 16;
    for (const auto& a : argv) total += a.size() + 16;
    out.reserve(total);
    addArrayHeader(out, argv.size());
    for (const auto& a : argv) addBulk(out, a);
    return out;
}

}  // namespace rl
