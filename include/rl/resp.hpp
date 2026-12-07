#pragma once
// RESP (REdis Serialization Protocol), version 2.
//
// A client request is an array of bulk strings:
//     *3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n
// meaning "array of 3 elements; element 1 is 3 bytes: SET; ...". Because every string carries
// its length, values may contain any bytes, including \r and \n ("binary safe").
// For humans using telnet/netcat, a plain line ("SET key value\r\n") is accepted as an
// "inline command".
//
// Replies are one of:   +OK\r\n   -ERR message\r\n   :123\r\n   $5\r\nhello\r\n ($-1 = null)
// and *N\r\n followed by N replies (*-1 = null array).

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

#include "rl/common.hpp"

namespace rl {

// Incremental request parser. TCP delivers an arbitrary byte stream, so a command may arrive
// split at ANY byte (even in the middle of "\r\n"). The parser therefore keeps its progress in
// a small state machine and consumes input as it goes, buffering only the argument currently
// being received.
class RespParser {
public:
    enum class Status { Ok, NeedMore, Error };

    explicit RespParser(std::size_t maxBulkLen = std::size_t{512} << 20) : maxBulk_(maxBulkLen) {}

    // Consumes bytes from the front of `input` (it advances `input`). Returns:
    //   Ok       a complete command was parsed into `args` (more input may remain in `input`)
    //   NeedMore all of `input` was consumed; feed more bytes later
    //   Error    malformed request; see error(). The parser stays in the failed state.
    Status parse(std::string_view& input, Argv& args);

    const std::string& error() const noexcept { return error_; }

    // Total bytes (headers, payloads, terminators) of the command most recently returned by Ok,
    // even if it arrived across many parse() calls. Replicas use it to track the stream offset.
    std::size_t commandBytes() const noexcept { return lastBytes_; }

    // True when no partially received command is buffered.
    bool idle() const noexcept { return state_ == State::Idle; }

    static constexpr std::size_t kMaxArgs = std::size_t{1} << 20;
    static constexpr std::size_t kMaxInlineLine = 64 * 1024;
    static constexpr std::size_t kMaxHeaderLine = 128;
    static constexpr std::size_t kMaxQueryBytes = std::size_t{1} << 30;  // total payload of one command

private:
    enum class State { Idle, MultibulkHeader, BulkHeader, BulkBody, Inline, Failed };
    enum class Line { Done, NeedMore, TooLong };

    Line readLine(std::string_view& in, std::size_t limit);
    Status fail(std::string msg);

    State state_ = State::Idle;
    std::string line_;
    Argv args_;
    std::size_t remaining_ = 0;  // bulk strings still to receive for the current command
    std::size_t bulkLen_ = 0;
    std::string body_;
    std::size_t queryBytes_ = 0;
    std::size_t cmdBytes_ = 0;
    std::size_t lastBytes_ = 0;
    std::size_t maxBulk_;
    std::string error_;
};

// Splits an inline command line into arguments. Supports "double quotes" with the escapes
// \n \r \t \b \a \\ \" \xHH and 'single quotes' with \'. Returns false on unbalanced quotes.
bool splitInline(std::string_view line, Argv& out);

// ---- reply builders (append to `out`) --------------------------------------------------------
void addSimple(std::string& out, std::string_view s);        // +s
void addError(std::string& out, std::string_view msg);       // -msg   (CR/LF are replaced by spaces)
void addInt(std::string& out, std::int64_t v);               // :v
void addBulk(std::string& out, std::string_view s);          // $len\r\ns
void addNull(std::string& out);                              // $-1
void addArrayHeader(std::string& out, std::size_t n);        // *n
void addNullArray(std::string& out);                         // *-1

// Encodes a command as a RESP array of bulk strings (the format of the AOF and replication stream).
std::string encodeCommand(const Argv& argv);

}  // namespace rl
