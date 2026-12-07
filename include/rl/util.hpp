#pragma once
// Small utilities: checksums, strict number parsing, glob matching, file helpers, logging.

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

#include "rl/common.hpp"

namespace rl {

std::uint32_t crc32(const void* data, std::size_t n, std::uint32_t crc = 0) noexcept;

// Strict decimal parse matching Redis: optional '-', digits only, no leading zeros ("0" is
// the only value starting with 0), no '+', no spaces, must fit in int64. Returns false otherwise.
bool parseInt64(std::string_view s, std::int64_t& out) noexcept;
std::string toStr(std::int64_t v);
std::string upper(std::string_view s);

// Redis-style glob: * ? [abc] [a-z] [^a] and \ escapes. Worst case O(len(pattern) * len(s)).
bool globMatch(std::string_view pattern, std::string_view s) noexcept;

std::string randomHex(std::size_t chars);

// ---- files ---------------------------------------------------------------------------------
bool fileExists(const std::string& path);
std::uint64_t fileSize(const std::string& path);      // throws Error
std::string readFile(const std::string& path);        // throws Error
void writeAll(int fd, const char* data, std::size_t n);  // loops over partial writes; throws Error
void fsyncDirOf(const std::string& path);             // best effort: makes a rename durable
std::string joinPath(const std::string& dir, const std::string& name);

// ---- logging (stderr) ----------------------------------------------------------------------
enum class LogLevel { Debug, Info, Warn, Error };
void setLogLevel(LogLevel level);
void logf(LogLevel level, const char* fmt, ...) __attribute__((format(printf, 2, 3)));

}  // namespace rl
