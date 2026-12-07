#pragma once
// Point-in-time snapshots of the whole dataset (the equivalent of Redis's RDB file).
//
// A snapshot is compact and fast to load, but only as fresh as the moment it was taken; the AOF
// (aof.hpp) is the complementary, more durable record. Snapshots are also how a replica receives
// the master's dataset during a full resynchronisation.
//
// File format (little-endian), designed so that a damaged file is DETECTED, never half-loaded:
//   "RLSNAP01"                                 8-byte magic + version
//   repeated entries:
//     0x01                                     "key entry" marker
//     u8  type          0 string, 1 list, 2 hash, 3 set
//     u8  hasExpire     0 or 1
//     i64 expireAtMs    only if hasExpire (absolute Unix ms)
//     u32 keyLen, key bytes
//     value:  string -> u32 len, bytes
//             list   -> u32 count, then count x (u32 len, bytes)
//             hash   -> u32 count, then count x (field, value) each (u32 len, bytes)
//             set    -> u32 count, then count x (u32 len, bytes)
//   0xFF                                       end marker
//   u32 crc32 of every byte before this field
// Keys that have already expired are not written.

#include <string>
#include <string_view>

#include "rl/store.hpp"

namespace rl {

// The whole snapshot in memory (used for replication; the dataset is serialized atomically
// because the server is single-threaded).
std::string serializeSnapshot(const Database& db);

// Writes a snapshot file atomically: streams to "<path>.tmp.<pid>", fsyncs, renames over `path`,
// then fsyncs the directory. Safe to call from a forked child. Throws rl::Error.
void writeSnapshotFile(const Database& db, const std::string& path);

// Replaces the contents of `db` with the snapshot. All-or-nothing: on ANY problem (bad magic,
// truncation, checksum mismatch, impossible lengths, trailing bytes) it throws rl::Error and
// leaves `db` untouched. Safe against hostile input: every length is validated before use.
void loadSnapshot(std::string_view data, Database& db);

}  // namespace rl
