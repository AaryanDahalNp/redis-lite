#pragma once
// Command table and execution context.
//
// A command handler receives a CmdContext holding the database, the arguments and the reply
// buffer. Besides producing a reply, a *write* command must tell the server two things:
//   * dirty:       how many changes it made (0 = nothing changed, so nothing is persisted or
//                  replicated);
//   * propagation: the exact command(s) to append to the AOF and send to replicas.
// By default the propagated command is the original. Commands whose effect depends on the
// moment or on randomness MUST rewrite themselves into a deterministic form, otherwise replaying
// the log later (or on another machine) would give a different result:
//   SET k v EX 10        ->  SET k v PXAT <absolute deadline ms>   (a relative TTL is meaningless later)
//   EXPIRE k 10          ->  PEXPIREAT k <absolute ms>
//   SPOP s               ->  SREM s <the member that was actually popped>
//   expiry of a key      ->  DEL k
// This is the central idea that makes the AOF and replication correct.

#include <cstdint>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "rl/common.hpp"
#include "rl/store.hpp"

namespace rl {

class Server;
struct Client;

struct CmdContext {
    CmdContext(Database& d, const Argv& a, std::string& o) : db(d), argv(a), out(o) {}

    Database& db;
    const Argv& argv;
    std::string& out;          // reply is appended here
    Server* server = nullptr;  // null in unit tests of pure data commands
    Client* client = nullptr;
    bool fromMaster = false;   // arrived over the replication link (replica applying the stream)
    bool loading = false;      // being replayed from the AOF

    // ---- results ----
    int dirty = 0;
    bool customPropagate = false;
    std::vector<Argv> propagate;  // used instead of argv when customPropagate
    bool closeAfterReply = false;
    bool blocked = false;         // handler parked the client; the reply will come later (WAIT)

    void replacePropagation(std::vector<Argv> cmds) {
        customPropagate = true;
        propagate = std::move(cmds);
    }
};

enum CommandFlags : unsigned {
    kWrite = 1u << 0,  // modifies the dataset (rejected on read-only replicas)
};

struct Command {
    const char* name;           // lower case
    void (*fn)(CmdContext&);
    int arity;                  // N > 0: exactly N args (including the name); N < 0: at least -N
    unsigned flags;
};

class CommandTable {
public:
    static CommandTable& instance();
    const Command* lookup(std::string_view name) const;
    void add(const Command& c);

private:
    CommandTable();
    std::unordered_map<std::string, Command> table_;
};

void registerDataCommands(CommandTable& t);    // commands.cpp
void registerServerCommands(CommandTable& t);  // server_commands.cpp

// Finds the command and checks its arity. On failure appends an error reply and returns nullptr.
const Command* resolveCommand(const Argv& argv, std::string& out);

// Everything that must be logged/replicated for one executed command, in order: first DELs for
// keys that expired lazily while it ran, then the command's own effect.
std::vector<Argv> collectPropagation(const Command& cmd, CmdContext& ctx);

}  // namespace rl
