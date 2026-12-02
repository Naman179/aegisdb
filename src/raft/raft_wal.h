#pragma once
// ─────────────────────────────────────────────────────────────────────────────
// raft_wal.h – Snapshot-aware WAL adapter for Raft persistent state
//
// Persists Raft's durable state under "<baseDir>/raft-<nodeId>/":
//   • kMetadata : [kind=1:u8][term:u64][votedFor:u32]
//   • kEntry    : [kind=2:u8][term:u64][index:u64][noop:u8][len:u32][data...]
//   • kTruncate : [kind=3:u8][fromIndex:u64]
//   • kSnapshot : [kind=4:u8][index:u64][term:u64][len:u32][data...]
//   • kApplied  : [kind=5:u8][appliedIndex:u64]
//
// Every record is CRC32-C framed via WalWriter / WalReader.
// ─────────────────────────────────────────────────────────────────────────────

#include "raft/raft_log.h"
#include "raft/raft_types.h"
#include "wal/wal.h"

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace aegis {

class RaftWAL {
public:
    // Open (or create) a Raft WAL directory at "<baseDir>/raft-<nodeId>".
    RaftWAL(const std::string& baseDir, NodeId nodeId);

    bool isOpen() const { return writer_ != nullptr; }

    // Persist currentTerm and votedFor.
    bool saveMetadata(Term term, NodeId votedFor);

    // Append a single log entry (preserving noop flag and payload).
    bool append(const LogEntry& entry);

    // Record suffix truncation starting at `fromIndex` (inclusive).
    bool truncateFrom(LogIndex fromIndex);

    // Persist a compacted or installed snapshot.
    bool saveSnapshot(LogIndex index, Term term, const std::vector<uint8_t>& data);

    // Record the highest log index durably applied to the state machine.
    bool saveApplied(LogIndex appliedIndex);

    // fsync pending WAL writes to durable storage.
    bool sync();

    // Replay all persisted records into `log`, `outTerm`, `outVotedFor`, and
    // `outSnapshotData`. Returns false on I/O or malformed payload error.
    bool restore(RaftLog&              log,
                 Term&                 outTerm,
                 NodeId&               outVotedFor,
                 std::vector<uint8_t>& outSnapshotData);

    bool restore(RaftLog& log, Term& outTerm, NodeId& outVotedFor);

private:
    enum class RecordKind : uint8_t {
        kMetadata = 1,
        kEntry    = 2,
        kTruncate = 3,
        kSnapshot = 4,
        kApplied  = 5,
    };

    std::string                walDir_;
    std::unique_ptr<WalWriter> writer_;
};

}  // namespace aegis
