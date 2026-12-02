// ─────────────────────────────────────────────────────────────────────────────
// raft_wal.cpp – Snapshot-aware WAL persistence for Raft
// ─────────────────────────────────────────────────────────────────────────────
#include "raft/raft_wal.h"
#include "common/codec.h"
#include "common/logger.h"

#include <filesystem>
#include <system_error>

namespace aegis {

RaftWAL::RaftWAL(const std::string& baseDir, NodeId nodeId) {
    walDir_ = baseDir + "/raft-" + std::to_string(nodeId);
    std::error_code ec;
    std::filesystem::create_directories(walDir_, ec);
    if (ec) {
        LOG_ERROR("RaftWAL failed to create directory %s: %s",
                  walDir_.c_str(), ec.message().c_str());
        return;
    }
    writer_ = WalWriter::open(walDir_);
    if (!writer_) {
        LOG_ERROR("RaftWAL failed to open WalWriter at %s", walDir_.c_str());
    }
}

bool RaftWAL::saveMetadata(Term term, NodeId votedFor) {
    if (!writer_) return false;
    ByteWriter bw;
    bw.putU8(static_cast<uint8_t>(RecordKind::kMetadata));
    bw.putU64(term);
    bw.putU32(votedFor);
    const auto& buf = bw.data();
    return writer_->append(WalRecordType::kData, buf.data(), buf.size());
}

bool RaftWAL::append(const LogEntry& entry) {
    if (!writer_) return false;
    ByteWriter bw;
    bw.putU8(static_cast<uint8_t>(RecordKind::kEntry));
    bw.putU64(entry.term);
    bw.putU64(entry.index);
    bw.putU8(entry.noop ? 1u : 0u);
    bw.putU32(static_cast<uint32_t>(entry.data.size()));
    if (!entry.data.empty()) {
        bw.putBytes(entry.data.data(), entry.data.size());
    }
    const auto& buf = bw.data();
    return writer_->append(WalRecordType::kData, buf.data(), buf.size());
}

bool RaftWAL::truncateFrom(LogIndex fromIndex) {
    if (!writer_) return false;
    ByteWriter bw;
    bw.putU8(static_cast<uint8_t>(RecordKind::kTruncate));
    bw.putU64(fromIndex);
    const auto& buf = bw.data();
    return writer_->append(WalRecordType::kData, buf.data(), buf.size());
}

bool RaftWAL::saveSnapshot(LogIndex index, Term term, const std::vector<uint8_t>& data) {
    if (!writer_) return false;
    ByteWriter bw;
    bw.putU8(static_cast<uint8_t>(RecordKind::kSnapshot));
    bw.putU64(index);
    bw.putU64(term);
    bw.putU32(static_cast<uint32_t>(data.size()));
    if (!data.empty()) {
        bw.putBytes(data.data(), data.size());
    }
    const auto& buf = bw.data();
    return writer_->append(WalRecordType::kCheckpoint, buf.data(), buf.size());
}

bool RaftWAL::saveApplied(LogIndex appliedIndex) {
    if (!writer_) return false;
    ByteWriter bw;
    bw.putU8(static_cast<uint8_t>(RecordKind::kApplied));
    bw.putU64(appliedIndex);
    const auto& buf = bw.data();
    return writer_->append(WalRecordType::kData, buf.data(), buf.size());
}

bool RaftWAL::sync() {
    if (!writer_) return false;
    return writer_->sync();
}

bool RaftWAL::restore(RaftLog&              log,
                      Term&                 outTerm,
                      NodeId&               outVotedFor,
                      std::vector<uint8_t>& outSnapshotData) {
    auto reader = WalReader::open(walDir_);
    if (!reader) {
        LOG_ERROR("RaftWAL failed to open WalReader at %s", walDir_.c_str());
        return false;
    }

    log.reset();
    outTerm     = 0;
    outVotedFor = kNone;
    outSnapshotData.clear();
    LogIndex restoredApplied = 0;

    WalRecord rec;
    while (reader->next(&rec)) {
        if (rec.data.empty()) continue;

        ByteReader br(rec.data.data(), rec.data.size());
        uint8_t kindByte = 0;
        if (!br.getU8(kindByte)) return false;

        switch (static_cast<RecordKind>(kindByte)) {
            case RecordKind::kMetadata: {
                Term   term     = 0;
                NodeId votedFor = kNone;
                if (!br.getU64(term) || !br.getU32(votedFor) || !br.empty()) {
                    LOG_ERROR("Corrupt RaftWAL metadata record");
                    return false;
                }
                outTerm     = term;
                outVotedFor = votedFor;
                break;
            }
            case RecordKind::kEntry: {
                Term     term     = 0;
                LogIndex index    = 0;
                uint8_t  noopByte = 0;
                uint32_t dataLen  = 0;
                if (!br.getU64(term) || !br.getU64(index) ||
                    !br.getU8(noopByte) || !br.getU32(dataLen)) {
                    LOG_ERROR("Corrupt RaftWAL entry header");
                    return false;
                }
                if (br.remaining() != dataLen) {
                    LOG_ERROR("Corrupt RaftWAL entry length: remaining %zu vs %u",
                              br.remaining(), dataLen);
                    return false;
                }
                std::vector<uint8_t> data(dataLen);
                if (dataLen > 0 && !br.getBytes(data.data(), dataLen)) {
                    return false;
                }
                if (index == 0) {
                    LOG_ERROR("Invalid RaftWAL entry index 0");
                    return false;
                }
                if (index > log.snapshotIndex() && index > log.lastIndex() + 1) {
                    LOG_ERROR("Non-contiguous RaftWAL entry index %llu (last %llu)",
                              static_cast<unsigned long long>(index),
                              static_cast<unsigned long long>(log.lastIndex()));
                    return false;
                }
                log.restoreEntry(LogEntry{term, index, std::move(data), noopByte != 0});
                break;
            }
            case RecordKind::kTruncate: {
                LogIndex fromIndex = 0;
                if (!br.getU64(fromIndex) || !br.empty()) {
                    LOG_ERROR("Corrupt RaftWAL truncate record");
                    return false;
                }
                log.truncateFrom(fromIndex);
                break;
            }
            case RecordKind::kSnapshot: {
                LogIndex index   = 0;
                Term     term    = 0;
                uint32_t dataLen = 0;
                if (!br.getU64(index) || !br.getU64(term) || !br.getU32(dataLen)) {
                    LOG_ERROR("Corrupt RaftWAL snapshot header");
                    return false;
                }
                if (br.remaining() != dataLen) {
                    LOG_ERROR("Corrupt RaftWAL snapshot length: remaining %zu vs %u",
                              br.remaining(), dataLen);
                    return false;
                }
                std::vector<uint8_t> snapData(dataLen);
                if (dataLen > 0 && !br.getBytes(snapData.data(), dataLen)) {
                    return false;
                }
                if (index > log.snapshotIndex()) {
                    log.installSnapshot(index, term);
                    outSnapshotData = std::move(snapData);
                }
                break;
            }
            case RecordKind::kApplied: {
                LogIndex appliedIdx = 0;
                if (!br.getU64(appliedIdx) || !br.empty()) {
                    LOG_ERROR("Corrupt RaftWAL applied record");
                    return false;
                }
                if (appliedIdx > restoredApplied) {
                    restoredApplied = appliedIdx;
                }
                break;
            }
            default:
                LOG_ERROR("Unknown RaftWAL record kind %u", kindByte);
                return false;
        }
    }

    if (restoredApplied > 0) {
        log.setRestoredApplied(restoredApplied);
    }

    if (!reader->ok()) {
        LOG_WARN("RaftWAL truncated torn tail record during recovery at %s",
                 walDir_.c_str());
    }
    return true;
}

bool RaftWAL::restore(RaftLog& log, Term& outTerm, NodeId& outVotedFor) {
    std::vector<uint8_t> unusedSnap;
    return restore(log, outTerm, outVotedFor, unusedSnap);
}

}  // namespace aegis
