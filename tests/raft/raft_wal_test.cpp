// raft_wal_test.cpp – Unit tests for RaftWAL persistence and crash recovery
#include "raft/raft_log.h"
#include "raft/raft_node.h"
#include "raft/raft_types.h"
#include "raft/raft_wal.h"

#include <cstdio>
#include <cstring>
#include <filesystem>
#include <string>
#include <vector>

#include <gtest/gtest.h>

namespace aegis {
namespace {

static std::vector<uint8_t> bytes(const char* s) {
    return {reinterpret_cast<const uint8_t*>(s),
            reinterpret_cast<const uint8_t*>(s) + std::strlen(s)};
}

class RaftWalTest : public ::testing::Test {
protected:
    void SetUp() override {
        auto base = std::filesystem::temp_directory_path();
        dir_ = (base / ("aegis_raft_wal_test_" +
                        std::to_string(::testing::UnitTest::GetInstance()
                                           ->current_test_info()
                                           ->line())))
                   .string();
        std::filesystem::remove_all(dir_);
    }

    void TearDown() override {
        std::filesystem::remove_all(dir_);
    }

    std::string dir_;
};

// 1. Term and votedFor survive restart and prevent double-voting in the same term.
TEST_F(RaftWalTest, PersistsTermAndPreventsDoubleVoteAfterRestart) {
    {
        RaftNode node(1, {2, 3}, 150, 300, 50, 0, dir_);
        auto rpl = node.step(Message{2, 1, RequestVoteArgs{3, 2, 0, 0}});
        ASSERT_EQ(rpl.size(), 1u);
        EXPECT_TRUE(std::get<RequestVoteReply>(rpl[0].payload).voteGranted);
        EXPECT_EQ(node.currentTerm(), 3u);
        EXPECT_EQ(node.votedFor(), 2u);
    }

    {
        RaftNode recovered(1, {2, 3}, 150, 300, 50, 0, dir_);
        EXPECT_EQ(recovered.currentTerm(), 3u);
        EXPECT_EQ(recovered.votedFor(), 2u);

        // Must deny vote to candidate 3 in the same term 3.
        auto rpl = recovered.step(Message{3, 1, RequestVoteArgs{3, 3, 0, 0}});
        ASSERT_EQ(rpl.size(), 1u);
        EXPECT_FALSE(std::get<RequestVoteReply>(rpl[0].payload).voteGranted);

        // Must still allow granting vote to node 2 (idempotent retry).
        auto rpl2 = recovered.step(Message{2, 1, RequestVoteArgs{3, 2, 0, 0}});
        ASSERT_EQ(rpl2.size(), 1u);
        EXPECT_TRUE(std::get<RequestVoteReply>(rpl2[0].payload).voteGranted);
    }
}

// 2. Replicated entries (including noop) survive node restart.
TEST_F(RaftWalTest, PersistsEntriesAndNoopFlagAcrossRestart) {
    {
        RaftNode node(1, {2, 3}, 150, 300, 50, 0, dir_);
        std::vector<LogEntry> entries = {
            {2, 1, {}, true},
            {2, 2, bytes("k1"), false},
            {2, 3, bytes("k2"), false},
        };
        auto out = node.step(Message{2, 1, AppendEntriesArgs{2, 2, 0, 0, entries, 2}});
        ASSERT_EQ(out.size(), 1u);
        EXPECT_TRUE(std::get<AppendEntriesReply>(out[0].payload).success);
        node.markApplied(2);
    }

    RaftNode recovered(1, {2, 3}, 150, 300, 50, 0, dir_);
    EXPECT_EQ(recovered.currentTerm(), 2u);
    EXPECT_EQ(recovered.lastLogIndex(), 3u);
    EXPECT_EQ(recovered.lastApplied(), 2u);
    EXPECT_EQ(recovered.commitIndex(), 2u);

    const LogEntry* e1 = recovered.log().entryAt(1);
    const LogEntry* e3 = recovered.log().entryAt(3);
    ASSERT_NE(e1, nullptr);
    ASSERT_NE(e3, nullptr);
    EXPECT_TRUE(e1->noop);
    EXPECT_FALSE(e3->noop);
    EXPECT_EQ(std::string(e3->data.begin(), e3->data.end()), "k2");
}

// 3. Log conflict truncation is durable across restarts.
TEST_F(RaftWalTest, PersistsLogTruncationOnConflict) {
    {
        RaftNode node(1, {2, 3}, 150, 300, 50, 0, dir_);
        std::vector<LogEntry> stale = {
            {1, 1, bytes("common"), false},
            {1, 2, bytes("stale-2"), false},
            {1, 3, bytes("stale-3"), false},
        };
        node.step(Message{2, 1, AppendEntriesArgs{1, 2, 0, 0, stale, 0}});
        ASSERT_EQ(node.lastLogIndex(), 3u);

        std::vector<LogEntry> fresh = {
            {2, 2, bytes("fresh-2"), false},
        };
        auto out = node.step(Message{3, 1, AppendEntriesArgs{2, 3, 1, 1, fresh, 0}});
        ASSERT_EQ(out.size(), 1u);
        EXPECT_TRUE(std::get<AppendEntriesReply>(out[0].payload).success);
    }

    RaftNode recovered(1, {2, 3}, 150, 300, 50, 0, dir_);
    EXPECT_EQ(recovered.currentTerm(), 2u);
    ASSERT_EQ(recovered.lastLogIndex(), 2u);
    EXPECT_EQ(recovered.log().termAt(1), 1u);
    EXPECT_EQ(recovered.log().termAt(2), 2u);
    const LogEntry* e2 = recovered.log().entryAt(2);
    ASSERT_NE(e2, nullptr);
    EXPECT_EQ(std::string(e2->data.begin(), e2->data.end()), "fresh-2");
}

// 4. Compacted snapshots and post-snapshot tail entries survive restarts.
TEST_F(RaftWalTest, PersistsSnapshotAndTailEntries) {
    {
        RaftNode node(1, {2, 3}, 150, 300, 50, 0, dir_);
        std::vector<LogEntry> entries = {
            {1, 1, bytes("a"), false},
            {1, 2, bytes("b"), false},
            {1, 3, bytes("c"), false},
        };
        node.step(Message{2, 1, AppendEntriesArgs{1, 2, 0, 0, entries, 2}});
        (void)node.takeApplied();
        ASSERT_TRUE(node.compact(2, bytes("snap-at-2")));

        std::vector<LogEntry> tail = {
            {1, 4, bytes("d"), false},
        };
        node.step(Message{2, 1, AppendEntriesArgs{1, 2, 3, 1, tail, 3}});
    }

    RaftNode recovered(1, {2, 3}, 150, 300, 50, 0, dir_);
    EXPECT_EQ(recovered.snapshotIndex(), 2u);
    EXPECT_EQ(recovered.log().snapshotTerm(), 1u);
    EXPECT_EQ(recovered.lastLogIndex(), 4u);
    EXPECT_EQ(recovered.log().entryAt(2), nullptr);
    const LogEntry* e4 = recovered.log().entryAt(4);
    ASSERT_NE(e4, nullptr);
    EXPECT_EQ(std::string(e4->data.begin(), e4->data.end()), "d");
}

// 5. Torn tail record at end of WAL segment truncates cleanly without failing recovery.
TEST_F(RaftWalTest, ToleratesTornTailRecord) {
    {
        RaftWAL wal(dir_, 7);
        ASSERT_TRUE(wal.isOpen());
        ASSERT_TRUE(wal.saveMetadata(5, 2));
        ASSERT_TRUE(wal.append(LogEntry{5, 1, bytes("ok-1"), false}));
        ASSERT_TRUE(wal.sync());
    }

    std::string segFile;
    for (const auto& entry : std::filesystem::directory_iterator(dir_ + "/raft-7")) {
        if (entry.path().extension() == ".seg") {
            segFile = entry.path().string();
        }
    }
    ASSERT_FALSE(segFile.empty());
    {
        FILE* f = std::fopen(segFile.c_str(), "ab");
        ASSERT_NE(f, nullptr);
        const uint8_t garbage[5] = {0xAA, 0xBB, 0xCC, 0xDD, 0xEE};
        std::fwrite(garbage, 1, sizeof(garbage), f);
        std::fclose(f);
    }

    RaftWAL recovered(dir_, 7);
    RaftLog log;
    Term    term  = 0;
    NodeId  voted = kNone;
    ASSERT_TRUE(recovered.restore(log, term, voted));
    EXPECT_EQ(term, 5u);
    EXPECT_EQ(voted, 2u);
    ASSERT_EQ(log.lastIndex(), 1u);
    EXPECT_EQ(std::string(log.entryAt(1)->data.begin(),
                          log.entryAt(1)->data.end()),
              "ok-1");
}

}  // namespace
}  // namespace aegis
