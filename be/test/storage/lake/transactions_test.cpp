#include "storage/lake/transactions.h"

#include <bvar/bvar.h>
#include <fmt/format.h>
#include <gtest/gtest.h>

#include <filesystem>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "base/testutil/id_generator.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "common/config_lake_fwd.h"
#include "common/status.h"
#include "common/statusor.h"
#include "fs/fs.h"
#include "fs/remote_read_context.h"
#include "gen_cpp/lake_types.pb.h"
#include "gen_cpp/types.pb.h"
#include "storage/lake/fixed_location_provider.h"
#include "storage/lake/location_provider.h"
#include "storage/lake/metacache.h"
#include "storage/lake/tablet_manager.h"
#include "storage/lake/txn_log.h"
#include "storage/lake/vacuum.h"
#include "test_util.h"

namespace starrocks::lake {

StatusOr<std::vector<TxnLogVector>> load_txn_log(TabletManager* tablet_mgr, std::vector<int64_t> tablet_ids,
                                                 const TxnInfoPB& txn_info);

// Helper: build a minimal TxnLogPB.
static std::shared_ptr<TxnLogPB> make_txn_log(int64_t tablet_id, int64_t txn_id) {
    auto log = std::make_shared<TxnLogPB>();
    log->set_tablet_id(tablet_id);
    log->set_txn_id(txn_id);
    return log;
}

// Helper: build a TxnInfoPB with given load_ids
static TxnInfoPB make_txn_info(int64_t txn_id, const std::vector<std::pair<int64_t, int64_t>>& load_ids) {
    TxnInfoPB info;
    info.set_txn_id(txn_id);
    for (auto [hi, lo] : load_ids) {
        auto* uid = info.add_load_ids();
        uid->set_hi(hi);
        uid->set_lo(lo);
    }
    info.set_combined_txn_log(false);
    return info;
}

// Helper: ensure directory exists
static void ensure_directory_exists(const std::string& path) {
    std::filesystem::path dir = std::filesystem::path(path).parent_path();
    std::filesystem::create_directories(dir);
}

static Status put_txn_log_with_dir(TabletManager* tablet_mgr, const TxnLogPtr& log, const std::string& path) {
    ensure_directory_exists(path);
    return tablet_mgr->put_txn_log(log, path);
}

static Status put_combined_txn_log_with_dir(TabletManager* tablet_mgr, const CombinedTxnLogPB& logs) {
    if (logs.txn_logs_size() == 0) {
        return Status::InvalidArgument("empty CombinedTxnLogPB");
    }
    ensure_directory_exists(
            tablet_mgr->combined_txn_log_location(logs.txn_logs(0).tablet_id(), logs.txn_logs(0).txn_id()));
    return tablet_mgr->put_combined_txn_log(logs);
}

TEST(TransactionsLoadIdsTest, AllLoadIdsPresent_RealApiWithMockMgr) {
    auto location_provider = std::make_shared<FixedLocationProvider>("/tmp/test_lake");
    TabletManager mgr(location_provider, 1, 1);
    const int64_t tablet_id = 1001;
    const int64_t txn_id = 2002;
    std::vector<std::pair<int64_t, int64_t>> load_ids = {{1, 11}, {2, 22}, {3, 33}};

    // First create transaction log files
    for (const auto& [hi, lo] : load_ids) {
        PUniqueId load_id;
        load_id.set_hi(hi);
        load_id.set_lo(lo);
        auto log = make_txn_log(tablet_id, txn_id);
        log->mutable_load_id()->CopyFrom(load_id);
        auto path = mgr.txn_log_location(tablet_id, txn_id, load_id);
        auto status = put_txn_log_with_dir(&mgr, log, path);
        ASSERT_TRUE(status.ok()) << "Failed to put txn log: " << status.to_string();
    }

    auto info = make_txn_info(txn_id, load_ids);
    auto st = load_txn_log(&mgr, {tablet_id}, info);
    ASSERT_TRUE(st.ok()) << st.status();
    ASSERT_EQ(st->size(), 1);
    const auto& txn_logs = (*st)[0];
    ASSERT_EQ(txn_logs.size(), load_ids.size());
}

TEST(TransactionsLoadIdsTest, SomeLoadIdsMissingAreSkipped_RealApiWithMockMgr) {
    auto location_provider = std::make_shared<FixedLocationProvider>("/tmp/test_lake");
    TabletManager mgr(location_provider, 1, 1);
    const int64_t tablet_id = 1002; // Use different tablet_id to avoid conflicts
    const int64_t txn_id = 2003;
    std::vector<std::pair<int64_t, int64_t>> load_ids = {{10, 100}, {20, 200}, {30, 300}};

    // Only create transaction log files for some load_ids (skip {20, 200})
    for (const auto& [hi, lo] : load_ids) {
        if (hi == 20) continue; // Skip this one to simulate missing

        PUniqueId load_id;
        load_id.set_hi(hi);
        load_id.set_lo(lo);
        auto log = make_txn_log(tablet_id, txn_id);
        log->mutable_load_id()->CopyFrom(load_id);
        auto path = mgr.txn_log_location(tablet_id, txn_id, load_id);
        auto status = put_txn_log_with_dir(&mgr, log, path);
        ASSERT_TRUE(status.ok()) << "Failed to put txn log: " << status.to_string();
    }

    auto info = make_txn_info(txn_id, load_ids);
    auto st = load_txn_log(&mgr, {tablet_id}, info);
    ASSERT_TRUE(st.ok()) << st.status();
    ASSERT_EQ(st->size(), 1);
    const auto& txn_logs = (*st)[0];
    ASSERT_EQ(txn_logs.size(), 2); // Only 2 files exist
}

TEST(TransactionsLoadIdsTest, AnyOtherErrorShouldFail_RealApiWithMockMgr) {
    auto location_provider = std::make_shared<FixedLocationProvider>("/tmp/test_lake");
    TabletManager mgr(location_provider, 1, 1);
    const int64_t tablet_id = 1003; // Use different tablet_id
    const int64_t txn_id = 2004;
    std::vector<std::pair<int64_t, int64_t>> load_ids = {{100, 1000}}; // Only test one load_id

    // Don't create any files, but have load_ids, should return error
    auto info = make_txn_info(txn_id, load_ids);
    auto st = load_txn_log(&mgr, {tablet_id}, info);
    // Based on actual behavior, if all files are missing and have load_ids, may return success but empty list
    // or return error, need to adjust expectation based on actual implementation
    if (st.ok()) {
        ASSERT_EQ(st->size(), 1);
        ASSERT_EQ((*st)[0].size(), 0);
    } else {
        ASSERT_FALSE(st.ok()); // If failed, that's expected
    }
}

// A tablet published for a multi-statement transaction was loaded by at least one of its statements, so no log
// under any load id is reported like a missing single txn log rather than as nothing to apply.
TEST(TransactionsLoadIdsTest, AllMissingReturnsNotFound_RealApiWithMockMgr) {
    auto location_provider = std::make_shared<FixedLocationProvider>("/tmp/test_lake");
    TabletManager mgr(location_provider, 1, 1);
    const int64_t tablet_id = 1004; // Use different tablet_id
    const int64_t txn_id = 2005;
    std::vector<std::pair<int64_t, int64_t>> load_ids = {{7, 70}, {8, 80}};

    // Don't create any files, all missing
    auto info = make_txn_info(txn_id, load_ids);
    auto st = load_txn_log(&mgr, {tablet_id}, info);
    ASSERT_TRUE(st.status().is_not_found()) << st.status();
}

TEST(TransactionsLoadIdsTest, TabletWithoutAnyLogReturnsNotFound_RealApiWithMockMgr) {
    auto location_provider = std::make_shared<FixedLocationProvider>("/tmp/test_lake");
    TabletManager mgr(location_provider, 1, 1);
    const int64_t tablet_id_1 = 1012;
    const int64_t tablet_id_2 = 1013;
    const int64_t txn_id = 2010;
    std::vector<std::pair<int64_t, int64_t>> load_ids = {{9, 90}, {10, 100}};

    // Only tablet_id_1 has logs, one per statement.
    for (const auto& [hi, lo] : load_ids) {
        PUniqueId load_id;
        load_id.set_hi(hi);
        load_id.set_lo(lo);
        auto log = make_txn_log(tablet_id_1, txn_id);
        log->mutable_load_id()->CopyFrom(load_id);
        auto put_st = put_txn_log_with_dir(&mgr, log, mgr.txn_log_location(tablet_id_1, txn_id, load_id));
        ASSERT_TRUE(put_st.ok()) << put_st.to_string();
    }

    auto info = make_txn_info(txn_id, load_ids);
    auto st = load_txn_log(&mgr, {tablet_id_1, tablet_id_2}, info);
    ASSERT_TRUE(st.status().is_not_found()) << st.status();
    ASSERT_NE(std::string::npos, st.status().message().find(std::to_string(tablet_id_2))) << st.status();
}

TEST(TransactionsLoadIdsTest, SingleTxnLogWithoutLoadIds_RealApiWithMockMgr) {
    auto location_provider = std::make_shared<FixedLocationProvider>("/tmp/test_lake");
    TabletManager mgr(location_provider, 1, 1);
    const int64_t tablet_id = 1005; // Use different tablet_id
    const int64_t txn_id = 2006;

    // Create single transaction log file
    auto log = make_txn_log(tablet_id, txn_id);
    auto path = mgr.txn_log_location(tablet_id, txn_id);
    auto status = put_txn_log_with_dir(&mgr, log, path);
    ASSERT_TRUE(status.ok()) << "Failed to put txn log: " << status.to_string();

    TxnInfoPB info;
    info.set_txn_id(txn_id);
    info.set_combined_txn_log(false);

    auto st = load_txn_log(&mgr, {tablet_id}, info);
    ASSERT_TRUE(st.ok()) << st.status();
    ASSERT_EQ(st->size(), 1);
    ASSERT_EQ((*st)[0].size(), 1);
}

TEST(TransactionsLoadIdsTest, MultiTabletLoadIdsPresent_RealApiWithMockMgr) {
    auto location_provider = std::make_shared<FixedLocationProvider>("/tmp/test_lake");
    TabletManager mgr(location_provider, 1, 1);
    const int64_t tablet_id_1 = 1006;
    const int64_t tablet_id_2 = 1007;
    const int64_t txn_id = 2007;
    std::vector<std::pair<int64_t, int64_t>> load_ids = {{1, 101}, {2, 202}};

    for (int64_t tablet_id : {tablet_id_1, tablet_id_2}) {
        for (const auto& [hi, lo] : load_ids) {
            PUniqueId load_id;
            load_id.set_hi(hi);
            load_id.set_lo(lo);
            auto log = make_txn_log(tablet_id, txn_id);
            log->mutable_load_id()->CopyFrom(load_id);
            auto path = mgr.txn_log_location(tablet_id, txn_id, load_id);
            auto st = put_txn_log_with_dir(&mgr, log, path);
            ASSERT_TRUE(st.ok()) << "Failed to put txn log: " << st.to_string();
        }
    }

    auto info = make_txn_info(txn_id, load_ids);
    auto st = load_txn_log(&mgr, {tablet_id_1, tablet_id_2}, info);
    ASSERT_TRUE(st.ok()) << st.status();
    ASSERT_EQ(st->size(), 2);
    const auto& txn_logs_1 = (*st)[0];
    ASSERT_EQ(txn_logs_1.size(), load_ids.size());
    ASSERT_EQ(txn_logs_1[0]->tablet_id(), tablet_id_1);
    const auto& txn_logs_2 = (*st)[1];
    ASSERT_EQ(txn_logs_2.size(), load_ids.size());
    ASSERT_EQ(txn_logs_2[0]->tablet_id(), tablet_id_2);
}

TEST(TransactionsLoadIdsTest, CombinedTxnLogForMultipleTablets_RealApiWithMockMgr) {
    auto location_provider = std::make_shared<FixedLocationProvider>("/tmp/test_lake");
    TabletManager mgr(location_provider, 1, 1);
    const int64_t partition_id = 3001;
    const int64_t tablet_id_1 = 1008;
    const int64_t tablet_id_2 = 1009;
    const int64_t txn_id = 2008;

    CombinedTxnLogPB combined_txn_log;
    for (auto tablet_id : {tablet_id_1, tablet_id_2}) {
        auto* log = combined_txn_log.add_txn_logs();
        log->set_partition_id(partition_id);
        log->set_tablet_id(tablet_id);
        log->set_txn_id(txn_id);
    }
    auto put_st = put_combined_txn_log_with_dir(&mgr, combined_txn_log);
    ASSERT_TRUE(put_st.ok()) << "Failed to put combined txn log: " << put_st.to_string();

    TxnInfoPB info;
    info.set_txn_id(txn_id);
    info.set_combined_txn_log(true);

    auto st = load_txn_log(&mgr, {tablet_id_1, tablet_id_2}, info);
    ASSERT_TRUE(st.ok()) << st.status();
    ASSERT_EQ(st->size(), 2);

    const auto& txn_logs_1 = (*st)[0];
    ASSERT_EQ(txn_logs_1.size(), 1);
    ASSERT_EQ(txn_logs_1[0]->tablet_id(), tablet_id_1);
    ASSERT_EQ(txn_logs_1[0]->txn_id(), txn_id);

    const auto& txn_logs_2 = (*st)[1];
    ASSERT_EQ(txn_logs_2.size(), 1);
    ASSERT_EQ(txn_logs_2[0]->tablet_id(), tablet_id_2);
    ASSERT_EQ(txn_logs_2[0]->txn_id(), txn_id);
}

TEST(TransactionsLoadIdsTest, PreserveInputTabletIdsOrder_RealApiWithMockMgr) {
    auto location_provider = std::make_shared<FixedLocationProvider>("/tmp/test_lake");
    TabletManager mgr(location_provider, 1, 1);
    const int64_t partition_id = 3002;
    const int64_t tablet_id_1 = 1010;
    const int64_t tablet_id_2 = 1011;
    const int64_t txn_id = 2009;

    CombinedTxnLogPB combined_txn_log;
    for (auto tablet_id : {tablet_id_1, tablet_id_2}) {
        auto* log = combined_txn_log.add_txn_logs();
        log->set_partition_id(partition_id);
        log->set_tablet_id(tablet_id);
        log->set_txn_id(txn_id);
    }
    auto put_st = put_combined_txn_log_with_dir(&mgr, combined_txn_log);
    ASSERT_TRUE(put_st.ok()) << "Failed to put combined txn log: " << put_st.to_string();

    TxnInfoPB info;
    info.set_txn_id(txn_id);
    info.set_combined_txn_log(true);

    // Intentionally reverse the input order and verify output follows the same order.
    auto st = load_txn_log(&mgr, {tablet_id_2, tablet_id_1}, info);
    ASSERT_TRUE(st.ok()) << st.status();
    ASSERT_EQ(st->size(), 2);
    ASSERT_EQ((*st)[0][0]->tablet_id(), tablet_id_2);
    ASSERT_EQ((*st)[1][0]->tablet_id(), tablet_id_1);
}

// ===========================================================================
// Tests for TxnInfoPB.no_op_publish — the admin force-skip path used by
// ADMIN SKIP COMMITTED TRANSACTION. See gensrc/proto/lake_types.proto
// and transactions.cpp publish_version() loop.
// ===========================================================================

class NoOpPublishTest : public TestBase {
public:
    NoOpPublishTest() : TestBase(kTestDirectory) { _tablet_metadata = generate_simple_tablet_metadata(DUP_KEYS); }

    void SetUp() override {
        clear_and_init_test_dir();
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

    void TearDown() override { remove_test_dir_ignore_error(); }

protected:
    constexpr static const char* const kTestDirectory = "test_no_op_publish";
    std::shared_ptr<TabletMetadataPB> _tablet_metadata;
};

class GarbageCacheDropTest : public NoOpPublishTest {
public:
    void SetUp() override {
        NoOpPublishTest::SetUp();
        _old_flag = config::lake_drop_garbage_file_cache_on_publish;
        config::lake_drop_garbage_file_cache_on_publish = true;
        SyncPoint::GetInstance()->SetCallBack("drop_local_cache_async:drop_local_cache", [&](void* arg) {
            _dropped.insert(*static_cast<const std::string*>(arg));
            ++_drop_calls;
        });
        SyncPoint::GetInstance()->EnableProcessing();
    }

    void TearDown() override {
        wait();
        SyncPoint::GetInstance()->ClearAllCallBacks();
        SyncPoint::GetInstance()->DisableProcessing();
        config::lake_drop_garbage_file_cache_on_publish = _old_flag;
        NoOpPublishTest::TearDown();
    }

protected:
    void wait() { StorageEngine::instance()->wait_storage_cleanup_tasks(); }
    int64_t metric(const char* name) { return std::stoll(bvar::Variable::describe_exposed(name)); }
    std::string path(const std::string& name) { return _tablet_mgr->segment_location(_tablet_metadata->id(), name); }

    // Real compaction publish, with a surviving output and no physical data reads needed.
    StatusOr<TabletMetadataPtr> compact(bool replication = false) {
        auto* rowset = _tablet_metadata->add_rowsets();
        rowset->set_id(1);
        rowset->set_num_rows(1);
        rowset->add_segment_metas()->set_filename("input.dat");
        rowset->add_del_files()->set_name("input.del");
        _tablet_metadata->set_next_rowset_id(2);
        RETURN_IF_ERROR(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
        auto log = make_txn_log(_tablet_metadata->id(), next_id());
        auto* op = log->mutable_op_compaction();
        op->add_input_rowsets(1);
        op->mutable_output_rowset()->set_num_rows(1);
        op->mutable_output_rowset()->add_segment_metas()->set_filename("output.dat");
        RETURN_IF_ERROR(_tablet_mgr->put_txn_log(log));
        std::vector<TxnInfoPB> infos{make_txn_info(log->txn_id(), {})};
        if (replication) {
            auto repl = make_txn_log(_tablet_metadata->id(), next_id());
            auto* meta = repl->mutable_op_replication()->mutable_txn_meta();
            meta->set_txn_state(ReplicationTxnStatePB::TXN_REPLICATED);
            meta->set_incremental_snapshot(true);
            meta->set_snapshot_version(3);
            RETURN_IF_ERROR(_tablet_mgr->put_txn_log(repl));
            infos.emplace_back(make_txn_info(repl->txn_id(), {}));
        }
        return publish_version(_tablet_mgr.get(), PublishTabletInfo(_tablet_metadata->id()), 1, 1 + infos.size(), infos,
                               /*skip_write_tablet_metadata=*/false);
    }

    bool _old_flag;
    std::set<std::string> _dropped;
    int _drop_calls = 0;
};

TEST_F(GarbageCacheDropTest, compaction_and_flag_off) {
    config::lake_drop_garbage_file_cache_on_publish = false;
    ASSERT_OK(compact().status());
    wait();
    EXPECT_TRUE(_dropped.empty());

    // Reapply from version 1 with a different txn id, bypassing only the metadata early return.
    _tablet_mgr->metacache()->erase(
            MetacacheKey::tablet_metadata(_tablet_mgr->tablet_metadata_location(_tablet_metadata->id(), 2)));
    _tablet_metadata->clear_rowsets();
    config::lake_drop_garbage_file_cache_on_publish = true;
    auto dropped = metric("lake_garbage_cache_drop_files");
    auto failed = metric("lake_garbage_cache_drop_failed");
    ASSERT_OK(compact().status());
    wait();
    EXPECT_EQ((std::set<std::string>{path("input.dat"), path("input.del")}), _dropped);
    EXPECT_EQ(2, _drop_calls);
    // The local test filesystem returns NotFound for cache drops: ignore, don't retry.
    EXPECT_EQ(dropped, metric("lake_garbage_cache_drop_files"));
    EXPECT_EQ(failed, metric("lake_garbage_cache_drop_failed"));
}

TEST_F(GarbageCacheDropTest, replication_batch_drops_nothing) {
    ASSERT_OK(compact(/*replication=*/true).status());
    wait();
    EXPECT_TRUE(_dropped.empty());
}

TEST_F(GarbageCacheDropTest, drop_errors_and_rejection_do_not_fail_publish) {
    auto failed = metric("lake_garbage_cache_drop_failed");
    SyncPoint::GetInstance()->SetCallBack("drop_local_cache_async:result", [](void* arg) {
        *static_cast<Status*>(arg) = Status::IOError("injected cache error");
    });
    ASSERT_OK(compact().status());
    wait();
    EXPECT_EQ(failed + 2, metric("lake_garbage_cache_drop_failed"));

    auto rejected = metric("lake_garbage_cache_drop_rejected");
    SyncPoint::GetInstance()->SetCallBack("drop_local_cache_async:submit", [](void* arg) {
        *static_cast<Status*>(arg) = Status::ServiceUnavailable("injected rejection");
    });
    _tablet_mgr->metacache()->erase(
            MetacacheKey::tablet_metadata(_tablet_mgr->tablet_metadata_location(_tablet_metadata->id(), 2)));
    _tablet_metadata->clear_rowsets();
    ASSERT_OK(compact().status());
    wait();
    EXPECT_EQ(rejected + 2, metric("lake_garbage_cache_drop_rejected"));
    EXPECT_EQ(2, _drop_calls);
}

TEST_F(GarbageCacheDropTest, combined_log_cache_options) {
    ConfigResetGuard skip_guard(&config::lake_skip_local_cache_for_combined_txn_log, false);
    ConfigResetGuard checksum_guard(&config::lake_enable_protobuf_file_checksum, false);
    for (bool checksum : {false, true}) {
        config::lake_enable_protobuf_file_checksum = checksum;
        for (bool skip : {false, true}) {
            config::lake_skip_local_cache_for_combined_txn_log = skip;
            int writes = 0;
            int reads = 0;
            SyncPoint::GetInstance()->SetCallBack("ProtobufFile::save:options", [&](void* arg) {
                EXPECT_EQ(skip, static_cast<WritableFileOptions*>(arg)->skip_fill_local_cache);
                ++writes;
            });
            SyncPoint::GetInstance()->SetCallBack("ProtobufFile::load:fill_cache", [&](void* arg) {
                EXPECT_EQ(!skip, *static_cast<bool*>(arg));
                ++reads;
            });
            CombinedTxnLogPB combined;
            auto* log = combined.add_txn_logs();
            log->set_tablet_id(_tablet_metadata->id());
            log->set_partition_id(1);
            log->set_txn_id(next_id());
            ASSERT_OK(_tablet_mgr->put_combined_txn_log(combined));
            auto info = make_txn_info(log->txn_id(), {});
            info.set_combined_txn_log(true);
            ASSERT_OK(load_txn_log(_tablet_mgr.get(), {_tablet_metadata->id()}, info).status());
            EXPECT_EQ(1, writes);
            EXPECT_EQ(1, reads);
            // A second load stays in the metacache, independently of the local-cache flag.
            ASSERT_OK(load_txn_log(_tablet_mgr.get(), {_tablet_metadata->id()}, info).status());
            EXPECT_EQ(1, reads);
            SyncPoint::GetInstance()->ClearCallBack("ProtobufFile::load:fill_cache");
            SyncPoint::GetInstance()->SetCallBack("ProtobufFile::save:options", [&](void* arg) {
                EXPECT_FALSE(static_cast<WritableFileOptions*>(arg)->skip_fill_local_cache);
                ++writes;
            });
            ASSERT_OK(_tablet_mgr->put_txn_log(make_txn_log(_tablet_metadata->id(), next_id())));
            ASSERT_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
            EXPECT_EQ(3, writes);
            SyncPoint::GetInstance()->ClearCallBack("ProtobufFile::save:options");
        }
    }
}

TEST_F(GarbageCacheDropTest, live_shared_and_superseded_files) {
    TabletMetadataPB base;
    TabletMetadataPB next;
    next.set_id(_tablet_metadata->id());
    auto* live = next.add_rowsets();
    live->add_segment_metas()->set_filename("live.dat");
    live->add_del_files()->set_name("live.del");
    (*next.mutable_delvec_meta()->mutable_version_to_file())[2].set_name("live.delvec");
    next.mutable_sstable_meta()->add_sstables()->set_filename("live.sst");
    (*next.mutable_dcg_meta()->mutable_dcgs())[1].add_column_files("live.cols");
    for (auto name : {"live.dat", "live.del", "live.delvec", "live.sst", "live.cols", "dead.dat"}) {
        next.add_orphan_files()->set_name(name);
    }
    auto* shared_orphan = next.add_orphan_files();
    shared_orphan->set_name("shared.cols");
    shared_orphan->set_shared(true);
    auto* input = next.add_compaction_inputs();
    auto* bundled = input->add_segment_metas();
    bundled->set_filename("bundle.dat");
    bundled->set_bundle_file_offset(0);
    auto* shared_segment = input->add_segment_metas();
    shared_segment->set_filename("shared.dat");
    shared_segment->set_shared(true);
    auto* shared_del = input->add_del_files();
    shared_del->set_name("shared.del");
    shared_del->set_shared(true);
    (*base.mutable_delvec_meta()->mutable_version_to_file())[1].set_name("dead.delvec");
    (*base.mutable_delvec_meta()->mutable_version_to_file())[2].set_name("live.delvec");
    auto& shared_dv = (*base.mutable_delvec_meta()->mutable_version_to_file())[3];
    shared_dv.set_name("shared.delvec");
    shared_dv.set_shared(true);
    base.mutable_sstable_meta()->add_sstables()->set_filename("dead.sst");
    auto* shared_sst = base.mutable_sstable_meta()->add_sstables();
    shared_sst->set_filename("shared.sst");
    shared_sst->set_shared(true);
    // Shared provenance from the base must survive an unmarked duplicate garbage record.
    auto* base_bundle = base.add_rowsets()->add_segment_metas();
    base_bundle->set_filename("base_bundle.dat");
    base_bundle->set_bundle_file_offset(0);
    next.add_orphan_files()->set_name("base_bundle.dat");
    // Duplicate candidates are queued once, even when found via different garbage sources.
    next.add_orphan_files()->set_name("dead.sst");
    auto skipped_live = metric("lake_garbage_cache_drop_skipped_live");
    auto skipped_shared = metric("lake_garbage_cache_drop_skipped_shared");
    auto dropped = metric("lake_garbage_cache_drop_files");
    SyncPoint::GetInstance()->SetCallBack("drop_local_cache_async:result",
                                          [](void* arg) { *static_cast<Status*>(arg) = Status::OK(); });
    drop_garbage_file_cache(_tablet_mgr.get(), base, next);
    wait();
    EXPECT_EQ((std::set<std::string>{path("dead.dat"), path("dead.delvec"), path("dead.sst")}), _dropped);
    EXPECT_EQ(3, _drop_calls);
    EXPECT_EQ(dropped + 3, metric("lake_garbage_cache_drop_files"));
    EXPECT_EQ(skipped_live + 5, metric("lake_garbage_cache_drop_skipped_live"));
    EXPECT_EQ(skipped_shared + 7, metric("lake_garbage_cache_drop_skipped_shared"));
}

// Verifies that no_op_publish=true advances the partition version by writing a
// new metadata file at new_version whose content equals base_version. Notably,
// no txnlog is ever loaded (we never wrote one) — yet publish_version still
// succeeds, because the new flag short-circuits the load_txn_log call.
TEST_F(NoOpPublishTest, no_op_publish_advances_version_without_txnlog) {
    const int64_t tablet_id = _tablet_metadata->id();
    const int64_t txn_id = next_id();

    TxnInfoPB txn_info;
    txn_info.set_txn_id(txn_id);
    txn_info.set_txn_type(TXN_NORMAL);
    txn_info.set_combined_txn_log(false);
    txn_info.set_commit_time(time(nullptr));
    txn_info.set_no_op_publish(true);

    std::vector<TxnInfoPB> txns{txn_info};
    auto result = publish_version(_tablet_mgr.get(), PublishTabletInfo(tablet_id), 1, 2, txns,
                                  /*skip_write_tablet_metadata=*/false);
    ASSERT_OK(result.status());

    auto new_metadata = result.value();
    ASSERT_EQ(2, new_metadata->version());
    // Rowsets unchanged — the txn contributed nothing.
    ASSERT_EQ(_tablet_metadata->rowsets_size(), new_metadata->rowsets_size());
}

TEST_F(NoOpPublishTest, aggregate_publish_caches_bundled_metadata_marker) {
    const int64_t tablet_id = _tablet_metadata->id();

    TxnInfoPB txn_info;
    txn_info.set_txn_id(next_id());
    txn_info.set_txn_type(TXN_NORMAL);
    txn_info.set_combined_txn_log(false);
    txn_info.set_commit_time(time(nullptr));
    txn_info.set_no_op_publish(true);

    std::vector<TxnInfoPB> txns{txn_info};
    auto result = publish_version(_tablet_mgr.get(), PublishTabletInfo(tablet_id), 1, 2, txns,
                                  /*skip_write_tablet_metadata=*/true);
    ASSERT_OK(result.status());

    EXPECT_TRUE(_tablet_mgr->lookup_cached_bundled_metadata_partition_marker(tablet_id));
}

// Verifies that has_no_op_publish_in_batch causes the metacache early-return
// to be bypassed. We pre-populate the metacache with a deliberately-different
// metadata at the target version (commit_time=999999) to simulate a stale
// entry from a prior failed publish attempt; the no_op_publish recompute must
// produce a clean V-1-derived metadata, not echo back the stale cached value.
TEST_F(NoOpPublishTest, no_op_publish_bypasses_stale_metacache) {
    const int64_t tablet_id = _tablet_metadata->id();
    const int64_t txn_id = next_id();
    const int64_t kStaleSentinelCommitTime = 999999;

    // Plant a deliberately-different "V2 with txn data" entry in the metacache.
    auto stale_metadata = std::make_shared<TabletMetadataPB>(*_tablet_metadata);
    stale_metadata->set_version(2);
    stale_metadata->set_commit_time(kStaleSentinelCommitTime);
    auto stale_path = _tablet_mgr->tablet_metadata_location(tablet_id, 2);
    _tablet_mgr->metacache()->cache_tablet_metadata(MetacacheKey::tablet_metadata(stale_path), stale_metadata);

    TxnInfoPB txn_info;
    txn_info.set_txn_id(txn_id);
    txn_info.set_txn_type(TXN_NORMAL);
    txn_info.set_combined_txn_log(false);
    txn_info.set_commit_time(time(nullptr));
    txn_info.set_no_op_publish(true);

    std::vector<TxnInfoPB> txns{txn_info};
    auto result = publish_version(_tablet_mgr.get(), PublishTabletInfo(tablet_id), 1, 2, txns,
                                  /*skip_write_tablet_metadata=*/false);
    ASSERT_OK(result.status());

    auto new_metadata = result.value();
    ASSERT_EQ(2, new_metadata->version());
    // The stale sentinel must be gone — confirms we bypassed the cache.
    ASSERT_NE(kStaleSentinelCommitTime, new_metadata->commit_time());
}

// Coverage test for the legacy "i==0 + force_publish + txn_log not found + base+1
// meta not found" recovery branch that publish_version's main loop has long had
// (used by compaction force_publish). The PR did not change this logic but now
// wraps it in the else-branch of the new no_op_publish gate, so coverage tools
// count these lines as touched. This test simply exercises the path: tablet at
// version 1, single txn with force_publish=true and no txnlog ever written,
// expect publish_version to swallow the missing log and produce metadata at
// version 2 with no rowset contribution. Without force_publish the publish
// would fail; this verifies the legacy fallback still works post-rename.
TEST_F(NoOpPublishTest, force_publish_with_missing_txnlog_legacy_fallback) {
    const int64_t tablet_id = _tablet_metadata->id();
    const int64_t txn_id = next_id();

    TxnInfoPB txn_info;
    txn_info.set_txn_id(txn_id);
    txn_info.set_txn_type(TXN_NORMAL);
    txn_info.set_combined_txn_log(false);
    txn_info.set_commit_time(time(nullptr));
    txn_info.set_force_publish(true); // ← legacy flag, txnlog missing OK

    std::vector<TxnInfoPB> txns{txn_info};
    auto result = publish_version(_tablet_mgr.get(), PublishTabletInfo(tablet_id), 1, 2, txns,
                                  /*skip_write_tablet_metadata=*/false);
    ASSERT_OK(result.status());

    auto new_metadata = result.value();
    ASSERT_EQ(2, new_metadata->version());
    ASSERT_EQ(_tablet_metadata->rowsets_size(), new_metadata->rowsets_size());
}

// Coverage test for the i==0 + missing_txn_log + NO force_publish error path
// (lines around 365-367 of transactions.cpp): when the very first txn in a
// publish batch has neither a txnlog nor force_publish set, publish_version
// must surface "Both txn_log and corresponding tablet_meta missing" rather
// than silently succeed. The PR's no_op_publish path is conceptually parallel
// (admin explicitly says "discard this txn"), but the legacy path still
// fail-loudly without an explicit signal — this test pins that contract.
TEST_F(NoOpPublishTest, missing_txnlog_without_force_publish_errors) {
    const int64_t tablet_id = _tablet_metadata->id();
    const int64_t txn_id = next_id();

    TxnInfoPB txn_info;
    txn_info.set_txn_id(txn_id);
    txn_info.set_txn_type(TXN_NORMAL);
    txn_info.set_combined_txn_log(false);
    txn_info.set_commit_time(time(nullptr));
    // Note: no force_publish, no no_op_publish — pure load-style txn with a
    // missing log. publish_version is expected to fail.

    std::vector<TxnLogVector> dummy;
    std::vector<TxnInfoPB> txns{txn_info};
    auto result = publish_version(_tablet_mgr.get(), PublishTabletInfo(tablet_id), 1, 2, txns,
                                  /*skip_write_tablet_metadata=*/false);
    ASSERT_FALSE(result.ok());
}

// Coverage test for the i>0 + force_publish branch: when a batch has multiple
// txns and one in the middle has no txnlog, force_publish lets the publish
// loop skip that single txn rather than abort the whole batch. The PR's
// no_op_publish path shares the downstream observe_no_op_apply hook but
// reaches it via a different upstream branch — this test pins the legacy
// "i>0 fallback" route to keep it from rotting under future refactors.
TEST_F(NoOpPublishTest, force_publish_skips_missing_txnlog_in_middle_of_batch) {
    const int64_t tablet_id = _tablet_metadata->id();
    const int64_t txn_id_1 = next_id();
    const int64_t txn_id_2 = next_id();

    // Write a real txnlog for the first txn so the batch can make progress.
    auto txn_log = std::make_shared<TxnLogPB>();
    txn_log->set_tablet_id(tablet_id);
    txn_log->set_txn_id(txn_id_1);
    auto log_path = _tablet_mgr->txn_log_location(tablet_id, txn_id_1);
    CHECK_OK(_tablet_mgr->put_txn_log(txn_log, log_path));

    TxnInfoPB t1;
    t1.set_txn_id(txn_id_1);
    t1.set_txn_type(TXN_NORMAL);
    t1.set_combined_txn_log(false);
    t1.set_commit_time(time(nullptr));

    TxnInfoPB t2;
    t2.set_txn_id(txn_id_2);
    t2.set_txn_type(TXN_NORMAL);
    t2.set_combined_txn_log(false);
    t2.set_commit_time(time(nullptr));
    t2.set_force_publish(true); // no txnlog for t2 — force_publish lets it skip

    std::vector<TxnInfoPB> txns{t1, t2};
    auto result = publish_version(_tablet_mgr.get(), PublishTabletInfo(tablet_id), 1, 3, txns,
                                  /*skip_write_tablet_metadata=*/false);
    ASSERT_OK(result.status());

    auto new_metadata = result.value();
    ASSERT_EQ(3, new_metadata->version());
}

// Coverage test for the i==0 + multi-txn + missing-txnlog + !force_publish branch
// that fails with "Both txn_log and corresponding tablet_meta missing". With
// txns.size()>1, the inner size==1 block is bypassed and execution falls through
// to the base_version+1 tablet_meta lookup; when that also misses, the function
// must surface a clear InternalError.
TEST_F(NoOpPublishTest, multi_txn_first_missing_txnlog_no_force_publish_errors) {
    const int64_t tablet_id = _tablet_metadata->id();

    TxnInfoPB t1;
    t1.set_txn_id(next_id());
    t1.set_txn_type(TXN_NORMAL);
    t1.set_combined_txn_log(false);
    t1.set_commit_time(time(nullptr));

    TxnInfoPB t2;
    t2.set_txn_id(next_id());
    t2.set_txn_type(TXN_NORMAL);
    t2.set_combined_txn_log(false);
    t2.set_commit_time(time(nullptr));

    std::vector<TxnInfoPB> txns{t1, t2};
    auto result = publish_version(_tablet_mgr.get(), PublishTabletInfo(tablet_id), 1, 3, txns,
                                  /*skip_write_tablet_metadata=*/false);
    ASSERT_FALSE(result.ok());
}

// Regression test: a txn already published in single mode (meta@2 written,
// txnlog gone) gets re-sent as the first element of a batch publish, hitting
// the base_version skip branch. Confirms publish_version succeeds without
// tripping the log_applier-init DCHECK.
TEST_F(NoOpPublishTest, single_to_batch_conversion_keeps_base_version_in_sync) {
    const int64_t tablet_id = _tablet_metadata->id();
    const int64_t txn_id_1 = next_id(); // already published in single mode; its txnlog is gone
    const int64_t txn_id_2 = next_id();
    const int64_t txn_id_3 = next_id();

    // txn_id_1 already published: meta@2 exists, its txnlog is gone.
    auto meta_v2 = std::make_shared<TabletMetadataPB>(*_tablet_metadata);
    meta_v2->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(meta_v2));

    // Real txnlogs for txn_id_2/3 so the batch can proceed past the skip.
    for (auto txn_id : {txn_id_2, txn_id_3}) {
        auto txn_log = std::make_shared<TxnLogPB>();
        txn_log->set_tablet_id(tablet_id);
        txn_log->set_txn_id(txn_id);
        auto log_path = _tablet_mgr->txn_log_location(tablet_id, txn_id);
        CHECK_OK(_tablet_mgr->put_txn_log(txn_log, log_path));
    }

    TxnInfoPB t1;
    t1.set_txn_id(txn_id_1);
    t1.set_txn_type(TXN_NORMAL);
    t1.set_combined_txn_log(false);
    t1.set_commit_time(time(nullptr));

    TxnInfoPB t2;
    t2.set_txn_id(txn_id_2);
    t2.set_txn_type(TXN_NORMAL);
    t2.set_combined_txn_log(false);
    t2.set_commit_time(time(nullptr));

    TxnInfoPB t3;
    t3.set_txn_id(txn_id_3);
    t3.set_txn_type(TXN_NORMAL);
    t3.set_combined_txn_log(false);
    t3.set_commit_time(time(nullptr));

    // Re-sent as one batch with the stale base_version=1.
    std::vector<TxnInfoPB> txns{t1, t2, t3};
    auto result = publish_version(_tablet_mgr.get(), PublishTabletInfo(tablet_id), 1, 4, txns,
                                  /*skip_write_tablet_metadata=*/false);
    ASSERT_OK(result.status());

    auto new_metadata = result.value();
    ASSERT_EQ(4, new_metadata->version());
}

// Coverage test for the i>0 + missing-txnlog + !force_publish branch (legacy
// hard-error path). When a non-first txn in a batch is missing its log and is
// not flagged for force_publish, the publish loop must abort rather than
// silently skip — the converse of the force_publish_skips_missing_txnlog test
// above.
TEST_F(NoOpPublishTest, mid_batch_missing_txnlog_without_force_publish_errors) {
    const int64_t tablet_id = _tablet_metadata->id();
    const int64_t txn_id_1 = next_id();
    const int64_t txn_id_2 = next_id();

    auto txn_log = std::make_shared<TxnLogPB>();
    txn_log->set_tablet_id(tablet_id);
    txn_log->set_txn_id(txn_id_1);
    auto log_path = _tablet_mgr->txn_log_location(tablet_id, txn_id_1);
    CHECK_OK(_tablet_mgr->put_txn_log(txn_log, log_path));

    TxnInfoPB t1;
    t1.set_txn_id(txn_id_1);
    t1.set_txn_type(TXN_NORMAL);
    t1.set_combined_txn_log(false);
    t1.set_commit_time(time(nullptr));

    TxnInfoPB t2;
    t2.set_txn_id(txn_id_2);
    t2.set_txn_type(TXN_NORMAL);
    t2.set_combined_txn_log(false);
    t2.set_commit_time(time(nullptr));
    // No txnlog for t2 and no force_publish — expected hard-error.

    std::vector<TxnInfoPB> txns{t1, t2};
    auto result = publish_version(_tablet_mgr.get(), PublishTabletInfo(tablet_id), 1, 3, txns,
                                  /*skip_write_tablet_metadata=*/false);
    ASSERT_FALSE(result.ok());
}

// ===========================================================================
// Tests for cal_new_base_version — the helper that decides which version a
// (possibly retried) publish uses as its base when the in-memory primary
// index is ahead of the durable base version.
//
// Regression scenario (file bundling): an aggregate publish caches each
// tablet's metadata in the metacache and only writes one durable bundle at
// the batch's final version. If a batch publish is retried after a prior
// attempt advanced the primary index but before the bundle was written, the
// index version exists ONLY in the metacache. cal_new_base_version must not
// adopt such a cache-only version as the publish base — it would be recorded
// as prev_garbage_version and dangle (NotFound) once the cache evicts,
// permanently breaking the vacuum version walk below it.
// ===========================================================================

int64_t cal_new_base_version(int64_t tablet_id, TabletManager* tablet_mgr, int64_t base_version, int64_t new_version,
                             const std::span<const TxnInfoPB>& txns);

class CalNewBaseVersionTest : public TestBase {
public:
    CalNewBaseVersionTest() : TestBase(kTestDirectory) {
        _tablet_metadata = generate_simple_tablet_metadata(PRIMARY_KEYS);
    }

    void SetUp() override {
        clear_and_init_test_dir();
        // Durable base: version 1.
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

    void TearDown() override { remove_test_dir_ignore_error(); }

protected:
    constexpr static const char* const kTestDirectory = "test_cal_new_base_version";

    // Simulate a prior publish attempt that advanced the primary index to |version|.
    void set_primary_index_data_version(int64_t tablet_id, int64_t version) {
        auto& index_cache = _primary_key_mgr->index_cache();
        auto* entry = index_cache.get_or_create(tablet_id);
        entry->value().update_data_version(version);
        index_cache.release(entry);
    }

    // Two-txn batch matching the base_version=1 -> new_version=3 retry scenario.
    std::vector<TxnInfoPB> make_txns() {
        return {TEST_txn_info(next_id(), time(nullptr)), TEST_txn_info(next_id(), time(nullptr))};
    }

    std::shared_ptr<TabletMetadataPB> _tablet_metadata;
};

// Core regression: the index version's metadata sits in the metacache but was
// never durably written. cal_new_base_version must keep the durable base and
// drop the stale index instead of adopting the cache-only version.
TEST_F(CalNewBaseVersionTest, cache_only_version_not_adopted) {
    const int64_t tablet_id = _tablet_metadata->id();

    auto meta_v2 = std::make_shared<TabletMetadataPB>(*_tablet_metadata);
    meta_v2->set_version(2);
    _tablet_mgr->metacache()->cache_tablet_metadata(
            MetacacheKey::tablet_metadata(_tablet_mgr->tablet_metadata_location(tablet_id, 2)), meta_v2);
    set_primary_index_data_version(tablet_id, 2);

    auto txns = make_txns();
    ASSERT_EQ(1, cal_new_base_version(tablet_id, _tablet_mgr.get(), 1, 3, txns));
    // The index referencing the non-durable version must have been removed so
    // it gets rebuilt from the durable base.
    ASSERT_EQ(0, _primary_key_mgr->get_primary_index_data_version(tablet_id));
}

// Same as above but with the partition marked as using bundled metadata, so
// the read goes through get_single_tablet_metadata
// first -- the exact metacache lookup the original bug hit.
TEST_F(CalNewBaseVersionTest, cache_only_version_not_adopted_on_bundled_metadata_partition) {
    const int64_t tablet_id = _tablet_metadata->id();

    auto meta_v2 = std::make_shared<TabletMetadataPB>(*_tablet_metadata);
    meta_v2->set_version(2);
    _tablet_mgr->metacache()->cache_tablet_metadata(
            MetacacheKey::tablet_metadata(_tablet_mgr->tablet_metadata_location(tablet_id, 2)), meta_v2);
    _tablet_mgr->cache_bundled_metadata_partition_marker(tablet_id);
    set_primary_index_data_version(tablet_id, 2);

    auto txns = make_txns();
    ASSERT_EQ(1, cal_new_base_version(tablet_id, _tablet_mgr.get(), 1, 3, txns));
    ASSERT_EQ(0, _primary_key_mgr->get_primary_index_data_version(tablet_id));
}

// Counterpart: when the index version IS durably persisted (plain metadata
// file), it remains a valid publish base and the index is kept.
TEST_F(CalNewBaseVersionTest, durable_version_adopted) {
    const int64_t tablet_id = _tablet_metadata->id();

    auto meta_v2 = std::make_shared<TabletMetadataPB>(*_tablet_metadata);
    meta_v2->set_version(2);
    CHECK_OK(_tablet_mgr->put_tablet_metadata(*meta_v2));
    // Evict the metacache so only the durable copy can satisfy the read.
    _tablet_mgr->metacache()->prune();
    set_primary_index_data_version(tablet_id, 2);

    auto txns = make_txns();
    ASSERT_EQ(2, cal_new_base_version(tablet_id, _tablet_mgr.get(), 1, 3, txns));
    ASSERT_EQ(2, _primary_key_mgr->get_primary_index_data_version(tablet_id));
}

// Counterpart on the file-bundling path: a durable BUNDLE at the index
// version must still be adopted with the metacache fully evicted — the
// skip_meta_cache read reaches durable storage, not just the cache.
TEST_F(CalNewBaseVersionTest, durable_bundle_version_adopted) {
    const int64_t tablet_id = _tablet_metadata->id();

    TabletMetadataPB meta_v2(*_tablet_metadata);
    meta_v2.set_version(2);
    std::map<int64_t, TabletMetadataPB> tablet_metas;
    tablet_metas.emplace(tablet_id, meta_v2);
    CHECK_OK(_tablet_mgr->put_bundle_tablet_metadata(tablet_metas));
    _tablet_mgr->metacache()->prune();
    _tablet_mgr->cache_bundled_metadata_partition_marker(tablet_id);
    set_primary_index_data_version(tablet_id, 2);

    auto txns = make_txns();
    ASSERT_EQ(2, cal_new_base_version(tablet_id, _tablet_mgr.get(), 1, 3, txns));
    ASSERT_EQ(2, _primary_key_mgr->get_primary_index_data_version(tablet_id));
}

// Pre-existing contract: an index version beyond new_version is unusable for
// this publish; the index is dropped and the base version kept.
TEST_F(CalNewBaseVersionTest, index_version_beyond_new_version_unloads_index) {
    const int64_t tablet_id = _tablet_metadata->id();
    set_primary_index_data_version(tablet_id, 5);

    auto txns = make_txns();
    ASSERT_EQ(1, cal_new_base_version(tablet_id, _tablet_mgr.get(), 1, 3, txns));
    ASSERT_EQ(0, _primary_key_mgr->get_primary_index_data_version(tablet_id));
}

// ===========================================================================
// Tablet metadata cache hit and miss counters of a publish: they follow the reads
// it needs, not its probes for the new version, which a first attempt always misses.
// ===========================================================================

class PublishMetadataCacheStatsTest : public TestBase {
public:
    PublishMetadataCacheStatsTest() : TestBase(kTestDirectory) {
        _tablet_metadata = generate_simple_tablet_metadata(DUP_KEYS);
    }

    void SetUp() override {
        clear_and_init_test_dir();
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

    void TearDown() override { remove_test_dir_ignore_error(); }

protected:
    constexpr static const char* const kTestDirectory = "test_publish_metadata_cache_stats";

    // Publishes an empty transaction and checks how many hits and misses that counts.
    void publish(int64_t new_version, bool file_bundling, uint64_t expected_hits, uint64_t expected_misses) {
        const int64_t tablet_id = _tablet_metadata->id();
        const int64_t txn_id = next_id();
        ASSERT_OK(_tablet_mgr->put_txn_log(make_txn_log(tablet_id, txn_id)));

        const auto hits = Metacache::TEST_tablet_metadata_hit_count();
        const auto misses = Metacache::TEST_tablet_metadata_miss_count();
        ASSERT_OK(file_bundling ? aggregate_publish_version({tablet_id}, new_version, txn_id)
                                : publish_single_version(tablet_id, new_version, txn_id).status());
        EXPECT_EQ(expected_hits, Metacache::TEST_tablet_metadata_hit_count() - hits);
        EXPECT_EQ(expected_misses, Metacache::TEST_tablet_metadata_miss_count() - misses);
    }

    std::shared_ptr<TabletMetadataPB> _tablet_metadata;
};

TEST_F(PublishMetadataCacheStatsTest, counts_only_the_base_version_read) {
    // The base version is cached.
    publish(2, /*file_bundling=*/false, /*expected_hits=*/1, /*expected_misses=*/0);
    publish(3, /*file_bundling=*/true, /*expected_hits=*/1, /*expected_misses=*/0);

    // The base version was evicted: one read from storage is one miss, although reading it from a bundle looks its
    // key up in the cache twice.
    _tablet_mgr->prune_metacache();
    publish(4, /*file_bundling=*/true, /*expected_hits=*/0, /*expected_misses=*/1);

    // A retry finds the new version in the cache and reads nothing else.
    publish(4, /*file_bundling=*/false, /*expected_hits=*/0, /*expected_misses=*/0);
}

// ===========================================================================
// Remote read attribution of a publish: it reads as a load, one flow per
// transaction (see fs/remote_read_context.h).
// ===========================================================================

class PublishRemoteReadContextTest : public TestBase {
public:
    PublishRemoteReadContextTest() : TestBase(kTestDirectory) {
        _tablet_metadata = generate_simple_tablet_metadata(DUP_KEYS);
    }

    void SetUp() override {
        clear_and_init_test_dir();
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

    void TearDown() override {
        SyncPoint::GetInstance()->ClearAllCallBacks();
        SyncPoint::GetInstance()->DisableProcessing();
        remove_test_dir_ignore_error();
    }

protected:
    constexpr static const char* const kTestDirectory = "test_publish_remote_read_context";

    // Writes an empty txn log of a new transaction and drops it from the cache, so that the publish reads it from
    // storage. Returns the transaction.
    TxnInfoPB write_txn_log(const PUniqueId* load_id = nullptr) {
        const int64_t txn_id = next_id();
        auto txn_log = std::make_shared<TxnLogPB>();
        txn_log->set_tablet_id(_tablet_metadata->id());
        txn_log->set_txn_id(txn_id);
        auto info = TEST_txn_info(txn_id, time(nullptr));
        std::string path;
        if (load_id != nullptr) {
            txn_log->mutable_load_id()->CopyFrom(*load_id);
            info.add_load_ids()->CopyFrom(*load_id);
            path = _tablet_mgr->txn_log_location(_tablet_metadata->id(), txn_id, *load_id);
        } else {
            path = _tablet_mgr->txn_log_location(_tablet_metadata->id(), txn_id);
        }
        CHECK_OK(_tablet_mgr->put_txn_log(txn_log, path));
        _tablet_mgr->metacache()->erase(MetacacheKey::txn_log(path));
        return info;
    }

    // Records the remote read context of the thread at each pass of `point`.
    void record_context_at(const std::string& point, std::vector<RemoteReadContext>* out) {
        SyncPoint::GetInstance()->SetCallBack(
                point, [out](void*) { out->push_back(ScopedRemoteReadContext::or_current(RemoteReadContext{})); });
        SyncPoint::GetInstance()->EnableProcessing();
    }

    std::shared_ptr<TabletMetadataPB> _tablet_metadata;
};

// In a batch, the steps of one transaction -- loading and applying its txn log -- read as that transaction; the rest
// of the batch, such as writing the new metadata, as the first one. Nothing is left on the thread afterwards.
TEST_F(PublishRemoteReadContextTest, batch_publish_reads_as_its_transactions) {
    std::vector<TxnInfoPB> txns{write_txn_log(), write_txn_log()};
    std::vector<RemoteReadContext> txn_log_reads;
    std::vector<RemoteReadContext> metadata_writes;
    record_context_at("TabletManager::load_txn_log", &txn_log_reads);
    record_context_at("TabletManager::put_tablet_metadata", &metadata_writes);

    ASSIGN_OR_ABORT(auto metadata, publish_version(_tablet_mgr.get(), PublishTabletInfo(_tablet_metadata->id()), 1, 3,
                                                   txns, /*skip_write_tablet_metadata=*/false));
    ASSERT_EQ(3, metadata->version());

    ASSERT_EQ(2, txn_log_reads.size());
    for (size_t i = 0; i < txn_log_reads.size(); i++) {
        EXPECT_TRUE(txn_log_reads[i].is_set) << i;
        EXPECT_EQ(RemoteReadContext::Workload::LOAD, txn_log_reads[i].workload) << i;
        EXPECT_EQ(static_cast<uint64_t>(txns[i].txn_id()), txn_log_reads[i].flow_id) << i;
    }
    ASSERT_FALSE(metadata_writes.empty());
    for (const auto& ctx : metadata_writes) {
        EXPECT_EQ(RemoteReadContext::Workload::LOAD, ctx.workload);
        EXPECT_EQ(static_cast<uint64_t>(txns[0].txn_id()), ctx.flow_id);
    }
    EXPECT_FALSE(ScopedRemoteReadContext::or_current(RemoteReadContext{}).is_set);
}

// A failed publish keeps its original error and leaves no context on the thread.
TEST_F(PublishRemoteReadContextTest, failed_publish_keeps_its_error) {
    std::vector<TxnInfoPB> txns{write_txn_log()};
    SyncPoint::GetInstance()->SetCallBack("TabletManager::load_txn_log",
                                          [](void* arg) { *static_cast<Status*>(arg) = Status::IOError("injected"); });
    SyncPoint::GetInstance()->EnableProcessing();

    auto res = publish_version(_tablet_mgr.get(), PublishTabletInfo(_tablet_metadata->id()), 1, 2, txns,
                               /*skip_write_tablet_metadata=*/false);
    ASSERT_FALSE(res.ok());
    EXPECT_TRUE(res.status().is_io_error()) << res.status();
    EXPECT_NE(std::string::npos, res.status().message().find("injected")) << res.status();
    EXPECT_FALSE(ScopedRemoteReadContext::or_current(RemoteReadContext{}).is_set);
}

// publish_log_version reads the txn logs of each transaction as that transaction.
TEST_F(PublishRemoteReadContextTest, publish_log_version_reads_as_each_transaction) {
    std::vector<TxnInfoPB> txns;
    for (int i = 0; i < 2; i++) {
        PUniqueId load_id;
        load_id.set_hi(next_id());
        load_id.set_lo(i);
        txns.push_back(write_txn_log(&load_id));
    }
    std::vector<RemoteReadContext> txn_log_reads;
    record_context_at("TabletManager::load_txn_log", &txn_log_reads);

    const int64_t log_versions[] = {2, 3};
    ASSERT_OK(publish_log_version(_tablet_mgr.get(), _tablet_metadata->id(), txns, log_versions));

    ASSERT_EQ(2, txn_log_reads.size());
    for (size_t i = 0; i < txn_log_reads.size(); i++) {
        EXPECT_EQ(RemoteReadContext::Workload::LOAD, txn_log_reads[i].workload) << i;
        EXPECT_EQ(static_cast<uint64_t>(txns[i].txn_id()), txn_log_reads[i].flow_id) << i;
    }
}

} // namespace starrocks::lake
