// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "storage/persistent_index.h"

#include <gtest/gtest.h>

#include <cstdlib>
#include <deque>
#include <string>
#include <string_view>
#include <unordered_map>

#include "base/coding.h"
#include "base/failpoint/fail_point.h"
#include "base/string/faststring.h"
#include "base/testutil/assert.h"
#include "base/testutil/parallel_test.h"
#include "base/utility/defer_op.h"
#include "column/chunk_factory.h"
#include "column/column_helper.h"
#include "column/raw_data_visitor.h"
#include "common/config_primary_key_fwd.h"
#include "common/config_storage_fwd.h"
#include "fs/fs_factory.h"
#include "fs/fs_memory.h"
#include "fs/fs_util.h"
#include "storage/chunk_helper.h"
#include "storage/persistent_index_compaction_manager.h"
#include "storage/rowset/rowset.h"
#include "storage/rowset/rowset_factory.h"
#include "storage/rowset/rowset_writer.h"
#include "storage/rowset/rowset_writer_context.h"
#include "storage/rowset_update_state.h"
#include "storage/storage_engine.h"
#include "storage/tablet_manager.h"
#include "storage/update_manager.h"
#include "testutil/exprs_test_helper.h"

namespace starrocks {

struct PersistentIndexTestParam {
    bool enable_pindex_compression;
    bool enable_pindex_read_by_page;
};

class PersistentIndexTest : public testing::TestWithParam<PersistentIndexTestParam> {
public:
    virtual ~PersistentIndexTest() {}
    void SetUp() override {
        config::enable_pindex_compression = GetParam().enable_pindex_compression;
        config::enable_pindex_read_by_page = GetParam().enable_pindex_read_by_page;
    }
};

TEST_P(PersistentIndexTest, test_fixlen_mutable_index) {
    using Key = uint64_t;
    const int N = 1000;
    vector<Key> keys;
    vector<Slice> key_slices;
    vector<IndexValue> values;
    vector<size_t> idxes;
    keys.reserve(N);
    key_slices.reserve(N);
    idxes.reserve(N);
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
        values.emplace_back(i * 2);
        key_slices.emplace_back((uint8_t*)(&keys[i]), sizeof(Key));
        idxes.emplace_back(i);
    }
    ASSIGN_OR_ABORT(auto idx, MutableIndex::create(sizeof(Key)));
    ASSERT_OK(idx->insert(key_slices.data(), values.data(), idxes));
    // insert duplicate should return error
    ASSERT_FALSE(idx->insert(key_slices.data(), values.data(), idxes).ok());

    // test get
    vector<IndexValue> get_values(keys.size());
    KeysInfo get_not_found;
    size_t get_num_found = 0;
    ASSERT_TRUE(idx->get(key_slices.data(), get_values.data(), &get_not_found, &get_num_found, idxes).ok());
    ASSERT_EQ(keys.size(), get_num_found);
    ASSERT_EQ(get_not_found.size(), 0);
    for (int i = 0; i < values.size(); i++) {
        ASSERT_EQ(values[i], get_values[i]);
    }
    vector<Key> get2_keys;
    vector<Slice> get2_key_slices;
    get2_keys.reserve(N);
    get2_key_slices.reserve(N);
    for (int i = 0; i < N; i++) {
        get2_keys.emplace_back(i * 2);
        get2_key_slices.emplace_back((uint8_t*)(&get2_keys[i]), sizeof(Key));
    }
    vector<IndexValue> get2_values(get2_keys.size());
    KeysInfo get2_not_found;
    size_t get2_num_found = 0;
    // should only find 0,2,..N-2, not found: N,N+2, .. N*2-2
    ASSERT_TRUE(idx->get(get2_key_slices.data(), get2_values.data(), &get2_not_found, &get2_num_found, idxes).ok());
    ASSERT_EQ(N / 2, get2_num_found);

    // test erase
    vector<Key> erase_keys;
    vector<Slice> erase_key_slices;
    erase_keys.reserve(N);
    erase_key_slices.reserve(N);
    idxes.clear();
    size_t num = 0;
    for (int i = 0; i < N + 3; i += 3) {
        erase_keys.emplace_back(i);
        erase_key_slices.emplace_back((uint8_t*)(&erase_keys[num]), sizeof(Key));
        idxes.emplace_back(num);
        num++;
    }
    vector<IndexValue> erase_old_values(erase_keys.size());
    KeysInfo erase_not_found;
    size_t erase_num_found = 0;
    ASSERT_TRUE(idx->erase(erase_key_slices.data(), erase_old_values.data(), &erase_not_found, &erase_num_found, idxes)
                        .ok());
    ASSERT_EQ(erase_num_found, (N + 2) / 3);
    // N+2 not found
    ASSERT_EQ(erase_not_found.size(), 1);

    // test upsert
    vector<Key> upsert_keys(N, 0);
    vector<Slice> upsert_key_slices;
    vector<IndexValue> upsert_values(upsert_keys.size());
    upsert_key_slices.reserve(N);
    size_t expect_exists = 0;
    size_t expect_not_found = 0;
    idxes.clear();
    for (int i = 0; i < N; i++) {
        upsert_keys[i] = i * 2;
        if (i % 3 != 0 && i * 2 < N) {
            expect_exists++;
        }
        upsert_key_slices.emplace_back((uint8_t*)(&upsert_keys[i]), sizeof(Key));
        if (i * 2 >= N && i * 2 != N + 2) {
            expect_not_found++;
        }
        upsert_values[i] = i * 3;
        idxes.emplace_back(i);
    }
    vector<IndexValue> upsert_old_values(upsert_keys.size(), IndexValue(NullIndexValue));
    KeysInfo upsert_not_found;
    size_t upsert_num_found = 0;
    ASSERT_TRUE(idx->upsert(upsert_key_slices.data(), upsert_values.data(), upsert_old_values.data(), &upsert_not_found,
                            &upsert_num_found, idxes)
                        .ok());
    ASSERT_EQ(upsert_num_found, expect_exists);
    ASSERT_EQ(upsert_not_found.size(), expect_not_found);
}

TEST_P(PersistentIndexTest, test_dump_snapshot_fail) {
    FileSystem* fs = FileSystem::Default();
    const std::string kPersistentIndexDir = "./PersistentIndexTest_test_dump_snapshot_fail";
    const std::string kIndexFile = "./PersistentIndexTest_test_dump_snapshot_fail/index.l0.0.0";
    bool created;
    ASSERT_OK(fs->create_dir_if_missing(kPersistentIndexDir, &created));

    using Key = uint64_t;
    PersistentIndexMetaPB index_meta;
    const int N = 100;
    vector<Key> keys;
    vector<Slice> key_slices;
    vector<IndexValue> values;
    keys.reserve(N);
    key_slices.reserve(N);
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
        values.emplace_back(i * 2);
        key_slices.emplace_back((uint8_t*)(&keys[i]), sizeof(Key));
    }

    {
        ASSIGN_OR_ABORT(auto wfile, FileSystem::Default()->new_writable_file(kIndexFile));
        ASSERT_OK(wfile->close());
    }

    EditVersion version(0, 0);
    index_meta.set_key_size(sizeof(Key));
    index_meta.set_size(0);
    version.to_pb(index_meta.mutable_version());
    MutableIndexMetaPB* l0_meta = index_meta.mutable_l0_meta();
    l0_meta->set_format_version(PERSISTENT_INDEX_VERSION_5);
    IndexSnapshotMetaPB* snapshot_meta = l0_meta->mutable_snapshot();
    version.to_pb(snapshot_meta->mutable_version());

    std::vector<IndexValue> old_values(N, IndexValue(NullIndexValue));
    PersistentIndex index(kPersistentIndexDir);
    ASSERT_OK(index.load(index_meta));
    {
        SyncPoint::GetInstance()->SetCallBack("BinaryOutputArchive::dump::1", [](void* arg) { *(bool*)arg = false; });
        SyncPoint::GetInstance()->SetCallBack("BinaryOutputArchive::dump::2", [](void* arg) { *(bool*)arg = false; });
        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp defer([]() {
            SyncPoint::GetInstance()->ClearCallBack("BinaryOutputArchive::dump::1");
            SyncPoint::GetInstance()->ClearCallBack("BinaryOutputArchive::dump::2");
            SyncPoint::GetInstance()->DisableProcessing();
        });
        index.test_force_dump();
        ASSERT_OK(index.prepare(EditVersion(1, 0), N));
        ASSERT_OK(index.upsert(N, key_slices.data(), values.data(), old_values.data()));
        ASSERT_FALSE(index.commit(&index_meta).ok());
        ASSERT_OK(index.on_commited());
        ASSERT_TRUE(index_meta.l0_meta().wals().empty());
    }

    ASSERT_TRUE(fs::remove_all(kPersistentIndexDir).ok());
}

TEST_P(PersistentIndexTest, test_load_snapshot_fail) {
    FileSystem* fs = FileSystem::Default();
    const std::string kPersistentIndexDir = "./PersistentIndexTest_test_load_snapshot_fail";
    const std::string kIndexFile = "./PersistentIndexTest_test_load_snapshot_fail/index.l0.0.0";
    bool created;
    ASSERT_OK(fs->create_dir_if_missing(kPersistentIndexDir, &created));

    using Key = uint64_t;
    PersistentIndexMetaPB index_meta;
    const int N = 100;
    vector<Key> keys;
    vector<Slice> key_slices;
    vector<IndexValue> values;
    keys.reserve(N);
    key_slices.reserve(N);
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
        values.emplace_back(i * 2);
        key_slices.emplace_back((uint8_t*)(&keys[i]), sizeof(Key));
    }

    {
        ASSIGN_OR_ABORT(auto wfile, FileSystem::Default()->new_writable_file(kIndexFile));
        ASSERT_OK(wfile->close());
    }

    EditVersion version(0, 0);
    index_meta.set_key_size(sizeof(Key));
    index_meta.set_size(0);
    version.to_pb(index_meta.mutable_version());
    MutableIndexMetaPB* l0_meta = index_meta.mutable_l0_meta();
    l0_meta->set_format_version(PERSISTENT_INDEX_VERSION_5);
    IndexSnapshotMetaPB* snapshot_meta = l0_meta->mutable_snapshot();
    version.to_pb(snapshot_meta->mutable_version());

    std::vector<IndexValue> old_values(N, IndexValue(NullIndexValue));
    PersistentIndex index(kPersistentIndexDir);
    ASSERT_OK(index.load(index_meta));
    {
        // dump snapshot
        index.test_force_dump();
        ASSERT_OK(index.prepare(EditVersion(1, 0), N));
        ASSERT_OK(index.upsert(N, key_slices.data(), values.data(), old_values.data()));
        ASSERT_OK(index.commit(&index_meta));
        ASSERT_OK(index.on_commited());
    }
    {
        // load snapshot fail
        SyncPoint::GetInstance()->SetCallBack("BinaryInputArchive::load::1", [](void* arg) { *(bool*)arg = false; });
        SyncPoint::GetInstance()->SetCallBack("BinaryInputArchive::load::2", [](void* arg) { *(bool*)arg = false; });
        SyncPoint::GetInstance()->EnableProcessing();
        DeferOp defer([]() {
            SyncPoint::GetInstance()->ClearCallBack("BinaryInputArchive::load::1");
            SyncPoint::GetInstance()->ClearCallBack("BinaryInputArchive::load::2");
            SyncPoint::GetInstance()->DisableProcessing();
        });
        PersistentIndex index2(kPersistentIndexDir);
        ASSERT_FALSE(index2.load(index_meta).ok());
    }

    ASSERT_TRUE(fs::remove_all(kPersistentIndexDir).ok());
}

TEST_P(PersistentIndexTest, test_small_varlen_mutable_index) {
    using Key = std::string;
    const int N = 1000;
    vector<Key> keys(N);
    vector<Slice> key_slices;
    vector<IndexValue> values;
    vector<size_t> idxes;
    key_slices.reserve(N);
    idxes.reserve(N);
    for (int i = 0; i < N; i++) {
        keys[i] = "test_varlen_" + std::to_string(i);
        values.emplace_back(i * 2);
        key_slices.emplace_back(keys[i]);
        idxes.push_back(i);
    }
    ASSIGN_OR_ABORT(auto idx, MutableIndex::create(0));
    ASSERT_OK(idx->insert(key_slices.data(), values.data(), idxes));
    // insert duplicate should return error
    ASSERT_FALSE(idx->insert(key_slices.data(), values.data(), idxes).ok());

    vector<IndexValue> get_values(keys.size());
    KeysInfo get_not_found;
    size_t get_num_found = 0;
    ASSERT_TRUE(idx->get(key_slices.data(), get_values.data(), &get_not_found, &get_num_found, idxes).ok());
    ASSERT_EQ(keys.size(), get_num_found);
    ASSERT_EQ(get_not_found.size(), 0);
    for (int i = 0; i < values.size(); i++) {
        ASSERT_EQ(values[i], get_values[i]);
    }
    vector<Key> get2_keys(N);
    vector<Slice> get2_key_slices;
    get2_key_slices.reserve(N);
    for (int i = 0; i < N; i++) {
        get2_keys[i] = "test_varlen_" + std::to_string(i * 2);
        get2_key_slices.emplace_back(get2_keys[i]);
    }
    vector<IndexValue> get2_values(get2_keys.size());
    KeysInfo get2_not_found;
    size_t get2_num_found = 0;
    // should only find 0,2,..N-2, not found: N,N+2, .. N*2-2
    ASSERT_TRUE(idx->get(get2_key_slices.data(), get2_values.data(), &get2_not_found, &get2_num_found, idxes).ok());
    ASSERT_EQ(N / 2, get2_num_found);

    // test erase
    vector<Key> erase_keys;
    vector<Slice> erase_key_slices;
    erase_keys.reserve(N);
    erase_key_slices.reserve(N);
    idxes.clear();
    size_t num = 0;
    for (int i = 0; i < N + 3; i += 3) {
        erase_keys.emplace_back("test_varlen_" + std::to_string(i));
        erase_key_slices.emplace_back(erase_keys.back());
        idxes.emplace_back(num);
        num++;
    }
    vector<IndexValue> erase_old_values(erase_keys.size());
    KeysInfo erase_not_found;
    size_t erase_num_found = 0;
    ASSERT_TRUE(idx->erase(erase_key_slices.data(), erase_old_values.data(), &erase_not_found, &erase_num_found, idxes)
                        .ok());
    ASSERT_EQ(erase_num_found, (N + 2) / 3);
    // N+2 not found
    ASSERT_EQ(erase_not_found.size(), 1);

    // test upsert
    vector<Key> upsert_keys(N);
    vector<Slice> upsert_key_slices;
    vector<IndexValue> upsert_values(upsert_keys.size());
    upsert_key_slices.reserve(N);
    size_t expect_exists = 0;
    size_t expect_not_found = 0;
    idxes.clear();
    for (int i = 0; i < N; i++) {
        upsert_keys[i] = "test_varlen_" + std::to_string(i * 2);
        if (i % 3 != 0 && i * 2 < N) {
            expect_exists++;
        }
        upsert_key_slices.emplace_back(upsert_keys[i]);
        if (i * 2 >= N && i * 2 != N + 2) {
            expect_not_found++;
        }
        upsert_values[i] = i * 3;
        idxes.emplace_back(i);
    }
    vector<IndexValue> upsert_old_values(upsert_keys.size(), IndexValue(NullIndexValue));
    KeysInfo upsert_not_found;
    size_t upsert_num_found = 0;
    ASSERT_TRUE(idx->upsert(upsert_key_slices.data(), upsert_values.data(), upsert_old_values.data(), &upsert_not_found,
                            &upsert_num_found, idxes)
                        .ok());
    ASSERT_EQ(upsert_num_found, expect_exists);
    ASSERT_EQ(upsert_not_found.size(), expect_not_found);
}

static std::string gen_random_string_of_random_length(size_t floor, size_t ceil) {
    auto randchars = []() -> char {
        const char charset[] =
                "0123456789"
                "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
                "abcdefghijklmnopqrstuvwxyz";
        const size_t kMaxIndex = (sizeof(charset) - 1);
        return charset[rand() % kMaxIndex];
    };
    int length = rand() % (ceil - floor + 1) + floor;
    std::string str(length, 0);
    std::generate_n(str.begin(), length, randchars);
    return str;
}

TEST_P(PersistentIndexTest, test_large_varlen_mutable_index) {
    using Key = std::string;
    const int N = 1000;
    vector<Key> keys(N);
    vector<Slice> key_slices;
    vector<IndexValue> values;
    vector<size_t> idxes;
    key_slices.reserve(N);
    idxes.reserve(N);
    for (int i = 0; i < N; i++) {
        keys[i] = gen_random_string_of_random_length(42, 128);
        values.emplace_back(i * 2);
        key_slices.emplace_back(keys[i]);
        idxes.push_back(i);
    }
    ASSIGN_OR_ABORT(auto idx, MutableIndex::create(0));
    ASSERT_OK(idx->insert(key_slices.data(), values.data(), idxes));
    // insert duplicate should return error
    ASSERT_FALSE(idx->insert(key_slices.data(), values.data(), idxes).ok());

    vector<IndexValue> get_values(keys.size());
    KeysInfo get_not_found;
    size_t get_num_found = 0;
    ASSERT_TRUE(idx->get(key_slices.data(), get_values.data(), &get_not_found, &get_num_found, idxes).ok());
    ASSERT_EQ(keys.size(), get_num_found);
    ASSERT_EQ(get_not_found.size(), 0);
    for (int i = 0; i < values.size(); i++) {
        ASSERT_EQ(values[i], get_values[i]);
    }
    vector<Key> get2_keys(N);
    vector<Slice> get2_key_slices;
    get2_keys.reserve(N);
    get2_key_slices.reserve(N);
    for (int i = 0; i < N / 2; i++) {
        get2_keys[i] = keys[i];
        get2_key_slices.emplace_back(get2_keys[i]);
    }
    for (int i = N / 2; i < N; i++) {
        get2_keys[i] = gen_random_string_of_random_length(24, 41);
        get2_key_slices.emplace_back(get2_keys[i]);
    }
    vector<IndexValue> get2_values(get2_keys.size());
    KeysInfo get2_not_found;
    size_t get2_num_found = 0;
    // should only find 0,2,..N-2, not found: N,N+2, .. N*2-2
    ASSERT_TRUE(idx->get(get2_key_slices.data(), get2_values.data(), &get2_not_found, &get2_num_found, idxes).ok());
    ASSERT_EQ(N / 2, get2_num_found);

    // test erase
    vector<Key> erase_keys;
    vector<Slice> erase_key_slices;
    erase_keys.reserve(N);
    erase_key_slices.reserve(N);
    idxes.clear();
    size_t num = 0;
    for (int i = 0; i < N / 2; i++) {
        erase_keys.emplace_back(keys[i]);
        erase_key_slices.emplace_back(erase_keys[i]);
        idxes.emplace_back(num++);
    }
    erase_keys.emplace_back(gen_random_string_of_random_length(24, 41));
    erase_key_slices.emplace_back(erase_keys.back());
    idxes.emplace_back(num++);
    vector<IndexValue> erase_old_values(erase_keys.size());
    KeysInfo erase_not_found;
    size_t erase_num_found = 0;
    ASSERT_TRUE(idx->erase(erase_key_slices.data(), erase_old_values.data(), &erase_not_found, &erase_num_found, idxes)
                        .ok());
    ASSERT_EQ(erase_num_found, N / 2);
    // N+2 not found
    ASSERT_EQ(erase_not_found.size(), 1);

    // test upsert
    vector<Key> upsert_keys(N);
    vector<Slice> upsert_key_slices;
    vector<IndexValue> upsert_values(upsert_keys.size());
    upsert_key_slices.reserve(N);
    size_t expect_exists = 0;
    size_t expect_not_found = 0;
    idxes.clear();
    for (int i = 0; i < N / 2; i++) {
        upsert_keys[i] = keys[i];
        upsert_key_slices.emplace_back(upsert_keys[i]);
        upsert_values[i] = i * 3;
        idxes.emplace_back(i);
    }
    for (int i = N / 2; i < N; i++) {
        if (i % 2) {
            upsert_keys[i] = keys[i];
            expect_exists++;
        } else {
            upsert_keys[i] = gen_random_string_of_random_length(24, 41);
            expect_not_found++;
        }
        upsert_key_slices.emplace_back(upsert_keys[i]);
        upsert_values[i] = i * 3;
        idxes.emplace_back(i);
    }
    vector<IndexValue> upsert_old_values(upsert_keys.size(), IndexValue(NullIndexValue));
    KeysInfo upsert_not_found;
    size_t upsert_num_found = 0;
    ASSERT_TRUE(idx->upsert(upsert_key_slices.data(), upsert_values.data(), upsert_old_values.data(), &upsert_not_found,
                            &upsert_num_found, idxes)
                        .ok());
    ASSERT_EQ(upsert_num_found, expect_exists);
    ASSERT_EQ(upsert_not_found.size(), expect_not_found);
}

TEST_P(PersistentIndexTest, test_fixlen_mutable_index_wal) {
    FileSystem* fs = FileSystem::Default();
    const std::string kPersistentIndexDir = "./PersistentIndexTest_test_fixlen_mutable_index_wal";
    const std::string kIndexFile = "./PersistentIndexTest_test_fixlen_mutable_index_wal/index.l0.0.0";
    bool created;
    ASSERT_OK(fs->create_dir_if_missing(kPersistentIndexDir, &created));

    int64_t old_val = config::l0_max_mem_usage;
    config::l0_max_mem_usage = 10240;
    using Key = uint64_t;
    PersistentIndexMetaPB index_meta;
    const int N = 10000;
    // insert
    vector<Key> keys;
    vector<Slice> key_slices;
    vector<IndexValue> values;
    keys.reserve(N);
    key_slices.reserve(N);
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
        values.emplace_back(i * 2);
        key_slices.emplace_back((uint8_t*)(&keys[i]), sizeof(Key));
    }

    const int second_n = 500;
    vector<Key> second_keys;
    vector<Slice> second_key_slices;
    vector<IndexValue> second_values;
    second_keys.reserve(second_n);
    second_key_slices.reserve(second_n);
    for (int i = 0; i < second_n; i++) {
        second_keys.emplace_back(i);
        second_values.emplace_back(i * 3);
        second_key_slices.emplace_back((uint8_t*)(&second_keys[i]), sizeof(Key));
    }

    // erase
    vector<Key> erase_keys;
    vector<Slice> erase_key_slices;
    erase_keys.reserve(second_n);
    erase_key_slices.reserve(second_n);
    for (int i = 0; i < second_n; i++) {
        erase_keys.emplace_back(i);
        erase_key_slices.emplace_back((uint8_t*)(&erase_keys[i]), sizeof(Key));
    }

    // append invalid wal
    std::vector<Key> invalid_keys;
    std::vector<Slice> invalid_key_slices;
    std::vector<IndexValue> invalid_values;
    invalid_keys.reserve(second_n);
    invalid_key_slices.reserve(second_n);
    for (int i = 0; i < second_n; i++) {
        invalid_keys.emplace_back(i);
        invalid_values.emplace_back(i * 2);
        invalid_key_slices.emplace_back((uint8_t*)(&invalid_keys[i]), sizeof(Key));
    }

    {
        ASSIGN_OR_ABORT(auto wfile, FileSystem::Default()->new_writable_file(kIndexFile));
        ASSERT_OK(wfile->close());
    }

    {
        EditVersion version(0, 0);
        index_meta.set_key_size(sizeof(Key));
        index_meta.set_size(0);
        version.to_pb(index_meta.mutable_version());
        MutableIndexMetaPB* l0_meta = index_meta.mutable_l0_meta();
        IndexSnapshotMetaPB* snapshot_meta = l0_meta->mutable_snapshot();
        l0_meta->set_format_version(PERSISTENT_INDEX_VERSION_5);
        version.to_pb(snapshot_meta->mutable_version());

        std::vector<IndexValue> old_values(N, IndexValue(NullIndexValue));
        PersistentIndex index(kPersistentIndexDir);
        // flush l0 first
        ASSERT_OK(index.load(index_meta));
        ASSERT_OK(index.prepare(EditVersion(1, 0), N));
        ASSERT_OK(index.upsert(N, key_slices.data(), values.data(), old_values.data()));
        ASSERT_OK(index.commit(&index_meta));
        ASSERT_OK(index.on_commited());

        //std::vector<IndexValue> old_values(second_keys.size());
        ASSERT_OK(index.prepare(EditVersion(2, 0), N));
        ASSERT_OK(index.upsert(second_n, second_key_slices.data(), second_values.data(), old_values.data()));
        ASSERT_OK(index.commit(&index_meta));
        ASSERT_OK(index.on_commited());

        std::vector<IndexValue> get_values(keys.size());
        ASSERT_TRUE(index.get(keys.size(), key_slices.data(), get_values.data()).ok());
        ASSERT_EQ(keys.size(), get_values.size());
        for (int i = 0; i < second_n; i++) {
            ASSERT_EQ(second_values[i], get_values[i]);
        }
        for (int i = second_n; i < values.size(); i++) {
            ASSERT_EQ(values[i], get_values[i]);
        }

        vector<IndexValue> erase_old_values(erase_keys.size());
        ASSERT_TRUE(index.prepare(EditVersion(3, 0), erase_keys.size()).ok());
        ASSERT_TRUE(index.erase(erase_keys.size(), erase_key_slices.data(), erase_old_values.data()).ok());
        // update PersistentMetaPB in memory
        ASSERT_TRUE(index.commit(&index_meta).ok());
        ASSERT_TRUE(index.on_commited().ok());

        std::vector<IndexValue> new_get_values(keys.size());
        ASSERT_TRUE(index.get(keys.size(), key_slices.data(), new_get_values.data()).ok());
        ASSERT_EQ(keys.size(), new_get_values.size());
        for (int i = 0; i < second_n; i++) {
            ASSERT_EQ(NullIndexValue, new_get_values[i].get_value());
        }
        for (int i = second_n; i < values.size(); i++) {
            ASSERT_EQ(values[i], new_get_values[i]);
        }
    }

    {
        // rebuild mutableindex according PersistentIndexMetaPB
        PersistentIndex new_index(kPersistentIndexDir);
        //ASSERT_TRUE(new_index.create(sizeof(Key), EditVersion(3, 0)).ok());
        ASSERT_TRUE(new_index.load(index_meta).ok());
        std::vector<IndexValue> get_values(keys.size());

        ASSERT_TRUE(new_index.get(keys.size(), key_slices.data(), get_values.data()).ok());
        ASSERT_EQ(keys.size(), get_values.size());
        for (int i = 0; i < second_n; i++) {
            ASSERT_EQ(NullIndexValue, get_values[i].get_value());
        }
        for (int i = second_n; i < values.size(); i++) {
            ASSERT_EQ(values[i], get_values[i]);
        }

        // upsert key/value to new_index
        vector<IndexValue> old_values(invalid_keys.size(), IndexValue(NullIndexValue));
        ASSERT_TRUE(new_index.prepare(EditVersion(4, 0), invalid_keys.size()).ok());
        ASSERT_TRUE(new_index
                            .upsert(invalid_keys.size(), invalid_key_slices.data(), invalid_values.data(),
                                    old_values.data())
                            .ok());
        ASSERT_TRUE(new_index.commit(&index_meta).ok());
        ASSERT_TRUE(new_index.on_commited().ok());
    }
    // rebuild mutableindex according to PersistentIndexMetaPB
    {
        PersistentIndex index(kPersistentIndexDir);
        //ASSERT_TRUE(index.create(sizeof(Key), EditVersion(4, 0)).ok());
        ASSERT_TRUE(index.load(index_meta).ok());
        std::vector<IndexValue> get_values(keys.size());

        ASSERT_TRUE(index.get(keys.size(), key_slices.data(), get_values.data()).ok());
        ASSERT_EQ(keys.size(), get_values.size());
        for (int i = 0; i < values.size(); i++) {
            ASSERT_EQ(values[i], get_values[i]);
        }
    }

    config::l0_max_mem_usage = old_val;
    ASSERT_TRUE(fs::remove_all(kPersistentIndexDir).ok());
}

// Regression test: PersistentIndex::insert(check_l1=true) must reject fixed-size keys that already
// live in L1. This used to be silently skipped -- the L1/L2 existence check was driven off a wrong
// (offset-based) key size that never matched the length-keyed immutable shard info, so it always
// returned OK.
TEST_P(PersistentIndexTest, test_insert_existing_key_in_l1) {
    const bool old_skip_check = config::skip_pindex_l1_l2_check_in_insert;
    config::skip_pindex_l1_l2_check_in_insert = false;
    DeferOp restore_skip_check([&]() { config::skip_pindex_l1_l2_check_in_insert = old_skip_check; });

    FileSystem* fs = FileSystem::Default();
    const std::string kPersistentIndexDir = "./PersistentIndexTest_test_insert_existing_key_in_l1";
    const std::string kIndexFile = kPersistentIndexDir + "/index.l0.0.0";
    bool created;
    ASSERT_OK(fs->create_dir_if_missing(kPersistentIndexDir, &created));

    int64_t old_val = config::l0_max_mem_usage;
    config::l0_max_mem_usage = 10240; // force an L0 -> L1 flush
    DeferOp defer([&]() {
        config::l0_max_mem_usage = old_val;
        (void)fs::remove_all(kPersistentIndexDir);
    });

    using Key = uint64_t;
    const int N = 10000;
    vector<Key> keys(N);
    vector<Slice> key_slices;
    vector<IndexValue> values(N);
    key_slices.reserve(N);
    for (int i = 0; i < N; i++) {
        keys[i] = i;
        values[i] = i * 2;
        key_slices.emplace_back((uint8_t*)(&keys[i]), sizeof(Key));
    }

    { // create empty l0 index file
        ASSIGN_OR_ABORT(auto wfile, FileSystem::Default()->new_writable_file(kIndexFile));
        ASSERT_OK(wfile->close());
    }

    PersistentIndexMetaPB index_meta;
    EditVersion version(0, 0);
    index_meta.set_key_size(sizeof(Key));
    index_meta.set_size(0);
    version.to_pb(index_meta.mutable_version());
    MutableIndexMetaPB* l0_meta = index_meta.mutable_l0_meta();
    IndexSnapshotMetaPB* snapshot_meta = l0_meta->mutable_snapshot();
    l0_meta->set_format_version(PERSISTENT_INDEX_VERSION_5);
    version.to_pb(snapshot_meta->mutable_version());

    PersistentIndex index(kPersistentIndexDir);
    ASSERT_OK(index.load(index_meta));

    // upsert all keys and flush them down into L1
    std::vector<IndexValue> old_values(N, IndexValue(NullIndexValue));
    ASSERT_OK(index.prepare(EditVersion(1, 0), N));
    ASSERT_OK(index.upsert(N, key_slices.data(), values.data(), old_values.data()));
    ASSERT_OK(index.commit(&index_meta));
    ASSERT_OK(index.on_commited());

    // The keys now live in L1 and L0 is empty. insert()-ing the same keys with
    // check_l1=true must be rejected because they already exist in L1.
    const int dup_n = 100;
    ASSERT_OK(index.prepare(EditVersion(2, 0), dup_n));
    auto st = index.insert(dup_n, key_slices.data(), values.data(), true);
    // Correct behavior: AlreadyExist. With the bug this returns OK.
    ASSERT_TRUE(st.is_already_exist()) << "insert() should reject keys already present in L1, but got: " << st;
}

// Regression test for the var-len side of the same bug: the L1/L2 existence check used to be skipped
// entirely for var-len primary keys (_fixed_key_size == 0). The keys here span a range of lengths
// (including > kSliceMaxFixLength) so both the fixlen and var-len immutable shards are exercised.
TEST_P(PersistentIndexTest, test_insert_existing_varlen_key_in_l1) {
    const bool old_skip_check = config::skip_pindex_l1_l2_check_in_insert;
    config::skip_pindex_l1_l2_check_in_insert = false;
    DeferOp restore_skip_check([&]() { config::skip_pindex_l1_l2_check_in_insert = old_skip_check; });

    FileSystem* fs = FileSystem::Default();
    const std::string kPersistentIndexDir = "./PersistentIndexTest_test_insert_existing_varlen_key_in_l1";
    const std::string kIndexFile = kPersistentIndexDir + "/index.l0.0.0";
    bool created;
    ASSERT_OK(fs->create_dir_if_missing(kPersistentIndexDir, &created));

    int64_t old_val = config::l0_max_mem_usage;
    config::l0_max_mem_usage = 10240; // force an L0 -> L1 flush
    DeferOp defer([&]() {
        config::l0_max_mem_usage = old_val;
        (void)fs::remove_all(kPersistentIndexDir);
    });

    const int N = 10000;
    // Mixed-length keys: (i % 100 + 1) filler chars plus a unique numeric suffix, so lengths span
    // ~1..100 bytes and cross kSliceMaxFixLength (64). The numeric suffix keeps every key unique.
    auto make_key = [](char filler, int i) { return std::string(i % 100 + 1, filler) + std::to_string(i); };

    std::vector<std::string> keys(N);
    std::vector<Slice> key_slices;
    std::vector<IndexValue> values(N);
    key_slices.reserve(N);
    for (int i = 0; i < N; i++) {
        keys[i] = make_key('a', i);
        values[i] = i * 2;
        key_slices.emplace_back(keys[i].data(), keys[i].size());
    }

    { // create empty l0 index file
        ASSIGN_OR_ABORT(auto wfile, FileSystem::Default()->new_writable_file(kIndexFile));
        ASSERT_OK(wfile->close());
    }

    PersistentIndexMetaPB index_meta;
    EditVersion version(0, 0);
    index_meta.set_key_size(0); // var-len
    index_meta.set_size(0);
    version.to_pb(index_meta.mutable_version());
    MutableIndexMetaPB* l0_meta = index_meta.mutable_l0_meta();
    IndexSnapshotMetaPB* snapshot_meta = l0_meta->mutable_snapshot();
    l0_meta->set_format_version(PERSISTENT_INDEX_VERSION_5);
    version.to_pb(snapshot_meta->mutable_version());

    PersistentIndex index(kPersistentIndexDir);
    ASSERT_OK(index.load(index_meta));

    // upsert all keys and flush them down into L1
    std::vector<IndexValue> old_values(N, IndexValue(NullIndexValue));
    ASSERT_OK(index.prepare(EditVersion(1, 0), N));
    ASSERT_OK(index.upsert(N, key_slices.data(), values.data(), old_values.data()));
    ASSERT_OK(index.commit(&index_meta));
    ASSERT_OK(index.on_commited());

    // Brand-new keys (different filler) of the same mixed lengths must be accepted -- they do not
    // exist in L1. This also guards against probing a key against a wrong-length fixlen shard.
    const int new_n = 1000;
    std::vector<std::string> new_keys(new_n);
    std::vector<Slice> new_key_slices;
    std::vector<IndexValue> new_values(new_n);
    new_key_slices.reserve(new_n);
    for (int i = 0; i < new_n; i++) {
        new_keys[i] = make_key('b', i);
        new_values[i] = i;
        new_key_slices.emplace_back(new_keys[i].data(), new_keys[i].size());
    }
    ASSERT_OK(index.prepare(EditVersion(2, 0), new_n));
    ASSERT_OK(index.insert(new_n, new_key_slices.data(), new_values.data(), true));

    // Re-inserting keys that already live in L1 with check_l1=true must be rejected.
    const int dup_n = 100;
    ASSERT_OK(index.prepare(EditVersion(3, 0), dup_n));
    auto st = index.insert(dup_n, key_slices.data(), values.data(), true);
    ASSERT_TRUE(st.is_already_exist()) << "insert() should reject var-len keys already present in L1, but got: " << st;
}

TEST_P(PersistentIndexTest, test_insert_immutable_check_config) {
    const bool old_skip_check = config::skip_pindex_l1_l2_check_in_insert;
    const int64_t old_max_mem_usage = config::l0_max_mem_usage;
    DeferOp restore_config([&]() {
        config::skip_pindex_l1_l2_check_in_insert = old_skip_check;
        config::l0_max_mem_usage = old_max_mem_usage;
    });
    ASSERT_TRUE(config::skip_pindex_l1_l2_check_in_insert); // default: check only the memtable
    config::l0_max_mem_usage = 104857600;

    for (size_t key_size : {size_t(8), size_t(0)}) {
        // The variable-length case exercises both fixed-length and variable-length immutable shards.
        std::vector<std::string> keys = key_size == 0 ? std::vector<std::string>{"short", std::string(100, 'a')}
                                                      : std::vector<std::string>{"key_0001", "key_0002"};
        std::vector<Slice> key_slices;
        for (const auto& key : keys) {
            key_slices.emplace_back(key);
        }
        std::vector<IndexValue> values{IndexValue(1), IndexValue(2)};
        std::vector<IndexValue> new_values{IndexValue(3), IndexValue(4)};
        for (const std::string level : {"l0", "l1", "tmp_l1", "l2"}) {
            for (bool skip_check : {true, false}) {
                for (bool check_l1 : {true, false}) {
                    SCOPED_TRACE(testing::Message() << "key_size=" << key_size << " level=" << level
                                                    << " skip_check=" << skip_check << " check_l1=" << check_l1);
                    config::skip_pindex_l1_l2_check_in_insert = skip_check;
                    const std::string dir = "./PersistentIndexTest_test_insert_immutable_check_config";
                    auto* fs = FileSystem::Default();
                    ASSERT_OK(fs->create_dir(dir));
                    DeferOp cleanup([&]() { (void)fs::remove_all(dir); });
                    ASSIGN_OR_ABORT(auto wfile, fs->new_writable_file(dir + "/index.l0.0.0"));
                    ASSERT_OK(wfile->close());

                    PersistentIndexMetaPB meta;
                    meta.set_key_size(key_size);
                    meta.set_size(0);
                    EditVersion(0, 0).to_pb(meta.mutable_version());
                    auto* l0_meta = meta.mutable_l0_meta();
                    l0_meta->set_format_version(PERSISTENT_INDEX_VERSION_5);
                    EditVersion(0, 0).to_pb(l0_meta->mutable_snapshot()->mutable_version());
                    if (level == "l1" || level == "l2") {
                        // Build an immutable index with an empty L0 so rejection cannot come from the memtable.
                        ASSIGN_OR_ABORT(auto builder, ShardByLengthMutableIndex::create(key_size, dir));
                        ASSERT_OK(builder->insert(keys.size(), key_slices.data(), values.data()));
                        ASSERT_OK(builder->flush_to_immutable_index(dir + "/index." + level + ".1.0", EditVersion(1, 0),
                                                                    true, true));
                        meta.set_size(keys.size());
                        EditVersion(1, 0).to_pb(meta.mutable_version());
                        if (level == "l1") {
                            EditVersion(1, 0).to_pb(meta.mutable_l1_version());
                        } else {
                            EditVersion(1, 0).to_pb(meta.add_l2_versions());
                            meta.add_l2_version_merged(false);
                        }
                    }
                    PersistentIndex index(dir);
                    ASSERT_OK(index.load(meta));
                    ASSERT_OK(index.prepare(EditVersion(2, 0), keys.size()));
                    if (level == "l0" || level == "tmp_l1") {
                        ASSERT_OK(index.insert(keys.size(), key_slices.data(), values.data(), check_l1));
                        if (level == "tmp_l1") {
                            ASSERT_OK(index.flush_advance());
                        }
                    }

                    auto st = index.insert(keys.size(), key_slices.data(), new_values.data(), check_l1);
                    const bool reject = level == "l0" || (!skip_check && (level != "l1" || check_l1));
                    if (reject) {
                        ASSERT_TRUE(st.is_already_exist()) << st;
                    } else {
                        ASSERT_OK(st);
                        std::vector<IndexValue> actual(keys.size());
                        ASSERT_OK(index.get(keys.size(), key_slices.data(), actual.data()));
                        ASSERT_EQ(new_values, actual);
                        // Skipping immutable files must never skip duplicate detection in L0.
                        ASSERT_TRUE(index.insert(keys.size(), key_slices.data(), new_values.data(), check_l1)
                                            .is_already_exist());
                    }
                }
            }
        }
    }
}

TEST_P(PersistentIndexTest, test_l0_max_file_size) {
    int64_t l0_max_file_size = config::l0_max_file_size;
    config::l0_max_file_size = 200000;
    config::l0_max_mem_usage = 10240;
    FileSystem* fs = FileSystem::Default();
    const std::string kPersistentIndexDir = "./PersistentIndexTest_test_flush_l0_max_file_size";
    const std::string kIndexFile = "./PersistentIndexTest_test_flush_l0_max_file_size/index.l0.0.0";
    bool created;
    ASSERT_OK(fs->create_dir_if_missing(kPersistentIndexDir, &created));

    using Key = uint64_t;
    PersistentIndexMetaPB index_meta;
    const int N = 40000;
    vector<Key> keys;
    vector<Slice> key_slices;
    vector<IndexValue> values;
    keys.reserve(N);
    key_slices.reserve(N);
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
        values.emplace_back(i * 2);
        key_slices.emplace_back((uint8_t*)(&keys[i]), sizeof(Key));
    }

    {
        ASSIGN_OR_ABORT(auto wfile, FileSystem::Default()->new_writable_file(kIndexFile));
        ASSERT_OK(wfile->close());
    }

    EditVersion version(0, 0);
    index_meta.set_key_size(sizeof(Key));
    index_meta.set_size(0);
    version.to_pb(index_meta.mutable_version());
    MutableIndexMetaPB* l0_meta = index_meta.mutable_l0_meta();
    l0_meta->set_format_version(PERSISTENT_INDEX_VERSION_5);
    IndexSnapshotMetaPB* snapshot_meta = l0_meta->mutable_snapshot();
    version.to_pb(snapshot_meta->mutable_version());

    std::vector<IndexValue> old_values(N, IndexValue(NullIndexValue));
    PersistentIndex index(kPersistentIndexDir);
    auto one_time_num = N / 4;
    // do snapshot twice, when cannot do flush_l0, which mean index_file checker works
    for (auto i = 0; i < 2; ++i) {
        ASSERT_OK(index.load(index_meta));
        ASSERT_OK(index.prepare(EditVersion(i + 1, 0), one_time_num));
        ASSERT_OK(index.upsert(one_time_num, key_slices.data() + one_time_num * i, values.data() + one_time_num * i,
                               old_values.data() + one_time_num * i));
        ASSERT_OK(index.commit(&index_meta));
        ASSERT_OK(index.on_commited());
        ASSERT_TRUE(index_meta.l0_meta().wals().empty());
    }

    // do flush_l0,
    for (auto i = 2; i < 3; ++i) {
        ASSERT_OK(index.load(index_meta));
        ASSERT_OK(index.prepare(EditVersion(i + 1, 0), one_time_num));
        ASSERT_OK(index.upsert(one_time_num, key_slices.data() + one_time_num * i, values.data() + one_time_num * i,
                               old_values.data() + one_time_num * i));
        ASSERT_OK(index.commit(&index_meta));
        ASSERT_OK(index.on_commited());
        ASSERT_TRUE(index_meta.l0_meta().snapshot().dumped_shard_idxes().empty());
    }

    // do snapshot, when cannot do merge_compaction, which mean index_file checker works
    auto loaded_num = one_time_num * 3;
    one_time_num /= 10;
    for (auto i = 3; i < 4; ++i) {
        ASSERT_OK(index.load(index_meta));
        ASSERT_OK(index.prepare(EditVersion(i + 1, 0), one_time_num));
        ASSERT_OK(index.upsert(one_time_num, key_slices.data() + loaded_num, values.data() + loaded_num,
                               old_values.data() + loaded_num));
        ASSERT_OK(index.commit(&index_meta));
        ASSERT_OK(index.on_commited());
        ASSERT_TRUE(index_meta.l0_meta().wals().empty());
    }

    ASSERT_TRUE(fs::remove_all(kPersistentIndexDir).ok());

    config::l0_max_file_size = l0_max_file_size;
}

TEST_P(PersistentIndexTest, test_l0_max_memory_usage) {
    PFailPointTriggerMode trigger_mode;
    trigger_mode.set_mode(FailPointTriggerModeType::DISABLE);
    if (!config::enable_pindex_compression) {
        trigger_mode.set_mode(FailPointTriggerModeType::ENABLE);
    }
    std::string fp_name = "immutable_index_no_page_off";
    auto fp = starrocks::failpoint::FailPointRegistry::GetInstance()->get(fp_name);
    fp->setMode(trigger_mode);
    write_pindex_bf = false;
    FileSystem* fs = FileSystem::Default();
    const std::string kPersistentIndexDir = "./PersistentIndexTest_test_l0_max_memory_usage";
    const std::string kIndexFile = "./PersistentIndexTest_test_l0_max_memory_usage/index.l0.0.0";
    bool created;
    ASSERT_OK(fs->create_dir_if_missing(kPersistentIndexDir, &created));

    using Key = std::string;
    PersistentIndexMetaPB index_meta;
    const int N = 1000;
    int64_t total_size = 0;
    vector<Key> keys(N);
    vector<Slice> key_slices(N);
    vector<IndexValue> values(N);
    for (int i = 0; i < N; i++) {
        keys[i] = "test_varlen_" + std::to_string(i);
        values[i] = i;
        key_slices[i] = Slice(keys[i].data(), keys[i].size());
        total_size += keys[i].size() + 8;
    }

    {
        ASSIGN_OR_ABORT(auto wfile, FileSystem::Default()->new_writable_file(kIndexFile));
        ASSERT_OK(wfile->close());
    }

    EditVersion version(0, 0);
    index_meta.set_key_size(0);
    index_meta.set_size(0);
    version.to_pb(index_meta.mutable_version());
    MutableIndexMetaPB* l0_meta = index_meta.mutable_l0_meta();
    l0_meta->set_format_version(PERSISTENT_INDEX_VERSION_5);
    IndexSnapshotMetaPB* snapshot_meta = l0_meta->mutable_snapshot();
    version.to_pb(snapshot_meta->mutable_version());

    const int64_t old_l0_max_mem_usage = config::l0_max_mem_usage;
    std::vector<IndexValue> old_values(N, IndexValue(NullIndexValue));
    PersistentIndex index(kPersistentIndexDir);
    config::l0_max_mem_usage = 100;
    IOStat stat;
    for (auto t = 0; t < 100; ++t) {
        ASSERT_OK(index.load(index_meta));
        ASSERT_OK(index.prepare(EditVersion(t + 1, 0), N));
        ASSERT_OK(index.upsert(N, key_slices.data(), values.data(), old_values.data(), &stat));
        ASSERT_OK(index.commit(&index_meta));
        ASSERT_OK(index.on_commited());
        ASSERT_TRUE(index.memory_usage() <= config::l0_max_mem_usage);
        for (int i = 0; i < N; i++) {
            keys[i] = "test_varlen_" + std::to_string(i + (t + 1) * N);
            total_size += keys[i].size() + 8;
        }
        if (total_size > 3 * config::l0_max_mem_usage) {
            // increase l0 limit
            config::l0_max_mem_usage *= 10;
        }
    }
    config::l0_max_mem_usage = old_l0_max_mem_usage;

    write_pindex_bf = true;
    ASSERT_TRUE(fs::remove_all(kPersistentIndexDir).ok());
    trigger_mode.set_mode(FailPointTriggerModeType::DISABLE);
    fp->setMode(trigger_mode);
}

TEST_P(PersistentIndexTest, test_l0_min_memory_usage) {
    write_pindex_bf = false;
    FileSystem* fs = FileSystem::Default();
    const std::string kPersistentIndexDir = "./PersistentIndexTest_test_l0_min_memory_usage";
    const std::string kIndexFile = "./PersistentIndexTest_test_l0_min_memory_usage/index.l0.0.0";
    bool created;
    ASSERT_OK(fs->create_dir_if_missing(kPersistentIndexDir, &created));

    using Key = std::string;
    PersistentIndexMetaPB index_meta;
    const int N = 1000;
    int64_t total_size = 0;
    vector<Key> keys(N);
    vector<Slice> key_slices(N);
    vector<IndexValue> values(N);
    for (int i = 0; i < N; i++) {
        keys[i] = "test_varlen_" + std::to_string(i);
        values[i] = i;
        key_slices[i] = Slice(keys[i].data(), keys[i].size());
        total_size += keys[i].size() + 8;
    }

    {
        ASSIGN_OR_ABORT(auto wfile, FileSystem::Default()->new_writable_file(kIndexFile));
        ASSERT_OK(wfile->close());
    }

    auto manager = StorageEngine::instance()->update_manager();
    // set memory tracker limit
    manager->mem_tracker()->set_limit(1);
    manager->mem_tracker()->consume(2);

    EditVersion version(0, 0);
    index_meta.set_key_size(0);
    index_meta.set_size(0);
    version.to_pb(index_meta.mutable_version());
    MutableIndexMetaPB* l0_meta = index_meta.mutable_l0_meta();
    l0_meta->set_format_version(PERSISTENT_INDEX_VERSION_5);
    IndexSnapshotMetaPB* snapshot_meta = l0_meta->mutable_snapshot();
    version.to_pb(snapshot_meta->mutable_version());

    const int64_t old_l0_min_mem_usage = config::l0_min_mem_usage;
    const int64_t old_l0_max_mem_usage = config::l0_max_mem_usage;
    config::l0_max_mem_usage = 1000000000000;
    std::vector<IndexValue> old_values(N, IndexValue(NullIndexValue));
    PersistentIndex index(kPersistentIndexDir);
    config::l0_min_mem_usage = 100;
    for (auto t = 0; t < 100; ++t) {
        ASSERT_OK(index.load(index_meta));
        ASSERT_OK(index.prepare(EditVersion(t + 1, 0), N));
        ASSERT_OK(index.upsert(N, key_slices.data(), values.data(), old_values.data()));
        ASSERT_OK(index.commit(&index_meta));
        ASSERT_OK(index.on_commited());
        ASSERT_TRUE(index.memory_usage() <= config::l0_min_mem_usage);
        for (int i = 0; i < N; i++) {
            keys[i] = "test_varlen_" + std::to_string(i + (t + 1) * N);
            total_size += keys[i].size() + 8;
        }
        if (total_size > 3 * config::l0_min_mem_usage) {
            // increase l0 limit
            config::l0_min_mem_usage *= 10;
        }
    }
    config::l0_min_mem_usage = old_l0_min_mem_usage;
    config::l0_max_mem_usage = old_l0_max_mem_usage;
    manager->mem_tracker()->set_limit(-1);
    write_pindex_bf = true;

    ASSERT_TRUE(fs::remove_all(kPersistentIndexDir).ok());
}

TEST_P(PersistentIndexTest, test_small_varlen_mutable_index_snapshot) {
    FileSystem* fs = FileSystem::Default();
    const std::string kPersistentIndexDir = "./PersistentIndexTest_test_small_varlen_mutable_index_snapshot";
    const std::string kIndexFile = "./PersistentIndexTest_test_small_varlen_mutable_index_snapshot/index.l0.0.0";
    bool created;
    ASSERT_OK(fs->create_dir_if_missing(kPersistentIndexDir, &created));

    using Key = std::string;
    PersistentIndexMetaPB index_meta;
    const int N = 10;

    // insert
    vector<Key> keys(N);
    vector<Slice> key_slices;
    vector<IndexValue> values;
    key_slices.reserve(N);
    for (int i = 0; i < N; i++) {
        keys[i] = "test_varlen_" + std::to_string(i);
        values.emplace_back(i);
        key_slices.emplace_back(keys[i]);
    }

    {
        ASSIGN_OR_ABORT(auto wfile, FileSystem::Default()->new_writable_file(kIndexFile));
        ASSERT_OK(wfile->close());
    }

    {
        EditVersion version(0, 0);
        index_meta.set_key_size(0);
        index_meta.set_size(0);
        version.to_pb(index_meta.mutable_version());
        MutableIndexMetaPB* l0_meta = index_meta.mutable_l0_meta();
        l0_meta->set_format_version(PERSISTENT_INDEX_VERSION_5);
        IndexSnapshotMetaPB* snapshot_meta = l0_meta->mutable_snapshot();
        version.to_pb(snapshot_meta->mutable_version());

        PersistentIndex index(kPersistentIndexDir);

        ASSERT_OK(index.load(index_meta));
        ASSERT_OK(index.prepare(EditVersion(1, 0), N));
        ASSERT_OK(index.insert(N, key_slices.data(), values.data(), false));
        ASSERT_OK(index.commit(&index_meta));
        ASSERT_OK(index.on_commited());

        std::vector<IndexValue> get_values(keys.size());
        ASSERT_TRUE(index.get(keys.size(), key_slices.data(), get_values.data()).ok());
        ASSERT_EQ(keys.size(), get_values.size());
        for (int i = 0; i < values.size(); i++) {
            ASSERT_EQ(values[i], get_values[i]);
        }
    }

    // rebuild mutableindex according to PersistentIndexMetaPB
    {
        PersistentIndex index(kPersistentIndexDir);
        ASSERT_TRUE(index.load(index_meta).ok());
        std::vector<IndexValue> get_values(keys.size());

        ASSERT_TRUE(index.get(keys.size(), key_slices.data(), get_values.data()).ok());
        ASSERT_EQ(keys.size(), get_values.size());
        for (int i = 0; i < get_values.size(); i++) {
            ASSERT_EQ(values[i], get_values[i]);
        }
    }
    ASSERT_TRUE(fs::remove_all(kPersistentIndexDir).ok());
}

TEST_P(PersistentIndexTest, test_small_varlen_mutable_index_snapshot_wal) {
    FileSystem* fs = FileSystem::Default();
    const std::string kPersistentIndexDir = "./PersistentIndexTest_test_small_varlen_mutable_index_snapshot_wal";
    const std::string kIndexFile = "./PersistentIndexTest_test_small_varlen_mutable_index_snapshot_wal/index.l0.0.0";
    bool created;
    ASSERT_OK(fs->create_dir_if_missing(kPersistentIndexDir, &created));

    using Key = std::string;
    PersistentIndexMetaPB index_meta;
    const int N = 100000;

    // insert
    vector<Key> keys(N);
    vector<Slice> key_slices;
    vector<IndexValue> values;
    key_slices.reserve(N);
    for (int i = 0; i < N; i++) {
        keys[i] = "test_varlen_" + std::to_string(i);
        values.emplace_back(i);
        key_slices.emplace_back(keys[i]);
    }

    {
        ASSIGN_OR_ABORT(auto wfile, FileSystem::Default()->new_writable_file(kIndexFile));
        ASSERT_OK(wfile->close());
    }

    {
        EditVersion version(0, 0);
        index_meta.set_key_size(0);
        index_meta.set_size(0);
        version.to_pb(index_meta.mutable_version());
        MutableIndexMetaPB* l0_meta = index_meta.mutable_l0_meta();
        l0_meta->set_format_version(PERSISTENT_INDEX_VERSION_5);
        IndexSnapshotMetaPB* snapshot_meta = l0_meta->mutable_snapshot();
        version.to_pb(snapshot_meta->mutable_version());

        PersistentIndex index(kPersistentIndexDir);

        ASSERT_OK(index.load(index_meta));
        ASSERT_OK(index.prepare(EditVersion(1, 0), N));
        ASSERT_OK(index.insert(N, key_slices.data(), values.data(), false));
        ASSERT_OK(index.commit(&index_meta));
        ASSERT_OK(index.on_commited());

        const int NUM_SNAPSHOT = 10;
        vector<Key> snapshot_keys(NUM_SNAPSHOT);
        vector<Slice> snapshot_key_slices;
        vector<IndexValue> snapshot_values;
        snapshot_key_slices.reserve(NUM_SNAPSHOT);
        for (int i = 0; i < NUM_SNAPSHOT; i++) {
            snapshot_keys[i] = "test_varlen_" + std::to_string(i);
            snapshot_values.emplace_back(i * 2);
            snapshot_key_slices.emplace_back(snapshot_keys[i]);
        }

        std::vector<IndexValue> old_values(NUM_SNAPSHOT, IndexValue(NullIndexValue));
        ASSERT_OK(index.prepare(EditVersion(2, 0), NUM_SNAPSHOT));
        ASSERT_OK(index.upsert(NUM_SNAPSHOT, snapshot_key_slices.data(), snapshot_values.data(), old_values.data()));
        ASSERT_OK(index.commit(&index_meta));
        ASSERT_OK(index.on_commited());

        const int NUM_WAL = 20000;
        vector<Key> wal_keys(NUM_WAL);
        vector<Slice> wal_key_slices;
        vector<IndexValue> wal_values;
        wal_key_slices.reserve(NUM_WAL);
        for (int i = NUM_SNAPSHOT; i < NUM_WAL + NUM_SNAPSHOT; i++) {
            wal_keys[i - NUM_SNAPSHOT] = "test_varlen_" + std::to_string(i);
            wal_values.emplace_back(i * 3);
            wal_key_slices.emplace_back(wal_keys[i - NUM_SNAPSHOT]);
        }

        config::l0_l1_merge_ratio = 1;
        std::vector<IndexValue> wal_old_values(NUM_WAL, IndexValue(NullIndexValue));
        ASSERT_OK(index.prepare(EditVersion(3, 0), NUM_WAL));
        ASSERT_OK(index.upsert(NUM_WAL, wal_key_slices.data(), wal_values.data(), wal_old_values.data()));
        ASSERT_OK(index.commit(&index_meta));
        ASSERT_OK(index.on_commited());

        std::vector<IndexValue> get_values(keys.size());
        ASSERT_TRUE(index.get(keys.size(), key_slices.data(), get_values.data()).ok());
        ASSERT_EQ(keys.size(), get_values.size());

        for (int i = 0; i < NUM_SNAPSHOT; i++) {
            ASSERT_EQ(snapshot_values[i], get_values[i]);
        }
        for (int i = NUM_SNAPSHOT; i < NUM_WAL + NUM_SNAPSHOT; i++) {
            ASSERT_EQ(wal_values[i - NUM_SNAPSHOT], get_values[i]);
        }
        for (int i = NUM_WAL + NUM_SNAPSHOT; i < N; i++) {
            ASSERT_EQ(values[i], get_values[i]);
        }
    }
    ASSERT_TRUE(fs::remove_all(kPersistentIndexDir).ok());
}

TEST_P(PersistentIndexTest, test_small_varlen_mutable_index_wal) {
    FileSystem* fs = FileSystem::Default();
    const std::string kPersistentIndexDir = "./PersistentIndexTest_test_small_varlen_mutable_index_wal";
    const std::string kIndexFile = "./PersistentIndexTest_test_small_varlen_mutable_index_wal/index.l0.0.0";
    bool created;
    ASSERT_OK(fs->create_dir_if_missing(kPersistentIndexDir, &created));

    using Key = std::string;
    PersistentIndexMetaPB index_meta;
    const int N = 50000;
    const int wal_n = 2500;
    // insert
    vector<Key> keys(N);
    vector<Slice> key_slices;
    vector<IndexValue> values;
    key_slices.reserve(N);
    for (int i = 0; i < N; i++) {
        keys[i] = "test_varlen_" + std::to_string(i);
        values.emplace_back(i);
        key_slices.emplace_back(keys[i]);
    }
    // erase
    vector<Key> erase_keys(wal_n);
    vector<Slice> erase_key_slices;
    erase_key_slices.reserve(wal_n);
    for (int i = 0; i < wal_n; i++) {
        erase_keys[i] = "test_varlen_" + std::to_string(i);
        erase_key_slices.emplace_back(erase_keys[i]);
    }
    // append invalid wal
    std::vector<Key> invalid_keys(wal_n);
    std::vector<Slice> invalid_key_slices;
    std::vector<IndexValue> invalid_values;
    invalid_key_slices.reserve(wal_n);
    for (int i = 0; i < wal_n; i++) {
        invalid_keys[i] = "test_varlen_" + std::to_string(i);
        invalid_values.emplace_back(i);
        invalid_key_slices.emplace_back(invalid_keys[i]);
    }

    {
        ASSIGN_OR_ABORT(auto wfile, FileSystem::Default()->new_writable_file(kIndexFile));
        ASSERT_OK(wfile->close());
    }

    {
        EditVersion version(0, 0);
        index_meta.set_key_size(0);
        index_meta.set_size(0);
        version.to_pb(index_meta.mutable_version());
        MutableIndexMetaPB* l0_meta = index_meta.mutable_l0_meta();
        l0_meta->set_format_version(PERSISTENT_INDEX_VERSION_5);
        IndexSnapshotMetaPB* snapshot_meta = l0_meta->mutable_snapshot();
        version.to_pb(snapshot_meta->mutable_version());

        PersistentIndex index(kPersistentIndexDir);

        ASSERT_OK(index.load(index_meta));
        ASSERT_OK(index.prepare(EditVersion(1, 0), N));
        ASSERT_OK(index.insert(N, key_slices.data(), values.data(), false));
        ASSERT_OK(index.commit(&index_meta));
        ASSERT_OK(index.on_commited());

        std::vector<IndexValue> old_values(keys.size(), IndexValue(NullIndexValue));
        ASSERT_TRUE(index.prepare(EditVersion(2, 0), keys.size()).ok());
        ASSERT_TRUE(index.upsert(keys.size(), key_slices.data(), values.data(), old_values.data()).ok());
        ASSERT_TRUE(index.commit(&index_meta).ok());
        ASSERT_TRUE(index.on_commited().ok());

        vector<IndexValue> erase_old_values(erase_keys.size());
        ASSERT_TRUE(index.prepare(EditVersion(3, 0), erase_keys.size()).ok());
        ASSERT_TRUE(index.erase(erase_keys.size(), erase_key_slices.data(), erase_old_values.data()).ok());
        // update PersistentMetaPB in memory
        ASSERT_TRUE(index.commit(&index_meta).ok());
        ASSERT_TRUE(index.on_commited().ok());

        std::vector<IndexValue> get_values(keys.size());
        ASSERT_TRUE(index.get(keys.size(), key_slices.data(), get_values.data()).ok());
        ASSERT_EQ(keys.size(), get_values.size());
        for (int i = 0; i < wal_n; i++) {
            ASSERT_EQ(NullIndexValue, get_values[i].get_value());
        }
        for (int i = wal_n; i < values.size(); i++) {
            ASSERT_EQ(values[i], get_values[i]);
        }
    }

    {
        // rebuild mutableindex according PersistentIndexMetaPB
        PersistentIndex new_index(kPersistentIndexDir);
        ASSERT_TRUE(new_index.load(index_meta).ok());

        std::vector<IndexValue> get_values(keys.size());
        ASSERT_TRUE(new_index.get(keys.size(), key_slices.data(), get_values.data()).ok());
        ASSERT_EQ(keys.size(), get_values.size());
        for (int i = 0; i < wal_n; i++) {
            ASSERT_EQ(NullIndexValue, get_values[i].get_value());
        }
        for (int i = wal_n; i < values.size(); i++) {
            ASSERT_EQ(values[i], get_values[i]);
        }

        // upsert key/value to new_index
        vector<IndexValue> old_values(invalid_keys.size(), IndexValue(NullIndexValue));
        ASSERT_TRUE(new_index.prepare(EditVersion(4, 0), invalid_keys.size()).ok());
        ASSERT_TRUE(new_index
                            .upsert(invalid_keys.size(), invalid_key_slices.data(), invalid_values.data(),
                                    old_values.data())
                            .ok());
        ASSERT_TRUE(new_index.commit(&index_meta).ok());
        ASSERT_TRUE(new_index.on_commited().ok());
    }
    // rebuild mutableindex according to PersistentIndexMetaPB
    {
        PersistentIndex index(kPersistentIndexDir);
        ASSERT_TRUE(index.load(index_meta).ok());
        std::vector<IndexValue> get_values(keys.size());

        ASSERT_TRUE(index.get(keys.size(), key_slices.data(), get_values.data()).ok());
        ASSERT_EQ(keys.size(), get_values.size());
        for (int i = 0; i < values.size(); i++) {
            ASSERT_EQ(values[i], get_values[i]);
        }
    }
    ASSERT_TRUE(fs::remove_all(kPersistentIndexDir).ok());
}

TEST_P(PersistentIndexTest, test_large_varlen_mutable_index_wal) {
    FileSystem* fs = FileSystem::Default();
    const std::string kPersistentIndexDir = "./PersistentIndexTest_test_large_varlen_mutable_index_wal";
    const std::string kIndexFile = "./PersistentIndexTest_test_large_varlen_mutable_index_wal/index.l0.0.0";
    bool created;
    ASSERT_OK(fs->create_dir_if_missing(kPersistentIndexDir, &created));
    using Key = std::string;
    PersistentIndexMetaPB index_meta;
    const int N = 300000;
    const int wal_n = 15000;
    // insert
    vector<Key> keys(N);
    vector<Slice> key_slices;
    vector<IndexValue> values;
    key_slices.reserve(N);
    for (int i = 0; i < N; i++) {
        keys[i] = gen_random_string_of_random_length(42, 128);
        values.emplace_back(i);
        key_slices.emplace_back(keys[i]);
    }
    // erase
    vector<Key> erase_keys(wal_n);
    vector<Slice> erase_key_slices;
    erase_key_slices.reserve(wal_n);
    for (int i = 0; i < wal_n; i++) {
        erase_keys[i] = keys[i];
        erase_key_slices.emplace_back(erase_keys[i]);
    }
    // append invalid wal
    std::vector<Key> invalid_keys(wal_n);
    std::vector<Slice> invalid_key_slices;
    std::vector<IndexValue> invalid_values;
    invalid_key_slices.reserve(wal_n);
    for (int i = 0; i < wal_n; i++) {
        invalid_keys[i] = keys[i];
        invalid_values.emplace_back(i);
        invalid_key_slices.emplace_back(invalid_keys[i]);
    }

    {
        ASSIGN_OR_ABORT(auto wfile, FileSystem::Default()->new_writable_file(kIndexFile));
        ASSERT_OK(wfile->close());
    }

    {
        EditVersion version(0, 0);
        index_meta.set_key_size(0);
        index_meta.set_size(0);
        version.to_pb(index_meta.mutable_version());
        MutableIndexMetaPB* l0_meta = index_meta.mutable_l0_meta();
        l0_meta->set_format_version(PERSISTENT_INDEX_VERSION_5);
        IndexSnapshotMetaPB* snapshot_meta = l0_meta->mutable_snapshot();
        version.to_pb(snapshot_meta->mutable_version());

        PersistentIndex index(kPersistentIndexDir);

        ASSERT_OK(index.load(index_meta));
        ASSERT_OK(index.prepare(EditVersion(1, 0), N));
        ASSERT_OK(index.insert(N, key_slices.data(), values.data(), false));
        ASSERT_OK(index.commit(&index_meta));
        ASSERT_OK(index.on_commited());

        std::vector<IndexValue> old_values(keys.size(), IndexValue(NullIndexValue));
        ASSERT_TRUE(index.prepare(EditVersion(2, 0), keys.size()).ok());
        ASSERT_TRUE(index.upsert(keys.size(), key_slices.data(), values.data(), old_values.data()).ok());
        ASSERT_TRUE(index.commit(&index_meta).ok());
        ASSERT_TRUE(index.on_commited().ok());

        vector<IndexValue> erase_old_values(erase_keys.size());
        ASSERT_TRUE(index.prepare(EditVersion(3, 0), erase_keys.size()).ok());
        ASSERT_TRUE(index.erase(erase_keys.size(), erase_key_slices.data(), erase_old_values.data()).ok());
        // update PersistentMetaPB in memory
        ASSERT_TRUE(index.commit(&index_meta).ok());
        ASSERT_TRUE(index.on_commited().ok());

        std::vector<IndexValue> get_values(keys.size());
        ASSERT_TRUE(index.get(keys.size(), key_slices.data(), get_values.data()).ok());
        ASSERT_EQ(keys.size(), get_values.size());
        for (int i = 0; i < wal_n; i++) {
            ASSERT_EQ(NullIndexValue, get_values[i].get_value());
        }
        for (int i = wal_n; i < values.size(); i++) {
            ASSERT_EQ(values[i], get_values[i]);
        }
    }

    {
        // rebuild mutableindex according PersistentIndexMetaPB
        PersistentIndex new_index(kPersistentIndexDir);
        ASSERT_TRUE(new_index.load(index_meta).ok());

        std::vector<IndexValue> get_values(keys.size());
        ASSERT_TRUE(new_index.get(keys.size(), key_slices.data(), get_values.data()).ok());
        ASSERT_EQ(keys.size(), get_values.size());
        for (int i = 0; i < wal_n; i++) {
            ASSERT_EQ(NullIndexValue, get_values[i].get_value());
        }
        for (int i = wal_n; i < values.size(); i++) {
            ASSERT_EQ(values[i], get_values[i]);
        }

        // upsert key/value to new_index
        vector<IndexValue> old_values(invalid_keys.size(), IndexValue(NullIndexValue));
        ASSERT_TRUE(new_index.prepare(EditVersion(4, 0), invalid_keys.size()).ok());
        ASSERT_TRUE(new_index
                            .upsert(invalid_keys.size(), invalid_key_slices.data(), invalid_values.data(),
                                    old_values.data())
                            .ok());
        ASSERT_TRUE(new_index.commit(&index_meta).ok());
        ASSERT_TRUE(new_index.on_commited().ok());
    }
    // rebuild mutableindex according to PersistentIndexMetaPB
    {
        PersistentIndex index(kPersistentIndexDir);
        ASSERT_TRUE(index.load(index_meta).ok());
        std::vector<IndexValue> get_values(keys.size());

        ASSERT_TRUE(index.get(keys.size(), key_slices.data(), get_values.data()).ok());
        ASSERT_EQ(keys.size(), get_values.size());
        for (int i = 0; i < values.size(); i++) {
            ASSERT_EQ(values[i], get_values[i]);
        }
    }
    ASSERT_TRUE(fs::remove_all(kPersistentIndexDir).ok());
}

namespace {

class PersistentIndexReadCountingStream final : public io::SeekableInputStreamWrapper {
public:
    explicit PersistentIndexReadCountingStream(std::shared_ptr<io::SeekableInputStream> stream)
            : io::SeekableInputStreamWrapper(stream.get(), kDontTakeOwnership), _stream(std::move(stream)) {}

    Status read_at_fully(int64_t offset, void* out, int64_t count) override {
        if (fail_reads) {
            return Status::IOError("injected immutable-index read failure");
        }
        read_bytes += count;
        read_calls++;
        return _stream->read_at_fully(offset, out, count);
    }

    void reset_counts() {
        read_bytes = 0;
        read_calls = 0;
    }

    int64_t read_bytes = 0;
    size_t read_calls = 0;
    bool fail_reads = false;

private:
    std::shared_ptr<io::SeekableInputStream> _stream;
};

} // namespace

TEST_P(PersistentIndexTest, test_check_not_exist_uses_get_io_path) {
    const bool old_filter = config::enable_pindex_filter;
    const bool old_read_by_page = config::enable_pindex_read_by_page;
    DeferOp restore_config([&]() {
        config::enable_pindex_filter = old_filter;
        config::enable_pindex_read_by_page = old_read_by_page;
    });
    for (size_t key_size : {size_t(8), size_t(0)}) {
        SCOPED_TRACE(testing::Message() << "key_size=" << key_size);
        const std::string dir = "./PersistentIndexTest_test_check_not_exist_uses_get_io_path";
        auto* fs = FileSystem::Default();
        ASSERT_OK(fs->create_dir(dir));
        DeferOp cleanup([&]() { (void)fs::remove_all(dir); });
        const std::string path = dir + "/index.l1.1.0";
        const size_t n = 20000; // Enough data for many pages in each probed shard.
        auto make_key = [key_size](uint64_t i) {
            if (key_size != 0) {
                return std::string(reinterpret_cast<const char*>(&i), sizeof(i));
            }
            return (i % 2 == 0 ? "short_" : std::string(100, 'a')) + std::to_string(i);
        };
        std::vector<std::string> keys(n);
        std::vector<Slice> key_slices;
        std::vector<IndexValue> values(n);
        for (size_t i = 0; i < n; i++) {
            keys[i] = make_key(i);
            key_slices.emplace_back(keys[i]);
            values[i] = IndexValue(i + 1);
        }
        values.back() = IndexValue(NullIndexValue);
        ASSIGN_OR_ABORT(auto builder, ShardByLengthMutableIndex::create(key_size, dir));
        ASSERT_OK(builder->insert(n, key_slices.data(), values.data()));
        ASSERT_OK(builder->flush_to_immutable_index(path, EditVersion(1, 0), true, true));
        ASSIGN_OR_ABORT(auto file, fs->new_random_access_file(path));
        auto stream = std::make_shared<PersistentIndexReadCountingStream>(file->stream());
        ASSIGN_OR_ABORT(auto index, ImmutableIndex::load(std::make_unique<RandomAccessFile>(stream, path), true));

        // Select an absent key that is definitely rejected by the loaded Bloom filter, so the
        // zero-data-I/O assertion does not depend on its false-positive rate.
        config::enable_pindex_filter = true;
        std::string missing_key;
        bool filtered = false;
        for (size_t i = n + 1; i < n + 200; i += 2) {
            missing_key = make_key(i);
            Slice probe(missing_key);
            KeysInfo keys_info;
            keys_info.key_infos.emplace_back(0, key_index_hash(probe.data, probe.size));
            KeysInfo found;
            IndexValue value;
            IOStat stat;
            ASSERT_OK(index->get(1, &probe, keys_info, &value, &found, key_size, &stat));
            ASSERT_EQ(0, found.size());
            if (stat.filtered_kv_cnt == 1) {
                filtered = true;
                break;
            }
        }
        ASSERT_TRUE(filtered);
        Slice missing_probe(missing_key);
        // For variable-length indexes both probes use the >64-byte shard; the file also contains
        // shorter fixed-length shards, exercising the key-length guard in check_not_exist().
        Slice live_probe = key_slices[n - 3];
        Slice tombstone_probe = key_slices.back();
        for (bool filter : {false, true}) {
            config::enable_pindex_filter = filter;
            int64_t whole_shard_bytes = 0;
            for (bool read_by_page : {false, true}) {
                SCOPED_TRACE(testing::Message() << "filter=" << filter << " read_by_page=" << read_by_page);
                config::enable_pindex_read_by_page = read_by_page;
                KeysInfo keys_info;
                keys_info.key_infos.emplace_back(0, key_index_hash(live_probe.data, live_probe.size));
                KeysInfo found;
                IndexValue value;
                stream->reset_counts();
                ASSERT_OK(index->get(1, &live_probe, keys_info, &value, &found, key_size));
                ASSERT_EQ(1, found.size());
                ASSERT_EQ(values[n - 3], value);
                const auto get_read_bytes = stream->read_bytes;
                const auto get_read_calls = stream->read_calls;
                ASSERT_GT(get_read_bytes, 0);
                if (!read_by_page) {
                    whole_shard_bytes = get_read_bytes;
                } else {
                    ASSERT_LT(get_read_bytes, whole_shard_bytes);
                }

                stream->reset_counts();
                auto st = index->check_not_exist(1, &live_probe);
                ASSERT_TRUE(st.is_already_exist()) << st;
                ASSERT_EQ(get_read_bytes, stream->read_bytes);
                ASSERT_EQ(get_read_calls, stream->read_calls);
                ASSERT_TRUE(index->check_not_exist(1, &tombstone_probe).is_already_exist());

                stream->reset_counts();
                ASSERT_OK(index->check_not_exist(1, &missing_probe));
                if (filter) {
                    ASSERT_EQ(0, stream->read_calls);
                } else {
                    ASSERT_GT(stream->read_bytes, 0);
                }
                stream->reset_counts();
                ASSERT_OK(index->check_not_exist(0, nullptr));
                ASSERT_EQ(0, stream->read_calls);
                std::string short_key = "x";
                Slice short_probe(short_key);
                ASSERT_OK(index->check_not_exist(1, &short_probe));
                if (key_size != 0) {
                    ASSERT_EQ(0, stream->read_calls);
                }

                stream->fail_reads = true;
                st = index->check_not_exist(1, &live_probe);
                stream->fail_reads = false;
                ASSERT_TRUE(st.is_io_error()) << st;
                ASSERT_NE(std::string::npos, st.to_string().find("injected immutable-index read failure"));
            }
        }
    }
}

TEST_P(PersistentIndexTest, test_flush_fixlen_to_immutable) {
    using Key = uint64_t;
    const int N = 200000;
    vector<Key> keys(N);
    vector<IndexValue> values(N);
    vector<Slice> key_slices;
    vector<size_t> idxes;
    key_slices.reserve(N);
    idxes.reserve(N);
    for (int i = 0; i < N; i++) {
        keys[i] = i;
        values[i] = i * 2;
        key_slices.emplace_back((uint8_t*)(&keys[i]), sizeof(Key));
        idxes.push_back(i);
    }
    auto rs = MutableIndex::create(sizeof(Key));
    ASSERT_TRUE(rs.ok());
    std::unique_ptr<MutableIndex> idx = std::move(rs).value();

    ASSERT_TRUE(idx->insert(key_slices.data(), values.data(), idxes).ok());

    auto writer = std::make_unique<ImmutableIndexWriter>();
    ASSERT_TRUE(writer->init("./index.l1.1.1", EditVersion(1, 1), false).ok());

    auto [nshard, npage_hint, page_size] = MutableIndex::estimate_nshard_and_npage((sizeof(Key) + 8) * N, N);
    auto nbucket = MutableIndex::estimate_nbucket(sizeof(Key), N, nshard, npage_hint);

    ASSERT_TRUE(idx->flush_to_immutable_index(writer, nshard, npage_hint, page_size, nbucket, true).ok());
    writer->finish();

    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString("posix://"));
    ASSIGN_OR_ABORT(auto rf, fs->new_random_access_file("./index.l1.1.1"));
    auto st_load = ImmutableIndex::load(std::move(rf), true);
    if (!st_load.ok()) {
        LOG(WARNING) << st_load.status();
    }
    ASSERT_TRUE(st_load.ok());
    auto& idx_loaded = st_load.value();
    KeysInfo keys_info;
    for (size_t i = 0; i < N; i++) {
        uint64_t h = key_index_hash(&keys[i], sizeof(Key));
        keys_info.key_infos.emplace_back(i, h);
    }
    vector<IndexValue> get_values(N);
    //size_t num_found = 0;
    KeysInfo found_keys_info;
    auto st_get = idx_loaded->get(N, key_slices.data(), keys_info, get_values.data(), &found_keys_info, sizeof(Key));
    if (!st_get.ok()) {
        LOG(WARNING) << st_get;
    }
    ASSERT_TRUE(st_get.ok());
    ASSERT_EQ(N, found_keys_info.size());
    for (size_t i = 0; i < N; i++) {
        ASSERT_EQ(values[i], get_values[i]);
    }
    ASSERT_TRUE(idx_loaded->check_not_exist(N, key_slices.data()).is_already_exist());

    vector<Key> check_not_exist_keys(10);
    vector<Slice> check_not_exist_key_slices(10);
    for (int i = 0; i < 10; i++) {
        check_not_exist_keys[i] = N + i;
        check_not_exist_key_slices[i] = Slice((uint8_t*)(&check_not_exist_keys[i]), sizeof(Key));
    }
    ASSERT_TRUE(idx_loaded->check_not_exist(10, check_not_exist_key_slices.data()).ok());
    ASSERT_TRUE(fs::remove_all("./index.l1.1.1").ok());
}

TEST_P(PersistentIndexTest, test_flush_varlen_to_immutable) {
    const std::string kPersistentIndexDir = "./PersistentIndexTest_test_flush_varlen_to_immutable";
    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString("posix://"));
    bool created;
    ASSERT_OK(fs->create_dir_if_missing(kPersistentIndexDir, &created));
    PersistentIndex index(kPersistentIndexDir);
    using Key = std::string;
    const int N = 200000;
    EditVersion version(1, 0);
    vector<Key> keys(N);
    vector<Slice> keys_slice(N);
    vector<IndexValue> values(N);
    for (int i = 0; i < N; i++) {
        keys[i] = "test_varlen_" + std::to_string(i);
        values[i] = i;
        keys_slice[i] = Slice(keys[i].data(), keys[i].size());
    }
    std::string l1_file_path = kPersistentIndexDir + "/index.l1.1.0";
    auto flush_st =
            index.test_flush_varlen_to_immutable_index(l1_file_path, version, N, keys_slice.data(), values.data());
    if (!flush_st.ok()) {
        LOG(WARNING) << flush_st;
    }
    ASSERT_TRUE(flush_st.ok());

    ASSIGN_OR_ABORT(auto rf, fs->new_random_access_file(l1_file_path));
    auto st_load = ImmutableIndex::load(std::move(rf), true);
    if (!st_load.ok()) {
        LOG(WARNING) << st_load.status();
    }
    ASSERT_TRUE(st_load.ok());
    auto& idx_loaded = st_load.value();
    KeysInfo keys_info;
    for (size_t i = 0; i < N; i++) {
        uint64_t h = key_index_hash(keys[i].data(), keys[i].size());
        keys_info.key_infos.emplace_back(i, h);
    }
    vector<IndexValue> get_values(N);
    KeysInfo found_keys_info;
    auto st_get = idx_loaded->get(N, keys_slice.data(), keys_info, get_values.data(), &found_keys_info, 0);
    if (!st_get.ok()) {
        LOG(WARNING) << st_get;
    }
    ASSERT_TRUE(st_get.ok());
    ASSERT_EQ(N, found_keys_info.size());
    for (size_t i = 0; i < N; i++) {
        ASSERT_EQ(values[i], get_values[i]);
    }

    auto st_check = idx_loaded->check_not_exist(N, keys_slice.data());
    LOG(WARNING) << "check status is " << st_check;
    ASSERT_TRUE(idx_loaded->check_not_exist(N, keys_slice.data()).is_already_exist());

    ASSERT_TRUE(fs::remove_all(kPersistentIndexDir).ok());
}

TabletSharedPtr create_tablet(int64_t tablet_id, int32_t schema_hash, bool varchar_key = false) {
    TCreateTabletReq request;
    request.tablet_id = tablet_id;
    request.enable_persistent_index = varchar_key;
    request.__set_version(1);
    request.__set_version_hash(0);
    request.tablet_schema.schema_hash = schema_hash;
    request.tablet_schema.short_key_column_count = 1;
    request.tablet_schema.keys_type = TKeysType::PRIMARY_KEYS;
    request.tablet_schema.storage_type = TStorageType::COLUMN;

    TColumn k1;
    k1.column_name = "pk";
    k1.__set_is_key(true);
    int32_t len = varchar_key ? 128 : 8;
    auto key_type = varchar_key ? TPrimitiveType::VARCHAR : TPrimitiveType::BIGINT;
    k1.__set_type_desc(ExprsTestHelper::create_scalar_type_desc(key_type, len));
    k1.__set_index_len(0);
    request.tablet_schema.columns.push_back(k1);

    TColumn k2;
    k2.column_name = "v1";
    k2.__set_is_key(false);
    k2.__set_type_desc(ExprsTestHelper::SmallIntTTypeDesc);
    request.tablet_schema.columns.push_back(k2);

    TColumn k3;
    k3.column_name = "v2";
    k3.__set_is_key(false);
    k3.__set_type_desc(ExprsTestHelper::IntTTypeDesc);
    request.tablet_schema.columns.push_back(k3);
    auto st = StorageEngine::instance()->create_tablet(request);
    CHECK(st.ok()) << st.to_string();
    return StorageEngine::instance()->tablet_manager()->get_tablet(tablet_id, false);
}

RowsetSharedPtr create_rowset(const TabletSharedPtr& tablet, const vector<int64_t>& keys,
                              const vector<Slice>& varlen_keys, Column* one_delete = nullptr) {
    RowsetWriterContext writer_context;
    RowsetId rowset_id = StorageEngine::instance()->next_rowset_id();
    writer_context.rowset_id = rowset_id;
    writer_context.tablet_id = tablet->tablet_id();
    writer_context.tablet_schema_hash = tablet->schema_hash();
    writer_context.partition_id = 0;
    writer_context.rowset_path_prefix = tablet->schema_hash_path();
    writer_context.rowset_state = COMMITTED;
    writer_context.tablet_schema = tablet->tablet_schema();
    writer_context.version.first = 0;
    writer_context.version.second = 0;
    writer_context.segments_overlap = NONOVERLAPPING;
    std::unique_ptr<RowsetWriter> writer;
    EXPECT_TRUE(RowsetFactory::create_rowset_writer(writer_context, &writer).ok());
    auto schema = ChunkHelper::convert_schema(tablet->tablet_schema());
    size_t size = (tablet->tablet_schema()->column(0).type() == TYPE_VARCHAR) ? varlen_keys.size() : keys.size();
    LOG(INFO) << "key column type: " << tablet->tablet_schema()->column(0).type() << ", size: " << size;
    auto chunk = ChunkFactory::new_chunk(schema, size);
    auto cols = chunk->columns();
    if (tablet->tablet_schema()->column(0).type() == TYPE_VARCHAR) {
        for (size_t i = 0; i < size; i++) {
            cols[0]->as_mutable_ptr()->append_datum(Datum(varlen_keys[i]));
            cols[1]->as_mutable_ptr()->append_datum(Datum((int16_t)(i + 1)));
            cols[2]->as_mutable_ptr()->append_datum(Datum((int32_t)(i + 2)));
        }
    } else {
        for (size_t i = 0; i < size; i++) {
            cols[0]->as_mutable_ptr()->append_datum(Datum(keys[i]));
            cols[1]->as_mutable_ptr()->append_datum(Datum((int16_t)(keys[i] % size + 1)));
            cols[2]->as_mutable_ptr()->append_datum(Datum((int32_t)(keys[i] % size + 2)));
        }
    }
    if (one_delete == nullptr && (size > 0)) {
        CHECK_OK(writer->flush_chunk(*chunk));
    } else if (one_delete == nullptr) {
        CHECK_OK(writer->flush());
    } else if (one_delete != nullptr) {
        CHECK_OK(writer->flush_chunk_with_deletes(*chunk, *one_delete));
    }
    return *writer->build();
}

void build_persistent_index_from_tablet(size_t N) {
    FileSystem* fs = FileSystem::Default();
    const std::string kPersistentIndexDir = "./persistent_index_test_build_from_tablet";
    bool created;
    ASSERT_OK(fs->create_dir_if_missing(kPersistentIndexDir, &created));

    TabletSharedPtr tablet = create_tablet(rand(), rand());
    ASSERT_EQ(1, tablet->updates()->version_history_count());
    std::vector<int64_t> keys(N);
    std::vector<Slice> key_slices;
    key_slices.reserve(N);
    for (int64_t i = 0; i < N; ++i) {
        keys[i] = i;
        key_slices.emplace_back((uint8_t*)(&keys[i]), sizeof(uint64_t));
    }

    RowsetSharedPtr rowset = create_rowset(tablet, keys, {});
    auto pool = StorageEngine::instance()->update_manager()->apply_thread_pool();
    auto version = 2;
    auto st = tablet->rowset_commit(version, rowset, 0);
    ASSERT_TRUE(st.ok()) << st.to_string();
    // Ensure that there is at most one thread doing the version apply job.
    ASSERT_LE(pool->num_threads(), 1);
    ASSERT_EQ(version, tablet->updates()->max_version());
    ASSERT_EQ(version, tablet->updates()->version_history_count());
    // call `get_applied_rowsets` to wait rowset apply finish
    std::vector<RowsetSharedPtr> rowsets;
    EditVersion full_edit_version;
    ASSERT_TRUE(tablet->updates()->get_applied_rowsets(version, &rowsets, &full_edit_version).ok());

    auto manager = StorageEngine::instance()->update_manager();
    auto index_entry = manager->index_cache().get_or_create(tablet->tablet_id());
    index_entry->update_expire_time(MonotonicMillis() + manager->get_index_cache_expire_ms(*tablet));
    auto& primary_index = index_entry->value();
    st = primary_index.load(tablet.get());
    if (!st.ok()) {
        LOG(WARNING) << "load primary index from tablet failed";
        ASSERT_TRUE(false);
    }

    RowsetUpdateState state;
    st = state.load(tablet.get(), rowset.get());
    if (!st.ok()) {
        LOG(WARNING) << "failed to load rowset update state: " << st.to_string();
        ASSERT_TRUE(false);
    }
    const MutableColumns& upserts = state.upserts();

    PersistentIndex persistent_index(kPersistentIndexDir);
    ASSERT_TRUE(persistent_index.load_from_tablet(tablet.get()).ok());

    // check data in persistent index
    for (size_t i = 0; i < upserts.size(); ++i) {
        auto& pks = *upserts[i];

        std::vector<uint64_t> primary_results;
        std::vector<uint64_t> persistent_results;
        primary_results.resize(pks.size());
        persistent_results.resize(pks.size());
        ASSERT_OK(primary_index.get(pks, &primary_results));
        if (pks.is_binary()) {
            Buffer<Slice> slices;
            ColumnHelper::build_slices(&pks, slices);
            ASSERT_OK(persistent_index.get(pks.size(), slices.data(),
                                           reinterpret_cast<IndexValue*>(persistent_results.data())));
        } else {
            size_t key_size = primary_index.key_size();
            ASSERT_TRUE(key_size == sizeof(uint64_t));
            RawDataVisitor visitor;
            ASSERT_OK(pks.accept(&visitor));
            std::vector<Slice> col_key_slices;
            for (size_t j = 0; j < pks.size(); ++j) {
                col_key_slices.emplace_back(visitor.result() + j * key_size, key_size);
            }
            ASSERT_OK(persistent_index.get(pks.size(), col_key_slices.data(),
                                           reinterpret_cast<IndexValue*>(persistent_results.data())));
        }

        ASSERT_EQ(primary_results.size(), persistent_results.size());
        for (size_t j = 0; j < primary_results.size(); ++j) {
            ASSERT_EQ(primary_results[i], persistent_results[i]);
        }
        primary_results.clear();
        persistent_results.clear();
    }

    {
        // load data from index file
        PersistentIndex persistent_index(kPersistentIndexDir);
        Status st = persistent_index.load_from_tablet(tablet.get());
        if (!st.ok()) {
            LOG(WARNING) << "build persistent index failed: " << st.to_string();
            ASSERT_TRUE(false);
        }
        for (size_t i = 0; i < upserts.size(); ++i) {
            auto& pks = *upserts[i];
            std::vector<uint64_t> primary_results;
            std::vector<uint64_t> persistent_results;
            primary_results.resize(pks.size());
            persistent_results.resize(pks.size());
            ASSERT_OK(primary_index.get(pks, &primary_results));
            if (pks.is_binary()) {
                Buffer<Slice> slices;
                ColumnHelper::build_slices(&pks, slices);
                ASSERT_OK(persistent_index.get(pks.size(), slices.data(),
                                               reinterpret_cast<IndexValue*>(persistent_results.data())));
            } else {
                size_t key_size = primary_index.key_size();
                RawDataVisitor visitor;
                ASSERT_OK(pks.accept(&visitor));
                std::vector<Slice> col_key_slices;
                for (size_t j = 0; j < pks.size(); ++j) {
                    col_key_slices.emplace_back(visitor.result() + j * key_size, key_size);
                }
                ASSERT_OK(persistent_index.get(pks.size(), col_key_slices.data(),
                                               reinterpret_cast<IndexValue*>(persistent_results.data())));
            }
            ASSERT_EQ(primary_results.size(), persistent_results.size());
            for (size_t j = 0; j < primary_results.size(); ++j) {
                ASSERT_EQ(primary_results[i], persistent_results[i]);
            }
            primary_results.clear();
            persistent_results.clear();
        }
    }

    manager->index_cache().release(index_entry);
    ASSERT_TRUE(fs::remove_all(kPersistentIndexDir).ok());
}

TEST_P(PersistentIndexTest, test_build_from_tablet_snapshot) {
    auto manager = StorageEngine::instance()->update_manager();
    config::l0_max_mem_usage = 104857600;
    manager->mem_tracker()->set_limit(-1);
    // dump snapshot
    build_persistent_index_from_tablet(1000);
    config::l0_max_mem_usage = 104857600;
}

TEST_P(PersistentIndexTest, test_build_from_tablet_wal) {
    auto manager = StorageEngine::instance()->update_manager();
    config::l0_max_mem_usage = 104857600;
    manager->mem_tracker()->set_limit(-1);
    // write wal
    build_persistent_index_from_tablet(250000);
    config::l0_max_mem_usage = 104857600;
}

TEST_P(PersistentIndexTest, test_build_from_tablet_flush) {
    auto manager = StorageEngine::instance()->update_manager();
    manager->mem_tracker()->set_limit(-1);
    // flush l1
    config::l0_max_mem_usage = 100000;
    build_persistent_index_from_tablet(100000);
    config::l0_max_mem_usage = 104857600;
}

TEST_P(PersistentIndexTest, test_build_from_tablet_flush_advance) {
    auto manager = StorageEngine::instance()->update_manager();
    manager->mem_tracker()->set_limit(-1);
    // flush one tmp l1
    config::l0_max_mem_usage = 50000;
    build_persistent_index_from_tablet(100000);
    config::l0_max_mem_usage = 104857600;
}

TEST_P(PersistentIndexTest, test_load_from_tablet_mem_error) {
    FileSystem* fs = FileSystem::Default();
    const std::string kPersistentIndexDir = "./PersistentIndexTest_test_load_from_tablet_mem_error";
    const std::string kIndexFile = "./PersistentIndexTest_test_load_from_tablet_mem_error/index.l0.0.0";
    bool created;
    ASSERT_OK(fs->create_dir_if_missing(kPersistentIndexDir, &created));
    TabletSharedPtr tablet = create_tablet(rand(), rand(), true);
    tablet->set_enable_persistent_index(true);
    const int N = 10;
    vector<std::string> keys(N);
    vector<Slice> key_slices;
    vector<IndexValue> values;
    key_slices.reserve(N);
    for (int i = 0; i < N; i++) {
        keys[i] = "test_varlen_test_varlen_test_varlen_test_varlen_test_varlen_test_" + std::to_string(i);
        values.emplace_back(i);
        key_slices.emplace_back(keys[i]);
    }
    RowsetSharedPtr rowset = create_rowset(tablet, {}, key_slices);
    auto st = tablet->rowset_commit(2, rowset, 0);
    tablet->updates()->wait_apply_done();

    {
        ASSIGN_OR_ABORT(auto wfile, FileSystem::Default()->new_writable_file(kIndexFile));
        ASSERT_OK(wfile->close());
        EditVersion version(0, 0);
        PersistentIndexMetaPB index_meta;
        index_meta.set_key_size(0);
        index_meta.set_size(0);
        version.to_pb(index_meta.mutable_version());
        MutableIndexMetaPB* l0_meta = index_meta.mutable_l0_meta();
        l0_meta->set_format_version(PERSISTENT_INDEX_VERSION_5);
        IndexSnapshotMetaPB* snapshot_meta = l0_meta->mutable_snapshot();
        version.to_pb(snapshot_meta->mutable_version());
        PersistentIndex index(kPersistentIndexDir);
        ASSERT_OK(index.load(index_meta));
        ASSERT_OK(index.prepare(EditVersion(2, 0), N));
        ASSERT_OK(index.insert(N, key_slices.data(), values.data(), false));
        ASSERT_OK(index.commit(&index_meta));
        ASSERT_OK(index.on_commited());
    }

    PFailPointTriggerMode trigger_mode;
    trigger_mode.set_mode(FailPointTriggerModeType::ENABLE);
    auto fp = starrocks::failpoint::FailPointRegistry::GetInstance()->get("phmap_try_consume_mem_failed");
    fp->setMode(trigger_mode);
    PersistentIndex persistent_index(kPersistentIndexDir);
    ASSERT_TRUE(persistent_index.load_from_tablet(tablet.get()).is_mem_limit_exceeded());
    trigger_mode.set_mode(FailPointTriggerModeType::DISABLE);
    fp->setMode(trigger_mode);

    ASSERT_TRUE(fs::remove_all(kPersistentIndexDir).ok());
}

TEST_P(PersistentIndexTest, test_fixlen_replace) {
    FileSystem* fs = FileSystem::Default();
    const std::string kPersistentIndexDir = "./PersistentIndexTest_test_fixlen_replace";
    const std::string kIndexFile = "./PersistentIndexTest_test_fixlen_replace/index.l0.0.0";
    bool created;
    ASSERT_OK(fs->create_dir_if_missing(kPersistentIndexDir, &created));

    using Key = uint64_t;
    PersistentIndexMetaPB index_meta;
    // insert
    vector<Key> keys;
    vector<Slice> key_slices;
    vector<IndexValue> values;
    vector<uint32_t> src_rssid;
    vector<IndexValue> replace_values;
    vector<IndexValue> replace_values2;
    const int N = 1000000;
    keys.reserve(N);
    key_slices.reserve(N);
    for (int i = 0; i < N; i++) {
        keys.emplace_back(i);
        key_slices.emplace_back((uint8_t*)(&keys[i]), sizeof(Key));
        values.emplace_back(i * 2);
        replace_values.emplace_back(i * 3);
        replace_values2.emplace_back(i * 4);
    }

    for (int i = 0; i < N / 2; i++) {
        src_rssid.emplace_back(0);
    }
    for (int i = N / 2; i < N; i++) {
        src_rssid.emplace_back(1);
    }

    ASSIGN_OR_ABORT(auto wfile, FileSystem::Default()->new_writable_file(kIndexFile));

    EditVersion version(0, 0);
    index_meta.set_key_size(sizeof(Key));
    index_meta.set_size(0);
    version.to_pb(index_meta.mutable_version());
    MutableIndexMetaPB* l0_meta = index_meta.mutable_l0_meta();
    l0_meta->set_format_version(PERSISTENT_INDEX_VERSION_5);
    IndexSnapshotMetaPB* snapshot_meta = l0_meta->mutable_snapshot();
    version.to_pb(snapshot_meta->mutable_version());

    PersistentIndex index(kPersistentIndexDir);

    ASSERT_TRUE(index.load(index_meta).ok());
    ASSERT_TRUE(index.prepare(EditVersion(1, 0), N).ok());
    ASSERT_TRUE(index.insert(N, key_slices.data(), values.data(), false).ok());
    ASSERT_TRUE(index.commit(&index_meta).ok());
    ASSERT_TRUE(index.on_commited().ok());

    std::vector<IndexValue> get_values(keys.size());
    ASSERT_TRUE(index.get(keys.size(), key_slices.data(), get_values.data()).ok());
    ASSERT_EQ(keys.size(), get_values.size());
    for (int i = 0; i < values.size(); i++) {
        ASSERT_EQ(values[i], get_values[i]);
    }

    // try replace
    std::vector<uint32_t> failed(keys.size());
    ASSERT_TRUE(index.try_replace(N, key_slices.data(), replace_values.data(), src_rssid, &failed).ok());
    std::vector<IndexValue> new_get_values(keys.size());
    ASSERT_TRUE(index.get(keys.size(), key_slices.data(), new_get_values.data()).ok());
    ASSERT_EQ(keys.size(), new_get_values.size());
    for (int i = 0; i < N / 2; i++) {
        ASSERT_EQ(replace_values[i], new_get_values[i]);
    }
    for (int i = N / 2; i < N; i++) {
        ASSERT_EQ(values[i], new_get_values[i]);
    }

    // replace
    std::vector<uint32_t> replace_idxes(N / 2);
    std::iota(replace_idxes.begin(), replace_idxes.end(), 0);
    ASSERT_TRUE(index.replace(N, key_slices.data(), replace_values2.data(), replace_idxes).ok());
    std::vector<IndexValue> new_get_values2(keys.size());
    ASSERT_TRUE(index.get(keys.size(), key_slices.data(), new_get_values2.data()).ok());
    ASSERT_EQ(keys.size(), new_get_values2.size());
    for (int i = 0; i < N / 2; i++) {
        ASSERT_EQ(replace_values2[i], new_get_values2[i]);
    }
    for (int i = N / 2; i < N; i++) {
        ASSERT_EQ(values[i], new_get_values2[i]);
    }

    ASSERT_TRUE(fs::remove_all(kPersistentIndexDir).ok());
}

TEST_P(PersistentIndexTest, test_varlen_replace) {
    FileSystem* fs = FileSystem::Default();
    const std::string kPersistentIndexDir = "./PersistentIndexTest_test_varlen_replace";
    const std::string kIndexFile = "./PersistentIndexTest_test_varlen_replace/index.l0.0.0";
    bool created;
    ASSERT_OK(fs->create_dir_if_missing(kPersistentIndexDir, &created));

    using Key = std::string;
    PersistentIndexMetaPB index_meta;
    const int N = 10;
    // insert
    vector<Key> keys(N);
    vector<Slice> key_slices;
    vector<IndexValue> values;
    vector<uint32_t> src_rssid;
    vector<IndexValue> replace_values;
    vector<IndexValue> replace_values2;

    key_slices.reserve(N);
    for (int i = 0; i < N; i++) {
        keys[i] = gen_random_string_of_random_length(42, 128);
        key_slices.emplace_back(keys[i]);
        values.emplace_back(i * 2);
        replace_values.emplace_back(i * 3);
        replace_values2.emplace_back(i * 4);
    }

    for (int i = 0; i < N / 2; i++) {
        src_rssid.emplace_back(0);
    }
    for (int i = N / 2; i < N; i++) {
        src_rssid.emplace_back(1);
    }

    ASSIGN_OR_ABORT(auto wfile, FileSystem::Default()->new_writable_file(kIndexFile));

    EditVersion version(0, 0);
    index_meta.set_key_size(0);
    index_meta.set_size(0);
    version.to_pb(index_meta.mutable_version());
    MutableIndexMetaPB* l0_meta = index_meta.mutable_l0_meta();
    l0_meta->set_format_version(PERSISTENT_INDEX_VERSION_5);
    IndexSnapshotMetaPB* snapshot_meta = l0_meta->mutable_snapshot();
    version.to_pb(snapshot_meta->mutable_version());

    PersistentIndex index(kPersistentIndexDir);

    ASSERT_TRUE(index.load(index_meta).ok());
    ASSERT_TRUE(index.prepare(EditVersion(1, 0), N).ok());
    ASSERT_TRUE(index.insert(N, key_slices.data(), values.data(), false).ok());
    ASSERT_TRUE(index.commit(&index_meta).ok());
    ASSERT_TRUE(index.on_commited().ok());

    std::vector<IndexValue> get_values(keys.size());
    ASSERT_TRUE(index.get(keys.size(), key_slices.data(), get_values.data()).ok());
    ASSERT_EQ(keys.size(), get_values.size());
    for (int i = 0; i < values.size(); i++) {
        ASSERT_EQ(values[i], get_values[i]);
    }

    // try replace
    std::vector<uint32_t> failed(keys.size());
    Status st = index.try_replace(N, key_slices.data(), replace_values.data(), src_rssid, &failed);
    ASSERT_TRUE(st.ok());
    std::vector<IndexValue> new_get_values(keys.size());
    ASSERT_TRUE(index.get(keys.size(), key_slices.data(), new_get_values.data()).ok());
    ASSERT_EQ(keys.size(), new_get_values.size());
    for (int i = 0; i < N / 2; i++) {
        ASSERT_EQ(replace_values[i], new_get_values[i]);
    }
    for (int i = N / 2; i < N; i++) {
        ASSERT_EQ(values[i], new_get_values[i]);
    }

    // replace
    std::vector<uint32_t> replace_idxes(N / 2);
    std::iota(replace_idxes.begin(), replace_idxes.end(), 0);
    ASSERT_TRUE(index.replace(N, key_slices.data(), replace_values2.data(), replace_idxes).ok());
    std::vector<IndexValue> new_get_values2(keys.size());
    ASSERT_TRUE(index.get(keys.size(), key_slices.data(), new_get_values2.data()).ok());
    ASSERT_EQ(keys.size(), new_get_values2.size());
    for (int i = 0; i < N / 2; i++) {
        ASSERT_EQ(replace_values2[i], new_get_values2[i]);
    }
    for (int i = N / 2; i < N; i++) {
        ASSERT_EQ(values[i], new_get_values2[i]);
    }

    ASSERT_TRUE(fs::remove_all(kPersistentIndexDir).ok());
}

TEST_P(PersistentIndexTest, test_get_move_buckets) {
    const std::string kPersistentIndexDir = "./PersistentIndexTest_test_get_move_buckets";
    PersistentIndex index(kPersistentIndexDir);
    std::vector<uint8_t> bucket_packs_in_page;
    bucket_packs_in_page.reserve(16);
    srand((int)time(nullptr));
    for (int32_t i = 0; i < 16; ++i) {
        bucket_packs_in_page.emplace_back(rand() % 32);
    }
    int32_t sum = 0;
    for (int32_t i = 0; i < 16; ++i) {
        sum += bucket_packs_in_page[i];
    }

    for (int32_t i = 0; i < 100; ++i) {
        int32_t target = rand() % sum;
        auto ret = index.test_get_move_buckets(target, bucket_packs_in_page.data());
        int32_t find_target = 0;
        for (signed char i : ret) {
            find_target += bucket_packs_in_page[i];
        }
        ASSERT_TRUE(find_target >= target);
    }
    ASSERT_TRUE(fs::remove_all(kPersistentIndexDir).ok());
}

TEST_P(PersistentIndexTest, test_flush_l1_advance) {
    config::l0_max_mem_usage = 10240;
    config::max_tmp_l1_num = 10;
    FileSystem* fs = FileSystem::Default();
    const std::string kPersistentIndexDir = "./PersistentIndexTest_test_flush_l1_advance";
    const std::string kIndexFile = "./PersistentIndexTest_test_flush_l1_advance/index.l0.0.0";
    bool created;
    ASSERT_OK(fs->create_dir_if_missing(kPersistentIndexDir, &created));

    using Key = std::string;
    PersistentIndexMetaPB index_meta;
    const int N = 50000;
    vector<Key> keys(N);
    vector<Slice> key_slices;
    vector<IndexValue> values;
    key_slices.reserve(N);

    for (int i = 0; i < N; i++) {
        keys[i] = "test_varlen_" + std::to_string(i);
        values.emplace_back(i);
        key_slices.emplace_back(keys[i]);
    }

    {
        ASSIGN_OR_ABORT(auto wfile, FileSystem::Default()->new_writable_file(kIndexFile));
        ASSERT_OK(wfile->close());
    }

    {
        EditVersion version(0, 0);
        index_meta.set_key_size(0);
        index_meta.set_size(0);
        version.to_pb(index_meta.mutable_version());
        MutableIndexMetaPB* l0_meta = index_meta.mutable_l0_meta();
        l0_meta->set_format_version(PERSISTENT_INDEX_VERSION_5);
        IndexSnapshotMetaPB* snapshot_meta = l0_meta->mutable_snapshot();
        version.to_pb(snapshot_meta->mutable_version());

        PersistentIndex index(kPersistentIndexDir);
        ASSERT_OK(index.load(index_meta));
        const int N = 5000;
        ASSERT_OK(index.prepare(EditVersion(1, 0), N));
        for (int i = 0; i < 50; i++) {
            vector<Key> keys(N);
            vector<Slice> key_slices;
            vector<IndexValue> values;
            key_slices.reserve(N);
            for (int j = 0; j < N; j++) {
                keys[j] = "test_varlen_" + std::to_string(i * N + j);
                values.emplace_back(i * N + j);
                key_slices.emplace_back(keys[j]);
            }
            ASSERT_OK(index.insert(N, key_slices.data(), values.data(), false));
            std::vector<IndexValue> get_values(N);
            ASSERT_OK(index.get(N, key_slices.data(), get_values.data()));
            for (int j = 0; j < N; j++) {
                ASSERT_EQ(values[j], get_values[j]);
            }
        }
        ASSERT_OK(index.commit(&index_meta));
        ASSERT_OK(index.on_commited());
    }

    {
        // reload persistent index
        PersistentIndex index(kPersistentIndexDir);
        ASSERT_OK(index.load(index_meta));
        std::vector<IndexValue> get_values(keys.size());
        ASSERT_OK(index.get(N, key_slices.data(), get_values.data()));
        for (int i = 0; i < N; i++) {
            if (values[i].get_value() != get_values[i].get_value()) {
                LOG(INFO) << "values[" << i << "] is " << values[i].get_value() << ", get_values[" << i << "] is "
                          << get_values[i].get_value();
            }
            ASSERT_EQ(values[i], get_values[i]);
        }
    }

    {
        PersistentIndex index(kPersistentIndexDir);
        ASSERT_OK(index.load(index_meta));
        const int N = 5000;
        ASSERT_OK(index.prepare(EditVersion(2, 0), N));
        for (int i = 0; i < 5; i++) {
            vector<IndexValue> values;
            key_slices.reserve(N);
            for (int j = 0; j < N; j++) {
                values.emplace_back(i * j);
            }
            std::vector<IndexValue> old_values(N, IndexValue(NullIndexValue));
            ASSERT_OK(index.upsert(N, key_slices.data(), values.data(), old_values.data()));
            std::vector<IndexValue> get_values(N);
            ASSERT_OK(index.get(N, key_slices.data(), get_values.data()));
            for (int j = 0; j < N; j++) {
                ASSERT_EQ(values[j], get_values[j]);
            }
        }
        ASSERT_OK(index.commit(&index_meta));
        ASSERT_OK(index.on_commited());
    }

    {
        // reload persistent index
        const int N = 5000;
        PersistentIndex index(kPersistentIndexDir);
        ASSERT_OK(index.load(index_meta));
        std::vector<IndexValue> get_values(N);
        ASSERT_OK(index.get(N, key_slices.data(), get_values.data()));
        for (int i = 0; i < N; i++) {
            ASSERT_EQ(values[i].get_value() * 4, get_values[i].get_value());
        }
    }

    ASSERT_TRUE(fs::remove_all(kPersistentIndexDir).ok());
}

TEST_P(PersistentIndexTest, test_bloom_filter_for_pindex) {
    const std::string kPersistentIndexDir = "./PersistentIndexTest_test_bloom_filter_for_pindex";
    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString("posix://"));
    bool created;
    ASSERT_OK(fs->create_dir_if_missing(kPersistentIndexDir, &created));
    config::l0_max_mem_usage = 10240;
    config::max_tmp_l1_num = 10;
    const std::string kIndexFile = "./PersistentIndexTest_test_bloom_filter_for_pindex/index.l0.0.0";
    config::l0_snapshot_size = 1048576;

    using Key = std::string;
    PersistentIndexMetaPB index_meta;
    const int N = 50000;
    vector<Key> keys(N);
    vector<Slice> key_slices;
    vector<IndexValue> values;
    key_slices.reserve(N);

    for (int i = 0; i < N; i++) {
        keys[i] = "test_varlen_" + std::to_string(i);
        values.emplace_back(i);
        key_slices.emplace_back(keys[i]);
    }

    {
        ASSIGN_OR_ABORT(auto wfile, FileSystem::Default()->new_writable_file(kIndexFile));
        ASSERT_OK(wfile->close());
    }
    write_pindex_bf = false;

    {
        EditVersion version(0, 0);
        index_meta.set_key_size(0);
        index_meta.set_size(0);
        version.to_pb(index_meta.mutable_version());
        MutableIndexMetaPB* l0_meta = index_meta.mutable_l0_meta();
        l0_meta->set_format_version(PERSISTENT_INDEX_VERSION_5);
        IndexSnapshotMetaPB* snapshot_meta = l0_meta->mutable_snapshot();
        version.to_pb(snapshot_meta->mutable_version());

        PersistentIndex index(kPersistentIndexDir);
        ASSERT_OK(index.load(index_meta));
        const int N = 10000;
        ASSERT_OK(index.prepare(EditVersion(1, 0), N));
        for (int i = 0; i < 50; i++) {
            vector<Key> keys(N);
            vector<Slice> key_slices;
            vector<IndexValue> values;
            key_slices.reserve(N);
            for (int j = 0; j < N; j++) {
                keys[j] = "test_varlen_" + std::to_string(i * N + j);
                values.emplace_back(i * N + j);
                key_slices.emplace_back(keys[j]);
            }
            ASSERT_OK(index.insert(N, key_slices.data(), values.data(), false));
            std::vector<IndexValue> get_values(N);
            ASSERT_OK(index.get(N, key_slices.data(), get_values.data()));
            for (int j = 0; j < N; j++) {
                ASSERT_EQ(values[j], get_values[j]);
            }
        }
        ASSERT_OK(index.commit(&index_meta));
        ASSERT_OK(index.on_commited());
    }

    {
        // reload persistent index
        PersistentIndex index(kPersistentIndexDir);
        ASSERT_OK(index.load(index_meta));
        std::vector<IndexValue> get_values(keys.size());
        ASSERT_OK(index.get(N, key_slices.data(), get_values.data()));
        for (int i = 0; i < N; i++) {
            if (values[i].get_value() != get_values[i].get_value()) {
                LOG(INFO) << "values[" << i << "] is " << values[i].get_value() << ", get_values[" << i << "] is "
                          << get_values[i].get_value();
            }
            ASSERT_EQ(values[i], get_values[i]);
        }
        CHECK(!index.has_bf());
    }

    write_pindex_bf = true;
    config::l0_l1_merge_ratio = 10;
    {
        PersistentIndex index(kPersistentIndexDir);
        ASSERT_OK(index.load(index_meta));
        CHECK(index._has_l1);
        const int N = 10000;
        ASSERT_OK(index.prepare(EditVersion(2, 0), N));
        for (int i = 0; i < 5; i++) {
            vector<IndexValue> values;
            key_slices.reserve(N);
            for (int j = 0; j < N; j++) {
                values.emplace_back(i * j);
            }
            std::vector<IndexValue> old_values(N, IndexValue(NullIndexValue));
            ASSERT_OK(index.upsert(N, key_slices.data(), values.data(), old_values.data()));
            std::vector<IndexValue> get_values(N);
            ASSERT_OK(index.get(N, key_slices.data(), get_values.data()));
            for (int j = 0; j < N; j++) {
                ASSERT_EQ(values[j], get_values[j]);
            }
        }
        ASSERT_OK(index.commit(&index_meta));
        ASSERT_OK(index.on_commited());
    }

    {
        // reload persistent index
        const int N = 1000;
        PersistentIndex index(kPersistentIndexDir);
        StorageEngine::instance()->update_manager()->set_keep_pindex_bf(true);
        ASSERT_OK(index.load(index_meta));
        std::vector<IndexValue> get_values(N);
        ASSERT_OK(index.get(N, key_slices.data(), get_values.data()));
        for (int i = 0; i < N; i++) {
            ASSERT_EQ(values[i].get_value() * 4, get_values[i].get_value());
        }
        CHECK(index.has_bf());
    }

    {
        // memory usage is too high
        StorageEngine::instance()->update_manager()->set_keep_pindex_bf(false);
        const int N = 10000;
        PersistentIndex index(kPersistentIndexDir);
        ASSERT_OK(index.load(index_meta));
        std::vector<IndexValue> get_values(N);
        ASSERT_OK(index.get(N, key_slices.data(), get_values.data()));
        for (int i = 0; i < N; i++) {
            ASSERT_EQ(values[i].get_value() * 4, get_values[i].get_value());
        }
        CHECK(!index.has_bf());

        StorageEngine::instance()->update_manager()->set_keep_pindex_bf(true);
        std::vector<IndexValue> small_get_values(1);
        ASSERT_OK(index.get(1, key_slices.data(), small_get_values.data()));
        ASSERT_EQ(values[0].get_value() * 4, small_get_values[0].get_value());
        index.test_calc_memory_usage();
        small_get_values.clear();
        for (int i = 0; i < N; i++) {
            ASSERT_OK(index.get(1, key_slices.data() + i, small_get_values.data()));
            ASSERT_EQ(values[i].get_value() * 4, small_get_values[0].get_value());
        }
        index.test_calc_memory_usage();
    }
    ASSERT_TRUE(fs::remove_all(kPersistentIndexDir).ok());
}

TEST_P(PersistentIndexTest, test_bloom_filter_working) {
    write_pindex_bf = true;
    const std::string kPersistentIndexDir = "./PersistentIndexTest_test_bloom_filter_working";
    ASSIGN_OR_ABORT(auto fs, FileSystemFactory::CreateSharedFromString("posix://"));
    bool created;
    ASSERT_OK(fs->create_dir_if_missing(kPersistentIndexDir, &created));
    const int64_t old_l0_max_mem_usage = config::l0_max_mem_usage;
    // make sure generate l1
    config::l0_max_mem_usage = 10;
    const std::string kIndexFile = "./PersistentIndexTest_test_bloom_filter_working/index.l0.0.0";

    using Key = std::string;
    PersistentIndexMetaPB index_meta;
    const int N = 100;
    vector<Key> keys(N);
    vector<Slice> key_slices;
    vector<IndexValue> values;
    key_slices.reserve(N);

    for (int i = 0; i < N; i++) {
        keys[i] = fmt::format("test_varlen_{:016X}", i);
        values.emplace_back(i);
        key_slices.emplace_back(keys[i]);
    }

    {
        ASSIGN_OR_ABORT(auto wfile, FileSystem::Default()->new_writable_file(kIndexFile));
        ASSERT_OK(wfile->close());
    }

    PersistentIndex index(kPersistentIndexDir);
    {
        EditVersion version(0, 0);
        index_meta.set_key_size(0);
        index_meta.set_size(0);
        version.to_pb(index_meta.mutable_version());
        MutableIndexMetaPB* l0_meta = index_meta.mutable_l0_meta();
        l0_meta->set_format_version(PERSISTENT_INDEX_VERSION_5);
        IndexSnapshotMetaPB* snapshot_meta = l0_meta->mutable_snapshot();
        version.to_pb(snapshot_meta->mutable_version());

        ASSERT_OK(index.load(index_meta));
        ASSERT_OK(index.prepare(EditVersion(1, 0), N));
        std::vector<IndexValue> old_values(N, IndexValue(NullIndexValue));
        ASSERT_OK(index.upsert(N, key_slices.data(), values.data(), old_values.data()));
        ASSERT_OK(index.commit(&index_meta));
        ASSERT_OK(index.on_commited());
    }

    {
        // test if bf working well - case 1: bf missing
        CHECK(index.has_bf());
        config::enable_parallel_get_and_bf = false;
        CHECK(index._has_l1);
        ASSERT_OK(index.prepare(EditVersion(2, 0), N));
        std::vector<IndexValue> old_values(N, IndexValue(NullIndexValue));
        IOStat io_stat;
        ASSERT_OK(index.upsert(N, key_slices.data(), values.data(), old_values.data(), &io_stat));
        // should be filtered by bf
        LOG(INFO) << io_stat.print_str();
        ASSERT_TRUE(io_stat.filtered_kv_cnt == 0);
        ASSERT_OK(index.commit(&index_meta));
        ASSERT_OK(index.on_commited());
        config::enable_parallel_get_and_bf = true;
    }
    {
        // test if bf working well - case 2: bf hit
        for (int i = 0; i < N; i++) {
            keys[i] = fmt::format("test_varlen_{:016X}", i + N);
            values[i] = i + N;
            key_slices[i] = keys[i];
        }
        config::enable_parallel_get_and_bf = false;
        CHECK(index.has_bf());
        CHECK(index._has_l1);
        ASSERT_OK(index.prepare(EditVersion(3, 0), N));
        std::vector<IndexValue> old_values(N, IndexValue(NullIndexValue));
        IOStat io_stat;
        ASSERT_OK(index.upsert(N, key_slices.data(), values.data(), old_values.data(), &io_stat));
        // should not be filtered by bf
        LOG(INFO) << io_stat.print_str();
        ASSERT_TRUE(io_stat.filtered_kv_cnt > 0);
        ASSERT_OK(index.commit(&index_meta));
        ASSERT_OK(index.on_commited());
        config::enable_parallel_get_and_bf = true;
    }
    config::l0_max_mem_usage = old_l0_max_mem_usage;
    ASSERT_TRUE(fs::remove_all(kPersistentIndexDir).ok());
}

TEST_P(PersistentIndexTest, test_multi_l2_tmp_l1) {
    config::l0_max_mem_usage = 50;
    config::max_tmp_l1_num = 10;
    FileSystem* fs = FileSystem::Default();
    const std::string kPersistentIndexDir = "./PersistentIndexTest_test_multi_l2_tmp_l1";
    const std::string kIndexFile = "./PersistentIndexTest_test_multi_l2_tmp_l1/index.l0.0.0";
    bool created;
    ASSERT_OK(fs->create_dir_if_missing(kPersistentIndexDir, &created));

    using Key = std::string;
    PersistentIndexMetaPB index_meta;
    const int N = 1000;
    const int wal_n = 200;
    int64_t cur_version = 0;
    // insert
    vector<Key> keys(N);
    vector<Slice> key_slices;
    vector<IndexValue> values;
    key_slices.reserve(N);
    for (int i = 0; i < N; i++) {
        keys[i] = "test_varlen_" + std::to_string(i);
        values.emplace_back(i);
        key_slices.emplace_back(keys[i]);
    }
    // erase
    vector<Key> erase_keys(wal_n);
    vector<Slice> erase_key_slices;
    erase_key_slices.reserve(wal_n);
    for (int i = 0; i < wal_n; i++) {
        erase_keys[i] = "test_varlen_" + std::to_string(i);
        erase_key_slices.emplace_back(erase_keys[i]);
    }
    // append invalid wal
    std::vector<Key> invalid_keys(wal_n);
    std::vector<Slice> invalid_key_slices;
    std::vector<IndexValue> invalid_values;
    invalid_key_slices.reserve(wal_n);
    for (int i = 0; i < wal_n; i++) {
        invalid_keys[i] = "test_varlen_" + std::to_string(i);
        invalid_values.emplace_back(i);
        invalid_key_slices.emplace_back(invalid_keys[i]);
    }

    {
        ASSIGN_OR_ABORT(auto wfile, FileSystem::Default()->new_writable_file(kIndexFile));
        ASSERT_OK(wfile->close());
    }

    {
        EditVersion version(cur_version++, 0);
        index_meta.set_key_size(0);
        index_meta.set_size(0);
        version.to_pb(index_meta.mutable_version());
        MutableIndexMetaPB* l0_meta = index_meta.mutable_l0_meta();
        l0_meta->set_format_version(PERSISTENT_INDEX_VERSION_5);
        IndexSnapshotMetaPB* snapshot_meta = l0_meta->mutable_snapshot();
        version.to_pb(snapshot_meta->mutable_version());

        PersistentIndex index(kPersistentIndexDir);

        ASSERT_OK(index.load(index_meta));
        ASSERT_OK(index.prepare(EditVersion(cur_version++, 0), N));
        ASSERT_OK(index.insert(N, key_slices.data(), values.data(), false));
        ASSERT_OK(index.commit(&index_meta));
        ASSERT_OK(index.on_commited());

        // generate 3 versions
        for (int i = 0; i < 3; i++) {
            std::vector<IndexValue> old_values(keys.size(), IndexValue(NullIndexValue));
            ASSERT_TRUE(index.prepare(EditVersion(cur_version++, 0), keys.size()).ok());
            ASSERT_TRUE(index.upsert(keys.size(), key_slices.data(), values.data(), old_values.data()).ok());
            ASSERT_TRUE(index.commit(&index_meta).ok());
            ASSERT_TRUE(index.on_commited().ok());
        }

        vector<IndexValue> erase_old_values(erase_keys.size());
        ASSERT_TRUE(index.prepare(EditVersion(cur_version++, 0), erase_keys.size()).ok());
        ASSERT_TRUE(index.erase(erase_keys.size(), erase_key_slices.data(), erase_old_values.data()).ok());
        // update PersistentMetaPB in memory
        ASSERT_TRUE(index.commit(&index_meta).ok());
        ASSERT_TRUE(index.on_commited().ok());

        std::vector<IndexValue> get_values(keys.size());
        ASSERT_TRUE(index.get(keys.size(), key_slices.data(), get_values.data()).ok());
        ASSERT_EQ(keys.size(), get_values.size());
        for (int i = 0; i < wal_n; i++) {
            ASSERT_EQ(NullIndexValue, get_values[i].get_value());
        }
        for (int i = wal_n; i < values.size(); i++) {
            ASSERT_EQ(values[i], get_values[i]);
        }
    }

    {
        // rebuild mutableindex according PersistentIndexMetaPB
        PersistentIndex new_index(kPersistentIndexDir);
        ASSERT_TRUE(new_index.load(index_meta).ok());

        std::vector<IndexValue> get_values(keys.size());
        ASSERT_TRUE(new_index.get(keys.size(), key_slices.data(), get_values.data()).ok());
        ASSERT_EQ(keys.size(), get_values.size());
        for (int i = 0; i < wal_n; i++) {
            ASSERT_EQ(NullIndexValue, get_values[i].get_value());
        }
        for (int i = wal_n; i < values.size(); i++) {
            ASSERT_EQ(values[i], get_values[i]);
        }

        // upsert key/value to new_index
        vector<IndexValue> old_values(invalid_keys.size(), IndexValue(NullIndexValue));
        ASSERT_TRUE(new_index.prepare(EditVersion(cur_version++, 0), invalid_keys.size()).ok());
        ASSERT_TRUE(new_index
                            .upsert(invalid_keys.size(), invalid_key_slices.data(), invalid_values.data(),
                                    old_values.data())
                            .ok());
        ASSERT_TRUE(new_index.commit(&index_meta).ok());
        ASSERT_TRUE(new_index.on_commited().ok());
    }
    // rebuild mutableindex according to PersistentIndexMetaPB
    {
        PersistentIndex index(kPersistentIndexDir);
        ASSERT_TRUE(index.load(index_meta).ok());
        std::vector<IndexValue> get_values(keys.size());

        ASSERT_TRUE(index.get(keys.size(), key_slices.data(), get_values.data()).ok());
        ASSERT_EQ(keys.size(), get_values.size());
        for (int i = 0; i < values.size(); i++) {
            ASSERT_EQ(values[i], get_values[i]);
        }
    }
    ASSERT_TRUE(fs::remove_all(kPersistentIndexDir).ok());
}

TEST_P(PersistentIndexTest, test_multi_l2_not_tmp_l1) {
    config::l0_max_mem_usage = 1 * 1024 * 1024; // 1MB
    FileSystem* fs = FileSystem::Default();
    const std::string kPersistentIndexDir = "./PersistentIndexTest_test_multi_l2_not_tmp_l1";
    const std::string kIndexFile = "./PersistentIndexTest_test_multi_l2_not_tmp_l1/index.l0.0.0";
    bool created;
    ASSERT_OK(fs->create_dir_if_missing(kPersistentIndexDir, &created));

    using Key = std::string;
    PersistentIndexMetaPB index_meta;
    // total size
    const int N = 100000;
    // upsert size
    const int M = 1000;
    // K means each step size
    const int K = N / M;
    int64_t cur_version = 0;

    {
        ASSIGN_OR_ABORT(auto wfile, FileSystem::Default()->new_writable_file(kIndexFile));
        ASSERT_OK(wfile->close());
    }

    // build index
    EditVersion version(cur_version++, 0);
    index_meta.set_key_size(0);
    index_meta.set_size(0);
    version.to_pb(index_meta.mutable_version());
    MutableIndexMetaPB* l0_meta = index_meta.mutable_l0_meta();
    l0_meta->set_format_version(PERSISTENT_INDEX_VERSION_5);
    IndexSnapshotMetaPB* snapshot_meta = l0_meta->mutable_snapshot();
    version.to_pb(snapshot_meta->mutable_version());

    PersistentIndex index(kPersistentIndexDir);

    {
        // continue upsert key from 0 to N
        vector<Key> keys(M);
        vector<Slice> key_slices(M);
        vector<IndexValue> values(M);

        auto incre_key = [&](int step) {
            for (int i = 0; i < M; i++) {
                keys[i] = "test_varlen_" + std::to_string(i + step * M);
                values[i] = i + step * M;
                key_slices[i] = keys[i];
            }
        };

        // 1. upsert
        for (int i = 0; i < K; i++) {
            incre_key(i);
            std::vector<IndexValue> old_values(M, IndexValue(NullIndexValue));
            ASSERT_OK(index.load(index_meta));
            ASSERT_OK(index.prepare(EditVersion(cur_version++, 0), M));
            ASSERT_OK(index.upsert(M, key_slices.data(), values.data(), old_values.data()));
            ASSERT_OK(index.commit(&index_meta));
            ASSERT_OK(index.on_commited());
        }
    }

    auto verify_fn = [&](PersistentIndex& cur_index) {
        vector<Key> keys(N);
        vector<Slice> key_slices;
        vector<IndexValue> values;
        key_slices.reserve(N);
        for (int i = 0; i < N; i++) {
            keys[i] = "test_varlen_" + std::to_string(i);
            values.emplace_back(i);
            key_slices.emplace_back(keys[i]);
        }

        std::vector<IndexValue> get_values(keys.size());
        ASSERT_TRUE(cur_index.get(keys.size(), key_slices.data(), get_values.data()).ok());
        ASSERT_EQ(keys.size(), get_values.size());
        for (int i = 0; i < values.size(); i++) {
            ASSERT_EQ(values[i], get_values[i]);
        }
    };

    {
        // 2. verify
        verify_fn(index);
    }

    {
        // 3. verify after l2 compaction
        ASSERT_OK(index.TEST_major_compaction(index_meta));
        verify_fn(index);
    }

    {
        // rebuild mutableindex according to PersistentIndexMetaPB
        PersistentIndex index2(kPersistentIndexDir);
        ASSERT_TRUE(index2.load(index_meta).ok());
        verify_fn(index2);
    }

    ASSERT_TRUE(fs::remove_all(kPersistentIndexDir).ok());
}

TEST_P(PersistentIndexTest, test_multi_l2_not_tmp_l1_fixlen) {
    config::l0_max_mem_usage = 1 * 1024 * 1024; // 1MB
    FileSystem* fs = FileSystem::Default();
    const std::string kPersistentIndexDir = "./PersistentIndexTest_test_multi_l2_not_tmp_l1_fixlen";
    const std::string kIndexFile = "./PersistentIndexTest_test_multi_l2_not_tmp_l1_fixlen/index.l0.0.0";
    bool created;
    ASSERT_OK(fs->create_dir_if_missing(kPersistentIndexDir, &created));

    using Key = uint64_t;
    PersistentIndexMetaPB index_meta;
    // total size
    const int N = 100000;
    // upsert size
    const int M = 1000;
    // K means each step size
    const int K = N / M;
    int64_t cur_version = 0;

    {
        ASSIGN_OR_ABORT(auto wfile, FileSystem::Default()->new_writable_file(kIndexFile));
        ASSERT_OK(wfile->close());
    }

    // build index
    EditVersion version(cur_version++, 0);
    index_meta.set_key_size(sizeof(Key));
    index_meta.set_size(0);
    version.to_pb(index_meta.mutable_version());
    MutableIndexMetaPB* l0_meta = index_meta.mutable_l0_meta();
    l0_meta->set_format_version(PERSISTENT_INDEX_VERSION_5);
    IndexSnapshotMetaPB* snapshot_meta = l0_meta->mutable_snapshot();
    version.to_pb(snapshot_meta->mutable_version());

    auto verify_fn = [&](PersistentIndex& cur_index) {
        vector<Key> keys(N);
        vector<Slice> key_slices;
        vector<IndexValue> values;
        key_slices.reserve(N);
        for (int i = 0; i < N; i++) {
            keys[i] = i;
            values.emplace_back(i);
            key_slices.emplace_back((uint8_t*)(&keys[i]), sizeof(Key));
        }

        std::vector<IndexValue> get_values(keys.size());
        ASSERT_TRUE(cur_index.get(keys.size(), key_slices.data(), get_values.data()).ok());
        ASSERT_EQ(keys.size(), get_values.size());
        for (int i = 0; i < values.size(); i++) {
            ASSERT_EQ(values[i], get_values[i]);
        }
    };

    {
        PersistentIndex index(kPersistentIndexDir);
        // continue upsert key from 0 to N
        vector<Key> keys(M);
        vector<Slice> key_slices(M);
        vector<IndexValue> values(M);

        auto incre_key = [&](int step) {
            for (int i = 0; i < M; i++) {
                keys[i] = i + step * M;
                values[i] = i + step * M;
                key_slices[i] = Slice((uint8_t*)(&keys[i]), sizeof(Key));
            }
        };

        // 1. upsert
        for (int i = 0; i < K; i++) {
            incre_key(i);
            std::vector<IndexValue> old_values(M, IndexValue(NullIndexValue));
            ASSERT_OK(index.load(index_meta));
            ASSERT_OK(index.prepare(EditVersion(cur_version++, 0), M));
            ASSERT_OK(index.upsert(M, key_slices.data(), values.data(), old_values.data()));
            ASSERT_OK(index.commit(&index_meta));
            ASSERT_OK(index.on_commited());
        }

        // 2. verify
        verify_fn(index);

        // 3. verify after l2 compaction
        ASSERT_OK(index.TEST_major_compaction(index_meta));
        verify_fn(index);
    }

    {
        // rebuild mutableindex according to PersistentIndexMetaPB
        PersistentIndex index(kPersistentIndexDir);
        ASSERT_TRUE(index.load(index_meta).ok());
        verify_fn(index);
    }

    ASSERT_TRUE(fs::remove_all(kPersistentIndexDir).ok());
}

TEST_P(PersistentIndexTest, test_multi_l2_delete) {
    config::l0_max_mem_usage = 50;
    config::max_tmp_l1_num = 10;
    FileSystem* fs = FileSystem::Default();
    const std::string kPersistentIndexDir = "./PersistentIndexTest_test_multi_l2_delete";
    const std::string kIndexFile = "./PersistentIndexTest_test_multi_l2_delete/index.l0.0.0";
    bool created;
    ASSERT_OK(fs->create_dir_if_missing(kPersistentIndexDir, &created));

    using Key = std::string;
    PersistentIndexMetaPB index_meta;
    const int N = 1000;
    const int DEL_N = 900;
    int64_t cur_version = 0;
    // insert
    vector<Key> keys(N);
    vector<Slice> key_slices;
    vector<IndexValue> values;
    key_slices.reserve(N);
    for (int i = 0; i < N; i++) {
        keys[i] = "test_varlen_" + std::to_string(i);
        values.emplace_back(i);
        key_slices.emplace_back(keys[i]);
    }
    // erase
    vector<Key> erase_keys(DEL_N);
    vector<Slice> erase_key_slices;
    erase_key_slices.reserve(DEL_N);
    for (int i = 0; i < DEL_N; i++) {
        erase_keys[i] = "test_varlen_" + std::to_string(i);
        erase_key_slices.emplace_back(erase_keys[i]);
    }

    {
        ASSIGN_OR_ABORT(auto wfile, FileSystem::Default()->new_writable_file(kIndexFile));
        ASSERT_OK(wfile->close());
    }

    {
        EditVersion version(cur_version++, 0);
        index_meta.set_key_size(0);
        index_meta.set_size(0);
        version.to_pb(index_meta.mutable_version());
        MutableIndexMetaPB* l0_meta = index_meta.mutable_l0_meta();
        l0_meta->set_format_version(PERSISTENT_INDEX_VERSION_5);
        IndexSnapshotMetaPB* snapshot_meta = l0_meta->mutable_snapshot();
        version.to_pb(snapshot_meta->mutable_version());

        PersistentIndex index(kPersistentIndexDir);

        ASSERT_OK(index.load(index_meta));
        ASSERT_OK(index.prepare(EditVersion(cur_version++, 0), N));
        ASSERT_OK(index.insert(N, key_slices.data(), values.data(), false));
        ASSERT_OK(index.commit(&index_meta));
        ASSERT_OK(index.on_commited());

        // generate 3 versions
        for (int i = 0; i < 3; i++) {
            std::vector<IndexValue> old_values(keys.size(), IndexValue(NullIndexValue));
            ASSERT_TRUE(index.prepare(EditVersion(cur_version++, 0), keys.size()).ok());
            ASSERT_TRUE(index.upsert(keys.size(), key_slices.data(), values.data(), old_values.data()).ok());
            ASSERT_TRUE(index.commit(&index_meta).ok());
            ASSERT_TRUE(index.on_commited().ok());
        }

        vector<IndexValue> erase_old_values(erase_keys.size());
        ASSERT_TRUE(index.prepare(EditVersion(cur_version++, 0), erase_keys.size()).ok());
        // not trigger l0 advance flush
        config::l0_max_mem_usage = 100 * 1024 * 1024; // 100MB
        ASSERT_TRUE(index.erase(erase_keys.size(), erase_key_slices.data(), erase_old_values.data()).ok());
        // update PersistentMetaPB in memory
        // trigger l0 flush
        config::l0_max_mem_usage = 1024;
        ASSERT_TRUE(index.commit(&index_meta).ok());
        ASSERT_TRUE(index.on_commited().ok());

        std::vector<IndexValue> get_values(keys.size());
        ASSERT_TRUE(index.get(keys.size(), key_slices.data(), get_values.data()).ok());
        ASSERT_EQ(keys.size(), get_values.size());
        for (int i = 0; i < DEL_N; i++) {
            ASSERT_EQ(NullIndexValue, get_values[i].get_value());
        }
        for (int i = DEL_N; i < values.size(); i++) {
            ASSERT_EQ(values[i], get_values[i]);
        }
    }

    {
        // rebuild mutableindex according PersistentIndexMetaPB
        PersistentIndex new_index(kPersistentIndexDir);
        ASSERT_TRUE(new_index.load(index_meta).ok());

        std::vector<IndexValue> get_values(keys.size());
        ASSERT_TRUE(new_index.get(keys.size(), key_slices.data(), get_values.data()).ok());
        ASSERT_EQ(keys.size(), get_values.size());
        for (int i = 0; i < DEL_N; i++) {
            ASSERT_EQ(NullIndexValue, get_values[i].get_value());
        }
        for (int i = DEL_N; i < values.size(); i++) {
            ASSERT_EQ(values[i], get_values[i]);
        }
    }
    ASSERT_TRUE(fs::remove_all(kPersistentIndexDir).ok());
}

TEST_P(PersistentIndexTest, test_l2_versions) {
    EditVersionWithMerge m1(INT64_MAX, INT64_MAX, true);
    EditVersionWithMerge m2(INT64_MAX, INT64_MAX, false);
    EditVersionWithMerge m3(10, 0, true);
    EditVersionWithMerge m4(10, 0, false);
    EditVersionWithMerge m5(11, 0, true);
    EditVersionWithMerge m6(11, 0, false);
    EditVersionWithMerge m7(11, 1, true);
    EditVersionWithMerge m8(11, 1, false);
    EditVersionWithMerge m9(11, 2, true);
    EditVersionWithMerge m10(11, 2, false);
    ASSERT_TRUE(m2 < m1);
    ASSERT_FALSE(m1 < m2);
    ASSERT_TRUE(m3 < m2);
    ASSERT_FALSE(m2 < m3);
    ASSERT_TRUE(m4 < m3);
    ASSERT_FALSE(m3 < m4);
    ASSERT_TRUE(m3 < m6);
    ASSERT_FALSE(m6 < m3);
    ASSERT_TRUE(m6 < m5);
    ASSERT_FALSE(m5 < m6);
    ASSERT_TRUE(m5 < m7);
    ASSERT_TRUE(m8 < m9);
    ASSERT_TRUE(m10 < m9);
}

TEST_P(PersistentIndexTest, test_index_keep_delete) {
    config::l0_max_mem_usage = 1024;
    config::enable_pindex_minor_compaction = false;
    FileSystem* fs = FileSystem::Default();
    const std::string kPersistentIndexDir = "./PersistentIndexTest_test_index_keep_delete";
    const std::string kIndexFile = "./PersistentIndexTest_test_index_keep_delete/index.l0.0.0";
    bool created;
    ASSERT_OK(fs->create_dir_if_missing(kPersistentIndexDir, &created));

    using Key = std::string;
    PersistentIndexMetaPB index_meta;
    const int N = 10000;
    const int DEL_N = 90000;
    int64_t cur_version = 0;

    // insert
    vector<Key> keys(N);
    vector<Slice> key_slices;
    vector<IndexValue> values;
    key_slices.reserve(N);
    for (int i = 0; i < N; i++) {
        keys[i] = "test_varlen_" + std::to_string(i);
        values.emplace_back(i);
        key_slices.emplace_back(keys[i]);
    }
    // erase
    vector<Key> erase_keys(DEL_N);
    vector<Slice> erase_key_slices;
    erase_key_slices.reserve(DEL_N);
    for (int i = 0; i < DEL_N; i++) {
        erase_keys[i] = "test_varlen_" + std::to_string(i);
        erase_key_slices.emplace_back(erase_keys[i]);
    }

    {
        ASSIGN_OR_ABORT(auto wfile, FileSystem::Default()->new_writable_file(kIndexFile));
        ASSERT_OK(wfile->close());
    }

    {
        EditVersion version(cur_version++, 0);
        index_meta.set_key_size(0);
        index_meta.set_size(0);
        version.to_pb(index_meta.mutable_version());
        MutableIndexMetaPB* l0_meta = index_meta.mutable_l0_meta();
        l0_meta->set_format_version(PERSISTENT_INDEX_VERSION_5);
        IndexSnapshotMetaPB* snapshot_meta = l0_meta->mutable_snapshot();
        version.to_pb(snapshot_meta->mutable_version());

        PersistentIndex index(kPersistentIndexDir);

        ASSERT_OK(index.load(index_meta));
        ASSERT_OK(index.prepare(EditVersion(cur_version++, 0), N));
        // erase non-exist keys
        // flush advance
        vector<IndexValue> erase_old_values(erase_keys.size());
        ASSERT_TRUE(index.erase(erase_keys.size(), erase_key_slices.data(), erase_old_values.data()).ok());
        ASSERT_TRUE(index.commit(&index_meta).ok());
        ASSERT_TRUE(index.on_commited().ok());
        ASSERT_EQ(0, index.kv_num_in_immutable_index());
        ASSERT_EQ(0, index.kv_stat_in_estimate_stats().first);
        ASSERT_EQ(0, index.kv_stat_in_estimate_stats().second);

        ASSERT_OK(index.prepare(EditVersion(cur_version++, 0), N));
        // erase non-exist keys
        // flush advance
        ASSERT_TRUE(index.erase(erase_keys.size(), erase_key_slices.data(), erase_old_values.data()).ok());
        // not trigger flush advance
        config::l0_max_mem_usage = 100 * 1024 * 1024; // 100MB
        std::vector<IndexValue> old_values(keys.size(), IndexValue(NullIndexValue));
        ASSERT_TRUE(index.upsert(keys.size(), key_slices.data(), values.data(), old_values.data()).ok());
        ASSERT_TRUE(index.commit(&index_meta).ok());
        ASSERT_TRUE(index.on_commited().ok());
        ASSERT_EQ(N, index.kv_num_in_immutable_index());
        ASSERT_EQ(N, index.kv_stat_in_estimate_stats().second);
        ASSERT_EQ(index.usage(), index.kv_stat_in_estimate_stats().first);

        std::vector<IndexValue> old_values2(keys.size(), IndexValue(NullIndexValue));
        ASSERT_OK(index.prepare(EditVersion(cur_version++, 0), N));
        // flush advance
        config::l0_max_mem_usage = 1024;
        ASSERT_TRUE(index.upsert(keys.size(), key_slices.data(), values.data(), old_values2.data()).ok());
        ASSERT_TRUE(index.commit(&index_meta).ok());
        ASSERT_TRUE(index.on_commited().ok());
        ASSERT_EQ(N, index.kv_num_in_immutable_index());
        ASSERT_EQ(N, index.kv_stat_in_estimate_stats().second);
        ASSERT_EQ(index.usage(), index.kv_stat_in_estimate_stats().first);

        vector<IndexValue> erase_old_values2(erase_keys.size());
        ASSERT_OK(index.prepare(EditVersion(cur_version++, 0), N));
        ASSERT_TRUE(index.erase(erase_keys.size(), erase_key_slices.data(), erase_old_values2.data()).ok());
        ASSERT_TRUE(index.commit(&index_meta).ok());
        ASSERT_TRUE(index.on_commited().ok());
        ASSERT_EQ(0, index.kv_num_in_immutable_index());
        ASSERT_EQ(0, index.kv_stat_in_estimate_stats().first);
        ASSERT_EQ(0, index.kv_stat_in_estimate_stats().second);

        index.clear_kv_stat();
        ASSERT_FALSE(index.upsert(keys.size(), key_slices.data(), values.data(), old_values.data()).ok());
    }
    ASSERT_TRUE(fs::remove_all(kPersistentIndexDir).ok());
}

TEST_P(PersistentIndexTest, test_l0_append_load_small_data) {
    FileSystem* fs = FileSystem::Default();
    const std::string kPersistentIndexDir = "./PersistentIndexTest_test_l0_append_load_small_data";
    const std::string kIndexFile = "./PersistentIndexTest_test_l0_append_load_small_data/index.l0.0.0";
    bool created;
    ASSERT_OK(fs->create_dir_if_missing(kPersistentIndexDir, &created));

    using Key = std::string;
    PersistentIndexMetaPB index_meta;
    const int N = 10;
    const int DEL_N = 6;
    int64_t cur_version = 0;
    // insert
    vector<Key> keys(N);
    vector<Slice> key_slices;
    vector<IndexValue> values;
    key_slices.reserve(N);
    for (int i = 0; i < N; i++) {
        keys[i] = "test_varlen_" + std::to_string(i);
        values.emplace_back(i);
        key_slices.emplace_back(keys[i]);
    }
    // erase
    vector<Key> erase_keys(DEL_N);
    vector<Slice> erase_key_slices;
    erase_key_slices.reserve(DEL_N);
    for (int i = 0; i < DEL_N; i++) {
        erase_keys[i] = "test_varlen_" + std::to_string(i);
        erase_key_slices.emplace_back(erase_keys[i]);
    }

    {
        ASSIGN_OR_ABORT(auto wfile, FileSystem::Default()->new_writable_file(kIndexFile));
        ASSERT_OK(wfile->close());
    }

    {
        EditVersion version(cur_version++, 0);
        index_meta.set_key_size(0);
        index_meta.set_size(0);
        version.to_pb(index_meta.mutable_version());
        MutableIndexMetaPB* l0_meta = index_meta.mutable_l0_meta();
        l0_meta->set_format_version(PERSISTENT_INDEX_VERSION_5);
        IndexSnapshotMetaPB* snapshot_meta = l0_meta->mutable_snapshot();
        version.to_pb(snapshot_meta->mutable_version());

        PersistentIndex index(kPersistentIndexDir);

        // insert
        ASSERT_OK(index.load(index_meta));
        ASSERT_OK(index.prepare(EditVersion(cur_version++, 0), N));
        ASSERT_OK(index.insert(N, key_slices.data(), values.data(), false));
        ASSERT_OK(index.commit(&index_meta));
        ASSERT_OK(index.on_commited());

        // delete
        vector<IndexValue> erase_old_values(erase_keys.size());
        ASSERT_TRUE(index.prepare(EditVersion(cur_version++, 0), erase_keys.size()).ok());
        ASSERT_TRUE(index.erase(erase_keys.size(), erase_key_slices.data(), erase_old_values.data()).ok());
        ASSERT_TRUE(index.commit(&index_meta).ok());
        ASSERT_TRUE(index.on_commited().ok());

        std::vector<IndexValue> get_values(keys.size());
        ASSERT_TRUE(index.get(keys.size(), key_slices.data(), get_values.data()).ok());
        ASSERT_EQ(keys.size(), get_values.size());
        for (int i = 0; i < DEL_N; i++) {
            ASSERT_EQ(NullIndexValue, get_values[i].get_value());
        }
        for (int i = DEL_N; i < values.size(); i++) {
            ASSERT_EQ(values[i], get_values[i]);
        }
    }

    {
        // rebuild mutableindex according PersistentIndexMetaPB
        PersistentIndex new_index(kPersistentIndexDir);
        ASSERT_TRUE(new_index.load(index_meta).ok());

        std::vector<IndexValue> get_values(keys.size());
        ASSERT_TRUE(new_index.get(keys.size(), key_slices.data(), get_values.data()).ok());
        ASSERT_EQ(keys.size(), get_values.size());
        for (int i = 0; i < DEL_N; i++) {
            ASSERT_EQ(NullIndexValue, get_values[i].get_value());
        }
        for (int i = DEL_N; i < values.size(); i++) {
            ASSERT_EQ(values[i], get_values[i]);
        }
    }
    {
        // try to break up checksum
        index_meta.mutable_l0_meta()->mutable_snapshot()->set_checksum(111);
        PersistentIndex new_index(kPersistentIndexDir);
        ASSERT_FALSE(new_index.load(index_meta).ok());
    }
    ASSERT_TRUE(fs::remove_all(kPersistentIndexDir).ok());
}

TEST_P(PersistentIndexTest, test_keep_del_in_minor_compact) {
    int64_t old_config = config::l0_max_mem_usage;
    config::l0_max_mem_usage = 100;
    FileSystem* fs = FileSystem::Default();
    const std::string kPersistentIndexDir = "./PersistentIndexTest_test_test_keep_del_in_minor_compact";
    const std::string kIndexFile = "./PersistentIndexTest_test_test_keep_del_in_minor_compact/index.l0.0.0";
    bool created;
    ASSERT_OK(fs->create_dir_if_missing(kPersistentIndexDir, &created));

    using Key = std::string;
    PersistentIndexMetaPB index_meta;
    const int N = 1000;
    int64_t cur_version = 0;
    // insert
    vector<Key> keys(N);
    vector<Slice> key_slices;
    vector<IndexValue> values;
    key_slices.reserve(N);
    for (int i = 0; i < N; i++) {
        keys[i] = "test_varlen_" + std::to_string(i);
        values.emplace_back(i);
        key_slices.emplace_back(keys[i]);
    }
    // erase
    vector<vector<Key>> erase_keys(10);
    vector<vector<Slice>> erase_key_slices(10);
    erase_key_slices.reserve(N);
    for (int i = 0; i < 10; i++) {
        erase_keys[i].resize(N / 10);
        for (int j = 0; j < N / 10; j++) {
            erase_keys[i][j] = "test_varlen_" + std::to_string(i * (N / 10) + j);
            erase_key_slices[i].emplace_back(erase_keys[i][j]);
        }
    }

    {
        ASSIGN_OR_ABORT(auto wfile, FileSystem::Default()->new_writable_file(kIndexFile));
        ASSERT_OK(wfile->close());
    }

    {
        EditVersion version(cur_version++, 0);
        index_meta.set_key_size(0);
        index_meta.set_size(0);
        version.to_pb(index_meta.mutable_version());
        MutableIndexMetaPB* l0_meta = index_meta.mutable_l0_meta();
        l0_meta->set_format_version(PERSISTENT_INDEX_VERSION_5);
        IndexSnapshotMetaPB* snapshot_meta = l0_meta->mutable_snapshot();
        version.to_pb(snapshot_meta->mutable_version());

        PersistentIndex index(kPersistentIndexDir);

        // insert
        ASSERT_OK(index.load(index_meta));
        ASSERT_OK(index.prepare(EditVersion(cur_version++, 0), N));
        ASSERT_OK(index.insert(N, key_slices.data(), values.data(), false));
        ASSERT_OK(index.commit(&index_meta));
        ASSERT_OK(index.on_commited());

        // delete
        vector<IndexValue> erase_old_values(N / 10);
        ASSERT_TRUE(index.prepare(EditVersion(cur_version++, 0), N).ok());
        for (int i = 0; i < 10; i++) {
            ASSERT_TRUE(index.erase(N / 10, erase_key_slices[i].data(), erase_old_values.data()).ok());
        }
        ASSERT_TRUE(index.commit(&index_meta).ok());
        ASSERT_TRUE(index.on_commited().ok());

        std::vector<IndexValue> get_values(keys.size());
        ASSERT_TRUE(index.get(keys.size(), key_slices.data(), get_values.data()).ok());
        ASSERT_EQ(keys.size(), get_values.size());
        for (int i = 0; i < N; i++) {
            ASSERT_EQ(NullIndexValue, get_values[i].get_value());
        }
    }
    config::l0_max_mem_usage = old_config;
    ASSERT_TRUE(fs::remove_all(kPersistentIndexDir).ok());
}

TEST_P(PersistentIndexTest, test_keep_del_in_minor_compact2) {
    int64_t old_config = config::l0_max_mem_usage;
    config::l0_max_mem_usage = 100;
    FileSystem* fs = FileSystem::Default();
    const std::string kPersistentIndexDir = "./PersistentIndexTest_test_test_keep_del_in_minor_compact2";
    const std::string kIndexFile = "./PersistentIndexTest_test_test_keep_del_in_minor_compact2/index.l0.0.0";
    bool created;
    ASSERT_OK(fs->create_dir_if_missing(kPersistentIndexDir, &created));

    using Key = std::string;
    PersistentIndexMetaPB index_meta;
    const int N = 1000;
    int64_t cur_version = 0;
    // insert
    vector<Key> keys(N);
    vector<Slice> key_slices;
    vector<IndexValue> values;
    key_slices.reserve(N);
    for (int i = 0; i < N; i++) {
        keys[i] = "test_varlen_" + std::to_string(i);
        values.emplace_back(i);
        key_slices.emplace_back(keys[i]);
    }
    // erase
    vector<vector<Key>> erase_keys(11);
    vector<vector<Slice>> erase_key_slices(11);
    erase_key_slices.reserve(N);
    for (int i = 0; i < 10; i++) {
        erase_keys[i].resize(N / 10);
        for (int j = 0; j < N / 10; j++) {
            erase_keys[i][j] = "test_varlen_" + std::to_string(i * (N / 10) + j);
            erase_key_slices[i].emplace_back(erase_keys[i][j]);
        }
    }
    // append no exist delete keys
    erase_keys[10].resize(N / 10);
    for (int j = 0; j < N / 10; j++) {
        erase_keys[10][j] = "test_varlen_" + std::to_string(N + j);
        erase_key_slices[10].emplace_back(erase_keys[10][j]);
    }

    {
        ASSIGN_OR_ABORT(auto wfile, FileSystem::Default()->new_writable_file(kIndexFile));
        ASSERT_OK(wfile->close());
    }

    {
        EditVersion version(cur_version++, 0);
        index_meta.set_key_size(0);
        index_meta.set_size(0);
        version.to_pb(index_meta.mutable_version());
        MutableIndexMetaPB* l0_meta = index_meta.mutable_l0_meta();
        l0_meta->set_format_version(PERSISTENT_INDEX_VERSION_5);
        IndexSnapshotMetaPB* snapshot_meta = l0_meta->mutable_snapshot();
        version.to_pb(snapshot_meta->mutable_version());

        PersistentIndex index(kPersistentIndexDir);

        // insert
        ASSERT_OK(index.load(index_meta));
        ASSERT_OK(index.prepare(EditVersion(cur_version++, 0), N));
        ASSERT_OK(index.insert(N, key_slices.data(), values.data(), false));
        ASSERT_OK(index.commit(&index_meta));
        ASSERT_OK(index.on_commited());

        // delete
        vector<IndexValue> erase_old_values(N / 10);
        ASSERT_TRUE(index.prepare(EditVersion(cur_version++, 0), N + N / 10).ok());
        for (int i = 0; i < 11; i++) {
            ASSERT_TRUE(index.erase(N / 10, erase_key_slices[i].data(), erase_old_values.data()).ok());
        }
        ASSERT_TRUE(index.commit(&index_meta).ok());
        ASSERT_TRUE(index.on_commited().ok());

        std::vector<IndexValue> get_values(keys.size());
        ASSERT_TRUE(index.get(keys.size(), key_slices.data(), get_values.data()).ok());
        ASSERT_EQ(keys.size(), get_values.size());
        for (int i = 0; i < N; i++) {
            ASSERT_EQ(NullIndexValue, get_values[i].get_value());
        }
    }
    config::l0_max_mem_usage = old_config;
    ASSERT_TRUE(fs::remove_all(kPersistentIndexDir).ok());
}

TEST_P(PersistentIndexTest, test_snapshot_with_minor_compact) {
    int64_t old_config = config::l0_max_mem_usage;
    config::l0_max_mem_usage = 10000;
    FileSystem* fs = FileSystem::Default();
    const std::string kPersistentIndexDir = "./PersistentIndexTest_test_snapshot_with_minor_compact";
    const std::string kIndexFile = "./PersistentIndexTest_test_snapshot_with_minor_compact/index.l0.0.0";
    bool created;
    ASSERT_OK(fs->create_dir_if_missing(kPersistentIndexDir, &created));

    using Key = std::string;
    PersistentIndexMetaPB index_meta;
    const int N = 1000;
    int64_t cur_version = 0;
    // insert
    vector<Key> keys(N);
    vector<Slice> key_slices;
    vector<IndexValue> values;
    key_slices.reserve(N);
    for (int i = 0; i < N; i++) {
        keys[i] = "test_varlen_" + std::to_string(i);
        values.emplace_back(i);
        key_slices.emplace_back(keys[i]);
    }
    // erase
    vector<vector<Key>> erase_keys(11);
    vector<vector<Slice>> erase_key_slices(11);
    erase_key_slices.reserve(N);
    for (int i = 0; i < 10; i++) {
        erase_keys[i].resize(N / 10);
        for (int j = 0; j < N / 10; j++) {
            erase_keys[i][j] = "test_varlen_" + std::to_string(i * (N / 10) + j);
            erase_key_slices[i].emplace_back(erase_keys[i][j]);
        }
    }
    // extra keys to insert
    // insert
    vector<Key> extra_keys(2);
    vector<Slice> extra_key_slices;
    vector<IndexValue> extra_values;
    for (int i = 0; i < 2; i++) {
        extra_keys[i] = "test_varlen_" + std::to_string(N + i);
        extra_values.emplace_back(N + i);
        extra_key_slices.emplace_back(extra_keys[i]);
    }

    {
        ASSIGN_OR_ABORT(auto wfile, FileSystem::Default()->new_writable_file(kIndexFile));
        ASSERT_OK(wfile->close());
    }

    {
        EditVersion version(cur_version++, 0);
        index_meta.set_key_size(0);
        index_meta.set_size(0);
        version.to_pb(index_meta.mutable_version());
        MutableIndexMetaPB* l0_meta = index_meta.mutable_l0_meta();
        l0_meta->set_format_version(PERSISTENT_INDEX_VERSION_5);
        IndexSnapshotMetaPB* snapshot_meta = l0_meta->mutable_snapshot();
        version.to_pb(snapshot_meta->mutable_version());

        PersistentIndex index(kPersistentIndexDir);

        // insert
        ASSERT_OK(index.load(index_meta));
        ASSERT_OK(index.prepare(EditVersion(cur_version++, 0), N));
        ASSERT_OK(index.insert(N, key_slices.data(), values.data(), false));
        // insert extra keys, so we can trigger dump snapshot later
        ASSERT_OK(index.insert(2, extra_key_slices.data(), extra_values.data(), false));
        ASSERT_OK(index.commit(&index_meta));
        ASSERT_OK(index.on_commited());

        // delete
        vector<IndexValue> erase_old_values(N / 10);
        ASSERT_OK(index.prepare(EditVersion(cur_version++, 0), N));
        for (int i = 0; i < 10; i++) {
            ASSERT_OK(index.erase(N / 10, erase_key_slices[i].data(), erase_old_values.data()));
        }
        ASSERT_OK(index.commit(&index_meta));
        ASSERT_OK(index.on_commited());

        std::vector<IndexValue> get_values(keys.size());
        ASSERT_OK(index.get(keys.size(), key_slices.data(), get_values.data()));
        ASSERT_EQ(keys.size(), get_values.size());
        for (int i = 0; i < N; i++) {
            ASSERT_EQ(NullIndexValue, get_values[i].get_value());
        }
        // check extra keys
        std::vector<IndexValue> get_extra_values(2);
        ASSERT_OK(index.get(extra_keys.size(), extra_key_slices.data(), get_extra_values.data()));
        ASSERT_EQ(2, get_extra_values.size());
        for (int i = 0; i < 2; i++) {
            ASSERT_EQ(N + i, get_extra_values[i].get_value());
        }
    }
    config::l0_max_mem_usage = old_config;
    ASSERT_TRUE(fs::remove_all(kPersistentIndexDir).ok());
}

TEST_P(PersistentIndexTest, pindex_compaction_disk_limit) {
    TabletSharedPtr tablet = create_tablet(rand(), rand());
    TabletSharedPtr tablet2 = create_tablet(rand(), rand());
    TabletSharedPtr tablet3 = create_tablet(rand(), rand());
    config::pindex_major_compaction_limit_per_disk = 1;
    PersistentIndexCompactionManager mgr;
    ASSERT_FALSE(mgr.disk_limit(tablet->data_dir()));
    mgr.mark_running(tablet->tablet_id(), tablet->data_dir());
    ASSERT_TRUE(mgr.is_running(tablet->tablet_id()));
    ASSERT_FALSE(mgr.is_running(tablet2->tablet_id()));
    ASSERT_FALSE(mgr.is_running(tablet3->tablet_id()));
    ASSERT_TRUE(mgr.disk_limit(tablet->data_dir()));
    ASSERT_TRUE(mgr.disk_limit(tablet2->data_dir()));
    ASSERT_TRUE(mgr.disk_limit(tablet3->data_dir()));
    config::pindex_major_compaction_limit_per_disk = 2;
    ASSERT_FALSE(mgr.disk_limit(tablet2->data_dir()));
    mgr.mark_running(tablet2->tablet_id(), tablet2->data_dir());
    ASSERT_TRUE(mgr.is_running(tablet->tablet_id()));
    ASSERT_TRUE(mgr.is_running(tablet2->tablet_id()));
    ASSERT_FALSE(mgr.is_running(tablet3->tablet_id()));
    ASSERT_TRUE(mgr.disk_limit(tablet3->data_dir()));

    mgr.unmark_running(tablet->tablet_id(), tablet->data_dir());
    ASSERT_FALSE(mgr.is_running(tablet->tablet_id()));
    ASSERT_TRUE(mgr.is_running(tablet2->tablet_id()));
    ASSERT_FALSE(mgr.is_running(tablet3->tablet_id()));
    ASSERT_FALSE(mgr.disk_limit(tablet3->data_dir()));
}

TEST_P(PersistentIndexTest, pindex_compaction_schedule) {
    config::pindex_major_compaction_schedule_interval_seconds = 0;
    TabletSharedPtr tablet = create_tablet(rand(), rand());
    ASSERT_OK(tablet->init());
    TabletSharedPtr tablet2 = create_tablet(rand(), rand());
    ASSERT_OK(tablet2->init());
    TabletSharedPtr tablet3 = create_tablet(rand(), rand());
    ASSERT_OK(tablet3->init());
    PersistentIndexCompactionManager mgr;
    ASSERT_OK(mgr.init());
    mgr.schedule([&]() {
        std::vector<TabletAndScore> ret;
        ret.emplace_back(tablet->tablet_id(), 1.0);
        ret.emplace_back(tablet2->tablet_id(), 2.0);
        ret.emplace_back(tablet3->tablet_id(), 3.0);
        return ret;
    });
}

TEST_P(PersistentIndexTest, pindex_compaction_schedule_with_migration) {
    config::pindex_major_compaction_schedule_interval_seconds = 0;
    TabletSharedPtr tablet = create_tablet(rand(), rand());
    ASSERT_OK(tablet->init());
    tablet->set_is_migrating(true);
    PersistentIndexCompactionManager mgr;
    ASSERT_OK(mgr.init());
    mgr.schedule([&]() {
        std::vector<TabletAndScore> ret;
        ret.emplace_back(tablet->tablet_id(), 1.0);
        return ret;
    });
    sleep(2);
    ASSERT_FALSE(mgr.is_running(tablet->tablet_id()));
}

TEST_P(PersistentIndexTest, pindex_compaction_stop_is_idempotent) {
    PersistentIndexCompactionManager mgr;
    ASSERT_OK(mgr.init());
    mgr.stop();
    // stop() should be safe to call multiple times.
    mgr.stop();
}

TEST_P(PersistentIndexTest, test_multi_l2_not_tmp_l1_update) {
    int64_t old_config = config::max_allow_pindex_l2_num;
    config::max_allow_pindex_l2_num = 100;
    config::l0_max_mem_usage = 100 * 1024; // 100KB
    FileSystem* fs = FileSystem::Default();
    const std::string kPersistentIndexDir = "./PersistentIndexTest_test_multi_l2_not_tmp_l1_update";
    const std::string kIndexFile = "./PersistentIndexTest_test_multi_l2_not_tmp_l1_update/index.l0.0.0";
    bool created;
    ASSERT_OK(fs->create_dir_if_missing(kPersistentIndexDir, &created));

    using Key = std::string;
    PersistentIndexMetaPB index_meta;
    // total size
    const int N = 100000;
    // upsert size
    const int M = 1000;
    // K means each step size
    const int K = N / M;
    int64_t cur_version = 0;

    {
        ASSIGN_OR_ABORT(auto wfile, FileSystem::Default()->new_writable_file(kIndexFile));
        ASSERT_OK(wfile->close());
    }

    // build index
    EditVersion version(cur_version++, 0);
    index_meta.set_key_size(0);
    index_meta.set_size(0);
    version.to_pb(index_meta.mutable_version());
    MutableIndexMetaPB* l0_meta = index_meta.mutable_l0_meta();
    l0_meta->set_format_version(PERSISTENT_INDEX_VERSION_5);
    IndexSnapshotMetaPB* snapshot_meta = l0_meta->mutable_snapshot();
    version.to_pb(snapshot_meta->mutable_version());

    PersistentIndex index(kPersistentIndexDir);

    {
        // continue upsert key from 0 to N
        vector<Key> keys(M);
        vector<Slice> key_slices(M);
        vector<IndexValue> values(M);

        auto incre_key = [&](int step) {
            for (int i = 0; i < M; i++) {
                keys[i] = "test_varlen_" + std::to_string(i + step * M);
                values[i] = i + step * M;
                key_slices[i] = keys[i];
            }
        };

        auto update_key = [&](int step) {
            for (int i = 0; i < M; i++) {
                keys[i] = "test_varlen_" + std::to_string(i + step * M);
                values[i] = i + step * M + ((i % 2 == 0) ? 111 : 222);
                key_slices[i] = keys[i];
            }
        };

        // 1. upsert
        for (int i = 0; i < K; i++) {
            incre_key(i);
            std::vector<IndexValue> old_values(M, IndexValue(NullIndexValue));
            ASSERT_OK(index.load(index_meta));
            ASSERT_OK(index.prepare(EditVersion(cur_version++, 0), M));
            ASSERT_OK(index.upsert(M, key_slices.data(), values.data(), old_values.data()));
            ASSERT_OK(index.commit(&index_meta));
            ASSERT_OK(index.on_commited());
        }

        // 2. update half key
        for (int i = 0; i < K - 2; i++) {
            update_key(i);
            std::vector<IndexValue> old_values(M, IndexValue(NullIndexValue));
            ASSERT_OK(index.load(index_meta));
            ASSERT_OK(index.prepare(EditVersion(cur_version++, 0), M));
            ASSERT_OK(index.upsert(M, key_slices.data(), values.data(), old_values.data()));
            ASSERT_OK(index.commit(&index_meta));
            ASSERT_OK(index.on_commited());
        }
    }

    auto verify_fn = [&](PersistentIndex& cur_index) {
        vector<Key> keys(N);
        vector<Slice> key_slices;
        vector<IndexValue> values;
        key_slices.reserve(N);
        for (int i = 0; i < N; i++) {
            keys[i] = "test_varlen_" + std::to_string(i);
            if (i < N - M * 2) {
                values.emplace_back(i + ((i % 2 == 0) ? 111 : 222));
            } else {
                values.emplace_back(i);
            }
            key_slices.emplace_back(keys[i]);
        }

        std::vector<IndexValue> get_values(keys.size());
        ASSERT_TRUE(cur_index.get(keys.size(), key_slices.data(), get_values.data()).ok());
        ASSERT_EQ(keys.size(), get_values.size());
        for (int i = 0; i < values.size(); i++) {
            ASSERT_EQ(values[i], get_values[i]);
        }
    };

    {
        // 2. verify
        verify_fn(index);
    }

    {
        // 3. verify after l2 compaction
        ASSERT_OK(index.TEST_major_compaction(index_meta));
        verify_fn(index);
    }

    {
        // rebuild mutableindex according to PersistentIndexMetaPB
        PersistentIndex index2(kPersistentIndexDir);
        ASSERT_TRUE(index2.load(index_meta).ok());
        verify_fn(index2);
    }

    ASSERT_TRUE(fs::remove_all(kPersistentIndexDir).ok());
    config::max_allow_pindex_l2_num = old_config;
}

TEST_P(PersistentIndexTest, pindex_major_compact_meta) {
    // (1.0), (1.1), (3.0), (4.1), (5.0)
    // merge (1.0), (1.1), (3.0) into (3.0)
    std::vector<EditVersion> current_l2_versions;
    std::vector<bool> current_l2_version_merged;
    current_l2_versions.emplace_back(1, 0);
    current_l2_versions.emplace_back(1, 1);
    current_l2_versions.emplace_back(3, 0);
    current_l2_versions.emplace_back(4, 1);
    current_l2_versions.emplace_back(5, 0);
    current_l2_version_merged.emplace_back(false);
    current_l2_version_merged.emplace_back(false);
    current_l2_version_merged.emplace_back(false);
    current_l2_version_merged.emplace_back(false);
    current_l2_version_merged.emplace_back(false);

    PersistentIndexMetaPB index_meta;
    for (const auto& ver : current_l2_versions) {
        ver.to_pb(index_meta.add_l2_versions());
    }
    for (const bool merge : current_l2_version_merged) {
        index_meta.add_l2_version_merged(merge);
    }

    std::vector<EditVersion> input_l2_versions;
    input_l2_versions.emplace_back(1, 0);
    input_l2_versions.emplace_back(1, 1);
    input_l2_versions.emplace_back(3, 0);
    ASSERT_TRUE(PersistentIndex::modify_l2_versions(input_l2_versions, input_l2_versions.back(), index_meta).ok());

    // check result
    ASSERT_EQ(index_meta.l2_versions_size(), index_meta.l2_version_merged_size());
    ASSERT_EQ(index_meta.l2_versions_size(), 3);
    for (int i = 0; i < index_meta.l2_versions_size(); i++) {
        EditVersion a(index_meta.l2_versions(i));
        ASSERT_TRUE(a == current_l2_versions[i + 2]);
        if (i == 0) {
            ASSERT_TRUE(index_meta.l2_version_merged(i));
        } else {
            ASSERT_FALSE(index_meta.l2_version_merged(i));
        }
    }

    // rebuild index
    index_meta.clear_l2_versions();
    index_meta.clear_l2_version_merged();
    ASSERT_FALSE(PersistentIndex::modify_l2_versions(input_l2_versions, input_l2_versions.back(), index_meta).ok());
}

INSTANTIATE_TEST_SUITE_P(PersistentIndexTest, PersistentIndexTest,
                         ::testing::Values(PersistentIndexTestParam{true, false},
                                           PersistentIndexTestParam{false, true}));

namespace {

#ifndef NDEBUG
class ScopedDeathTestStyle {
public:
    ScopedDeathTestStyle() : _previous(::testing::FLAGS_gtest_death_test_style) {
        ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    }
    ~ScopedDeathTestStyle() { ::testing::FLAGS_gtest_death_test_style = _previous; }

private:
    std::string _previous;
};
#endif

class MergeShardKVArena {
public:
    KVRef add(std::string_view key, uint64_t val, uint64_t hash) {
        std::vector<uint8_t> buf(key.size() + kIndexValueSize);
        if (!key.empty()) {
            memcpy(buf.data(), key.data(), key.size());
        }
        UNALIGNED_STORE64(buf.data() + key.size(), val);
        _entries.emplace_back(std::move(buf));
        const auto& stored = _entries.back();
        return KVRef(stored.data(), hash, static_cast<uint16_t>(stored.size()));
    }

    KVRef add(std::string_view key, uint64_t val) { return add(key, val, key_index_hash(key.data(), key.size())); }

private:
    std::deque<std::vector<uint8_t>> _entries;
};

std::string make_fixed_key16(uint64_t id) {
    std::string key(16, '\0');
    UNALIGNED_STORE64(key.data(), id);
    UNALIGNED_STORE64(key.data() + 8, id ^ 0x9e3779b97f4a7c15ULL);
    return key;
}

std::string kv_key(const KVRef& kv, size_t key_size) {
    size_t len = key_size > 0 ? key_size : (kv.size - kIndexValueSize);
    return std::string(reinterpret_cast<const char*>(kv.kv_pos), len);
}

uint64_t kv_val(const KVRef& kv, size_t key_size) {
    size_t len = key_size > 0 ? key_size : (kv.size - kIndexValueSize);
    return UNALIGNED_LOAD64(kv.kv_pos + len);
}

} // namespace

TEST(PersistentIndexMergeShardKvsTest, FixedLenUpsertDeleteAndReinsert) {
    constexpr size_t kKeySize = 16;
    MergeShardKVArena arena;

    const std::string k_tombstone_l1_0 = make_fixed_key16(1);
    const std::string k_multi_upsert = make_fixed_key16(2);
    const std::string k_deleted_only = make_fixed_key16(3);
    const std::string k_deleted_then_reinsert = make_fixed_key16(4);
    const std::string k_collide_a = make_fixed_key16(5);
    const std::string k_collide_b = make_fixed_key16(6);
    constexpr uint64_t kSharedHash = 0xdeadbeefcafebabeULL;

    std::vector<std::vector<KVRef>> l1_kvs(2);
    std::vector<KVRef> l0_kvs;

    // l1_kvs[0]: base layer
    l1_kvs[0].push_back(arena.add(k_tombstone_l1_0, NullIndexValue));
    l1_kvs[0].push_back(arena.add(k_multi_upsert, 100));
    l1_kvs[0].push_back(arena.add(k_deleted_only, 200));
    l1_kvs[0].push_back(arena.add(k_deleted_then_reinsert, 300));
    l1_kvs[0].push_back(arena.add(k_collide_a, 400, kSharedHash));
    l1_kvs[0].push_back(arena.add(k_collide_b, 500, kSharedHash));

    // l1_kvs[1]: intermediate layer
    const KVRef expected_collide_a = arena.add(k_collide_a, 401, kSharedHash);
    l1_kvs[1].push_back(arena.add(k_multi_upsert, 101));
    l1_kvs[1].push_back(arena.add(k_deleted_only, NullIndexValue));
    l1_kvs[1].push_back(arena.add(k_deleted_then_reinsert, NullIndexValue));
    l1_kvs[1].push_back(expected_collide_a);

    // l0_kvs: newest layer
    const KVRef expected_multi_upsert = arena.add(k_multi_upsert, 102);
    const KVRef expected_reinsert = arena.add(k_deleted_then_reinsert, 302);
    l0_kvs.push_back(expected_multi_upsert);
    l0_kvs.push_back(expected_reinsert);
    l0_kvs.push_back(arena.add(k_collide_b, NullIndexValue, kSharedHash));

    std::vector<KVRef> ret;
    ASSERT_OK(merge_shard_kvs(kKeySize, l0_kvs, l1_kvs, 16, ret));

    std::unordered_map<std::string, KVRef> got;
    for (const auto& kv : ret) {
        ASSERT_TRUE(got.emplace(kv_key(kv, kKeySize), kv).second);
    }

    ASSERT_EQ(got.size(), 3);
    ASSERT_EQ(got.count(k_tombstone_l1_0), 0);
    ASSERT_EQ(got.count(k_deleted_only), 0);
    ASSERT_EQ(got.count(k_collide_b), 0);

    ASSERT_EQ(got.at(k_multi_upsert).kv_pos, expected_multi_upsert.kv_pos);
    ASSERT_EQ(kv_val(got.at(k_multi_upsert), kKeySize), 102);

    ASSERT_EQ(got.at(k_deleted_then_reinsert).kv_pos, expected_reinsert.kv_pos);
    ASSERT_EQ(kv_val(got.at(k_deleted_then_reinsert), kKeySize), 302);

    ASSERT_EQ(got.at(k_collide_a).kv_pos, expected_collide_a.kv_pos);
    ASSERT_EQ(kv_val(got.at(k_collide_a), kKeySize), 401);
}

TEST(PersistentIndexMergeShardKvsTest, FixedLenDuplicateInL1ZeroReturnsError) {
    constexpr size_t kKeySize = 16;
    MergeShardKVArena arena;

    const std::string dup_key = make_fixed_key16(42);
    std::vector<std::vector<KVRef>> l1_kvs(1);
    l1_kvs[0].push_back(arena.add(dup_key, 10));
    l1_kvs[0].push_back(arena.add(dup_key, 20));
    std::vector<KVRef> l0_kvs;
    std::vector<KVRef> ret;

#ifdef NDEBUG
    Status st = merge_shard_kvs(kKeySize, l0_kvs, l1_kvs, 8, ret);
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(st.is_internal_error()) << st.to_string();
#else
    ScopedDeathTestStyle death_test_style;
    ASSERT_DEATH({ (void)merge_shard_kvs(kKeySize, l0_kvs, l1_kvs, 8, ret); }, "duplicate key found");
#endif
}

TEST(PersistentIndexMergeShardKvsTest, VarLenUpsertDeleteAndHashCollision) {
    constexpr size_t kKeySize = 0;
    MergeShardKVArena arena;

    const std::string k5 = "alpha";                                // 5B
    const std::string k16 = "alpha_0123456789";                    // 16B, shared prefix
    const std::string k37 = "alpha_0123456789_0123456789_0123456"; // 35 -> pad to 37B below
    const std::string k37_exact = k37 + "78";
    ASSERT_EQ(k5.size(), 5);
    ASSERT_EQ(k16.size(), 16);
    ASSERT_EQ(k37_exact.size(), 37);

    const std::string k_col_short = "col_a";
    const std::string k_col_same_len = "col_b";
    const std::string k_col_long = "col_a_longer_key";
    constexpr uint64_t kSharedHash = 0x123456789abcdef0ULL;

    std::vector<std::vector<KVRef>> l1_kvs(2);
    std::vector<KVRef> l0_kvs;

    l1_kvs[0].push_back(arena.add(k5, 10));
    l1_kvs[0].push_back(arena.add(k16, 20));
    l1_kvs[0].push_back(arena.add(k37_exact, 30));
    l1_kvs[0].push_back(arena.add(k_col_short, 40, kSharedHash));
    l1_kvs[0].push_back(arena.add(k_col_same_len, 50, kSharedHash));
    l1_kvs[0].push_back(arena.add(k_col_long, 60, kSharedHash));

    l1_kvs[1].push_back(arena.add(k5, 11));
    l1_kvs[1].push_back(arena.add(k16, NullIndexValue));

    const KVRef expected_k5 = arena.add(k5, 12);
    const KVRef expected_col_short = arena.add(k_col_short, 41, kSharedHash);
    l0_kvs.push_back(expected_k5);
    l0_kvs.push_back(expected_col_short);

    std::vector<KVRef> ret;
    ASSERT_OK(merge_shard_kvs(kKeySize, l0_kvs, l1_kvs, 16, ret));

    std::unordered_map<std::string, KVRef> got;
    for (const auto& kv : ret) {
        ASSERT_TRUE(got.emplace(kv_key(kv, kKeySize), kv).second);
    }

    ASSERT_EQ(got.size(), 5);
    ASSERT_EQ(got.count(k16), 0);
    ASSERT_EQ(got.at(k5).kv_pos, expected_k5.kv_pos);
    ASSERT_EQ(kv_val(got.at(k5), kKeySize), 12);
    ASSERT_EQ(kv_val(got.at(k37_exact), kKeySize), 30);
    ASSERT_EQ(got.at(k_col_short).kv_pos, expected_col_short.kv_pos);
    ASSERT_EQ(kv_val(got.at(k_col_short), kKeySize), 41);
    ASSERT_EQ(kv_val(got.at(k_col_same_len), kKeySize), 50);
    ASSERT_EQ(kv_val(got.at(k_col_long), kKeySize), 60);
}

TEST(PersistentIndexMergeShardKvsTest, WithDeleteRetainsTombstonesFixedAndVarLen) {
    for (size_t key_size : {size_t{16}, size_t{0}}) {
        MergeShardKVArena arena;
        const std::string k_live_to_tombstone = key_size == 16 ? make_fixed_key16(1) : "live_to_del";
        const std::string k_tombstone_to_live = key_size == 16 ? make_fixed_key16(2) : "del_to_live_key_16";
        const std::string k_keep_tombstone = key_size == 16 ? make_fixed_key16(3) : "stay_deleted";

        std::vector<std::vector<KVRef>> l1_kvs(1);
        l1_kvs[0].push_back(arena.add(k_live_to_tombstone, 111));
        l1_kvs[0].push_back(arena.add(k_tombstone_to_live, NullIndexValue));
        l1_kvs[0].push_back(arena.add(k_keep_tombstone, NullIndexValue));

        std::vector<KVRef> l0_kvs;
        const KVRef tombstone_ref = arena.add(k_live_to_tombstone, NullIndexValue);
        const KVRef live_ref = arena.add(k_tombstone_to_live, 222);
        l0_kvs.push_back(tombstone_ref);
        l0_kvs.push_back(live_ref);

        std::vector<KVRef> ret;
        ASSERT_OK(merge_shard_kvs_with_delete(key_size, l0_kvs, l1_kvs, 8, ret));

        std::unordered_map<std::string, KVRef> got;
        for (const auto& kv : ret) {
            ASSERT_TRUE(got.emplace(kv_key(kv, key_size), kv).second);
        }

        ASSERT_EQ(got.size(), 3);
        ASSERT_EQ(got.at(k_live_to_tombstone).kv_pos, tombstone_ref.kv_pos);
        ASSERT_EQ(kv_val(got.at(k_live_to_tombstone), key_size), NullIndexValue);
        ASSERT_EQ(got.at(k_tombstone_to_live).kv_pos, live_ref.kv_pos);
        ASSERT_EQ(kv_val(got.at(k_tombstone_to_live), key_size), 222);
        ASSERT_EQ(kv_val(got.at(k_keep_tombstone), key_size), NullIndexValue);
    }
}

TEST(PersistentIndexMergeShardKvsTest, ShortEmptyAndHighLoadBoundary) {
    constexpr size_t kKeySize = 16;

    // Empty l0_kvs (L2 major compaction path) with 0, 1, 15, and 16 entries in l1_kvs[0]
    for (size_t count : {size_t{0}, size_t{1}, size_t{15}, size_t{16}}) {
        MergeShardKVArena arena;
        std::vector<std::vector<KVRef>> l1_kvs(1);
        std::vector<KVRef> l0_kvs;
        std::unordered_map<std::string, uint64_t> expected;
        for (size_t i = 0; i < count; ++i) {
            std::string k = make_fixed_key16(i + 1);
            uint64_t v = 1000 + i;
            l1_kvs[0].push_back(arena.add(k, v));
            expected.emplace(std::move(k), v);
        }

        std::vector<KVRef> ret;
        ASSERT_OK(merge_shard_kvs(kKeySize, l0_kvs, l1_kvs, count, ret));
        ASSERT_EQ(ret.size(), expected.size());
        for (const auto& kv : ret) {
            std::string k = kv_key(kv, kKeySize);
            auto it = expected.find(k);
            ASSERT_NE(it, expected.end());
            ASSERT_EQ(kv_val(kv, kKeySize), it->second);
            ASSERT_EQ(expected.erase(k), 1);
        }
        ASSERT_TRUE(expected.empty());
    }

    // estimated_size = 0 (forces dynamic growth) and sparse estimated_size = 500000 (50 entries)
    for (size_t estimated_size : {size_t{0}, size_t{500000}}) {
        constexpr size_t kSparseCount = 50;
        MergeShardKVArena arena;
        std::vector<std::vector<KVRef>> l1_kvs(1);
        std::vector<KVRef> l0_kvs;
        std::unordered_map<std::string, uint64_t> expected;
        for (size_t i = 0; i < kSparseCount; ++i) {
            std::string k = make_fixed_key16(i + 100);
            uint64_t v = 2000 + i;
            l1_kvs[0].push_back(arena.add(k, v));
            expected.emplace(std::move(k), v);
        }

        std::vector<KVRef> ret;
        ASSERT_OK(merge_shard_kvs(kKeySize, l0_kvs, l1_kvs, estimated_size, ret));
        ASSERT_EQ(ret.size(), expected.size());
        for (const auto& kv : ret) {
            std::string k = kv_key(kv, kKeySize);
            auto it = expected.find(k);
            ASSERT_NE(it, expected.end());
            ASSERT_EQ(kv_val(kv, kKeySize), it->second);
            ASSERT_EQ(expected.erase(k), 1);
        }
        ASSERT_TRUE(expected.empty());
    }

    // High-load shard: 20,000 fixed-len keys (~85% load), 40% upserts, 5% deletes
    {
        constexpr size_t kNumKeys = 20000;
        constexpr size_t kNumUpserts = 8000; // 40%
        constexpr size_t kNumDeletes = 1000; // 5%
        MergeShardKVArena arena;
        std::vector<std::vector<KVRef>> l1_kvs(1);
        std::vector<KVRef> l0_kvs;
        l1_kvs[0].reserve(kNumKeys);
        l0_kvs.reserve(kNumUpserts + kNumDeletes);

        std::unordered_map<std::string, uint64_t> expected;
        expected.reserve(kNumKeys);
        for (size_t i = 0; i < kNumKeys; ++i) {
            std::string k = make_fixed_key16(i);
            uint64_t v = i + 1;
            l1_kvs[0].push_back(arena.add(k, v));
            expected.emplace(std::move(k), v);
        }

        for (size_t i = 0; i < kNumUpserts; ++i) {
            std::string k = make_fixed_key16(i);
            uint64_t v = 100000 + i;
            l0_kvs.push_back(arena.add(k, v));
            expected[k] = v;
        }

        for (size_t i = kNumUpserts; i < kNumUpserts + kNumDeletes; ++i) {
            std::string k = make_fixed_key16(i);
            l0_kvs.push_back(arena.add(k, NullIndexValue));
            expected.erase(k);
        }

        std::vector<KVRef> ret;
        ASSERT_OK(merge_shard_kvs(kKeySize, l0_kvs, l1_kvs, kNumKeys, ret));
        ASSERT_EQ(ret.size(), kNumKeys - kNumDeletes);
        ASSERT_EQ(ret.size(), expected.size());

        std::unordered_map<std::string, uint64_t> actual;
        actual.reserve(ret.size());
        for (const auto& kv : ret) {
            ASSERT_TRUE(actual.emplace(kv_key(kv, kKeySize), kv_val(kv, kKeySize)).second);
        }
        ASSERT_EQ(actual, expected);
    }
}

TEST(PersistentIndexMergeShardKvsTest, RepeatedUpsertsAtHighLoadPreserveLatestPos) {
    constexpr size_t kNumKeys = 14000;
    constexpr size_t kNumUpdated = 10000;
    constexpr size_t kNumExtraL1Layers = 4;

    auto make_key = [](size_t key_size, size_t idx) -> std::string {
        if (key_size > 0) {
            return make_fixed_key16(idx);
        }
        return "var_key_" + std::to_string(idx) + "_" + std::string(idx % 17, 'x');
    };

    for (size_t key_size : {size_t{16}, size_t{0}}) {
        for (bool with_delete : {false, true}) {
            MergeShardKVArena arena;
            std::vector<std::vector<KVRef>> l1_kvs(1 + kNumExtraL1Layers);
            std::vector<KVRef> l0_kvs;
            l1_kvs[0].reserve(kNumKeys);
            for (size_t layer = 1; layer <= kNumExtraL1Layers; ++layer) {
                l1_kvs[layer].reserve(kNumUpdated);
            }
            l0_kvs.reserve(kNumUpdated);

            std::unordered_map<std::string, std::pair<const uint8_t*, uint64_t>> expected;
            expected.reserve(kNumKeys);

            for (size_t i = 0; i < kNumKeys; ++i) {
                std::string k = make_key(key_size, i);
                uint64_t v = i + 1;
                KVRef ref = arena.add(k, v);
                l1_kvs[0].push_back(ref);
                expected.emplace(std::move(k), std::make_pair(ref.kv_pos, v));
            }

            for (size_t layer = 1; layer <= kNumExtraL1Layers; ++layer) {
                for (size_t i = 0; i < kNumUpdated; ++i) {
                    std::string k = make_key(key_size, i);
                    uint64_t v = layer * 100000ULL + i + 1;
                    KVRef ref = arena.add(k, v);
                    l1_kvs[layer].push_back(ref);
                    expected[k] = std::make_pair(ref.kv_pos, v);
                }
            }

            for (size_t i = 0; i < kNumUpdated; ++i) {
                std::string k = make_key(key_size, i);
                uint64_t v = (kNumExtraL1Layers + 1) * 100000ULL + i + 1;
                KVRef ref = arena.add(k, v);
                l0_kvs.push_back(ref);
                expected[k] = std::make_pair(ref.kv_pos, v);
            }

            std::vector<KVRef> ret;
            if (with_delete) {
                ASSERT_OK(merge_shard_kvs_with_delete(key_size, l0_kvs, l1_kvs, kNumKeys, ret));
            } else {
                ASSERT_OK(merge_shard_kvs(key_size, l0_kvs, l1_kvs, kNumKeys, ret));
            }

            ASSERT_EQ(ret.size(), kNumKeys);
            for (const auto& kv : ret) {
                std::string k = kv_key(kv, key_size);
                auto it = expected.find(k);
                ASSERT_NE(it, expected.end());
                ASSERT_EQ(kv.kv_pos, it->second.first);
                ASSERT_EQ(kv_val(kv, key_size), it->second.second);
                expected.erase(it);
            }
            ASSERT_TRUE(expected.empty());
        }
    }
}

TEST(PersistentIndexMergeShardKvsTest, UnsupportedKeySizeReturnsError) {
    constexpr size_t kUnsupportedKeySize = 129;
    std::vector<std::vector<KVRef>> l1_kvs(1);
    std::vector<KVRef> l0_kvs;
    std::vector<KVRef> ret;

    Status st = merge_shard_kvs(kUnsupportedKeySize, l0_kvs, l1_kvs, 8, ret);
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(st.is_internal_error()) << st.to_string();

    st = merge_shard_kvs_with_delete(kUnsupportedKeySize, l0_kvs, l1_kvs, 8, ret);
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(st.is_internal_error()) << st.to_string();
}

TEST(PersistentIndexMergeShardKvsTest, EmptyL1KvsReturnsError) {
    for (size_t key_size : {size_t{16}, size_t{0}}) {
        std::vector<std::vector<KVRef>> l1_kvs;
        std::vector<KVRef> l0_kvs;
        std::vector<KVRef> ret;

        Status st = merge_shard_kvs(key_size, l0_kvs, l1_kvs, 8, ret);
        ASSERT_FALSE(st.ok());
        ASSERT_TRUE(st.is_internal_error()) << st.to_string();

        st = merge_shard_kvs_with_delete(key_size, l0_kvs, l1_kvs, 8, ret);
        ASSERT_FALSE(st.ok());
        ASSERT_TRUE(st.is_internal_error()) << st.to_string();
    }
}

TEST(PersistentIndexMergeShardKvsTest, VarLenTooSmallEntryReturnsError) {
    constexpr size_t kKeySize = 0;
    uint8_t buf[kIndexValueSize] = {};
    const KVRef bad_kv(buf, 0x12345678ULL, 4);

    // Invalid entry in l1_kvs[0]
    {
        std::vector<std::vector<KVRef>> l1_kvs(1);
        l1_kvs[0].push_back(bad_kv);
        std::vector<KVRef> l0_kvs;
        std::vector<KVRef> ret;

        Status st = merge_shard_kvs(kKeySize, l0_kvs, l1_kvs, 8, ret);
        ASSERT_FALSE(st.ok());
        ASSERT_TRUE(st.is_internal_error()) << st.to_string();

        st = merge_shard_kvs_with_delete(kKeySize, l0_kvs, l1_kvs, 8, ret);
        ASSERT_FALSE(st.ok());
        ASSERT_TRUE(st.is_internal_error()) << st.to_string();
    }

    // Invalid entry in l1_kvs[1]
    {
        std::vector<std::vector<KVRef>> l1_kvs(2);
        l1_kvs[1].push_back(bad_kv);
        std::vector<KVRef> l0_kvs;
        std::vector<KVRef> ret;

        Status st = merge_shard_kvs(kKeySize, l0_kvs, l1_kvs, 8, ret);
        ASSERT_FALSE(st.ok());
        ASSERT_TRUE(st.is_internal_error()) << st.to_string();

        st = merge_shard_kvs_with_delete(kKeySize, l0_kvs, l1_kvs, 8, ret);
        ASSERT_FALSE(st.ok());
        ASSERT_TRUE(st.is_internal_error()) << st.to_string();
    }

    // Invalid entry in l0_kvs
    {
        std::vector<std::vector<KVRef>> l1_kvs(1);
        std::vector<KVRef> l0_kvs;
        l0_kvs.push_back(bad_kv);
        std::vector<KVRef> ret;

        Status st = merge_shard_kvs(kKeySize, l0_kvs, l1_kvs, 8, ret);
        ASSERT_FALSE(st.ok());
        ASSERT_TRUE(st.is_internal_error()) << st.to_string();

        st = merge_shard_kvs_with_delete(kKeySize, l0_kvs, l1_kvs, 8, ret);
        ASSERT_FALSE(st.ok());
        ASSERT_TRUE(st.is_internal_error()) << st.to_string();
    }
}

TEST(PersistentIndexMergeShardKvsTest, VarLenDuplicateInL1ZeroReturnsError) {
    constexpr size_t kKeySize = 0;
    MergeShardKVArena arena;

    const std::string dup_key = "dup_var_key_42";
    std::vector<std::vector<KVRef>> l1_kvs(1);
    l1_kvs[0].push_back(arena.add(dup_key, 10));
    l1_kvs[0].push_back(arena.add(dup_key, 20));
    std::vector<KVRef> l0_kvs;
    std::vector<KVRef> ret;

#ifdef NDEBUG
    Status st = merge_shard_kvs(kKeySize, l0_kvs, l1_kvs, 8, ret);
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(st.is_internal_error()) << st.to_string();
#else
    ScopedDeathTestStyle death_test_style;
    ASSERT_DEATH({ (void)merge_shard_kvs(kKeySize, l0_kvs, l1_kvs, 8, ret); }, "duplicate key found");
#endif
}

TEST(PersistentIndexMergeShardKvsTest, FixedLenLargeKey64BAndSkewedReserve) {
    auto make_large_fixed_key = [](size_t key_size, uint64_t id) {
        std::string key(key_size, static_cast<char>((id & 0x7f) ^ 0x5a));
        UNALIGNED_STORE64(key.data(), id);
        UNALIGNED_STORE64(key.data() + 8, id ^ 0x9e3779b97f4a7c15ULL);
        UNALIGNED_STORE64(key.data() + key_size - 8, id ^ 0xbf58476d1ce4e5b9ULL);
        return key;
    };

    struct ReserveCase {
        size_t num_keys;
        size_t estimated_size;
    };
    const std::vector<ReserveCase> cases = {
            {2000, 10},   // underestimated
            {50, 500000}, // overestimated
    };

    for (size_t key_size : {size_t{64}, size_t{96}}) {
        for (bool with_delete : {false, true}) {
            for (const auto& tc : cases) {
                MergeShardKVArena arena;
                std::vector<std::vector<KVRef>> l1_kvs(2);
                std::vector<KVRef> l0_kvs;
                std::unordered_map<std::string, std::pair<const uint8_t*, uint64_t>> expected;
                expected.reserve(tc.num_keys + 16);

                auto record = [&](const std::string& k, const KVRef& ref, uint64_t v) {
                    if (!with_delete && v == NullIndexValue) {
                        expected.erase(k);
                    } else {
                        expected[k] = std::make_pair(ref.kv_pos, v);
                    }
                };

                // l1_kvs[0]: base layer with mostly live entries and some tombstones
                for (size_t i = 0; i < tc.num_keys; ++i) {
                    std::string k = make_large_fixed_key(key_size, i);
                    uint64_t v = (i % 10 == 9) ? NullIndexValue : (1000ULL + i);
                    KVRef ref = arena.add(k, v);
                    l1_kvs[0].push_back(ref);
                    record(k, ref, v);
                }

                // l1_kvs[1]: upserts and deletes
                const size_t l1_upsert_end = tc.num_keys / 3;
                const size_t l1_delete_end = l1_upsert_end + tc.num_keys / 5;
                for (size_t i = 0; i < l1_upsert_end; ++i) {
                    std::string k = make_large_fixed_key(key_size, i);
                    uint64_t v = 100000ULL + i;
                    KVRef ref = arena.add(k, v);
                    l1_kvs[1].push_back(ref);
                    record(k, ref, v);
                }
                for (size_t i = l1_upsert_end; i < l1_delete_end; ++i) {
                    std::string k = make_large_fixed_key(key_size, i);
                    KVRef ref = arena.add(k, NullIndexValue);
                    l1_kvs[1].push_back(ref);
                    record(k, ref, NullIndexValue);
                }

                // l0_kvs: further upserts, deletes, reinserts, and new keys
                const size_t l0_upsert_end = tc.num_keys / 5;
                for (size_t i = 0; i < l0_upsert_end; ++i) {
                    std::string k = make_large_fixed_key(key_size, i);
                    uint64_t v = 200000ULL + i;
                    KVRef ref = arena.add(k, v);
                    l0_kvs.push_back(ref);
                    record(k, ref, v);
                }
                // Reinsert half of l1_kvs[1]-deleted keys
                for (size_t i = l1_upsert_end; i < l1_upsert_end + (l1_delete_end - l1_upsert_end) / 2; ++i) {
                    std::string k = make_large_fixed_key(key_size, i);
                    uint64_t v = 300000ULL + i;
                    KVRef ref = arena.add(k, v);
                    l0_kvs.push_back(ref);
                    record(k, ref, v);
                }
                // Delete another slice
                const size_t l0_delete_end = std::min(tc.num_keys, l1_delete_end + tc.num_keys / 10);
                for (size_t i = l1_delete_end; i < l0_delete_end; ++i) {
                    std::string k = make_large_fixed_key(key_size, i);
                    KVRef ref = arena.add(k, NullIndexValue);
                    l0_kvs.push_back(ref);
                    record(k, ref, NullIndexValue);
                }
                // Brand-new keys in l0_kvs
                for (size_t i = 0; i < 8; ++i) {
                    std::string k = make_large_fixed_key(key_size, tc.num_keys + i);
                    uint64_t v = 400000ULL + i;
                    KVRef ref = arena.add(k, v);
                    l0_kvs.push_back(ref);
                    record(k, ref, v);
                }

                std::vector<KVRef> ret;
                if (with_delete) {
                    ASSERT_OK(merge_shard_kvs_with_delete(key_size, l0_kvs, l1_kvs, tc.estimated_size, ret));
                } else {
                    ASSERT_OK(merge_shard_kvs(key_size, l0_kvs, l1_kvs, tc.estimated_size, ret));
                }

                ASSERT_EQ(ret.size(), expected.size());
                for (const auto& kv : ret) {
                    ASSERT_EQ(kv.size, key_size + kIndexValueSize);
                    std::string k = kv_key(kv, key_size);
                    auto it = expected.find(k);
                    ASSERT_NE(it, expected.end());
                    ASSERT_EQ(kv.kv_pos, it->second.first);
                    ASSERT_EQ(kv_val(kv, key_size), it->second.second);
                    expected.erase(it);
                }
                ASSERT_TRUE(expected.empty());
            }
        }
    }
}

TEST(PersistentIndexMergeShardKvsTest, ComputeMergeReserveSizeUsesMaxL1Layer) {
    // Skewed layers: l1_kvs[0] empty, l1_kvs[1] has 500 entries, estimated_size == 0
    {
        std::vector<KVRef> l0_kvs;
        std::vector<std::vector<KVRef>> l1_kvs(2);
        l1_kvs[1].resize(500);
        ASSERT_EQ(compute_merge_reserve_size(l0_kvs, l1_kvs, 0), 500);
    }

    // Multiple L1 layers where a later layer dominates estimated_size, plus clamping at total_input_kvs
    {
        std::vector<KVRef> l0_kvs(50);
        std::vector<std::vector<KVRef>> l1_kvs(3);
        l1_kvs[0].resize(10);
        l1_kvs[1].resize(500);
        l1_kvs[2].resize(120);
        // total_input_kvs = 50 + 10 + 500 + 120 = 680, max_l1_size = 500
        ASSERT_EQ(compute_merge_reserve_size(l0_kvs, l1_kvs, 200), 500);
        ASSERT_EQ(compute_merge_reserve_size(l0_kvs, l1_kvs, 520), 520);
        ASSERT_EQ(compute_merge_reserve_size(l0_kvs, l1_kvs, 10000), 680);
    }

    // All empty inputs clamp overestimate to 0
    {
        std::vector<KVRef> l0_kvs;
        std::vector<std::vector<KVRef>> l1_kvs(1);
        ASSERT_EQ(compute_merge_reserve_size(l0_kvs, l1_kvs, 100), 0);
    }

    // Boundary fixed key sizes (1 and 8) with empty l1_kvs[0], populated l1_kvs[1], and estimated_size == 0
    for (size_t key_size : {size_t{1}, size_t{8}}) {
        const size_t num_keys = key_size == 1 ? 256 : 500;
        for (bool with_delete : {false, true}) {
            MergeShardKVArena arena;
            std::vector<std::vector<KVRef>> l1_kvs(2);
            std::vector<KVRef> l0_kvs;
            std::unordered_map<std::string, std::pair<const uint8_t*, uint64_t>> expected;
            expected.reserve(num_keys);

            auto make_key = [key_size](size_t idx) {
                std::string k(key_size, '\0');
                if (key_size == 1) {
                    k[0] = static_cast<char>(idx);
                } else {
                    UNALIGNED_STORE64(k.data(), static_cast<uint64_t>(idx) ^ 0x9e3779b97f4a7c15ULL);
                }
                return k;
            };

            for (size_t i = 0; i < num_keys; ++i) {
                std::string k = make_key(i);
                uint64_t v = 1000ULL + i;
                KVRef ref = arena.add(k, v);
                l1_kvs[1].push_back(ref);
                expected[k] = std::make_pair(ref.kv_pos, v);
            }

            // Upsert first 32 keys and delete next 16 keys in l0_kvs
            for (size_t i = 0; i < 32; ++i) {
                std::string k = make_key(i);
                uint64_t v = 50000ULL + i;
                KVRef ref = arena.add(k, v);
                l0_kvs.push_back(ref);
                expected[k] = std::make_pair(ref.kv_pos, v);
            }
            for (size_t i = 32; i < 48; ++i) {
                std::string k = make_key(i);
                KVRef ref = arena.add(k, NullIndexValue);
                l0_kvs.push_back(ref);
                if (with_delete) {
                    expected[k] = std::make_pair(ref.kv_pos, NullIndexValue);
                } else {
                    expected.erase(k);
                }
            }

            std::vector<KVRef> ret;
            if (with_delete) {
                ASSERT_OK(merge_shard_kvs_with_delete(key_size, l0_kvs, l1_kvs, 0, ret));
            } else {
                ASSERT_OK(merge_shard_kvs(key_size, l0_kvs, l1_kvs, 0, ret));
            }

            ASSERT_EQ(ret.size(), expected.size());
            for (const auto& kv : ret) {
                ASSERT_EQ(kv.size, key_size + kIndexValueSize);
                std::string k = kv_key(kv, key_size);
                auto it = expected.find(k);
                ASSERT_NE(it, expected.end());
                ASSERT_EQ(kv.kv_pos, it->second.first);
                ASSERT_EQ(kv_val(kv, key_size), it->second.second);
                expected.erase(it);
            }
            ASSERT_TRUE(expected.empty());
        }
    }

    // Var-len (key_size == 0) with empty key (kv.size == kIndexValueSize == 8), empty l1_kvs[0],
    // 500 entries in l1_kvs[1], and estimated_size == 0
    for (bool with_delete : {false, true}) {
        MergeShardKVArena arena;
        std::vector<std::vector<KVRef>> l1_kvs(2);
        std::vector<KVRef> l0_kvs;
        std::unordered_map<std::string, std::pair<const uint8_t*, uint64_t>> expected;

        // Empty var-len key at exact boundary kv.size == kIndexValueSize (8)
        const KVRef empty_key_l1 = arena.add("", 42);
        ASSERT_EQ(empty_key_l1.size, kIndexValueSize);
        l1_kvs[1].push_back(empty_key_l1);
        expected[""] = std::make_pair(empty_key_l1.kv_pos, 42);

        for (size_t i = 1; i < 500; ++i) {
            std::string k = "skewed_var_key_" + std::to_string(i);
            uint64_t v = 2000ULL + i;
            KVRef ref = arena.add(k, v);
            l1_kvs[1].push_back(ref);
            expected[k] = std::make_pair(ref.kv_pos, v);
        }

        // Upsert empty key in l0_kvs
        const KVRef empty_key_l0 = arena.add("", 99);
        ASSERT_EQ(empty_key_l0.size, kIndexValueSize);
        l0_kvs.push_back(empty_key_l0);
        expected[""] = std::make_pair(empty_key_l0.kv_pos, 99);

        std::vector<KVRef> ret;
        if (with_delete) {
            ASSERT_OK(merge_shard_kvs_with_delete(0, l0_kvs, l1_kvs, 0, ret));
        } else {
            ASSERT_OK(merge_shard_kvs(0, l0_kvs, l1_kvs, 0, ret));
        }

        ASSERT_EQ(ret.size(), expected.size());
        bool saw_empty_key = false;
        for (const auto& kv : ret) {
            std::string k = kv_key(kv, 0);
            if (k.empty()) {
                saw_empty_key = true;
                ASSERT_EQ(kv.size, kIndexValueSize);
            }
            auto it = expected.find(k);
            ASSERT_NE(it, expected.end());
            ASSERT_EQ(kv.kv_pos, it->second.first);
            ASSERT_EQ(kv_val(kv, 0), it->second.second);
            expected.erase(it);
        }
        ASSERT_TRUE(saw_empty_key);
        ASSERT_TRUE(expected.empty());
    }
}

} // namespace starrocks
