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

#include <gtest/gtest.h>

#include "base/testutil/assert.h"
#include "base/testutil/id_generator.h"
#include "column/chunk.h"
#include "column/fixed_length_column.h"
#include "column/schema.h"
#include "column/vectorized_fwd.h"
#include "common/logging.h"
#include "storage/chunk_helper.h"
#include "storage/lake/metacache.h"
#include "storage/lake/tablet_manager.h"
#include "storage/lake/tablet_writer.h"
#include "storage/lake/versioned_tablet.h"
#include "storage/tablet_schema.h"
#include "storage_primitive/tablet_basic_info.h"
#include "test_util.h"

namespace starrocks::lake {

using namespace starrocks;

class LakeTabletTest : public TestBase {
public:
    LakeTabletTest() : TestBase(kTestDirectory) {
        _tablet_metadata = std::make_shared<TabletMetadata>();
        _tablet_metadata->set_id(next_id());
        _tablet_metadata->set_version(1);
        //
        //  | column | type | KEY | NULL |
        //  +--------+------+-----+------+
        //  |   c0   |  INT | YES |  NO  |
        //  |   c1   |  INT | NO  |  NO  |
        auto schema = _tablet_metadata->mutable_schema();
        schema->set_id(next_id());
        schema->set_num_short_key_columns(1);
        schema->set_keys_type(DUP_KEYS);
        schema->set_num_rows_per_row_block(65535);
        auto c0 = schema->add_column();
        {
            c0->set_unique_id(next_id());
            c0->set_name("c0");
            c0->set_type("INT");
            c0->set_is_key(true);
            c0->set_is_nullable(false);
        }
        auto c1 = schema->add_column();
        {
            c1->set_unique_id(next_id());
            c1->set_name("c1");
            c1->set_type("INT");
            c1->set_is_key(false);
            c1->set_is_nullable(false);
        }

        _tablet_schema = TabletSchema::create(*schema);
        _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));
    }

    void SetUp() override {
        clear_and_init_test_dir();
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

    void TearDown() override { remove_test_dir_ignore_error(); }

    void create_rowsets_for_testing() {
        std::vector<int> k0{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22}; // 22 rows
        std::vector<int> v0{2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30, 32, 34, 36, 38, 40, 41, 44};

        std::vector<int> k1{30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41}; // 12 rows
        std::vector<int> v1{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11};

        auto c0 = Int32Column::create();
        auto c1 = Int32Column::create();
        auto c2 = Int32Column::create();
        auto c3 = Int32Column::create();
        c0->append_numbers(k0.data(), k0.size() * sizeof(int));
        c1->append_numbers(v0.data(), v0.size() * sizeof(int));
        c2->append_numbers(k1.data(), k1.size() * sizeof(int));
        c3->append_numbers(v1.data(), v1.size() * sizeof(int));

        Chunk chunk0({std::move(c0), std::move(c1)}, _schema);
        Chunk chunk1({std::move(c2), std::move(c3)}, _schema);

        ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(_tablet_metadata->id()));

        {
            int64_t txn_id = next_id();
            // write rowset 1 with 2 segments
            ASSIGN_OR_ABORT(auto writer, tablet.new_writer(kHorizontal, txn_id));
            ASSERT_OK(writer->open());

            // write rowset data
            // segment #1
            ASSERT_OK(writer->write(chunk0));
            ASSERT_OK(writer->write(chunk1));
            ASSERT_OK(writer->finish());

            // segment #2
            ASSERT_OK(writer->write(chunk0));
            ASSERT_OK(writer->write(chunk1));
            ASSERT_OK(writer->finish());

            const auto& files = writer->segments();
            ASSERT_EQ(2, files.size());

            // add rowset metadata
            auto* rowset = _tablet_metadata->add_rowsets();
            rowset->set_overlapped(true);
            rowset->set_id(1);
            rowset->set_num_rows(k0.size() + k1.size());
            for (const auto& file : writer->segments()) {
                rowset->add_segment_metas()->set_filename(file.path);
            }

            writer->close();
        }

        // write tablet metadata
        _tablet_metadata->set_version(2);
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
    }

protected:
    constexpr static const char* const kTestDirectory = "test_lake_tablet";

    std::shared_ptr<TabletMetadata> _tablet_metadata;
    std::shared_ptr<TabletSchema> _tablet_schema;
    std::shared_ptr<Schema> _schema;
};

TEST_F(LakeTabletTest, test_get_tablet_num_rows) {
    create_rowsets_for_testing();

    ASSIGN_OR_ABORT(auto num_rows_with_version,
                    _tablet_mgr->get_tablet_num_rows(_tablet_metadata->id(), _tablet_metadata->version()));
    ASSERT_EQ(num_rows_with_version, 34);
}

TEST_F(LakeTabletTest, test_has_delete_predicates_in_version_range) {
    ASSIGN_OR_ABORT(auto tablet, _tablet_mgr->get_tablet(_tablet_metadata->id()));

    TabletMetadata metadata(*_tablet_metadata);
    metadata.set_version(2);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(metadata));

    metadata.set_version(3);
    auto* delete_rowset = metadata.add_rowsets();
    delete_rowset->set_id(1);
    delete_rowset->set_version(3);
    delete_rowset->mutable_delete_predicate()->set_version(-1);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(metadata));

    ASSIGN_OR_ABORT(auto single_version, tablet.has_delete_predicates(Version(3, 3)));
    EXPECT_TRUE(single_version);
    ASSIGN_OR_ABORT(auto last_version, tablet.has_delete_predicates(Version(2, 3)));
    EXPECT_TRUE(last_version);

    metadata.set_version(4);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(metadata));
    ASSIGN_OR_ABORT(auto older_delete, tablet.has_delete_predicates(Version(4, 4)));
    EXPECT_FALSE(older_delete);

    metadata.set_version(5);
    auto* legacy_delete_rowset = metadata.add_rowsets();
    legacy_delete_rowset->set_id(2);
    legacy_delete_rowset->mutable_delete_predicate()->set_version(-1);
    ASSERT_OK(_tablet_mgr->put_tablet_metadata(metadata));
    ASSIGN_OR_ABORT(auto unknown_version, tablet.has_delete_predicates(Version(5, 5)));
    EXPECT_TRUE(unknown_version);
}

TEST_F(LakeTabletTest, test_get_basic_info) {
    create_rowsets_for_testing();

    VersionedTablet tablet(_tablet_mgr.get(), _tablet_metadata);
    auto info = tablet.get_basic_info();
    ASSERT_EQ(info.tablet_id, _tablet_metadata->id());
    ASSERT_EQ(info.num_version, 1);
    ASSERT_EQ(info.max_version, 2);
    ASSERT_EQ(info.num_rowset, 1);
    ASSERT_EQ(info.num_segment, 2);
    ASSERT_EQ(info.num_row, 34);
    ASSERT_EQ(info.state, 1);
    ASSERT_EQ(info.type, KeysType::DUP_KEYS);
}

} // namespace starrocks::lake
