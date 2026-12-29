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

#include "storage/lake/filenames.h"

#include <gtest/gtest.h>

#include "base/string/string_parser.hpp"
#include "gutil/strings/util.h"

namespace starrocks::lake {

class FilenamesTest : public testing::Test {
public:
    FilenamesTest() = default;
    ~FilenamesTest() override = default;
};

TEST_F(FilenamesTest, extract_uuid_from) {
    // Test valid segment file names
    {
        std::string file_name = "0000000000000003_6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b.dat";
        std::string uuid = extract_uuid_from(file_name);
        ASSERT_EQ("6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b", uuid);
    }

    // Test valid del file names
    {
        std::string file_name = "0000000000000003_6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b.del";
        std::string uuid = extract_uuid_from(file_name);
        ASSERT_EQ("6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b", uuid);
    }

    // Test valid sst file names
    {
        std::string file_name = "6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b.sst";
        std::string uuid = extract_uuid_from(file_name);
        ASSERT_EQ("6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b", uuid);
    }
    {
        std::string file_name = "0000000000000003_6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b.sst";
        std::string uuid = extract_uuid_from(file_name);
        ASSERT_EQ("6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b", uuid);
    }

    // Test valid delvec file names
    {
        std::string file_name = "0000000000000003_6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b.delvec";
        std::string uuid = extract_uuid_from(file_name);
        ASSERT_EQ("6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b", uuid);
    }

    // Test valid cols file names
    {
        std::string file_name = "0000000000000003_6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b.cols";
        std::string uuid = extract_uuid_from(file_name);
        ASSERT_EQ("6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b", uuid);
    }

    // Test invalid file names - wrong extension
    {
        std::string file_name = "0000000000000003_6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b.txt";
        std::string uuid = extract_uuid_from(file_name);
        ASSERT_TRUE(uuid.empty());
    }

    // Test invalid file names - wrong position of underscore
    {
        std::string file_name = "00000001_6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b.dat";
        std::string uuid = extract_uuid_from(file_name);
        ASSERT_TRUE(uuid.empty());
    }

    // Test invalid file names - too short
    {
        std::string file_name = "6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b.dat";
        std::string uuid = extract_uuid_from(file_name);
        ASSERT_TRUE(uuid.empty());
    }

    // Test invalid file names - empty string
    {
        std::string file_name = "";
        std::string uuid = extract_uuid_from(file_name);
        ASSERT_TRUE(uuid.empty());
    }
}

TEST_F(FilenamesTest, gen_segment_filename_from) {
    int64_t new_txn_id = 4;

    // Test valid segment file generation
    {
        std::string old_file_name = "0000000000000003_6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b.dat";
        std::string new_file_name = gen_filename_from(new_txn_id, old_file_name);
        ASSERT_EQ("0000000000000004_6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b.dat", new_file_name);
    }

    // Test valid del file input
    {
        std::string old_file_name = "0000000000000003_6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b.del";
        std::string new_file_name = gen_filename_from(new_txn_id, old_file_name);
        ASSERT_EQ("0000000000000004_6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b.del", new_file_name);
    }

    // Test valid sst file input (sst file only has uuid as name, no txn id)
    {
        std::string old_file_name = "6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b.sst";
        std::string new_file_name = gen_filename_from(new_txn_id, old_file_name);
        ASSERT_EQ("0000000000000004_6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b.sst", new_file_name);
        ASSERT_EQ(extract_uuid_from(old_file_name), extract_uuid_from(new_file_name));
        ASSERT_NE(new_file_name, gen_filename_from(new_txn_id + 1, old_file_name));
    }

    // Test valid sst file input with a txn id
    {
        std::string old_file_name = "0000000000000003_6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b.sst";
        std::string new_file_name = gen_filename_from(new_txn_id, old_file_name);
        ASSERT_EQ("0000000000000004_6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b.sst", new_file_name);
    }

    // Test valid delvec file input
    {
        std::string old_file_name = "0000000000000003_6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b.delvec";
        std::string new_file_name = gen_filename_from(new_txn_id, old_file_name);
        ASSERT_EQ("0000000000000004_6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b.delvec", new_file_name);
    }

    // Test valid cols file input
    {
        std::string old_file_name = "0000000000000003_6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b.cols";
        std::string new_file_name = gen_filename_from(new_txn_id, old_file_name);
        ASSERT_EQ("0000000000000004_6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b.cols", new_file_name);
    }

    // Test valid idx file input (Index Delta Group payload)
    {
        std::string old_file_name = "0000000000000003_6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b.idx";
        std::string new_file_name = gen_filename_from(new_txn_id, old_file_name);
        ASSERT_EQ("0000000000000004_6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b.idx", new_file_name);
    }

    // Test invalid old file name
    {
        std::string old_file_name = "invalid_filename.txt";
        std::string new_file_name = gen_filename_from(new_txn_id, old_file_name);
        ASSERT_TRUE(new_file_name.empty());
    }

    // Test empty old file name
    {
        std::string old_file_name = "";
        std::string new_file_name = gen_filename_from(new_txn_id, old_file_name);
        ASSERT_TRUE(new_file_name.empty());
    }

    // Test file name with correct UUID but wrong extension
    {
        std::string old_file_name = "0000000000000123_abcdef1234567890.log";
        std::string new_file_name = gen_filename_from(new_txn_id, old_file_name);
        ASSERT_TRUE(new_file_name.empty());
    }
}

TEST_F(FilenamesTest, gen_sst_filename) {
    auto txn_sst = gen_sst_filename(0x1234);
    ASSERT_TRUE(is_sst(txn_sst));
    ASSERT_EQ(0x1234, extract_txn_id_prefix(txn_sst).value_or(0));
    ASSERT_EQ(36, extract_uuid_from(txn_sst).size());

    auto index_sst = gen_sst_filename();
    ASSERT_TRUE(is_sst(index_sst));
    ASSERT_FALSE(extract_txn_id_prefix(index_sst).has_value());
    ASSERT_EQ(36, extract_uuid_from(index_sst).size());
}

TEST_F(FilenamesTest, gen_vector_index_filename) {
    // Standard segment filename with .dat extension: strip the extension and append _{tablet_id}_{index_id}.vi
    {
        std::string segment_filename = "0000000000000003_6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b.dat";
        std::string vi_filename = gen_vector_index_filename(segment_filename, 7, 123);
        ASSERT_EQ("0000000000000003_6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b_7_123.vi", vi_filename);
    }

    // Different tablet_id / index_id
    {
        std::string segment_filename = "0123_abcd.dat";
        std::string vi_filename = gen_vector_index_filename(segment_filename, 8, 456);
        ASSERT_EQ("0123_abcd_8_456.vi", vi_filename);
    }

    // Segment filename without .dat: append _{tablet_id}_{index_id}.vi to the raw name (fallback branch).
    {
        std::string segment_filename = "0123_abcd";
        std::string vi_filename = gen_vector_index_filename(segment_filename, 9, 789);
        ASSERT_EQ("0123_abcd_9_789.vi", vi_filename);
    }

    // Two tablets sharing the same (bundle) segment filename get distinct .vi names.
    {
        std::string segment_filename = "bundle_shared.dat";
        ASSERT_NE(gen_vector_index_filename(segment_filename, 100, 1),
                  gen_vector_index_filename(segment_filename, 200, 1));
    }
}

TEST_F(FilenamesTest, gen_vector_index_path_from_segment_path) {
    // Segment path with a multi-level directory: keep the directory and substitute
    // the .dat suffix on the basename with _{index_id}.vi.
    {
        std::string seg_path = "/foo/bar/0000000000000003_6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b.dat";
        std::string vi_path = gen_vector_index_path_from_segment_path(seg_path, 5, 0);
        ASSERT_EQ("/foo/bar/0000000000000003_6bc1edf0-fba6-4aa1-b0d4-ee5b88ef156b_5_0.vi", vi_path);
    }

    // Single-level directory.
    {
        std::string seg_path = "data/0123_abcd.dat";
        std::string vi_path = gen_vector_index_path_from_segment_path(seg_path, 5, 42);
        ASSERT_EQ("data/0123_abcd_5_42.vi", vi_path);
    }

    // No directory part: return just the .vi filename.
    {
        std::string seg_path = "0123_abcd.dat";
        std::string vi_path = gen_vector_index_path_from_segment_path(seg_path, 5, 7);
        ASSERT_EQ("0123_abcd_5_7.vi", vi_path);
    }

    // Root-only directory (leading slash, nothing before it): treat as no parent dir.
    {
        std::string seg_path = "/seg.dat";
        std::string vi_path = gen_vector_index_path_from_segment_path(seg_path, 5, 1);
        ASSERT_EQ("seg_5_1.vi", vi_path);
    }

    // Segment basename without .dat suffix falls through gen_vector_index_filename's
    // fallback branch: append _{tablet_id}_{index_id}.vi to the raw name.
    {
        std::string seg_path = "/foo/bar/0123_abcd";
        std::string vi_path = gen_vector_index_path_from_segment_path(seg_path, 5, 9);
        ASSERT_EQ("/foo/bar/0123_abcd_5_9.vi", vi_path);
    }

    // A legacy segment (no recorded uid) keeps its pre-uid name on the read path.
    {
        std::string seg_path = "data/0123_abcd.dat";
        std::string vi_path = gen_vector_index_path_from_segment_path(seg_path, kLegacyVectorIndexUid, 42);
        ASSERT_EQ("data/0123_abcd_42.vi", vi_path);
    }
}

// A segment written before segment_vector_index_uid existed records vector_index_ids but no uid; its
// .vi files carry the pre-uid name "<segment_base>_<index_id>.vi". Every caller that names a persisted
// segment's .vi (read, rewrite, build, vacuum, snapshot) must land on that name, not on uid 0.
TEST_F(FilenamesTest, gen_vector_index_filename_for_legacy_segment) {
    SegmentMetadataPB legacy;
    legacy.set_filename("0123_abcd.dat");
    legacy.add_vector_index_ids(7);
    ASSERT_EQ(kLegacyVectorIndexUid, resolve_segment_vector_index_uid(legacy));
    ASSERT_EQ("0123_abcd_7.vi", gen_vector_index_filename_for_segment(legacy, 7));
    ASSERT_EQ("0123_abcd_7.vi", gen_vector_index_filename("0123_abcd", kLegacyVectorIndexUid, 7));

    // A recorded uid, including 0, keeps the uid naming.
    SegmentMetadataPB modern = legacy;
    modern.set_segment_vector_index_uid(0);
    ASSERT_EQ(0, resolve_segment_vector_index_uid(modern));
    ASSERT_EQ("0123_abcd_0_7.vi", gen_vector_index_filename_for_segment(modern, 7));
    modern.set_segment_vector_index_uid(9);
    ASSERT_EQ("0123_abcd_9_7.vi", gen_vector_index_filename_for_segment(modern, 7));
}

TEST_F(FilenamesTest, is_vector_index) {
    ASSERT_TRUE(is_vector_index("0123_abcd_123.vi"));
    ASSERT_TRUE(is_vector_index("vector_index.vi"));
    ASSERT_TRUE(is_vector_index("a.vi"));
    ASSERT_FALSE(is_vector_index("0123_abcd.dat"));
    ASSERT_FALSE(is_vector_index("file.ivt"));
    ASSERT_FALSE(is_vector_index(""));
    ASSERT_FALSE(is_vector_index("file.vi.bak")); // .vi is substring, but suffix is .bak
}
} // namespace starrocks::lake
