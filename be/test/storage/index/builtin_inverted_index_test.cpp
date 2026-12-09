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

#include <algorithm>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include "base/string/slice.h"
#include "base/testutil/assert.h"
#include "column/chunk_factory.h"
#include "exec/exec_env.h"
#include "fs/fs_memory.h"
#include "gen_cpp/segment.pb.h"
#include "io/seekable_input_stream.h"
#include "roaring/roaring.hh"
#include "runtime/mem_tracker.h"
#include "storage/index/inverted/builtin/builtin_inverted_index_iterator.h"
#include "storage/index/inverted/builtin/builtin_inverted_reader.h"
#include "storage/index/inverted/builtin/builtin_inverted_writer.h"
#include "storage/index/inverted/builtin/builtin_simple_analyzer.h"
#include "storage/index/inverted/inverted_index_common.h"
#include "storage/index/inverted/inverted_index_option.h"
#include "storage/rowset/bitmap_index_reader.h"
#include "storage/tablet_index.h"
#include "storage/types.h"
#include "storage_primitive/column_predicate.h"
#include "storage_primitive/column_predicate_factory.h"

namespace starrocks {

class FakeGinWarmHandle final : public io::CacheWarmHandle {
public:
    size_t submitted_blocks() const override { return 1; }
    size_t pending_blocks() const override { return 0; }
};

// Records, in order, the page reads ('r') and the background fill requests ('w') of an index by offset.
class RecordingGinInputStream final : public io::SeekableInputStreamWrapper {
public:
    explicit RecordingGinInputStream(std::shared_ptr<io::SeekableInputStream> stream)
            : SeekableInputStreamWrapper(stream.get(), kDontTakeOwnership), _stream(std::move(stream)) {}

    Status read_at_fully(int64_t offset, void* out, int64_t count) override {
        events.emplace_back('r', offset);
        return SeekableInputStreamWrapper::read_at_fully(offset, out, count);
    }

    StatusOr<std::shared_ptr<io::CacheWarmHandle>> warm_cache_async(int64_t offset, size_t length,
                                                                    bool urgent) override {
        events.emplace_back('w', offset);
        return std::make_shared<FakeGinWarmHandle>();
    }

    // The position of the first event of |kind| at |offset|, or events.size() if there is none.
    size_t first(char kind, int64_t offset) const {
        for (size_t i = 0; i < events.size(); i++) {
            if (events[i] == std::make_pair(kind, offset)) return i;
        }
        return events.size();
    }

    size_t count(char kind) const {
        return std::count_if(events.begin(), events.end(), [kind](const auto& e) { return e.first == kind; });
    }

    std::vector<std::pair<char, int64_t>> events;

private:
    std::shared_ptr<io::SeekableInputStream> _stream;
};

class BuiltinInvertedIndexTest : public testing::Test {
public:
    const std::string kTestDir = "/builtin_inverted_index_test";

protected:
    void SetUp() override {
        _fs = std::make_shared<MemoryFileSystem>();
        ASSERT_TRUE(_fs->create_dir(kTestDir).ok());

        _opts.use_page_cache = true;
        _opts.stats = &_stats;
    }

    void TearDown() override {}

protected:
    std::shared_ptr<MemoryFileSystem> _fs;
    IndexReadOptions _opts;
    OlapReaderStatistics _stats;
};

// Basic sanity test for parser=none: builtin inverted index should behave like a normal
// string bitmap index where each distinct whole value maps to a posting list of rowids.
TEST_F(BuiltinInvertedIndexTest, test_parser_none_equal_query) {
    // Prepare test data: "apple" appears twice, "banana" once.
    std::vector<std::string> values = {"apple", "banana", "apple"};
    std::vector<Slice> slices;
    slices.reserve(values.size());
    for (auto& v : values) {
        slices.emplace_back(v.data(), v.size());
    }

    // Configure a TabletIndex with parser=none.
    TabletIndex tablet_index;
    tablet_index.add_index_properties(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_NONE);

    TypeInfoPtr type_info = get_type_info(TYPE_VARCHAR);

    std::string file_name = kTestDir + "/parser_none";
    ColumnMetaPB meta;
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));

        std::unique_ptr<InvertedWriter> writer;
        ASSERT_OK(BuiltinInvertedWriter::create(type_info, &tablet_index, &writer));
        ASSERT_OK(writer->init());

        writer->add_values(slices.data(), slices.size());
        writer->add_nulls(0);
        ASSERT_OK(writer->finish(wfile.get(), &meta));
        ASSERT_TRUE(wfile->close().ok());
    }

    ASSERT_EQ(1, meta.indexes_size());
    const auto& index_meta = meta.indexes(0);
    ASSERT_EQ(BUILTIN_INVERTED_INDEX, index_meta.type());
    ASSERT_TRUE(index_meta.has_builtin_inverted_index());
    const auto& builtin_meta = index_meta.builtin_inverted_index();
    ASSERT_TRUE(builtin_meta.has_bitmap_index());

    // Load builtin inverted index via BuiltinInvertedReader.
    ASSIGN_OR_ABORT(auto rfile, _fs->new_random_access_file(file_name));
    _opts.read_file = rfile.get();
    _opts.segment_rows = slices.size();

    auto tablet_index_sp = std::make_shared<TabletIndex>(tablet_index);
    std::unique_ptr<InvertedReader> reader;
    ASSERT_OK(BuiltinInvertedReader::create(tablet_index_sp, TYPE_VARCHAR, &reader));

    // BuiltinInvertedReader::load expects a non-null meta pointer.
    BuiltinInvertedIndexPB builtin_meta_copy = builtin_meta;
    ASSERT_OK(reader->load(_opts, &builtin_meta_copy));

    InvertedIndexIterator* iter = nullptr;
    ASSERT_OK(reader->new_iterator(tablet_index_sp, &iter, _opts));

    // Query "apple" with EQUAL_QUERY. Should hit rowids 0 and 2.
    roaring::Roaring bitmap;
    Slice query("apple");
    ASSERT_OK(iter->read_from_inverted_index("c0", &query, InvertedIndexQueryType::EQUAL_QUERY, &bitmap));
    ASSERT_EQ(2, bitmap.cardinality());
    ASSERT_TRUE(bitmap.contains(0));
    ASSERT_TRUE(bitmap.contains(2));

    delete iter;
}

TEST_F(BuiltinInvertedIndexTest, test_parser_none_match_all_uses_whole_query) {
    std::vector<std::string> values = {"hello world", "hello", "world"};
    std::vector<Slice> slices;
    slices.reserve(values.size());
    for (auto& v : values) {
        slices.emplace_back(v.data(), v.size());
    }

    TabletIndex tablet_index;
    tablet_index.add_index_properties(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_NONE);

    TypeInfoPtr type_info = get_type_info(TYPE_VARCHAR);
    std::string file_name = kTestDir + "/parser_none_match_all";
    ColumnMetaPB meta;
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));

        std::unique_ptr<InvertedWriter> writer;
        ASSERT_OK(BuiltinInvertedWriter::create(type_info, &tablet_index, &writer));
        ASSERT_OK(writer->init());
        writer->add_values(slices.data(), slices.size());
        writer->add_nulls(0);
        ASSERT_OK(writer->finish(wfile.get(), &meta));
        ASSERT_TRUE(wfile->close().ok());
    }

    ASSIGN_OR_ABORT(auto rfile, _fs->new_random_access_file(file_name));
    _opts.read_file = rfile.get();
    _opts.segment_rows = slices.size();

    auto tablet_index_sp = std::make_shared<TabletIndex>(tablet_index);
    std::unique_ptr<InvertedReader> reader;
    ASSERT_OK(BuiltinInvertedReader::create(tablet_index_sp, TYPE_VARCHAR, &reader));

    BuiltinInvertedIndexPB builtin_meta_copy = meta.indexes(0).builtin_inverted_index();
    ASSERT_OK(reader->load(_opts, &builtin_meta_copy));

    InvertedIndexIterator* iter = nullptr;
    ASSERT_OK(reader->new_iterator(tablet_index_sp, &iter, _opts));

    roaring::Roaring bitmap;
    Slice query("hello world");
    ASSERT_OK(iter->read_from_inverted_index("c0", &query, InvertedIndexQueryType::MATCH_ALL_QUERY, &bitmap));
    ASSERT_EQ(1, bitmap.cardinality());
    ASSERT_TRUE(bitmap.contains(0));

    delete iter;
}

// Test tokenized english parser: verify equality and prefix wildcard behaviour.
TEST_F(BuiltinInvertedIndexTest, test_english_parser_queries) {
    // Values:
    //  row0: "hello world"
    //  row1: "hello"
    //  row2: "world"
    //  row3: "other"
    std::vector<std::string> values = {"hello world", "hello", "world", "other"};
    std::vector<Slice> slices;
    slices.reserve(values.size());
    for (auto& v : values) {
        slices.emplace_back(v.data(), v.size());
    }

    TabletIndex tablet_index;
    tablet_index.add_index_properties(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_ENGLISH);

    TypeInfoPtr type_info = get_type_info(TYPE_VARCHAR);

    std::string file_name = kTestDir + "/english";
    ColumnMetaPB meta;
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));

        std::unique_ptr<InvertedWriter> writer;
        ASSERT_OK(BuiltinInvertedWriter::create(type_info, &tablet_index, &writer));
        ASSERT_OK(writer->init());

        writer->add_values(slices.data(), slices.size());
        writer->add_nulls(0);
        ASSERT_OK(writer->finish(wfile.get(), &meta));
        ASSERT_TRUE(wfile->close().ok());
    }

    ASSERT_EQ(1, meta.indexes_size());
    const auto& index_meta = meta.indexes(0);
    ASSERT_EQ(BUILTIN_INVERTED_INDEX, index_meta.type());
    const auto& builtin_meta = index_meta.builtin_inverted_index();

    ASSIGN_OR_ABORT(auto rfile, _fs->new_random_access_file(file_name));
    _opts.read_file = rfile.get();
    _opts.segment_rows = slices.size();

    auto tablet_index_sp = std::make_shared<TabletIndex>(tablet_index);
    std::unique_ptr<InvertedReader> reader;
    ASSERT_OK(BuiltinInvertedReader::create(tablet_index_sp, TYPE_VARCHAR, &reader));

    BuiltinInvertedIndexPB builtin_meta_copy = builtin_meta;
    ASSERT_OK(reader->load(_opts, &builtin_meta_copy));

    InvertedIndexIterator* iter = nullptr;
    ASSERT_OK(reader->new_iterator(tablet_index_sp, &iter, _opts));

    // EQUAL_QUERY "hello" should hit rows 0 and 1.
    {
        roaring::Roaring bitmap;
        Slice query("hello");
        ASSERT_OK(iter->read_from_inverted_index("c0", &query, InvertedIndexQueryType::EQUAL_QUERY, &bitmap));
        ASSERT_EQ(2, bitmap.cardinality());
        ASSERT_TRUE(bitmap.contains(0));
        ASSERT_TRUE(bitmap.contains(1));
    }

    // MATCH_WILDCARD_QUERY "he%" should behave like a prefix query on terms starting with "he".
    {
        roaring::Roaring bitmap;
        Slice query("he%");
        ASSERT_OK(iter->read_from_inverted_index("c0", &query, InvertedIndexQueryType::MATCH_WILDCARD_QUERY, &bitmap));
        ASSERT_EQ(2, bitmap.cardinality());
        ASSERT_TRUE(bitmap.contains(0));
        ASSERT_TRUE(bitmap.contains(1));
    }

    delete iter;
}

// Test MATCH_ANY and MATCH_ALL semantics for english parser, with and without wildcard tokens.
TEST_F(BuiltinInvertedIndexTest, test_english_parser_match_any_all_queries) {
    // Values:
    //  row0: "hello world"
    //  row1: "hello"
    //  row2: "world"
    //  row3: "other"
    std::vector<std::string> values = {"hello world", "hello", "world", "other"};
    std::vector<Slice> slices;
    slices.reserve(values.size());
    for (auto& v : values) {
        slices.emplace_back(v.data(), v.size());
    }

    TabletIndex tablet_index;
    tablet_index.add_index_properties(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_ENGLISH);

    TypeInfoPtr type_info = get_type_info(TYPE_VARCHAR);

    std::string file_name = kTestDir + "/english_match_any_all";
    ColumnMetaPB meta;
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));

        std::unique_ptr<InvertedWriter> writer;
        ASSERT_OK(BuiltinInvertedWriter::create(type_info, &tablet_index, &writer));
        ASSERT_OK(writer->init());

        writer->add_values(slices.data(), slices.size());
        writer->add_nulls(0);
        ASSERT_OK(writer->finish(wfile.get(), &meta));
        ASSERT_TRUE(wfile->close().ok());
    }

    ASSERT_EQ(1, meta.indexes_size());
    const auto& index_meta = meta.indexes(0);
    ASSERT_EQ(BUILTIN_INVERTED_INDEX, index_meta.type());
    const auto& builtin_meta = index_meta.builtin_inverted_index();

    ASSIGN_OR_ABORT(auto rfile, _fs->new_random_access_file(file_name));
    _opts.read_file = rfile.get();
    _opts.segment_rows = slices.size();

    auto tablet_index_sp = std::make_shared<TabletIndex>(tablet_index);
    std::unique_ptr<InvertedReader> reader;
    ASSERT_OK(BuiltinInvertedReader::create(tablet_index_sp, TYPE_VARCHAR, &reader));

    BuiltinInvertedIndexPB builtin_meta_copy = builtin_meta;
    ASSERT_OK(reader->load(_opts, &builtin_meta_copy));

    InvertedIndexIterator* iter = nullptr;
    ASSERT_OK(reader->new_iterator(tablet_index_sp, &iter, _opts));

    // MATCH_ANY with exact tokens "hello world" should hit rows 0, 1, and 2.
    {
        roaring::Roaring bitmap;
        Slice query("hello world");
        ASSERT_OK(iter->read_from_inverted_index("c0", &query, InvertedIndexQueryType::MATCH_ANY_QUERY, &bitmap));
        ASSERT_EQ(3, bitmap.cardinality());
        ASSERT_TRUE(bitmap.contains(0));
        ASSERT_TRUE(bitmap.contains(1));
        ASSERT_TRUE(bitmap.contains(2));
        ASSERT_FALSE(bitmap.contains(3));
    }

    // MATCH_ALL with exact tokens "hello world" should hit only row 0.
    {
        roaring::Roaring bitmap;
        Slice query("hello world");
        ASSERT_OK(iter->read_from_inverted_index("c0", &query, InvertedIndexQueryType::MATCH_ALL_QUERY, &bitmap));
        ASSERT_EQ(1, bitmap.cardinality());
        ASSERT_TRUE(bitmap.contains(0));
        ASSERT_FALSE(bitmap.contains(1));
        ASSERT_FALSE(bitmap.contains(2));
        ASSERT_FALSE(bitmap.contains(3));
    }

    // MATCH_ANY with punctuation-delimited tokens should use the configured parser instead of space splitting.
    {
        roaring::Roaring bitmap;
        std::string pattern = std::string("hello,world");
        Slice query(pattern);
        ASSERT_OK(iter->read_from_inverted_index("c0", &query, InvertedIndexQueryType::MATCH_ANY_QUERY, &bitmap));
        ASSERT_EQ(3, bitmap.cardinality());
        ASSERT_TRUE(bitmap.contains(0));
        ASSERT_TRUE(bitmap.contains(1));
        ASSERT_TRUE(bitmap.contains(2));
        ASSERT_FALSE(bitmap.contains(3));
    }

    // MATCH_ALL with punctuation-delimited tokens should also follow parser tokenization.
    {
        roaring::Roaring bitmap;
        std::string pattern = std::string("hello,world");
        Slice query(pattern);
        ASSERT_OK(iter->read_from_inverted_index("c0", &query, InvertedIndexQueryType::MATCH_ALL_QUERY, &bitmap));
        ASSERT_EQ(1, bitmap.cardinality());
        ASSERT_TRUE(bitmap.contains(0));
        ASSERT_FALSE(bitmap.contains(1));
        ASSERT_FALSE(bitmap.contains(2));
        ASSERT_FALSE(bitmap.contains(3));
    }

    delete iter;
}

TEST_F(BuiltinInvertedIndexTest, test_get_next_prefix) {
    // Normal case
    ASSERT_EQ("abd", get_next_prefix(Slice("abc")));

    // Trailing 0xFF case: should increment and truncate
    ASSERT_EQ("b", get_next_prefix(Slice("a\xFF")));
    ASSERT_EQ("ac", get_next_prefix(Slice("ab\xFF")));
    ASSERT_EQ("b", get_next_prefix(Slice("a\xFF\xFF")));

    // All 0xFF case: should return empty string (overflow)
    ASSERT_EQ("", get_next_prefix(Slice("\xFF")));
    ASSERT_EQ("", get_next_prefix(Slice("\xFF\xFF")));

    // Empty prefix
    ASSERT_EQ("", get_next_prefix(Slice("")));
}

// Test wildcard query with various prefixes to verify range calculation and truncation
TEST_F(BuiltinInvertedIndexTest, test_prefix_overflow_query) {
    std::vector<std::string> values = {
            "abc",    "abca",       "abd",                 // Case 1: abc% -> range [abc, abd)
            "a\xFF",  "a\xFF\x01",  "b",                   // Case 2: a\xFF% -> range [a\xFF, b)
            "ab\xFF", "ab\xFF\x01", "ac",                  // Case 3: ab\xFF% -> range [ab\xFF, ac)
            "\xFE",   "\xFF",       "\xFF\x01", "\xFF\xFF" // Case 4 & 5: \xFF% -> [ \xFF, end]
    };
    std::vector<Slice> slices;
    for (auto& v : values) {
        slices.emplace_back(v.data(), v.size());
    }

    TabletIndex tablet_index;
    tablet_index.add_index_properties(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_NONE);
    TypeInfoPtr type_info = get_type_info(TYPE_VARCHAR);
    std::string file_name = kTestDir + "/prefix_overflow";
    ColumnMetaPB meta;
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
        std::unique_ptr<InvertedWriter> writer;
        ASSERT_OK(BuiltinInvertedWriter::create(type_info, &tablet_index, &writer));
        ASSERT_OK(writer->init());
        writer->add_values(slices.data(), slices.size());
        writer->add_nulls(0);
        ASSERT_OK(writer->finish(wfile.get(), &meta));
        ASSERT_TRUE(wfile->close().ok());
    }

    ASSIGN_OR_ABORT(auto rfile, _fs->new_random_access_file(file_name));
    _opts.read_file = rfile.get();
    _opts.segment_rows = slices.size();
    auto tablet_index_sp = std::make_shared<TabletIndex>(tablet_index);
    std::unique_ptr<InvertedReader> reader;
    ASSERT_OK(BuiltinInvertedReader::create(tablet_index_sp, TYPE_VARCHAR, &reader));
    BuiltinInvertedIndexPB builtin_meta_copy = meta.indexes(0).builtin_inverted_index();
    ASSERT_OK(reader->load(_opts, &builtin_meta_copy));

    InvertedIndexIterator* iter = nullptr;
    ASSERT_OK(reader->new_iterator(tablet_index_sp, &iter, _opts));

    // 1. Test "abc%"
    {
        roaring::Roaring bitmap;
        Slice query("abc%");
        ASSERT_OK(iter->read_from_inverted_index("c0", &query, InvertedIndexQueryType::MATCH_WILDCARD_QUERY, &bitmap));
        // Should hit: "abc", "abca" (rowid 0, 1); should NOT include "abd" (rowid 2)
        ASSERT_EQ(2, bitmap.cardinality());
        ASSERT_TRUE(bitmap.contains(0));
        ASSERT_TRUE(bitmap.contains(1));
    }

    // 2. Test "a\xFF%"
    {
        roaring::Roaring bitmap;
        Slice query("a\xFF%");
        ASSERT_OK(iter->read_from_inverted_index("c0", &query, InvertedIndexQueryType::MATCH_WILDCARD_QUERY, &bitmap));
        // Should hit: "a\xFF", "a\xFF\x01" (rowid 3, 4); should NOT include "b" (rowid 5)
        ASSERT_EQ(2, bitmap.cardinality());
        ASSERT_TRUE(bitmap.contains(3));
        ASSERT_TRUE(bitmap.contains(4));
    }

    // 3. Test "ab\xFF%"
    {
        roaring::Roaring bitmap;
        Slice query("ab\xFF%");
        ASSERT_OK(iter->read_from_inverted_index("c0", &query, InvertedIndexQueryType::MATCH_WILDCARD_QUERY, &bitmap));
        // Should hit: "ab\xFF", "ab\xFF\x01" (rowid 6, 7); should NOT include "ac" (rowid 8)
        ASSERT_EQ(2, bitmap.cardinality());
        ASSERT_TRUE(bitmap.contains(6));
        ASSERT_TRUE(bitmap.contains(7));
    }

    // 4. Test "\xFF%" (Overflow case)
    {
        roaring::Roaring bitmap;
        Slice query("\xFF%");
        ASSERT_OK(iter->read_from_inverted_index("c0", &query, InvertedIndexQueryType::MATCH_WILDCARD_QUERY, &bitmap));
        // Should hit all starting with \xFF: "\xFF", "\xFF\x01", "\xFF\xFF" (rowid 10, 11, 12)
        ASSERT_EQ(3, bitmap.cardinality());
        ASSERT_TRUE(bitmap.contains(10));
        ASSERT_TRUE(bitmap.contains(11));
        ASSERT_TRUE(bitmap.contains(12));
    }

    // 5. Test "\xFE%"
    {
        roaring::Roaring bitmap;
        Slice query("\xFE%");
        ASSERT_OK(iter->read_from_inverted_index("c0", &query, InvertedIndexQueryType::MATCH_WILDCARD_QUERY, &bitmap));
        // Should hit: "\xFE" (rowid 9)
        ASSERT_EQ(1, bitmap.cardinality());
        ASSERT_TRUE(bitmap.contains(9));
    }

    delete iter;
}

// Test wildcard queries with NULL rows to ensure NULLs are never matched by LIKE predicates.
TEST_F(BuiltinInvertedIndexTest, test_wildcard_query_with_nulls) {
    // Row layout (parser = none):
    //  row0: "abc"
    //  row1: NULL
    //  row2: "abd"
    //  row3: "zzz"
    //  row4: NULL
    std::vector<std::string> values = {"abc", "abd", "zzz"};
    std::vector<Slice> slices;
    for (auto& v : values) {
        slices.emplace_back(v.data(), v.size());
    }

    TabletIndex tablet_index;
    tablet_index.add_index_properties(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_NONE);
    TypeInfoPtr type_info = get_type_info(TYPE_VARCHAR);
    std::string file_name = kTestDir + "/wildcard_with_nulls";
    ColumnMetaPB meta;
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
        std::unique_ptr<InvertedWriter> writer;
        ASSERT_OK(BuiltinInvertedWriter::create(type_info, &tablet_index, &writer));
        ASSERT_OK(writer->init());

        // rows: 0:"abc", 1:NULL, 2:"abd", 3:"zzz", 4:NULL
        writer->add_values(&slices[0], 1); // row 0
        writer->add_nulls(1);              // row 1
        writer->add_values(&slices[1], 1); // row 2
        writer->add_values(&slices[2], 1); // row 3
        writer->add_nulls(1);              // row 4

        ASSERT_OK(writer->finish(wfile.get(), &meta));
        ASSERT_TRUE(wfile->close().ok());
    }

    ASSIGN_OR_ABORT(auto rfile, _fs->new_random_access_file(file_name));
    _opts.read_file = rfile.get();
    _opts.segment_rows = slices.size();
    auto tablet_index_sp = std::make_shared<TabletIndex>(tablet_index);
    std::unique_ptr<InvertedReader> reader;
    ASSERT_OK(BuiltinInvertedReader::create(tablet_index_sp, TYPE_VARCHAR, &reader));
    BuiltinInvertedIndexPB builtin_meta_copy = meta.indexes(0).builtin_inverted_index();
    ASSERT_OK(reader->load(_opts, &builtin_meta_copy));

    InvertedIndexIterator* iter = nullptr;
    ASSERT_OK(reader->new_iterator(tablet_index_sp, &iter, _opts));

    // 1. "a%" should hit only non-NULL rows starting with "a" (rowids 0 and 2).
    {
        roaring::Roaring bitmap;
        Slice query("a%");
        ASSERT_OK(iter->read_from_inverted_index("c0", &query, InvertedIndexQueryType::MATCH_WILDCARD_QUERY, &bitmap));
        ASSERT_EQ(2, bitmap.cardinality());
        ASSERT_TRUE(bitmap.contains(0));
        ASSERT_TRUE(bitmap.contains(2));
        ASSERT_FALSE(bitmap.contains(1));
        ASSERT_FALSE(bitmap.contains(3));
        ASSERT_FALSE(bitmap.contains(4));
    }

    // 2. "z%" (max term prefix) should hit only row3 and never include NULLs.
    {
        roaring::Roaring bitmap;
        Slice query("z%");
        ASSERT_OK(iter->read_from_inverted_index("c0", &query, InvertedIndexQueryType::MATCH_WILDCARD_QUERY, &bitmap));
        ASSERT_EQ(1, bitmap.cardinality());
        ASSERT_TRUE(bitmap.contains(3));
        ASSERT_FALSE(bitmap.contains(0));
        ASSERT_FALSE(bitmap.contains(1));
        ASSERT_FALSE(bitmap.contains(2));
        ASSERT_FALSE(bitmap.contains(4));
    }

    delete iter;
}

// Test prefix overflow case (\xFF%) with NULL rows to ensure NULLs are excluded from results.
TEST_F(BuiltinInvertedIndexTest, test_prefix_overflow_query_with_nulls) {
    // Row layout (parser = none):
    //  row0: "\xFE"
    //  row1: "\xFF"
    //  row2: NULL
    //  row3: "\xFF\x01"
    //  row4: "\xFF\xFF"
    //  row5: NULL
    std::vector<std::string> values = {"\xFE", "\xFF", "\xFF\x01", "\xFF\xFF"};
    std::vector<Slice> slices;
    for (auto& v : values) {
        slices.emplace_back(v.data(), v.size());
    }

    TabletIndex tablet_index;
    tablet_index.add_index_properties(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_NONE);
    TypeInfoPtr type_info = get_type_info(TYPE_VARCHAR);
    std::string file_name = kTestDir + "/prefix_overflow_with_nulls";
    ColumnMetaPB meta;
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
        std::unique_ptr<InvertedWriter> writer;
        ASSERT_OK(BuiltinInvertedWriter::create(type_info, &tablet_index, &writer));
        ASSERT_OK(writer->init());

        writer->add_values(&slices[0], 1); // row 0: "\xFE"
        writer->add_values(&slices[1], 1); // row 1: "\xFF"
        writer->add_nulls(1);              // row 2: NULL
        writer->add_values(&slices[2], 1); // row 3: "\xFF\x01"
        writer->add_values(&slices[3], 1); // row 4: "\xFF\xFF"
        writer->add_nulls(1);              // row 5: NULL

        ASSERT_OK(writer->finish(wfile.get(), &meta));
        ASSERT_TRUE(wfile->close().ok());
    }

    ASSIGN_OR_ABORT(auto rfile, _fs->new_random_access_file(file_name));
    _opts.read_file = rfile.get();
    _opts.segment_rows = slices.size();
    auto tablet_index_sp = std::make_shared<TabletIndex>(tablet_index);
    std::unique_ptr<InvertedReader> reader;
    ASSERT_OK(BuiltinInvertedReader::create(tablet_index_sp, TYPE_VARCHAR, &reader));
    BuiltinInvertedIndexPB builtin_meta_copy = meta.indexes(0).builtin_inverted_index();
    ASSERT_OK(reader->load(_opts, &builtin_meta_copy));

    InvertedIndexIterator* iter = nullptr;
    ASSERT_OK(reader->new_iterator(tablet_index_sp, &iter, _opts));

    // "\xFF%" should only hit non-NULL rows whose values start with 0xFF (rowids 1, 3, 4).
    {
        roaring::Roaring bitmap;
        std::string pattern = std::string("\xFF") + "%";
        Slice query(pattern);
        ASSERT_OK(iter->read_from_inverted_index("c0", &query, InvertedIndexQueryType::MATCH_WILDCARD_QUERY, &bitmap));
        ASSERT_EQ(3, bitmap.cardinality());
        ASSERT_TRUE(bitmap.contains(1));
        ASSERT_TRUE(bitmap.contains(3));
        ASSERT_TRUE(bitmap.contains(4));
        ASSERT_FALSE(bitmap.contains(0));
        ASSERT_FALSE(bitmap.contains(2));
        ASSERT_FALSE(bitmap.contains(5));
    }

    delete iter;
}

// Test BuiltinInvertedReader's query and query_null which should return InternalError
TEST_F(BuiltinInvertedIndexTest, test_reader_unsupported_query) {
    auto tablet_index = std::make_shared<TabletIndex>();
    std::unique_ptr<InvertedReader> reader;
    ASSERT_OK(BuiltinInvertedReader::create(tablet_index, TYPE_VARCHAR, &reader));

    roaring::Roaring bitmap;
    Slice query("test");
    ASSERT_TRUE(reader->query(nullptr, "c0", &query, InvertedIndexQueryType::EQUAL_QUERY, &bitmap).is_internal_error());
    ASSERT_TRUE(reader->query_null(nullptr, "c0", &bitmap).is_internal_error());
    ASSERT_EQ(InvertedIndexReaderType::TEXT, reader->get_inverted_index_reader_type());
}

// Test BuiltinInvertedIndexIterator's read_null and unsupported query types
TEST_F(BuiltinInvertedIndexTest, test_iterator_unsupported_ops) {
    TabletIndex tablet_index;
    tablet_index.add_index_properties(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_NONE);
    TypeInfoPtr type_info = get_type_info(TYPE_VARCHAR);
    std::string file_name = kTestDir + "/unsupported_ops";
    ColumnMetaPB meta;
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
        std::unique_ptr<InvertedWriter> writer;
        ASSERT_OK(BuiltinInvertedWriter::create(type_info, &tablet_index, &writer));
        ASSERT_OK(writer->init());
        Slice val("test");
        writer->add_values(&val, 1);
        ASSERT_OK(writer->finish(wfile.get(), &meta));
    }

    ASSIGN_OR_ABORT(auto rfile, _fs->new_random_access_file(file_name));
    _opts.read_file = rfile.get();
    _opts.segment_rows = 1;
    auto tablet_index_sp = std::make_shared<TabletIndex>(tablet_index);
    std::unique_ptr<InvertedReader> reader;
    ASSERT_OK(BuiltinInvertedReader::create(tablet_index_sp, TYPE_VARCHAR, &reader));
    BuiltinInvertedIndexPB builtin_meta_copy = meta.indexes(0).builtin_inverted_index();
    ASSERT_OK(reader->load(_opts, &builtin_meta_copy));

    InvertedIndexIterator* iter = nullptr;
    ASSERT_OK(reader->new_iterator(tablet_index_sp, &iter, _opts));

    roaring::Roaring bitmap;
    ASSERT_OK(iter->read_null("c0", &bitmap));
    ASSERT_TRUE(bitmap.isEmpty());

    Slice query("test");
    ASSERT_TRUE(iter->read_from_inverted_index("c0", &query, static_cast<InvertedIndexQueryType>(-1), &bitmap)
                        .is_invalid_argument());

    delete iter;
}

// Test BuiltinInvertedIndexIterator::read_null returns exactly the NULL rowids.
TEST_F(BuiltinInvertedIndexTest, test_iterator_read_null) {
    TabletIndex tablet_index;
    tablet_index.add_index_properties(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_NONE);
    TypeInfoPtr type_info = get_type_info(TYPE_VARCHAR);

    std::string file_name = kTestDir + "/read_null";
    ColumnMetaPB meta;
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
        std::unique_ptr<InvertedWriter> writer;
        ASSERT_OK(BuiltinInvertedWriter::create(type_info, &tablet_index, &writer));
        ASSERT_OK(writer->init());

        // Interleave values and NULLs so NULL rows land at rowids 2 and 4:
        //   rowid 0,1 -> "apple","banana"; rowid 2 -> NULL; rowid 3 -> "cherry"; rowid 4 -> NULL.
        std::vector<std::string> head = {"apple", "banana"};
        std::vector<Slice> head_slices;
        for (auto& v : head) {
            head_slices.emplace_back(v.data(), v.size());
        }
        writer->add_values(head_slices.data(), head_slices.size());
        writer->add_nulls(1);
        std::string tail = "cherry";
        Slice tail_slice(tail.data(), tail.size());
        writer->add_values(&tail_slice, 1);
        writer->add_nulls(1);
        ASSERT_OK(writer->finish(wfile.get(), &meta));
        ASSERT_TRUE(wfile->close().ok());
    }

    ASSIGN_OR_ABORT(auto rfile, _fs->new_random_access_file(file_name));
    _opts.read_file = rfile.get();
    _opts.segment_rows = 5;
    auto tablet_index_sp = std::make_shared<TabletIndex>(tablet_index);
    std::unique_ptr<InvertedReader> reader;
    ASSERT_OK(BuiltinInvertedReader::create(tablet_index_sp, TYPE_VARCHAR, &reader));
    BuiltinInvertedIndexPB builtin_meta_copy = meta.indexes(0).builtin_inverted_index();
    ASSERT_OK(reader->load(_opts, &builtin_meta_copy));

    InvertedIndexIterator* iter = nullptr;
    ASSERT_OK(reader->new_iterator(tablet_index_sp, &iter, _opts));

    roaring::Roaring bitmap;
    ASSERT_OK(iter->read_null("c0", &bitmap));
    ASSERT_EQ(2, bitmap.cardinality());
    ASSERT_TRUE(bitmap.contains(2));
    ASSERT_TRUE(bitmap.contains(4));
    ASSERT_FALSE(bitmap.contains(0));
    ASSERT_FALSE(bitmap.contains(1));
    ASSERT_FALSE(bitmap.contains(3));

    delete iter;
}

// Test BuiltinInvertedWriter::create with unsupported types
TEST_F(BuiltinInvertedIndexTest, test_writer_create_unsupported_type) {
    TabletIndex tablet_index;
    TypeInfoPtr type_info = get_type_info(TYPE_INT);
    std::unique_ptr<InvertedWriter> writer;
    ASSERT_FALSE(BuiltinInvertedWriter::create(type_info, &tablet_index, &writer).ok());
}

// Test BuiltinInvertedWriter with TYPE_CHAR and different parsers
TEST_F(BuiltinInvertedIndexTest, test_writer_char_and_parsers) {
    std::vector<InvertedIndexParserType> parsers = {InvertedIndexParserType::PARSER_STANDARD,
                                                    InvertedIndexParserType::PARSER_CHINESE};

    for (auto parser_type : parsers) {
        TabletIndex tablet_index;
        tablet_index.add_index_properties(INVERTED_INDEX_PARSER_KEY, inverted_index_parser_type_to_string(parser_type));
        TypeInfoPtr type_info = get_type_info(TYPE_CHAR);

        std::string file_name = kTestDir + "/writer_test_" + std::to_string(static_cast<int>(parser_type));
        ColumnMetaPB meta;
        {
            ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
            std::unique_ptr<InvertedWriter> writer;
            ASSERT_OK(BuiltinInvertedWriter::create(type_info, &tablet_index, &writer));
            ASSERT_OK(writer->init());

            std::vector<std::string> values = {"Hello World", "你好世界"};
            std::vector<Slice> slices;
            for (auto& v : values) slices.emplace_back(v);

            writer->add_values(slices.data(), slices.size());
            ASSERT_OK(writer->finish(wfile.get(), &meta));
        }
    }
}

// Test BuiltinInvertedIndexIterator with MATCH_ALL and MATCH_ANY mixed tokens
TEST_F(BuiltinInvertedIndexTest, test_mixed_token_queries) {
    std::vector<std::string> values = {"apple banana cherry", "apple fruit", "banana split"};
    std::vector<Slice> slices;
    for (auto& v : values) slices.emplace_back(v);

    TabletIndex tablet_index;
    tablet_index.add_index_properties(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_ENGLISH);
    TypeInfoPtr type_info = get_type_info(TYPE_VARCHAR);
    std::string file_name = kTestDir + "/mixed_tokens";
    ColumnMetaPB meta;
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
        std::unique_ptr<InvertedWriter> writer;
        ASSERT_OK(BuiltinInvertedWriter::create(type_info, &tablet_index, &writer));
        ASSERT_OK(writer->init());
        writer->add_values(slices.data(), slices.size());
        ASSERT_OK(writer->finish(wfile.get(), &meta));
    }

    ASSIGN_OR_ABORT(auto rfile, _fs->new_random_access_file(file_name));
    _opts.read_file = rfile.get();
    _opts.segment_rows = slices.size();
    auto tablet_index_sp = std::make_shared<TabletIndex>(tablet_index);
    std::unique_ptr<InvertedReader> reader;
    ASSERT_OK(BuiltinInvertedReader::create(tablet_index_sp, TYPE_VARCHAR, &reader));
    BuiltinInvertedIndexPB builtin_meta_copy = meta.indexes(0).builtin_inverted_index();
    ASSERT_OK(reader->load(_opts, &builtin_meta_copy));

    InvertedIndexIterator* iter = nullptr;
    ASSERT_OK(reader->new_iterator(tablet_index_sp, &iter, _opts));

    // MATCH_ANY follows parser tokenization, so use plain tokens here.
    {
        roaring::Roaring bitmap;
        Slice query("apple banana");
        ASSERT_OK(iter->read_from_inverted_index("c0", &query, InvertedIndexQueryType::MATCH_ANY_QUERY, &bitmap));
        ASSERT_EQ(3, bitmap.cardinality());
    }

    // MATCH_ALL follows parser tokenization, so use plain tokens here.
    {
        roaring::Roaring bitmap;
        Slice query("apple fruit");
        ASSERT_OK(iter->read_from_inverted_index("c0", &query, InvertedIndexQueryType::MATCH_ALL_QUERY, &bitmap));
        ASSERT_EQ(1, bitmap.cardinality());
        ASSERT_TRUE(bitmap.contains(1));
    }

    delete iter;
}

TEST_F(BuiltinInvertedIndexTest, test_chinese_parser_low_cardinality_match_all) {
    std::vector<std::string> values = {"低基数", "低基数", "高基数", "高基数", "低基数优化"};
    std::vector<Slice> slices;
    slices.reserve(values.size());
    for (auto& v : values) {
        slices.emplace_back(v.data(), v.size());
    }

    TabletIndex tablet_index;
    tablet_index.add_index_properties(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_CHINESE);
    TypeInfoPtr type_info = get_type_info(TYPE_VARCHAR);
    std::string file_name = kTestDir + "/chinese_low_cardinality";
    ColumnMetaPB meta;
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
        std::unique_ptr<InvertedWriter> writer;
        ASSERT_OK(BuiltinInvertedWriter::create(type_info, &tablet_index, &writer));
        ASSERT_OK(writer->init());
        writer->add_values(slices.data(), slices.size());
        writer->add_nulls(0);
        ASSERT_OK(writer->finish(wfile.get(), &meta));
        ASSERT_TRUE(wfile->close().ok());
    }

    ASSIGN_OR_ABORT(auto rfile, _fs->new_random_access_file(file_name));
    _opts.read_file = rfile.get();
    _opts.segment_rows = slices.size();
    auto tablet_index_sp = std::make_shared<TabletIndex>(tablet_index);
    std::unique_ptr<InvertedReader> reader;
    ASSERT_OK(BuiltinInvertedReader::create(tablet_index_sp, TYPE_VARCHAR, &reader));
    BuiltinInvertedIndexPB builtin_meta_copy = meta.indexes(0).builtin_inverted_index();
    ASSERT_OK(reader->load(_opts, &builtin_meta_copy));

    InvertedIndexIterator* iter = nullptr;
    ASSERT_OK(reader->new_iterator(tablet_index_sp, &iter, _opts));

    roaring::Roaring bitmap;
    Slice query("低基数");
    ASSERT_OK(iter->read_from_inverted_index("c0", &query, InvertedIndexQueryType::MATCH_ALL_QUERY, &bitmap));
    ASSERT_EQ(3, bitmap.cardinality());
    ASSERT_TRUE(bitmap.contains(0));
    ASSERT_TRUE(bitmap.contains(1));
    ASSERT_TRUE(bitmap.contains(4));
    ASSERT_FALSE(bitmap.contains(2));
    ASSERT_FALSE(bitmap.contains(3));

    delete iter;
}

// Test BuiltinInvertedIndexIterator with invalid wildcard query (no %)
TEST_F(BuiltinInvertedIndexTest, test_invalid_wildcard) {
    TabletIndex tablet_index;
    tablet_index.add_index_properties(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_NONE);
    TypeInfoPtr type_info = get_type_info(TYPE_VARCHAR);
    std::string file_name = kTestDir + "/invalid_wildcard";
    ColumnMetaPB meta;
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
        std::unique_ptr<InvertedWriter> writer;
        ASSERT_OK(BuiltinInvertedWriter::create(type_info, &tablet_index, &writer));
        ASSERT_OK(writer->init());
        Slice val("test");
        writer->add_values(&val, 1);
        ASSERT_OK(writer->finish(wfile.get(), &meta));
    }

    ASSIGN_OR_ABORT(auto rfile, _fs->new_random_access_file(file_name));
    _opts.read_file = rfile.get();
    _opts.segment_rows = 1;
    auto tablet_index_sp = std::make_shared<TabletIndex>(tablet_index);
    std::unique_ptr<InvertedReader> reader;
    ASSERT_OK(BuiltinInvertedReader::create(tablet_index_sp, TYPE_VARCHAR, &reader));
    BuiltinInvertedIndexPB builtin_meta_copy = meta.indexes(0).builtin_inverted_index();
    ASSERT_OK(reader->load(_opts, &builtin_meta_copy));

    InvertedIndexIterator* iter = nullptr;
    ASSERT_OK(reader->new_iterator(tablet_index_sp, &iter, _opts));

    roaring::Roaring bitmap;
    Slice query("test"); // No %
    ASSERT_TRUE(iter->read_from_inverted_index("c0", &query, InvertedIndexQueryType::MATCH_WILDCARD_QUERY, &bitmap)
                        .is_internal_error());

    delete iter;
}

// Test complex wildcard query like "a%c" to trigger predicate seek
TEST_F(BuiltinInvertedIndexTest, test_complex_wildcard_query) {
    std::vector<std::string> values = {"abc", "acc", "aec", "afc", "bbc"};
    std::vector<Slice> slices;
    for (auto& v : values) slices.emplace_back(v);

    TabletIndex tablet_index;
    tablet_index.add_index_properties(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_NONE);
    TypeInfoPtr type_info = get_type_info(TYPE_VARCHAR);
    std::string file_name = kTestDir + "/complex_wildcard";
    ColumnMetaPB meta;
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
        std::unique_ptr<InvertedWriter> writer;
        ASSERT_OK(BuiltinInvertedWriter::create(type_info, &tablet_index, &writer));
        ASSERT_OK(writer->init());
        writer->add_values(slices.data(), slices.size());

        // Exercise size()
        ASSERT_GT(writer->size(), 0);

        ASSERT_OK(writer->finish(wfile.get(), &meta));
    }

    ASSIGN_OR_ABORT(auto rfile, _fs->new_random_access_file(file_name));
    _opts.read_file = rfile.get();
    _opts.segment_rows = slices.size();
    auto tablet_index_sp = std::make_shared<TabletIndex>(tablet_index);
    std::unique_ptr<InvertedReader> reader;
    ASSERT_OK(BuiltinInvertedReader::create(tablet_index_sp, TYPE_VARCHAR, &reader));
    BuiltinInvertedIndexPB builtin_meta_copy = meta.indexes(0).builtin_inverted_index();
    ASSERT_OK(reader->load(_opts, &builtin_meta_copy));

    InvertedIndexIterator* iter = nullptr;
    ASSERT_OK(reader->new_iterator(tablet_index_sp, &iter, _opts));

    // "a%c" should hit abc, acc, aec, afc (rowids 0, 1, 2, 3)
    {
        roaring::Roaring bitmap;
        Slice query("a%c");
        ASSERT_OK(iter->read_from_inverted_index("c0", &query, InvertedIndexQueryType::MATCH_WILDCARD_QUERY, &bitmap));
        ASSERT_EQ(4, bitmap.cardinality());
        ASSERT_TRUE(bitmap.contains(0));
        ASSERT_TRUE(bitmap.contains(1));
        ASSERT_TRUE(bitmap.contains(2));
        ASSERT_TRUE(bitmap.contains(3));
        ASSERT_FALSE(bitmap.contains(4));
    }

    // Prefix not found case: "z%"
    {
        roaring::Roaring bitmap;
        Slice query("z%");
        ASSERT_OK(iter->read_from_inverted_index("c0", &query, InvertedIndexQueryType::MATCH_WILDCARD_QUERY, &bitmap));
        ASSERT_EQ(0, bitmap.cardinality());
    }

    // Explicitly call close
    ASSERT_OK(iter->close());

    delete iter;
}

// Verify that BuiltinInvertedReader correctly tracks memory via the builtin_inverted_index_mem_tracker.
// The tracker balance should be zero after the reader is destroyed.
TEST_F(BuiltinInvertedIndexTest, test_mem_tracker_balance) {
    auto* tracker = RuntimeEnv::GetInstance()->builtin_inverted_index_mem_tracker();
    int64_t baseline = tracker != nullptr ? tracker->consumption() : 0;

    std::vector<std::string> values = {"alpha", "beta", "gamma"};
    std::vector<Slice> slices;
    slices.reserve(values.size());
    for (auto& v : values) {
        slices.emplace_back(v.data(), v.size());
    }

    TabletIndex tablet_index;
    tablet_index.add_index_properties(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_NONE);

    TypeInfoPtr type_info = get_type_info(TYPE_VARCHAR);

    std::string file_name = kTestDir + "/mem_tracker_test";
    ColumnMetaPB meta;
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
        std::unique_ptr<InvertedWriter> writer;
        ASSERT_OK(BuiltinInvertedWriter::create(type_info, &tablet_index, &writer));
        ASSERT_OK(writer->init());
        writer->add_values(slices.data(), slices.size());
        writer->add_nulls(0);
        ASSERT_OK(writer->finish(wfile.get(), &meta));
        ASSERT_TRUE(wfile->close().ok());
    }

    const auto& builtin_meta = meta.indexes(0).builtin_inverted_index();
    ASSIGN_OR_ABORT(auto rfile, _fs->new_random_access_file(file_name));
    _opts.read_file = rfile.get();
    _opts.segment_rows = slices.size();

    {
        auto tablet_index_sp = std::make_shared<TabletIndex>(tablet_index);
        std::unique_ptr<InvertedReader> reader;
        ASSERT_OK(BuiltinInvertedReader::create(tablet_index_sp, TYPE_VARCHAR, &reader));

        // After construction, tracker should have consumed sizeof(BuiltinInvertedReader).
        if (tracker != nullptr) {
            ASSERT_GT(tracker->consumption() - baseline, 0);
            ASSERT_EQ(tracker->consumption() - baseline, static_cast<int64_t>(sizeof(BuiltinInvertedReader)));
        }

        // Load the index – tracker should grow further.
        BuiltinInvertedIndexPB builtin_meta_copy = builtin_meta;
        ASSERT_OK(reader->load(_opts, &builtin_meta_copy));

        auto* builtin_reader = dynamic_cast<BuiltinInvertedReader*>(reader.get());
        ASSERT_NE(builtin_reader, nullptr);
        if (tracker != nullptr) {
            ASSERT_EQ(tracker->consumption() - baseline, static_cast<int64_t>(builtin_reader->mem_usage()));
        }
    }
    // After reader is destroyed, tracker should return to baseline.
    if (tracker != nullptr) {
        ASSERT_EQ(tracker->consumption(), baseline);
    }
}

// Verify that load failure does not cause a tracker imbalance.
TEST_F(BuiltinInvertedIndexTest, test_mem_tracker_balance_on_load_failure) {
    auto* tracker = RuntimeEnv::GetInstance()->builtin_inverted_index_mem_tracker();
    int64_t baseline = tracker != nullptr ? tracker->consumption() : 0;

    {
        TabletIndex tablet_index;
        tablet_index.add_index_properties(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_NONE);

        auto tablet_index_sp = std::make_shared<TabletIndex>(tablet_index);
        std::unique_ptr<InvertedReader> reader;
        ASSERT_OK(BuiltinInvertedReader::create(tablet_index_sp, TYPE_VARCHAR, &reader));

        // Load with nullptr meta should fail.
        ASSERT_FALSE(reader->load(_opts, nullptr).ok());
    }
    // Tracker should be back to baseline after failed load + destruction.
    if (tracker != nullptr) {
        ASSERT_EQ(tracker->consumption(), baseline);
    }
}

// Verify that load failure due to invalid bitmap metadata (corrupt BitmapIndexPB)
// does not cause a tracker imbalance. This covers the error path in load() where
// _bitmap_index->load() fails and _bitmap_index is reset.
TEST_F(BuiltinInvertedIndexTest, test_mem_tracker_balance_on_bitmap_load_failure) {
    auto* tracker = RuntimeEnv::GetInstance()->builtin_inverted_index_mem_tracker();
    int64_t baseline = tracker != nullptr ? tracker->consumption() : 0;

    {
        TabletIndex tablet_index;
        tablet_index.add_index_properties(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_NONE);

        auto tablet_index_sp = std::make_shared<TabletIndex>(tablet_index);
        std::unique_ptr<InvertedReader> reader;
        ASSERT_OK(BuiltinInvertedReader::create(tablet_index_sp, TYPE_VARCHAR, &reader));

        // After construction, tracker should have consumed sizeof(BuiltinInvertedReader).
        if (tracker != nullptr) {
            ASSERT_EQ(tracker->consumption() - baseline, static_cast<int64_t>(sizeof(BuiltinInvertedReader)));
        }

        // Create an empty file for the read_file option.
        std::string file_name = kTestDir + "/invalid_bitmap_meta";
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
        ASSERT_TRUE(wfile->close().ok());
        ASSIGN_OR_ABORT(auto rfile, _fs->new_random_access_file(file_name));
        _opts.read_file = rfile.get();

        // Create a BuiltinInvertedIndexPB with an empty BitmapIndexPB (invalid metadata).
        // The dict_column inside will have data_type=0 which is unsupported, causing
        // BitmapIndexReader::_do_load to fail.
        BuiltinInvertedIndexPB builtin_meta;
        builtin_meta.mutable_bitmap_index();
        ASSERT_FALSE(reader->load(_opts, &builtin_meta).ok());

        // After failed load, tracker should still only have sizeof(BuiltinInvertedReader),
        // because _bitmap_index was reset on failure.
        if (tracker != nullptr) {
            ASSERT_EQ(tracker->consumption() - baseline, static_cast<int64_t>(sizeof(BuiltinInvertedReader)));
        }
    }
    // After destruction, tracker should return to baseline.
    if (tracker != nullptr) {
        ASSERT_EQ(tracker->consumption(), baseline);
    }
}

// Verify that mem_usage() returns the correct values before and after load.
TEST_F(BuiltinInvertedIndexTest, test_mem_usage_before_and_after_load) {
    std::vector<std::string> values = {"foo", "bar", "baz"};
    std::vector<Slice> slices;
    for (auto& v : values) slices.emplace_back(v);

    TabletIndex tablet_index;
    tablet_index.add_index_properties(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_NONE);

    TypeInfoPtr type_info = get_type_info(TYPE_VARCHAR);
    std::string file_name = kTestDir + "/mem_usage_test";
    ColumnMetaPB meta;
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
        std::unique_ptr<InvertedWriter> writer;
        ASSERT_OK(BuiltinInvertedWriter::create(type_info, &tablet_index, &writer));
        ASSERT_OK(writer->init());
        writer->add_values(slices.data(), slices.size());
        writer->add_nulls(0);
        ASSERT_OK(writer->finish(wfile.get(), &meta));
        ASSERT_TRUE(wfile->close().ok());
    }

    ASSIGN_OR_ABORT(auto rfile, _fs->new_random_access_file(file_name));
    _opts.read_file = rfile.get();
    _opts.segment_rows = slices.size();

    auto tablet_index_sp = std::make_shared<TabletIndex>(tablet_index);
    std::unique_ptr<InvertedReader> reader;
    ASSERT_OK(BuiltinInvertedReader::create(tablet_index_sp, TYPE_VARCHAR, &reader));

    auto* builtin_reader = dynamic_cast<BuiltinInvertedReader*>(reader.get());
    ASSERT_NE(builtin_reader, nullptr);

    // Before load: mem_usage should be exactly sizeof(BuiltinInvertedReader)
    // because _bitmap_index is nullptr.
    ASSERT_EQ(builtin_reader->mem_usage(), sizeof(BuiltinInvertedReader));

    // Load the index.
    BuiltinInvertedIndexPB builtin_meta_copy = meta.indexes(0).builtin_inverted_index();
    ASSERT_OK(reader->load(_opts, &builtin_meta_copy));

    // After load: mem_usage should be > sizeof(BuiltinInvertedReader) because
    // _bitmap_index is now loaded and has its own memory footprint.
    ASSERT_GT(builtin_reader->mem_usage(), sizeof(BuiltinInvertedReader));
    // It should equal sizeof(BuiltinInvertedReader) + _bitmap_index->mem_usage().
    // Since we can't directly access _bitmap_index, just verify the total is reasonable.
    ASSERT_GT(builtin_reader->mem_usage(), sizeof(BuiltinInvertedReader) + sizeof(BitmapIndexReader));
}

// Verify that multiple BuiltinInvertedReaders cumulatively track their memory,
// and that the tracker returns to baseline after all readers are destroyed.
TEST_F(BuiltinInvertedIndexTest, test_mem_tracker_multiple_readers) {
    auto* tracker = RuntimeEnv::GetInstance()->builtin_inverted_index_mem_tracker();
    int64_t baseline = tracker != nullptr ? tracker->consumption() : 0;

    std::vector<std::string> values = {"x", "y", "z"};
    std::vector<Slice> slices;
    for (auto& v : values) slices.emplace_back(v);

    TabletIndex tablet_index;
    tablet_index.add_index_properties(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_NONE);

    TypeInfoPtr type_info = get_type_info(TYPE_VARCHAR);
    std::string file_name = kTestDir + "/multi_reader_test";
    ColumnMetaPB meta;
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
        std::unique_ptr<InvertedWriter> writer;
        ASSERT_OK(BuiltinInvertedWriter::create(type_info, &tablet_index, &writer));
        ASSERT_OK(writer->init());
        writer->add_values(slices.data(), slices.size());
        writer->add_nulls(0);
        ASSERT_OK(writer->finish(wfile.get(), &meta));
        ASSERT_TRUE(wfile->close().ok());
    }

    ASSIGN_OR_ABORT(auto rfile, _fs->new_random_access_file(file_name));
    _opts.read_file = rfile.get();
    _opts.segment_rows = slices.size();

    {
        auto tablet_index_sp = std::make_shared<TabletIndex>(tablet_index);

        // Create reader 1.
        std::unique_ptr<InvertedReader> reader1;
        ASSERT_OK(BuiltinInvertedReader::create(tablet_index_sp, TYPE_VARCHAR, &reader1));

        if (tracker != nullptr) {
            ASSERT_EQ(tracker->consumption() - baseline, static_cast<int64_t>(sizeof(BuiltinInvertedReader)));
        }

        // Create reader 2 (without loading, just construction).
        std::unique_ptr<InvertedReader> reader2;
        ASSERT_OK(BuiltinInvertedReader::create(tablet_index_sp, TYPE_VARCHAR, &reader2));

        // Two readers constructed: tracker should have 2 * sizeof(BuiltinInvertedReader).
        if (tracker != nullptr) {
            ASSERT_EQ(tracker->consumption() - baseline, static_cast<int64_t>(2 * sizeof(BuiltinInvertedReader)));
        }

        // Load reader 1.
        BuiltinInvertedIndexPB builtin_meta_copy = meta.indexes(0).builtin_inverted_index();
        ASSERT_OK(reader1->load(_opts, &builtin_meta_copy));

        auto* builtin_reader1 = dynamic_cast<BuiltinInvertedReader*>(reader1.get());
        ASSERT_NE(builtin_reader1, nullptr);

        if (tracker != nullptr) {
            // reader1 is fully loaded, reader2 is only constructed.
            int64_t expected = static_cast<int64_t>(builtin_reader1->mem_usage() + sizeof(BuiltinInvertedReader));
            ASSERT_EQ(tracker->consumption() - baseline, expected);
        }

        // Destroy reader2 first.
        reader2.reset();

        if (tracker != nullptr) {
            // Only reader1 remains.
            ASSERT_EQ(tracker->consumption() - baseline, static_cast<int64_t>(builtin_reader1->mem_usage()));
        }
    }
    // All readers destroyed.
    if (tracker != nullptr) {
        ASSERT_EQ(tracker->consumption(), baseline);
    }
}

// Verify memory tracking works correctly with the English parser path (tokenized index).
TEST_F(BuiltinInvertedIndexTest, test_mem_tracker_english_parser) {
    auto* tracker = RuntimeEnv::GetInstance()->builtin_inverted_index_mem_tracker();
    int64_t baseline = tracker != nullptr ? tracker->consumption() : 0;

    std::vector<std::string> values = {"hello world", "foo bar baz"};
    std::vector<Slice> slices;
    for (auto& v : values) slices.emplace_back(v);

    TabletIndex tablet_index;
    tablet_index.add_index_properties(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_ENGLISH);

    TypeInfoPtr type_info = get_type_info(TYPE_VARCHAR);
    std::string file_name = kTestDir + "/mem_tracker_english";
    ColumnMetaPB meta;
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
        std::unique_ptr<InvertedWriter> writer;
        ASSERT_OK(BuiltinInvertedWriter::create(type_info, &tablet_index, &writer));
        ASSERT_OK(writer->init());
        writer->add_values(slices.data(), slices.size());
        writer->add_nulls(0);
        ASSERT_OK(writer->finish(wfile.get(), &meta));
        ASSERT_TRUE(wfile->close().ok());
    }

    ASSIGN_OR_ABORT(auto rfile, _fs->new_random_access_file(file_name));
    _opts.read_file = rfile.get();
    _opts.segment_rows = slices.size();

    {
        auto tablet_index_sp = std::make_shared<TabletIndex>(tablet_index);
        std::unique_ptr<InvertedReader> reader;
        ASSERT_OK(BuiltinInvertedReader::create(tablet_index_sp, TYPE_VARCHAR, &reader));

        if (tracker != nullptr) {
            ASSERT_EQ(tracker->consumption() - baseline, static_cast<int64_t>(sizeof(BuiltinInvertedReader)));
        }

        BuiltinInvertedIndexPB builtin_meta_copy = meta.indexes(0).builtin_inverted_index();
        ASSERT_OK(reader->load(_opts, &builtin_meta_copy));

        auto* builtin_reader = dynamic_cast<BuiltinInvertedReader*>(reader.get());
        ASSERT_NE(builtin_reader, nullptr);

        if (tracker != nullptr) {
            ASSERT_EQ(tracker->consumption() - baseline, static_cast<int64_t>(builtin_reader->mem_usage()));
            // Loaded index should use more memory than just the struct size.
            ASSERT_GT(tracker->consumption() - baseline, static_cast<int64_t>(sizeof(BuiltinInvertedReader)));
        }
    }
    if (tracker != nullptr) {
        ASSERT_EQ(tracker->consumption(), baseline);
    }
}

TEST_F(BuiltinInvertedIndexTest, test_simple_analyzer) {
    SimpleAnalyzer analyzer(true);
    char text[] = "Hello World 123";
    std::vector<SliceToken> tokens;
    analyzer.tokenize(text, strlen(text), tokens);

    ASSERT_EQ(3, tokens.size());
    ASSERT_EQ("hello", tokens[0].text.to_string());
    ASSERT_EQ("world", tokens[1].text.to_string());
    ASSERT_EQ("123", tokens[2].text.to_string());

    SimpleAnalyzer analyzer2(false);
    char text2[] = "Hello World";
    tokens.clear();
    analyzer2.tokenize(text2, strlen(text2), tokens);
    ASSERT_EQ(2, tokens.size());
    ASSERT_EQ("Hello", tokens[0].text.to_string());
    ASSERT_EQ("World", tokens[1].text.to_string());

    analyzer2.tokenize(nullptr, 0, tokens);
    ASSERT_TRUE(tokens.empty());
}

TEST_F(BuiltinInvertedIndexTest, test_is_builtin_inverted_index) {
    {
        TabletIndex tablet_index;
        ASSERT_FALSE(is_builtin_inverted_index(tablet_index));
    }
    {
        TabletIndex tablet_index;
        tablet_index.add_common_properties(INVERTED_IMP_KEY, TYPE_CLUCENE);
        ASSERT_FALSE(is_builtin_inverted_index(tablet_index));
    }
    {
        TabletIndex tablet_index;
        tablet_index.add_common_properties(INVERTED_IMP_KEY, TYPE_BUILTIN);
        ASSERT_TRUE(is_builtin_inverted_index(tablet_index));
    }
    {
        TabletIndex tablet_index;
        tablet_index.add_common_properties(INVERTED_IMP_KEY, "invalid");
        ASSERT_FALSE(is_builtin_inverted_index(tablet_index));
    }
}

// Seeks `pred` from all rows and expects the rows `pred->evaluate()` keeps on the column data.
static void expect_seek_keeps_evaluated_rows(const ColumnPredicate& pred, const Column& column,
                                             InvertedIndexIterator* iter) {
    SCOPED_TRACE(pred.debug_string());
    const size_t num_rows = column.size();
    std::vector<uint8_t> selection(num_rows);
    ASSERT_OK(pred.evaluate(&column, selection.data(), 0, num_rows));
    roaring::Roaring expected;
    for (uint32_t i = 0; i < num_rows; i++) {
        if (selection[i]) {
            expected.add(i);
        }
    }
    roaring::Roaring got;
    got.addRange(0, num_rows);
    ASSERT_OK(pred.seek_inverted_index("c0", iter, &got));
    EXPECT_EQ(expected, got) << "expected " << expected.toString() << ", got " << got.toString();
}

// Answers equal queries and NULL lookups on an INT column straight from its data.
class Int32ColumnInvertedIndexIterator final : public InvertedIndexIterator {
public:
    explicit Int32ColumnInvertedIndexIterator(const Column* column) : _column(column) {}

    Status read_from_inverted_index(std::string_view column_name, const void* query_value,
                                    InvertedIndexQueryType query_type, roaring::Roaring* bit_map) override {
        if (query_type != InvertedIndexQueryType::EQUAL_QUERY) {
            return Status::NotSupported("only equal queries");
        }
        const int32_t value = *static_cast<const int32_t*>(query_value);
        for (uint32_t i = 0; i < _column->size(); i++) {
            if (!_column->is_null(i) && _column->get(i).get_int32() == value) {
                bit_map->add(i);
            }
        }
        return Status::OK();
    }

    Status read_null(std::string_view column_name, roaring::Roaring* bit_map) override {
        for (uint32_t i = 0; i < _column->size(); i++) {
            if (_column->is_null(i)) {
                bit_map->add(i);
            }
        }
        return Status::OK();
    }

    bool is_untokenized() const override { return true; }

private:
    const Column* _column;
};

// `<>` and NOT IN answered by a parser=none index must keep what the predicate keeps on the column data: the
// predicate is dropped from the scan after the seek, so a NULL row left in the bitmap would be returned.
TEST_F(BuiltinInvertedIndexTest, test_ne_and_not_in_seek_drop_null_rows) {
    const std::vector<std::optional<std::string>> rows = {"x", std::nullopt, "y", "z", std::nullopt, "x"};

    TabletIndex tablet_index;
    tablet_index.add_index_properties(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_NONE);
    TypeInfoPtr type_info = get_type_info(TYPE_VARCHAR);
    std::string file_name = kTestDir + "/ne_not_in_nulls";
    ColumnMetaPB meta;
    auto column = ChunkFactory::column_from_field_type(TYPE_VARCHAR, true);
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
        std::unique_ptr<InvertedWriter> writer;
        ASSERT_OK(BuiltinInvertedWriter::create(type_info, &tablet_index, &writer));
        ASSERT_OK(writer->init());
        for (const auto& row : rows) {
            if (row.has_value()) {
                Slice value(*row);
                writer->add_values(&value, 1);
                column->append_datum(Datum(value));
            } else {
                writer->add_nulls(1);
                column->append_nulls(1);
            }
        }
        ASSERT_OK(writer->finish(wfile.get(), &meta));
        ASSERT_TRUE(wfile->close().ok());
    }

    ASSIGN_OR_ABORT(auto rfile, _fs->new_random_access_file(file_name));
    _opts.read_file = rfile.get();
    _opts.segment_rows = rows.size();
    auto tablet_index_sp = std::make_shared<TabletIndex>(tablet_index);
    std::unique_ptr<InvertedReader> reader;
    ASSERT_OK(BuiltinInvertedReader::create(tablet_index_sp, TYPE_VARCHAR, &reader));
    BuiltinInvertedIndexPB builtin_meta_copy = meta.indexes(0).builtin_inverted_index();
    ASSERT_OK(reader->load(_opts, &builtin_meta_copy));
    InvertedIndexIterator* iter = nullptr;
    ASSERT_OK(reader->new_iterator(tablet_index_sp, &iter, _opts));
    std::unique_ptr<InvertedIndexIterator> iter_guard(iter);

    std::vector<std::unique_ptr<ColumnPredicate>> preds;
    preds.emplace_back(new_column_ne_predicate(type_info, 0, Slice("x")));
    preds.emplace_back(new_column_ne_predicate(type_info, 0, Slice("nope")));
    preds.emplace_back(new_column_not_in_predicate(type_info, 0, {"x", "y"}));
    preds.emplace_back(new_column_not_in_predicate(type_info, 0, {"nope"}));
    for (const auto& pred : preds) {
        expect_seek_keeps_evaluated_rows(*pred, *column, iter);
    }
}

// The same for the predicates of non-string columns (ColumnNePredicate / ColumnNotInPredicate). No on-disk
// inverted index takes such a column, so the seek reads an iterator backed by the column data.
TEST_F(BuiltinInvertedIndexTest, test_numeric_ne_and_not_in_seek_drop_null_rows) {
    const std::vector<std::optional<int32_t>> rows = {1, std::nullopt, 2, 3, std::nullopt, 1};
    auto column = ChunkFactory::column_from_field_type(TYPE_INT, true);
    for (const auto& row : rows) {
        if (row.has_value()) {
            column->append_datum(Datum(*row));
        } else {
            column->append_nulls(1);
        }
    }
    Int32ColumnInvertedIndexIterator iter(column.get());

    TypeInfoPtr type_info = get_type_info(TYPE_INT);
    std::vector<std::unique_ptr<ColumnPredicate>> preds;
    preds.emplace_back(new_column_ne_predicate(type_info, 0, Slice("1")));
    preds.emplace_back(new_column_ne_predicate(type_info, 0, Slice("9")));
    preds.emplace_back(new_column_not_in_predicate(type_info, 0, {"1", "2"}));
    preds.emplace_back(new_column_not_in_predicate(type_info, 0, {"9"}));
    for (const auto& pred : preds) {
        expect_seek_keeps_evaluated_rows(*pred, *column, &iter);
    }
}

// Writes a builtin inverted index of |values| with the english parser and, if |gram_num| > 0, an ngram index.
static void write_english_gin(MemoryFileSystem* fs, const std::string& file_name,
                              const std::vector<std::string>& values, int32_t gram_num, TabletIndex* tablet_index,
                              ColumnMetaPB* meta) {
    tablet_index->add_index_properties(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_ENGLISH);
    if (gram_num > 0) {
        tablet_index->add_index_properties(INVERTED_INDEX_DICT_GRAM_NUM_KEY, std::to_string(gram_num));
    }
    std::vector<Slice> slices(values.begin(), values.end());
    ASSIGN_OR_ABORT(auto wfile, fs->new_writable_file(file_name));
    std::unique_ptr<InvertedWriter> writer;
    ASSERT_OK(BuiltinInvertedWriter::create(get_type_info(TYPE_VARCHAR), tablet_index, &writer));
    ASSERT_OK(writer->init());
    writer->add_values(slices.data(), slices.size());
    writer->add_nulls(0);
    ASSERT_OK(writer->finish(wfile.get(), meta));
    ASSERT_TRUE(wfile->close().ok());
}

// The load of the index leaves the ngram index to the first wildcard query, the only lookup that reads it, and the
// memory it then takes is tracked like the rest of the index.
TEST_F(BuiltinInvertedIndexTest, ngram_index_is_loaded_by_the_first_wildcard_query) {
    auto* tracker = RuntimeEnv::GetInstance()->builtin_inverted_index_mem_tracker();
    const int64_t baseline = tracker != nullptr ? tracker->consumption() : 0;

    const std::vector<std::string> values = {"hello world", "hello", "world", "other"};
    TabletIndex tablet_index;
    ColumnMetaPB meta;
    const std::string file_name = kTestDir + "/lazy_ngram";
    write_english_gin(_fs.get(), file_name, values, 3, &tablet_index, &meta);
    ASSERT_TRUE(meta.indexes(0).builtin_inverted_index().bitmap_index().has_ngram_dict_column());

    ASSIGN_OR_ABORT(auto rfile, _fs->new_random_access_file(file_name));
    _opts.read_file = rfile.get();
    _opts.segment_rows = values.size();
    {
        auto tablet_index_sp = std::make_shared<TabletIndex>(tablet_index);
        std::unique_ptr<InvertedReader> reader;
        ASSERT_OK(BuiltinInvertedReader::create(tablet_index_sp, TYPE_VARCHAR, &reader));
        BuiltinInvertedIndexPB builtin_meta = meta.indexes(0).builtin_inverted_index();
        ASSERT_OK(reader->load(_opts, &builtin_meta));
        auto* builtin_reader = static_cast<BuiltinInvertedReader*>(reader.get());
        const BitmapIndexReader* bitmap_index = builtin_reader->_bitmap_index.get();
        EXPECT_FALSE(bitmap_index->ngram_loaded());
        EXPECT_GT(bitmap_index->ngram_bitmap_nums(), 0);
        // The owner of the reader (ColumnReader) is told what the ngram index adds to its memory.
        size_t reported_bytes = 0;
        builtin_reader->set_ngram_load_callback([&](size_t bytes) { reported_bytes += bytes; });
        const size_t usage_before_ngram = builtin_reader->mem_usage();
        if (tracker != nullptr) {
            EXPECT_EQ(tracker->consumption() - baseline, static_cast<int64_t>(builtin_reader->mem_usage()));
        }

        InvertedIndexIterator* raw = nullptr;
        ASSERT_OK(reader->new_iterator(tablet_index_sp, &raw, _opts));
        std::unique_ptr<InvertedIndexIterator> iter(raw);
        {
            roaring::Roaring bitmap;
            Slice query("hello world");
            ASSERT_OK(iter->read_from_inverted_index("c0", &query, InvertedIndexQueryType::MATCH_ALL_QUERY, &bitmap));
            EXPECT_EQ(roaring::Roaring::bitmapOf(1, 0), bitmap);
        }
        {
            // A term no row has: no row has all the terms.
            roaring::Roaring bitmap;
            Slice query("hello nowhere");
            ASSERT_OK(iter->read_from_inverted_index("c0", &query, InvertedIndexQueryType::MATCH_ALL_QUERY, &bitmap));
            EXPECT_TRUE(bitmap.isEmpty());
            ASSERT_OK(iter->read_from_inverted_index("c0", &query, InvertedIndexQueryType::MATCH_ANY_QUERY, &bitmap));
            EXPECT_EQ(roaring::Roaring::bitmapOf(2, 0, 1), bitmap);
        }
        EXPECT_FALSE(bitmap_index->ngram_loaded());

        {
            roaring::Roaring bitmap;
            Slice query("%orl%");
            ASSERT_OK(iter->read_from_inverted_index("c0", &query, InvertedIndexQueryType::MATCH_WILDCARD_QUERY,
                                                     &bitmap));
            EXPECT_EQ(roaring::Roaring::bitmapOf(2, 0, 2), bitmap);
        }
        EXPECT_TRUE(bitmap_index->ngram_loaded());
        EXPECT_GT(reported_bytes, 0);
        EXPECT_EQ(usage_before_ngram + reported_bytes, builtin_reader->mem_usage());
        if (tracker != nullptr) {
            EXPECT_EQ(tracker->consumption() - baseline, static_cast<int64_t>(builtin_reader->mem_usage()));
        }

        // Another iterator uses the loaded ngram index.
        InvertedIndexIterator* raw2 = nullptr;
        ASSERT_OK(reader->new_iterator(tablet_index_sp, &raw2, _opts));
        std::unique_ptr<InvertedIndexIterator> iter2(raw2);
        roaring::Roaring bitmap;
        Slice query("%ell%");
        ASSERT_OK(iter2->read_from_inverted_index("c0", &query, InvertedIndexQueryType::MATCH_WILDCARD_QUERY, &bitmap));
        EXPECT_EQ(roaring::Roaring::bitmapOf(2, 0, 1), bitmap);
    }
    if (tracker != nullptr) {
        EXPECT_EQ(tracker->consumption(), baseline);
    }
}

// A MATCH of several terms asks for the dictionary pages of all of them before it reads any, and for the bitmap pages
// of all the terms found before it reads any bitmap. A single term asks for nothing: there is no read to overlap.
TEST_F(BuiltinInvertedIndexTest, match_asks_for_the_pages_of_all_terms_before_reading_them) {
    const std::vector<std::string> values = {"hello world", "hello", "world", "other"};
    TabletIndex tablet_index;
    ColumnMetaPB meta;
    const std::string file_name = kTestDir + "/match_prefetch";
    write_english_gin(_fs.get(), file_name, values, 0, &tablet_index, &meta);
    const auto& bitmap_meta = meta.indexes(0).builtin_inverted_index().bitmap_index();
    const int64_t dict_page = bitmap_meta.dict_column().value_index_meta().root_page().offset();
    const int64_t bitmap_page = bitmap_meta.bitmap_column().ordinal_index_meta().root_page().offset();
    ASSERT_TRUE(bitmap_meta.dict_column().value_index_meta().is_root_data_page());
    ASSERT_TRUE(bitmap_meta.bitmap_column().ordinal_index_meta().is_root_data_page());

    ASSIGN_OR_ABORT(auto rfile, _fs->new_random_access_file(file_name));
    RecordingGinInputStream stream(rfile->stream());
    _opts.read_file = &stream;
    _opts.use_page_cache = false;
    _opts.prefetch_bitmap_index_pages = true;
    _opts.segment_rows = values.size();

    auto tablet_index_sp = std::make_shared<TabletIndex>(tablet_index);
    std::unique_ptr<InvertedReader> reader;
    ASSERT_OK(BuiltinInvertedReader::create(tablet_index_sp, TYPE_VARCHAR, &reader));
    BuiltinInvertedIndexPB builtin_meta = meta.indexes(0).builtin_inverted_index();
    ASSERT_OK(reader->load(_opts, &builtin_meta));

    {
        InvertedIndexIterator* raw = nullptr;
        ASSERT_OK(reader->new_iterator(tablet_index_sp, &raw, _opts));
        std::unique_ptr<InvertedIndexIterator> iter(raw);
        stream.events.clear();
        roaring::Roaring bitmap;
        Slice query("hello");
        ASSERT_OK(iter->read_from_inverted_index("c0", &query, InvertedIndexQueryType::MATCH_ALL_QUERY, &bitmap));
        EXPECT_EQ(roaring::Roaring::bitmapOf(2, 0, 1), bitmap);
        EXPECT_EQ(0, stream.count('w'));
    }
    for (auto type : {InvertedIndexQueryType::MATCH_ALL_QUERY, InvertedIndexQueryType::MATCH_ANY_QUERY}) {
        InvertedIndexIterator* raw = nullptr;
        ASSERT_OK(reader->new_iterator(tablet_index_sp, &raw, _opts));
        std::unique_ptr<InvertedIndexIterator> iter(raw);
        stream.events.clear();
        roaring::Roaring bitmap;
        Slice query("hello world");
        ASSERT_OK(iter->read_from_inverted_index("c0", &query, type, &bitmap));
        EXPECT_EQ(type == InvertedIndexQueryType::MATCH_ALL_QUERY ? roaring::Roaring::bitmapOf(1, 0)
                                                                  : roaring::Roaring::bitmapOf(3, 0, 1, 2),
                  bitmap);
        // Each page is asked for once, before its first read.
        EXPECT_EQ(2, stream.count('w'));
        EXPECT_LT(stream.first('w', dict_page), stream.first('r', dict_page));
        EXPECT_LT(stream.first('w', bitmap_page), stream.first('r', bitmap_page));
        EXPECT_LT(stream.first('r', bitmap_page), stream.events.size());
    }
}

// A wildcard query that is not a prefix looks up all the ngrams of its keyword before it reads any of their bitmaps,
// asking for the pages of those bitmaps at once, and asks for the dictionary pages of all the candidate terms before
// it checks any of them. Without that, it reads each of those pages only when it gets to it, one after another.
TEST_F(BuiltinInvertedIndexTest, wildcard_query_asks_for_the_ngram_bitmap_and_dictionary_pages_before_reading_them) {
    // The dictionary and the ngram bitmaps are IndexedColumns of 1 MB data pages: enough random 12-letter terms span
    // several pages of each. One row in 1000 has a term with the keyword in it, at a random place in the dictionary.
    const std::string keyword = "zqxkv";
    const int num_rows = 200000;
    uint64_t seed = 42;
    auto next_letter = [&seed]() {
        seed = seed * 6364136223846793005ULL + 1442695040888963407ULL;
        return static_cast<char>('a' + (seed >> 33) % 26);
    };
    auto random_letters = [&](int n) {
        std::string s;
        for (int i = 0; i < n; i++) s.push_back(next_letter());
        return s;
    };
    std::vector<std::string> values;
    values.reserve(num_rows);
    for (int row = 0; row < num_rows; row++) {
        values.push_back(row % 1000 == 0 ? random_letters(3) + keyword + random_letters(4) : random_letters(12));
    }
    TabletIndex tablet_index;
    ColumnMetaPB meta;
    const std::string file_name = kTestDir + "/wildcard_prefetch";
    write_english_gin(_fs.get(), file_name, values, 3, &tablet_index, &meta);

    // What the lookup of "%zqxkv%" reads: the bitmaps of the ngrams of the keyword, then the terms that have all of
    // them, by their ordinals in the sorted ngram dictionary and term dictionary.
    std::set<std::string> terms(values.begin(), values.end());
    std::set<std::string> all_ngrams;
    for (const auto& term : terms) {
        for (size_t i = 0; i + 3 <= term.size(); i++) all_ngrams.insert(term.substr(i, 3));
    }
    std::vector<std::string> keyword_ngrams;
    for (size_t i = 0; i + 3 <= keyword.size(); i++) keyword_ngrams.push_back(keyword.substr(i, 3));
    std::vector<ordinal_t> ngram_ordinals;
    for (const auto& ngram : keyword_ngrams) {
        ngram_ordinals.push_back(std::distance(all_ngrams.begin(), all_ngrams.find(ngram)));
    }
    std::vector<ordinal_t> candidate_ordinals;
    roaring::Roaring expected;
    {
        ordinal_t ordinal = 0;
        for (const auto& term : terms) {
            if (std::all_of(keyword_ngrams.begin(), keyword_ngrams.end(),
                            [&](const auto& ngram) { return term.find(ngram) != std::string::npos; })) {
                candidate_ordinals.push_back(ordinal);
            }
            ordinal++;
        }
        for (int row = 0; row < num_rows; row++) {
            if (values[row].find(keyword) != std::string::npos) expected.add(row);
        }
    }

    ASSIGN_OR_ABORT(auto rfile, _fs->new_random_access_file(file_name));
    RecordingGinInputStream stream(rfile->stream());
    _opts.read_file = &stream;
    _opts.use_page_cache = false;
    _opts.segment_rows = num_rows;
    auto tablet_index_sp = std::make_shared<TabletIndex>(tablet_index);
    std::unique_ptr<InvertedReader> reader;
    ASSERT_OK(BuiltinInvertedReader::create(tablet_index_sp, TYPE_VARCHAR, &reader));
    BuiltinInvertedIndexPB builtin_meta = meta.indexes(0).builtin_inverted_index();
    ASSERT_OK(reader->load(_opts, &builtin_meta));
    BitmapIndexReader* bitmap_index = static_cast<BuiltinInvertedReader*>(reader.get())->_bitmap_index.get();
    ASSERT_OK(bitmap_index->load_ngram(_opts));

    auto pages_of = [](const IndexedColumnReader& column, const std::vector<ordinal_t>& ordinals) {
        std::vector<PagePointer> pages;
        for (ordinal_t ordinal : ordinals) {
            EXPECT_TRUE(column.data_pages_of_ordinals(ordinal, ordinal + 1, 1, &pages));
        }
        std::set<int64_t> offsets;
        for (const auto& page : pages) offsets.insert(page.offset);
        return offsets;
    };
    const auto ngram_bitmap_pages = pages_of(*bitmap_index->_ngram_bitmap_column_reader, ngram_ordinals);
    const auto dict_pages = pages_of(*bitmap_index->_dict_column_reader, candidate_ordinals);
    ASSERT_GT(ngram_bitmap_pages.size(), 1);
    ASSERT_GT(dict_pages.size(), 1);
    // Within the caps of a wildcard lookup, past which it would ask for the first pages only, or none.
    ASSERT_LE(ngram_bitmap_pages.size(), SegmentBitmapIndexIterator::kMaxPrefetchWildcardPages);
    ASSERT_LE(dict_pages.size(), SegmentBitmapIndexIterator::kMaxPrefetchWildcardPages);

    auto query = [&](bool prefetch) {
        _opts.prefetch_bitmap_index_pages = prefetch;
        InvertedIndexIterator* raw = nullptr;
        EXPECT_OK(reader->new_iterator(tablet_index_sp, &raw, _opts));
        std::unique_ptr<InvertedIndexIterator> iter(raw);
        stream.events.clear();
        roaring::Roaring bitmap;
        std::string pattern = "%" + keyword + "%";
        Slice s(pattern);
        EXPECT_OK(iter->read_from_inverted_index("c0", &s, InvertedIndexQueryType::MATCH_WILDCARD_QUERY, &bitmap));
        EXPECT_EQ(expected, bitmap);
    };
    // Each page of |pages| is read, and asked for before the first of them is read.
    auto asked_for_before_reading = [&](const std::set<int64_t>& pages) {
        size_t last_asked = 0;
        size_t first_read = stream.events.size();
        for (int64_t page : pages) {
            EXPECT_LT(stream.first('r', page), stream.events.size()) << page;
            last_asked = std::max(last_asked, stream.first('w', page));
            first_read = std::min(first_read, stream.first('r', page));
        }
        return last_asked < first_read;
    };

    query(true);
    EXPECT_TRUE(asked_for_before_reading(ngram_bitmap_pages));
    EXPECT_TRUE(asked_for_before_reading(dict_pages));

    // Without prefetch the results are the same, and nothing is asked for.
    query(false);
    EXPECT_EQ(0, stream.count('w'));
}

} // namespace starrocks
