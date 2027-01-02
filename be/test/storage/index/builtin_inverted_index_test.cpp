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
#include "storage/index/inverted/builtin/builtin_gin_wildcard.h"
#include "storage/index/inverted/builtin/builtin_inverted_index_iterator.h"
#include "storage/index/inverted/builtin/builtin_inverted_reader.h"
#include "storage/index/inverted/builtin/builtin_inverted_writer.h"
#include "storage/index/inverted/builtin/builtin_simple_analyzer.h"
#include "storage/index/inverted/inverted_index_common.h"
#include "storage/index/inverted/inverted_index_option.h"
#include "storage/rowset/bitmap_index_reader.h"
#include "storage/rowset/options.h"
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

    // Writes a parser=none builtin index over `rows` (std::nullopt is a NULL row), with an n-gram dictionary of
    // `gram_num` grams (0: none), and opens _reader and _iter on it. Call it with ASSERT_NO_FATAL_FAILURE.
    void build_parser_none_index(const std::string& name, const std::vector<std::optional<std::string>>& rows,
                                 int gram_num) {
        _iter.reset();
        _reader.reset();
        TabletIndex tablet_index;
        tablet_index.add_index_properties(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_NONE);
        if (gram_num > 0) {
            tablet_index.add_index_properties(INVERTED_INDEX_DICT_GRAM_NUM_KEY, std::to_string(gram_num));
        }
        std::string file_name = kTestDir + "/" + name;
        ColumnMetaPB meta;
        {
            ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(file_name));
            std::unique_ptr<InvertedWriter> writer;
            ASSERT_OK(BuiltinInvertedWriter::create(get_type_info(TYPE_VARCHAR), &tablet_index, &writer));
            ASSERT_OK(writer->init());
            for (const auto& row : rows) {
                if (row.has_value()) {
                    Slice value(*row);
                    writer->add_values(&value, 1);
                } else {
                    writer->add_nulls(1);
                }
            }
            ASSERT_OK(writer->finish(wfile.get(), &meta));
            ASSERT_OK(wfile->close());
        }
        ASSIGN_OR_ABORT(_rfile, _fs->new_random_access_file(file_name));
        _opts.read_file = _rfile.get();
        _opts.segment_rows = rows.size();
        _tablet_index = std::make_shared<TabletIndex>(tablet_index);
        ASSERT_OK(BuiltinInvertedReader::create(_tablet_index, TYPE_VARCHAR, &_reader));
        BuiltinInvertedIndexPB builtin_meta = meta.indexes(0).builtin_inverted_index();
        ASSERT_OK(_reader->load(_opts, &builtin_meta));
        InvertedIndexIterator* iter = nullptr;
        ASSERT_OK(_reader->new_iterator(_tablet_index, &iter, _opts));
        _iter.reset(iter);
    }

    // The rows of `rows` that `pattern` matches under SQL LIKE semantics ('%' only), computed without the index.
    static roaring::Roaring like_rows(const std::vector<std::optional<std::string>>& rows, const std::string& pattern) {
        roaring::Roaring expected;
        for (uint32_t i = 0; i < rows.size(); ++i) {
            if (rows[i].has_value() && like_match(*rows[i], 0, pattern, 0)) {
                expected.add(i);
            }
        }
        return expected;
    }

    static bool like_match(const std::string& s, size_t si, const std::string& p, size_t pi) {
        if (pi == p.size()) {
            return si == s.size();
        }
        if (p[pi] == '%') {
            for (size_t k = si; k <= s.size(); ++k) {
                if (like_match(s, k, p, pi + 1)) {
                    return true;
                }
            }
            return false;
        }
        return si < s.size() && s[si] == p[pi] && like_match(s, si + 1, p, pi + 1);
    }

protected:
    std::shared_ptr<MemoryFileSystem> _fs;
    IndexReadOptions _opts;
    OlapReaderStatistics _stats;
    std::unique_ptr<RandomAccessFile> _rfile;
    std::shared_ptr<TabletIndex> _tablet_index;
    std::unique_ptr<InvertedReader> _reader;
    std::unique_ptr<InvertedIndexIterator> _iter;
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

TEST_F(BuiltinInvertedIndexTest, test_prefix_bounds_between_dictionary_pages) {
    // Fill the first page with one term so that "charge" starts the next page.
    // Both "charg" (lower bound of charg%) and "b" (upper bound of a%) fall in the gap.
    std::string first_term(PageBuilderOptions().data_page_size, 'a');
    std::vector<Slice> values{Slice(first_term), Slice("charge"), Slice("charging"), Slice("order")};
    auto index = std::make_shared<TabletIndex>();
    index->add_index_properties(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_ENGLISH);
    index->add_index_properties(INVERTED_INDEX_DICT_GRAM_NUM_KEY, "3");
    const auto file_name = kTestDir + "/prefix_bounds";
    ColumnMetaPB meta;
    {
        ASSIGN_OR_ABORT(auto file, _fs->new_writable_file(file_name));
        std::unique_ptr<InvertedWriter> writer;
        ASSERT_OK(BuiltinInvertedWriter::create(get_type_info(TYPE_VARCHAR), index.get(), &writer));
        ASSERT_OK(writer->init());
        writer->add_values(values.data(), values.size());
        ASSERT_OK(writer->finish(file.get(), &meta));
        ASSERT_OK(file->close());
    }

    auto builtin_meta = meta.indexes(0).builtin_inverted_index();
    ASSERT_FALSE(builtin_meta.bitmap_index().dict_column().value_index_meta().is_root_data_page());
    ASSIGN_OR_ABORT(auto file, _fs->new_random_access_file(file_name));
    _opts.read_file = file.get();
    _opts.segment_rows = values.size();
    std::unique_ptr<InvertedReader> reader;
    ASSERT_OK(BuiltinInvertedReader::create(index, TYPE_VARCHAR, &reader));
    ASSERT_OK(reader->load(_opts, &builtin_meta));
    InvertedIndexIterator* raw_iter = nullptr;
    ASSERT_OK(reader->new_iterator(index, &raw_iter, _opts));
    std::unique_ptr<InvertedIndexIterator> iter(raw_iter);

    auto check = [&](Slice query, const roaring::Roaring& expected,
                     InvertedIndexQueryType type = InvertedIndexQueryType::MATCH_WILDCARD_QUERY) {
        roaring::Roaring rows;
        ASSERT_OK(iter->read_from_inverted_index("c0", &query, type, &rows));
        EXPECT_EQ(expected, rows) << query.to_string();
    };
    check("charg%", roaring::Roaring::bitmapOf(2, 1, 2));
    check("charg%%", roaring::Roaring::bitmapOf(2, 1, 2));
    check("charg", {}, InvertedIndexQueryType::EQUAL_QUERY);
    check("charge", roaring::Roaring::bitmapOf(1, 1), InvertedIndexQueryType::EQUAL_QUERY);
    check("a%", roaring::Roaring::bitmapOf(1, 0));
    check("b%", {});
    check("ord%", roaring::Roaring::bitmapOf(1, 3));
    check("z%", {});
}

// An index without a parser, whose dictionary holds every value whole, as the segment stores it.
struct UntokenizedGin {
    void open(MemoryFileSystem* fs, const std::string& file_name, LogicalType type, int32_t gram_num,
              const std::vector<std::optional<std::string>>& values, const IndexReadOptions& read_opts) {
        index = std::make_shared<TabletIndex>();
        index->add_index_properties(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_NONE);
        if (gram_num > 0) {
            index->add_index_properties(INVERTED_INDEX_DICT_GRAM_NUM_KEY, std::to_string(gram_num));
        }
        ColumnMetaPB meta;
        {
            ASSIGN_OR_ABORT(auto wfile, fs->new_writable_file(file_name));
            std::unique_ptr<InvertedWriter> writer;
            ASSERT_OK(BuiltinInvertedWriter::create(get_type_info(type), index.get(), &writer));
            ASSERT_OK(writer->init());
            for (const auto& value : values) {
                if (value.has_value()) {
                    Slice slice(*value);
                    writer->add_values(&slice, 1);
                } else {
                    writer->add_nulls(1);
                }
            }
            ASSERT_OK(writer->finish(wfile.get(), &meta));
            ASSERT_OK(wfile->close());
        }
        ASSIGN_OR_ABORT(file, fs->new_random_access_file(file_name));
        opts = read_opts;
        opts.read_file = file.get();
        opts.segment_rows = values.size();
        std::unique_ptr<InvertedReader> base_reader;
        ASSERT_OK(BuiltinInvertedReader::create(index, type, &base_reader));
        auto builtin_meta = meta.indexes(0).builtin_inverted_index();
        ASSERT_OK(base_reader->load(opts, &builtin_meta));
        reader.reset(down_cast<BuiltinInvertedReader*>(base_reader.release()));
        new_iterator();
    }

    void new_iterator() {
        InvertedIndexIterator* raw_iter = nullptr;
        ASSERT_OK(reader->new_iterator(index, &raw_iter, opts));
        iter.reset(raw_iter);
    }

    uint64_t page_of(const std::string& word) const {
        PagePointer page;
        Slice slice(word);
        EXPECT_TRUE(reader->_bitmap_index->_dict_column_reader->data_page_at_or_after(&slice, &page));
        return page.offset;
    }

    roaring::Roaring rows(const std::string& query, InvertedIndexQueryType type) {
        roaring::Roaring bitmap;
        Slice slice(query);
        EXPECT_OK(iter->read_from_inverted_index("c0", &slice, type, &bitmap));
        return bitmap;
    }

    IndexReadOptions opts;
    std::shared_ptr<TabletIndex> index;
    std::unique_ptr<RandomAccessFile> file;
    std::unique_ptr<BuiltinInvertedReader> reader;
    std::unique_ptr<InvertedIndexIterator> iter;
};

static std::string zero_padded(std::string value, size_t length) {
    value.resize(length, '\0');
    return value;
}

// A scan cuts a CHAR value at its first zero byte, while the index holds the value as the segment stores it. Most writes
// pad a value with zero bytes to the length of the column and some do not, so that a value can have several words in one
// segment. A MATCH or a LIKE comes without the padding and has to find the rows of all of them.
TEST_F(BuiltinInvertedIndexTest, test_char_value_with_several_words) {
    constexpr size_t kLength = 8;
    const std::vector<std::optional<std::string>> values = {
            zero_padded("paid", kLength),
            zero_padded("open", kLength), // the first word of the dictionary
            "paid",
            "partsize", // as long as the column, and the last word of the dictionary
            std::nullopt,
            std::string("paid\0\0xy", kLength), // a scan does not read what follows the zero byte
            // The neighbors of the words of "paid".
            zero_padded("pai", kLength),
            zero_padded("paid\x01", kLength),
            zero_padded("paidx", kLength),
    };
    for (auto type : {TYPE_CHAR, TYPE_VARCHAR}) {
        for (int32_t gram_num : {0, 2}) {
            SCOPED_TRACE(std::string(logical_type_to_string(type)) + ", gram_num " + std::to_string(gram_num));
            _opts.padded_length = type == TYPE_CHAR ? kLength : 0;
            UntokenizedGin gin;
            gin.open(_fs.get(), kTestDir + "/words_" + logical_type_to_string(type) + std::to_string(gram_num), type,
                     gram_num, values, _opts);
            ASSERT_FALSE(HasFatalFailure());

            // The zero bytes belong to a VARCHAR value.
            const bool is_char = type == TYPE_CHAR;
            const auto paid = is_char ? roaring::Roaring::bitmapOf(3, 0, 2, 5) : roaring::Roaring::bitmapOf(1, 2);
            const auto open = is_char ? roaring::Roaring::bitmapOf(1, 1) : roaring::Roaring();
            const auto partsize = roaring::Roaring::bitmapOf(1, 3);
            for (auto match : {InvertedIndexQueryType::MATCH_ANY_QUERY, InvertedIndexQueryType::MATCH_ALL_QUERY,
                               InvertedIndexQueryType::EQUAL_QUERY}) {
                EXPECT_EQ(paid, gin.rows("paid", match));
                EXPECT_EQ(open, gin.rows("open", match));
                EXPECT_EQ(partsize, gin.rows("partsize", match));
                // No value, but the beginning of the last word, and past the last word.
                EXPECT_TRUE(gin.rows("parts", match).isEmpty());
                EXPECT_TRUE(gin.rows("zero", match).isEmpty());
            }
            // An equality predicate comes with the padding.
            EXPECT_EQ(roaring::Roaring::bitmapOf(1, 0),
                      gin.rows(zero_padded("paid", kLength), InvertedIndexQueryType::EQUAL_QUERY));

            EXPECT_EQ(open, gin.rows("%en", InvertedIndexQueryType::MATCH_WILDCARD_QUERY));
            EXPECT_EQ(paid, gin.rows("%id", InvertedIndexQueryType::MATCH_WILDCARD_QUERY));
            EXPECT_EQ(paid, gin.rows("p%d", InvertedIndexQueryType::MATCH_WILDCARD_QUERY));
            EXPECT_EQ(roaring::Roaring::bitmapOf(7, 0, 2, 3, 5, 6, 7, 8),
                      gin.rows("pa%", InvertedIndexQueryType::MATCH_WILDCARD_QUERY));

            // A scan reads no zero byte out of a CHAR column, so that a query with one finds nothing.
            const std::string zero_byte("paid\0", 5);
            EXPECT_TRUE(gin.rows(zero_byte, InvertedIndexQueryType::EQUAL_QUERY).isEmpty());
            EXPECT_TRUE(gin.rows(zero_byte, InvertedIndexQueryType::MATCH_ANY_QUERY).isEmpty());
            const auto with_zero_byte = is_char ? roaring::Roaring() : roaring::Roaring::bitmapOf(2, 0, 5);
            EXPECT_EQ(with_zero_byte, gin.rows(zero_byte + "%", InvertedIndexQueryType::MATCH_WILDCARD_QUERY));
            EXPECT_EQ(with_zero_byte, gin.rows("%" + zero_byte + "%", InvertedIndexQueryType::MATCH_WILDCARD_QUERY));
        }
    }
}

// The words of one value can lie on several pages of the dictionary.
TEST_F(BuiltinInvertedIndexTest, test_char_words_across_dictionary_pages) {
    // The word that fills a page is its last one: "paid" fills the first page, and its padded form a page of its own.
    const size_t page_size = PageBuilderOptions().data_page_size;
    const std::string filler(page_size - 20, 'a');
    const std::string padded = zero_padded("paid", page_size);
    const std::string longer("paid\0x", 6);
    _opts.padded_length = page_size;
    UntokenizedGin gin;
    gin.open(_fs.get(), kTestDir + "/words_across_pages", TYPE_CHAR, 0, {filler, "paid", padded, longer, "paidx"},
             _opts);
    ASSERT_FALSE(HasFatalFailure());
    ASSERT_EQ(gin.page_of(filler), gin.page_of("paid"));
    ASSERT_NE(gin.page_of("paid"), gin.page_of(padded));
    ASSERT_NE(gin.page_of(padded), gin.page_of(longer));

    const auto paid = roaring::Roaring::bitmapOf(3, 1, 2, 3);
    EXPECT_EQ(paid, gin.rows("paid", InvertedIndexQueryType::MATCH_ANY_QUERY));
    EXPECT_EQ(paid, gin.rows("paid", InvertedIndexQueryType::MATCH_ALL_QUERY));
    EXPECT_EQ(paid, gin.rows("%id", InvertedIndexQueryType::MATCH_WILDCARD_QUERY));
    EXPECT_EQ(roaring::Roaring::bitmapOf(1, 4), gin.rows("paidx", InvertedIndexQueryType::MATCH_ANY_QUERY));
}

// The predicates on one column share an iterator. What a lookup finds must not depend on where the one before it left
// the iterator: on the last word that it read, or past the last word of the dictionary.
TEST_F(BuiltinInvertedIndexTest, test_lookups_with_one_iterator) {
    struct Lookup {
        std::string query;
        InvertedIndexQueryType type;
        roaring::Roaring rows;
    };
    const std::vector<Lookup> lookups = {
            {"open", InvertedIndexQueryType::MATCH_ANY_QUERY, roaring::Roaring::bitmapOf(1, 1)},
            {"paid", InvertedIndexQueryType::EQUAL_QUERY, roaring::Roaring::bitmapOf(1, 2)},
            {"zoom", InvertedIndexQueryType::MATCH_ALL_QUERY, roaring::Roaring::bitmapOf(1, 3)}, // the last word
            {"zzzz", InvertedIndexQueryType::MATCH_ANY_QUERY, roaring::Roaring()},               // past the last word
            {"op%", InvertedIndexQueryType::MATCH_WILDCARD_QUERY, roaring::Roaring::bitmapOf(1, 1)},
            {"%aa", InvertedIndexQueryType::MATCH_WILDCARD_QUERY, roaring::Roaring::bitmapOf(1, 0)},
            {"%en", InvertedIndexQueryType::MATCH_WILDCARD_QUERY, roaring::Roaring::bitmapOf(1, 1)},
            {"%id", InvertedIndexQueryType::MATCH_WILDCARD_QUERY, roaring::Roaring::bitmapOf(1, 2)},
            {"%om", InvertedIndexQueryType::MATCH_WILDCARD_QUERY, roaring::Roaring::bitmapOf(1, 3)},
    };
    const size_t page_size = PageBuilderOptions().data_page_size;
    for (auto type : {TYPE_CHAR, TYPE_VARCHAR}) {
        _opts.padded_length = type == TYPE_CHAR ? page_size : 0;
        // All words on one page of the dictionary, or two on each of two pages.
        for (size_t first_length : {size_t{4}, page_size - 20}) {
            const std::string name = std::string(logical_type_to_string(type)) + "_" + std::to_string(first_length);
            // Only a dictionary with ngrams is read at the ordinals of the candidates.
            UntokenizedGin gin;
            gin.open(_fs.get(), kTestDir + "/lookups_" + name, type, /*gram_num=*/2,
                     {std::string(first_length, 'a'), "open", "paid", "zoom"}, _opts);
            ASSERT_FALSE(HasFatalFailure());
            ASSERT_EQ(first_length == 4, gin.page_of("open") == gin.page_of("paid"));
            ASSERT_EQ(gin.page_of("paid"), gin.page_of("zoom"));
            for (const auto& before : lookups) {
                for (const auto& lookup : lookups) {
                    gin.new_iterator();
                    ASSERT_FALSE(HasFatalFailure());
                    EXPECT_EQ(before.rows, gin.rows(before.query, before.type)) << name << ": " << before.query;
                    EXPECT_EQ(lookup.rows, gin.rows(lookup.query, lookup.type))
                            << name << ": " << lookup.query << " after " << before.query;
                }
            }
        }
    }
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

    // Reuse a populated output for both empty-result paths: MATCH_ALL stops at the first missing term,
    // while MATCH_ANY finishes the dictionary lookup without finding a single term.
    for (auto type : {InvertedIndexQueryType::MATCH_ALL_QUERY, InvertedIndexQueryType::MATCH_ANY_QUERY}) {
        roaring::Roaring bitmap;
        Slice hit("hello");
        ASSERT_OK(iter->read_from_inverted_index("c0", &hit, type, &bitmap));
        ASSERT_EQ(roaring::Roaring::bitmapOf(2, 0, 1), bitmap);
        Slice miss(type == InvertedIndexQueryType::MATCH_ALL_QUERY ? "hello nowhere" : "absent nowhere");
        ASSERT_OK(iter->read_from_inverted_index("c0", &miss, type, &bitmap));
        EXPECT_TRUE(bitmap.isEmpty());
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

TEST(BuiltinGinWildcardPatternTest, single_char_matches) {
    auto matches = [](const char* term, const char* pattern) {
        return builtin_gin_single_char_match(Slice(term), Slice(pattern));
    };
    EXPECT_TRUE(matches("cache", "c_che"));
    EXPECT_FALSE(matches("caache", "c_che"));
    EXPECT_FALSE(matches("cche", "c_che"));
    EXPECT_TRUE(matches("nocache", "%_ache"));
    EXPECT_TRUE(matches("aabc", "%a_c"));
    EXPECT_FALSE(matches("cache", "c_ch"));
    EXPECT_TRUE(matches("", "%"));
    EXPECT_FALSE(matches("", "_"));
    EXPECT_TRUE(matches("caf\xC3\xA9", "caf_"));
    EXPECT_FALSE(matches("caf\xC3\xA9", "caf__"));
    EXPECT_TRUE(matches("\xE6\x95\xB0\xE6\x8D\xAE", "__"));
    EXPECT_TRUE(matches("\xF0\x9F\x98\x80", "_"));
}

// On an english index '_' in a wildcard pattern matches exactly one character; elsewhere it is itself.
TEST_F(BuiltinInvertedIndexTest, test_single_char_wildcard_query) {
    std::vector<std::unique_ptr<RandomAccessFile>> files;
    auto open_index = [&](const std::string& parser, int gram_num, const std::vector<std::string>& values,
                          const std::string& name, InvertedIndexIterator** iter,
                          std::unique_ptr<InvertedReader>* reader) {
        std::vector<Slice> slices;
        for (const auto& v : values) {
            slices.emplace_back(v.data(), v.size());
        }
        TabletIndex tablet_index;
        tablet_index.add_index_properties(INVERTED_INDEX_PARSER_KEY, parser);
        if (gram_num > 0) {
            tablet_index.add_index_properties(INVERTED_INDEX_DICT_GRAM_NUM_KEY, std::to_string(gram_num));
        }
        TypeInfoPtr type_info = get_type_info(TYPE_VARCHAR);
        std::string file_name = kTestDir + "/" + name;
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
        files.emplace_back(std::move(rfile));
        _opts.read_file = files.back().get();
        _opts.segment_rows = slices.size();
        auto tablet_index_sp = std::make_shared<TabletIndex>(tablet_index);
        ASSERT_OK(BuiltinInvertedReader::create(tablet_index_sp, TYPE_VARCHAR, reader));
        BuiltinInvertedIndexPB builtin_meta_copy = meta.indexes(0).builtin_inverted_index();
        ASSERT_OK((*reader)->load(_opts, &builtin_meta_copy));
        ASSERT_OK((*reader)->new_iterator(tablet_index_sp, iter, _opts));
    };
    auto rows = [](InvertedIndexIterator* iter, const char* pattern) {
        roaring::Roaring bitmap;
        Slice query(pattern);
        CHECK(iter->read_from_inverted_index("c0", &query, InvertedIndexQueryType::MATCH_WILDCARD_QUERY, &bitmap).ok());
        return bitmap;
    };

    // Without an ngram dictionary every term in range is matched; with one, the literal fragments narrow the terms
    // first. Each pattern runs twice to read the fragment terms cached by the first run.
    for (int gram_num : {0, 2}) {
        SCOPED_TRACE(gram_num);
        // Rows: 0 "cache hit", 1 "caache", 2 "cche", 3 "c4che miss", 4 "niche cache", 5 "nocache".
        InvertedIndexIterator* iter = nullptr;
        std::unique_ptr<InvertedReader> reader;
        open_index(INVERTED_INDEX_PARSER_ENGLISH, gram_num,
                   {"cache hit", "caache", "cche", "c4che miss", "niche cache", "nocache"},
                   "single_char_english_" + std::to_string(gram_num), &iter, &reader);
        ASSERT_NE(nullptr, iter);
        EXPECT_EQ(roaring::Roaring({0, 3, 4}), rows(iter, "c_che"));
        EXPECT_EQ(roaring::Roaring({1}), rows(iter, "c__che"));
        EXPECT_EQ(roaring::Roaring({0, 1, 2, 3, 4, 5}), rows(iter, "%che"));
        EXPECT_EQ(roaring::Roaring({0, 1, 4, 5}), rows(iter, "%_ache"));
        EXPECT_EQ(roaring::Roaring({0, 4}), rows(iter, "_ache"));
        EXPECT_EQ(roaring::Roaring({0}), rows(iter, "%i_"));
        EXPECT_EQ(roaring::Roaring({2}), rows(iter, "c_he"));
        EXPECT_EQ(roaring::Roaring({0, 4}), rows(iter, "_a_he"));
        EXPECT_TRUE(rows(iter, "c_hit").isEmpty());
        EXPECT_TRUE(rows(iter, "_xyz").isEmpty());
        // Again, now from the fragment terms cached by the iterator.
        EXPECT_EQ(roaring::Roaring({0, 3, 4}), rows(iter, "c_che"));
        EXPECT_EQ(roaring::Roaring({0, 1, 4, 5}), rows(iter, "%_ache"));
        EXPECT_TRUE(rows(iter, "_xyz").isEmpty());
        delete iter;
    }
    for (int gram_num : {0, 2}) {
        SCOPED_TRACE(gram_num);
        // No value holds a token, so the dictionary has no terms: a '_' pattern finds no row and no error.
        InvertedIndexIterator* iter = nullptr;
        std::unique_ptr<InvertedReader> reader;
        open_index(INVERTED_INDEX_PARSER_ENGLISH, gram_num, {"", "!!", "- -"},
                   "single_char_empty_dict_" + std::to_string(gram_num), &iter, &reader);
        ASSERT_NE(nullptr, iter);
        EXPECT_TRUE(rows(iter, "_").isEmpty());
        EXPECT_TRUE(rows(iter, "%_").isEmpty());
        EXPECT_TRUE(rows(iter, "a_c").isEmpty());
        delete iter;
    }
    {
        // Untokenized values may hold '_': it matches only itself.
        InvertedIndexIterator* iter = nullptr;
        std::unique_ptr<InvertedReader> reader;
        open_index(INVERTED_INDEX_PARSER_NONE, 0, {"a_b", "axb", "a_bc"}, "single_char_none", &iter, &reader);
        ASSERT_NE(nullptr, iter);
        EXPECT_EQ(roaring::Roaring({0}), rows(iter, "a_b"));
        EXPECT_EQ(roaring::Roaring({0, 2}), rows(iter, "a_b%"));
        EXPECT_TRUE(rows(iter, "a_").isEmpty());
        delete iter;
    }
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

// The dictionary of long values spans several data pages (1 MB each, about 100 of these values). A prefix bound that
// falls between the last value of one page and the first value of the next ("k137" after "k136...", before
// "k137...") must find the next page's first value, not NotFound (which the prefix lookup reads as "past the end of
// the dictionary").
TEST_F(BuiltinInvertedIndexTest, test_prefix_bound_between_dictionary_pages) {
    std::vector<std::optional<std::string>> rows;
    for (int i = 0; i < 600; ++i) {
        char key[8];
        snprintf(key, sizeof(key), "k%03d", i);
        rows.emplace_back(std::string(key) + std::string(10000, static_cast<char>('a' + i % 26)));
        if (i % 50 == 0) {
            rows.emplace_back(std::nullopt);
        }
    }
    // the expected rows, computed directly (like_rows() walks every position of these long values)
    auto expected_rows = [&rows](const std::string& needle, bool prefix) {
        roaring::Roaring expected;
        for (uint32_t r = 0; r < rows.size(); ++r) {
            if (rows[r].has_value() && (prefix ? rows[r]->compare(0, needle.size(), needle) == 0
                                               : rows[r]->find(needle) != std::string::npos)) {
                expected.add(r);
            }
        }
        return expected;
    };
    for (int gram_num : {0, 3}) {
        ASSERT_NO_FATAL_FAILURE(build_parser_none_index("page_bounds_" + std::to_string(gram_num), rows, gram_num));
        for (int i = 0; i < 600; ++i) {
            char key[8];
            snprintf(key, sizeof(key), "k%03d", i);
            const std::string prefix(key);
            std::vector<std::pair<std::string, roaring::Roaring>> cases;
            cases.emplace_back(prefix + "%", expected_rows(prefix, true));
            cases.emplace_back(prefix.substr(0, 3) + "%", expected_rows(prefix.substr(0, 3), true));
            cases.emplace_back(prefix + "a%", expected_rows(prefix + "a", true));
            if (i % 60 == 0) {
                cases.emplace_back("%" + prefix + "%", expected_rows(prefix, false));
            }
            for (const auto& [pattern, expected] : cases) {
                roaring::Roaring bitmap;
                Slice query(pattern);
                ASSERT_OK(_iter->read_from_inverted_index("c0", &query, InvertedIndexQueryType::MATCH_WILDCARD_QUERY,
                                                          &bitmap));
                ASSERT_EQ(expected, bitmap) << pattern << ", gram_num " << gram_num;
            }
        }
    }
}

// A failed value seek must not leave the page at a stale position. The upper bound of 'zz%' ("z{") sorts after the
// last dictionary entry, so its seek fails at the end of the page, after the lower bound's read has left the page
// right after "zz alpha". The n-gram candidate of '%beta%' on the same iterator is "zz beta", the next entry, and
// reading it must not start where the failed search left the page's decoder.
TEST_F(BuiltinInvertedIndexTest, test_wildcard_after_failed_prefix_seek) {
    std::vector<std::optional<std::string>> rows;
    for (int i = 0; i < 2200; ++i) {
        if (i % 22 < 10) {
            rows.emplace_back("common prefix " + std::to_string(i) + " tail");
        } else if (i % 22 < 18) {
            rows.emplace_back("repeated value");
        } else if (i % 22 < 20) {
            // the last three dictionary entries
            rows.emplace_back(std::string("zz ") + (i % 3 == 0 ? "alpha" : (i % 3 == 1 ? "beta" : "gamma")));
        } else if (i % 22 == 20) {
            rows.emplace_back(std::nullopt);
        } else {
            rows.emplace_back("rare " + std::to_string(i));
        }
    }
    const std::vector<std::pair<std::string, std::string>> pairs = {
            {"zz%", "%beta%"}, {"zz%", "%z beta"}, {"z%", "%beta%"}};
    for (int gram_num : {3, 0}) {
        for (size_t p = 0; p < pairs.size(); ++p) {
            ASSERT_NO_FATAL_FAILURE(build_parser_none_index(
                    "failed_seek_" + std::to_string(gram_num) + "_" + std::to_string(p), rows, gram_num));
            for (const std::string& pattern : {pairs[p].first, pairs[p].second}) {
                roaring::Roaring bitmap;
                Slice query(pattern);
                ASSERT_OK(_iter->read_from_inverted_index("c0", &query, InvertedIndexQueryType::MATCH_WILDCARD_QUERY,
                                                          &bitmap));
                ASSERT_EQ(like_rows(rows, pattern), bitmap)
                        << pairs[p].first << " then " << pattern << ", gram_num " << gram_num;
            }
        }
    }
}

// The same within one english-index lookup: a '_' pattern seeks the bounds of its literal prefix and then reads its
// candidate terms by ordinal. The upper bound of "zz" ("z{") is past the last term, and the first candidate of
// 'zz_lpha', "zzalpha", is where the lower bound's seek left the page.
TEST_F(BuiltinInvertedIndexTest, test_single_char_match_after_failed_bound_seek) {
    std::vector<std::string> values{"apple", "zzalpha", "zzbeta"};
    std::vector<Slice> slices(values.begin(), values.end());
    for (int gram_num : {3, 0}) {
        auto index = std::make_shared<TabletIndex>();
        index->add_index_properties(INVERTED_INDEX_PARSER_KEY, INVERTED_INDEX_PARSER_ENGLISH);
        if (gram_num > 0) {
            index->add_index_properties(INVERTED_INDEX_DICT_GRAM_NUM_KEY, std::to_string(gram_num));
        }
        const auto file_name = kTestDir + "/single_char_failed_bound_" + std::to_string(gram_num);
        ColumnMetaPB meta;
        {
            ASSIGN_OR_ABORT(auto file, _fs->new_writable_file(file_name));
            std::unique_ptr<InvertedWriter> writer;
            ASSERT_OK(BuiltinInvertedWriter::create(get_type_info(TYPE_VARCHAR), index.get(), &writer));
            ASSERT_OK(writer->init());
            writer->add_values(slices.data(), slices.size());
            ASSERT_OK(writer->finish(file.get(), &meta));
            ASSERT_OK(file->close());
        }
        auto builtin_meta = meta.indexes(0).builtin_inverted_index();
        ASSIGN_OR_ABORT(auto file, _fs->new_random_access_file(file_name));
        _opts.read_file = file.get();
        _opts.segment_rows = values.size();
        std::unique_ptr<InvertedReader> reader;
        ASSERT_OK(BuiltinInvertedReader::create(index, TYPE_VARCHAR, &reader));
        ASSERT_OK(reader->load(_opts, &builtin_meta));
        InvertedIndexIterator* raw_iter = nullptr;
        ASSERT_OK(reader->new_iterator(index, &raw_iter, _opts));
        std::unique_ptr<InvertedIndexIterator> iter(raw_iter);
        const std::vector<std::pair<std::string, roaring::Roaring>> cases{{"zz_lpha", roaring::Roaring::bitmapOf(1, 1)},
                                                                          {"zz_eta", roaring::Roaring::bitmapOf(1, 2)}};
        for (const auto& [pattern, expected] : cases) {
            roaring::Roaring rows;
            Slice query(pattern);
            ASSERT_OK(
                    iter->read_from_inverted_index("c0", &query, InvertedIndexQueryType::MATCH_WILDCARD_QUERY, &rows));
            EXPECT_EQ(expected, rows) << pattern << ", gram_num " << gram_num;
        }
    }
}

} // namespace starrocks
