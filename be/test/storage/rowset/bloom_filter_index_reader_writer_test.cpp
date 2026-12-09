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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/be/test/olap/rowset/segment_v2/bloom_filter_index_reader_writer_test.cpp

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include <gtest/gtest.h>

#include "base/testutil/assert.h"
#include "common/bloom_filter.h"
#include "common/logging.h"
#include "fs/fs_memory.h"
#include "io/seekable_input_stream.h"
#include "runtime/mem_tracker.h"
#include "storage/olap_common.h"
#include "storage/rowset/bloom_filter_index_reader.h"
#include "storage/rowset/bloom_filter_index_writer.h"
#include "storage/types.h"
#include "storage_primitive/key_coder.h"

namespace starrocks {

const std::string kTestDir = "/bloom_filter_index_reader_writer_test";

class FakeBloomFilterWarmHandle final : public io::CacheWarmHandle {
public:
    size_t submitted_blocks() const override { return 1; }
    size_t pending_blocks() const override { return 0; }
};

// Records, in order, the page reads ('r', offset) and the background fill requests ('w', offset, length) of a file.
class RecordingBloomFilterInputStream final : public io::SeekableInputStreamWrapper {
public:
    struct Event {
        char kind;
        int64_t offset;
        int64_t length;
    };

    explicit RecordingBloomFilterInputStream(std::shared_ptr<io::SeekableInputStream> stream)
            : SeekableInputStreamWrapper(stream.get(), kDontTakeOwnership), _stream(std::move(stream)) {}

    Status read_at_fully(int64_t offset, void* out, int64_t count) override {
        events.push_back({'r', offset, count});
        return SeekableInputStreamWrapper::read_at_fully(offset, out, count);
    }

    StatusOr<std::shared_ptr<io::CacheWarmHandle>> warm_cache_async(int64_t offset, size_t length,
                                                                    bool urgent) override {
        events.push_back({'w', offset, static_cast<int64_t>(length)});
        EXPECT_TRUE(urgent);
        EXPECT_GT(length, 0);
        if (!warm_supported) {
            return Status::NotSupported("test: no background cache fill");
        }
        return std::make_shared<FakeBloomFilterWarmHandle>();
    }

    std::vector<Event> of(char kind) const {
        std::vector<Event> result;
        for (const auto& e : events) {
            if (e.kind == kind) result.push_back(e);
        }
        return result;
    }

    std::vector<Event> events;
    bool warm_supported = true;

private:
    std::shared_ptr<io::SeekableInputStream> _stream;
};

class BloomFilterIndexReaderWriterTest : public testing::Test {
protected:
    void SetUp() override {
        _fs = std::make_shared<MemoryFileSystem>();
        ASSERT_TRUE(_fs->create_dir(kTestDir).ok());

        _opts.use_page_cache = true;
        _opts.stats = &_stats;
    }
    void TearDown() override {}

    template <LogicalType type>
    void write_bloom_filter_index_file(const std::string& file_name, const void* values, size_t value_count,
                                       size_t null_count, ColumnIndexMetaPB* index_meta) {
        TypeInfoPtr type_info = get_type_info(type);
        using CppType = StorageCppType<type>;
        std::string fname = kTestDir + "/" + file_name;
        {
            ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));

            std::unique_ptr<BloomFilterIndexWriter> bloom_filter_index_writer;
            BloomFilterOptions bf_options;
            BloomFilterIndexWriter::create(bf_options, type_info, &bloom_filter_index_writer);
            const auto* vals = (const CppType*)values;
            for (int i = 0; i < value_count;) {
                size_t num = std::min(1024, (int)value_count - i);
                bloom_filter_index_writer->add_values(vals + i, num);
                if (i == 2048) {
                    // second page
                    bloom_filter_index_writer->add_nulls(null_count);
                }
                ASSERT_OK(bloom_filter_index_writer->flush());
                i += 1024;
            }
            ASSERT_OK(bloom_filter_index_writer->finish(wfile.get(), index_meta));
            ASSERT_TRUE(wfile->close().ok());
            ASSERT_EQ(BLOOM_FILTER_INDEX, index_meta->type());
            ASSERT_EQ(bf_options.strategy, index_meta->bloom_filter_index().hash_strategy());
        }
    }

    void get_bloom_filter_reader_iter(const std::string& file_name, const ColumnIndexMetaPB& meta,
                                      std::unique_ptr<RandomAccessFile>* rfile, BloomFilterIndexReader** reader,
                                      std::unique_ptr<BloomFilterIndexIterator>* iter) {
        auto filename = kTestDir + "/" + file_name;
        ASSIGN_OR_ABORT(*rfile, _fs->new_random_access_file(filename))
        _opts.read_file = (*rfile).get();

        *reader = new BloomFilterIndexReader();
        ASSIGN_OR_ABORT(auto r, (*reader)->load(_opts, meta.bloom_filter_index()));
        ASSERT_TRUE(r);
        ASSERT_OK((*reader)->new_iterator(_opts, iter));
    }

    template <LogicalType Type>
    void test_bloom_filter_index_reader_writer_template(const std::string file_name, StorageCppType<Type>* val,
                                                        size_t num, size_t null_num,
                                                        StorageCppType<Type>* not_exist_value,
                                                        bool is_slice_type = false) {
        using CppType = StorageCppType<Type>;
        ColumnIndexMetaPB meta;
        write_bloom_filter_index_file<Type>(file_name, val, num, null_num, &meta);
        {
            std::unique_ptr<RandomAccessFile> rfile;
            BloomFilterIndexReader* reader = nullptr;
            std::unique_ptr<BloomFilterIndexIterator> iter;
            get_bloom_filter_reader_iter(file_name, meta, &rfile, &reader, &iter);

            // page 0
            std::unique_ptr<BloomFilter> bf;
            auto st = iter->read_bloom_filter(0, &bf);
            ASSERT_TRUE(st.ok());
            for (int i = 0; i < 1024; ++i) {
                if (is_slice_type) {
                    auto* value = (Slice*)(val + i);
                    ASSERT_TRUE(bf->test_bytes(value->data, value->size));
                } else {
                    ASSERT_TRUE(bf->test_bytes((char*)&val[i], sizeof(CppType)));
                }
            }

            // page 1
            st = iter->read_bloom_filter(1, &bf);
            ASSERT_TRUE(st.ok());
            for (int i = 1024; i < 2048; ++i) {
                if (is_slice_type) {
                    auto* value = (Slice*)(val + i);
                    ASSERT_TRUE(bf->test_bytes(value->data, value->size));
                } else {
                    ASSERT_TRUE(bf->test_bytes((char*)&val[i], sizeof(CppType)));
                }
            }

            // page 2
            st = iter->read_bloom_filter(2, &bf);
            ASSERT_TRUE(st.ok());
            for (int i = 2048; i < 3071; ++i) {
                if (is_slice_type) {
                    auto* value = (Slice*)(val + i);
                    ASSERT_TRUE(bf->test_bytes(value->data, value->size));
                } else {
                    ASSERT_TRUE(bf->test_bytes((char*)&val[i], sizeof(CppType)));
                }
            }
            // test nullptr
            ASSERT_TRUE(bf->test_bytes(nullptr, 1));

            delete reader;
        }
    }

    std::shared_ptr<MemoryFileSystem> _fs = nullptr;
    IndexReadOptions _opts;
    OlapReaderStatistics _stats;

    // An INT bloom filter index of kPrefetchFilters filters of kPrefetchValues values each, read through |stream| with
    // prefetching allowed (|prefetch|). A filter page holds about 1 MB of filters; these take 128 KB each, so the
    // index has about 8 filters per page.
    static constexpr int kPrefetchFilters = 64;
    static constexpr int kPrefetchValues = 32768;
    void open_prefetch_index(const std::string& file_name, bool prefetch,
                             std::unique_ptr<RecordingBloomFilterInputStream>* stream,
                             std::unique_ptr<BloomFilterIndexReader>* reader,
                             std::unique_ptr<BloomFilterIndexIterator>* iter) {
        ColumnIndexMetaPB meta;
        {
            ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(kTestDir + "/" + file_name));
            std::unique_ptr<BloomFilterIndexWriter> writer;
            BloomFilterOptions bf_options;
            bf_options.fpp = 0.0001;
            BloomFilterIndexWriter::create(bf_options, get_type_info(TYPE_INT), &writer);
            std::vector<int32_t> values(kPrefetchValues);
            for (int f = 0; f < kPrefetchFilters; f++) {
                for (int i = 0; i < kPrefetchValues; i++) {
                    values[i] = f * kPrefetchValues + i;
                }
                writer->add_values(values.data(), values.size());
                ASSERT_OK(writer->flush());
            }
            ASSERT_OK(writer->finish(wfile.get(), &meta));
            ASSERT_OK(wfile->close());
        }
        ASSERT_FALSE(meta.bloom_filter_index().bloom_filter().ordinal_index_meta().is_root_data_page());

        ASSIGN_OR_ABORT(auto rfile, _fs->new_random_access_file(kTestDir + "/" + file_name));
        *stream = std::make_unique<RecordingBloomFilterInputStream>(rfile->stream());
        _opts.read_file = stream->get();
        _opts.use_page_cache = false;
        _opts.prefetch_bloom_filter_pages = prefetch;
        *reader = std::make_unique<BloomFilterIndexReader>();
        ASSIGN_OR_ABORT(auto first_load, (*reader)->load(_opts, meta.bloom_filter_index()));
        ASSERT_TRUE(first_load);
        ASSERT_OK((*reader)->new_iterator(_opts, iter));
        (*stream)->events.clear();
    }

    // The offsets of the filter pages that hold the filters of |ordinals|.
    static std::set<int64_t> filter_pages(const BloomFilterIndexReader& reader, const std::set<int32_t>& ordinals) {
        std::set<int64_t> result;
        for (int32_t ordinal : ordinals) {
            std::vector<PagePointer> pages;
            EXPECT_TRUE(reader._bloom_filter_reader->data_pages_of_ordinals(ordinal, ordinal + 1, 1, &pages));
            for (const auto& page : pages) {
                result.insert(static_cast<int64_t>(page.offset));
            }
        }
        return result;
    }

    // Reads the filters of |ordinals| and checks that each one holds its own values.
    static void read_filters(BloomFilterIndexIterator* iter, const std::set<int32_t>& ordinals) {
        for (int32_t ordinal : ordinals) {
            std::unique_ptr<BloomFilter> bf;
            ASSERT_OK(iter->read_bloom_filter(ordinal, &bf));
            for (int32_t value : {ordinal * kPrefetchValues, ordinal * kPrefetchValues + kPrefetchValues - 1}) {
                ASSERT_TRUE(bf->test_bytes(reinterpret_cast<const char*>(&value), sizeof(value)));
            }
        }
    }
};

TEST_F(BloomFilterIndexReaderWriterTest, test_ngram_zero_gram_num_is_rejected) {
    BloomFilterOptions bf_options;
    bf_options.use_ngram = true;
    bf_options.gram_num = 0;

    std::unique_ptr<BloomFilterIndexWriter> writer;
    Status status = BloomFilterIndexWriter::create(bf_options, get_type_info(TYPE_VARCHAR), &writer);

    // Do not silently write an empty index for malformed legacy metadata.
    ASSERT_TRUE(status.is_invalid_argument()) << status;
    ASSERT_EQ(nullptr, writer);
}

TEST_F(BloomFilterIndexReaderWriterTest, test_int) {
    size_t num = 1024 * 3 - 1;
    int* val = new int[num];
    for (int i = 0; i < num; ++i) {
        // there will be 3 bloom filter pages
        val[i] = 10000 + i + 1;
    }

    std::string file_name = "bloom_filter_int";
    int not_exist_value = 18888;
    test_bloom_filter_index_reader_writer_template<TYPE_INT>(file_name, val, num, 1, &not_exist_value);
    delete[] val;
}

// Reading a bloom filter at an ordinal that has no backing filter must return a
// recoverable error instead of running off the end of the index (release builds
// strip the DCHECK). This guards the lake IDG build-vs-read granularity path:
// ColumnReader::bloom_filter relies on these errors to degrade to no-pruning
// rather than reading out of bounds / crashing. Two cases:
//   - ordinal == num_values: a legal past-the-last seek that yields no row ->
//     read_bloom_filter reports Corruption.
//   - ordinal  > num_values: seek_to_ordinal itself rejects with InvalidArgument.
TEST_F(BloomFilterIndexReaderWriterTest, test_read_out_of_range_ordinal) {
    size_t num = 1024 * 3 - 1;
    int* val = new int[num];
    for (int i = 0; i < num; ++i) {
        // there will be 3 bloom filter pages (ordinals 0, 1, 2)
        val[i] = 10000 + i + 1;
    }

    std::string file_name = "bloom_filter_oob";
    ColumnIndexMetaPB meta;
    write_bloom_filter_index_file<TYPE_INT>(file_name, val, num, 1, &meta);

    std::unique_ptr<RandomAccessFile> rfile;
    BloomFilterIndexReader* reader = nullptr;
    std::unique_ptr<BloomFilterIndexIterator> iter;
    get_bloom_filter_reader_iter(file_name, meta, &rfile, &reader, &iter);

    // ordinal == num_values (3): valid past-the-last seek, no value to read.
    std::unique_ptr<BloomFilter> bf;
    auto st = iter->read_bloom_filter(3, &bf);
    ASSERT_FALSE(st.ok());

    // ordinal far past the end: rejected before any read.
    st = iter->read_bloom_filter(1000000, &bf);
    ASSERT_FALSE(st.ok());

    delete reader;
    delete[] val;
}

TEST_F(BloomFilterIndexReaderWriterTest, test_bigint) {
    size_t num = 1024 * 3 - 1;
    auto* val = new int64_t[num];
    for (int i = 0; i < num; ++i) {
        // there will be 3 bloom filter pages
        val[i] = 100000000 + i + 1;
    }

    std::string file_name = "bloom_filter_bigint";
    int64_t not_exist_value = 18888;
    test_bloom_filter_index_reader_writer_template<TYPE_BIGINT>(file_name, val, num, 1, &not_exist_value);
    delete[] val;
}

TEST_F(BloomFilterIndexReaderWriterTest, test_largeint) {
    size_t num = 1024 * 3 - 1;
    auto* val = new int128_t[num];
    for (int i = 0; i < num; ++i) {
        // there will be 3 bloom filter pages
        val[i] = 100000000 + i + 1;
    }

    std::string file_name = "bloom_filter_largeint";
    int128_t not_exist_value = 18888;
    test_bloom_filter_index_reader_writer_template<TYPE_LARGEINT>(file_name, val, num, 1, &not_exist_value);
    delete[] val;
}

TEST_F(BloomFilterIndexReaderWriterTest, test_varchar_type) {
    size_t num = 1024 * 3 - 1;
    auto* val = new std::string[num];
    for (int i = 0; i < num; ++i) {
        // there will be 3 bloom filter pages
        val[i] = "prefix_" + std::to_string(i);
    }
    auto* slices = new Slice[num];
    for (int i = 0; i < num; ++i) {
        // there will be 3 bloom filter pages
        slices[i] = Slice(val[i].c_str(), val[i].size());
    }
    std::string file_name = "bloom_filter_varchar";
    Slice not_exist_value("value_not_exist");
    test_bloom_filter_index_reader_writer_template<TYPE_VARCHAR>(file_name, slices, num, 1, &not_exist_value, true);
    delete[] val;
    delete[] slices;
}

TEST_F(BloomFilterIndexReaderWriterTest, test_char) {
    size_t num = 1024 * 3 - 1;
    auto* val = new std::string[num];
    for (int i = 0; i < num; ++i) {
        // there will be 3 bloom filter pages
        val[i] = "prefix_" + std::to_string(10000 + i);
    }
    auto* slices = new Slice[num];
    for (int i = 0; i < num; ++i) {
        // there will be 3 bloom filter pages
        slices[i] = Slice(val[i].c_str(), val[i].size());
    }
    std::string file_name = "bloom_filter_char";
    Slice not_exist_value("char_value_not_exist");
    test_bloom_filter_index_reader_writer_template<TYPE_CHAR>(file_name, slices, num, 1, &not_exist_value, true);
    delete[] val;
    delete[] slices;
}

TEST_F(BloomFilterIndexReaderWriterTest, test_date) {
    size_t num = 1024 * 3 - 1;
    auto* val = new uint24_t[num];
    for (int i = 0; i < num; ++i) {
        // there will be 3 bloom filter pages
        val[i] = 10000 + i + 1;
    }

    std::string file_name = "bloom_filter_date";
    uint24_t not_exist_value = 18888;
    test_bloom_filter_index_reader_writer_template<TYPE_DATE_V1>(file_name, val, num, 1, &not_exist_value);
    delete[] val;
}

TEST_F(BloomFilterIndexReaderWriterTest, test_datetime) {
    size_t num = 1024 * 3 - 1;
    auto* val = new int64_t[num];
    for (int i = 0; i < num; ++i) {
        // there will be 3 bloom filter pages
        val[i] = 10000 + i + 1;
    }

    std::string file_name = "bloom_filter_datetime";
    int64_t not_exist_value = 18888;
    test_bloom_filter_index_reader_writer_template<TYPE_DATETIME_V1>(file_name, val, num, 1, &not_exist_value);
    delete[] val;
}

TEST_F(BloomFilterIndexReaderWriterTest, test_decimal) {
    size_t num = 1024 * 3 - 1;
    auto* val = new decimal12_t[num];
    for (int i = 0; i < num; ++i) {
        // there will be 3 bloom filter pages
        val[i] = decimal12_t(i + 1, i + 1);
    }

    std::string file_name = "bloom_filter_decimal";
    decimal12_t not_exist_value = decimal12_t(666, 666);
    test_bloom_filter_index_reader_writer_template<TYPE_DECIMAL>(file_name, val, num, 1, &not_exist_value);
    delete[] val;
}

// ---------------------------------------------------------------------------
// Ngram bloom filter index writer with UTF-8 input under case_insensitive
// indexing must store ICU-lowered ngrams. The byte-wise tolower path used in
// the ascii branch must remain bit-identical for pure ASCII rows.
// ---------------------------------------------------------------------------

TEST_F(BloomFilterIndexReaderWriterTest, test_ngram_utf8_case_insensitive) {
    BloomFilterOptions bf_options;
    bf_options.use_ngram = true;
    bf_options.gram_num = 3;
    bf_options.case_sensitive = false;

    TypeInfoPtr type_info = get_type_info(TYPE_VARCHAR);
    const std::string file_name = "bloom_filter_ngram_utf8";
    const std::string fname = kTestDir + "/" + file_name;
    ColumnIndexMetaPB meta;

    std::string s1 = "ПРИВЕТ";
    Slice slices[] = {Slice(s1)};

    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
        std::unique_ptr<BloomFilterIndexWriter> writer;
        ASSERT_OK(BloomFilterIndexWriter::create(bf_options, type_info, &writer));
        writer->add_values(slices, 1);
        ASSERT_OK(writer->flush());
        ASSERT_OK(writer->finish(wfile.get(), &meta));
        ASSERT_TRUE(wfile->close().ok());
    }

    std::unique_ptr<RandomAccessFile> rfile;
    BloomFilterIndexReader* reader = nullptr;
    std::unique_ptr<BloomFilterIndexIterator> iter;
    get_bloom_filter_reader_iter(file_name, meta, &rfile, &reader, &iter);

    std::unique_ptr<BloomFilter> bf;
    ASSERT_OK(iter->read_bloom_filter(0, &bf));

    // "ПРИВЕТ" -> ICU lowered "привет" -> character trigrams
    EXPECT_TRUE(bf->test_bytes("при", 6));
    EXPECT_TRUE(bf->test_bytes("рив", 6));
    EXPECT_TRUE(bf->test_bytes("иве", 6));
    EXPECT_TRUE(bf->test_bytes("вет", 6));
    // uppercase Cyrillic trigrams must not appear: lowering happens in the writer
    EXPECT_FALSE(bf->test_bytes("ПРИ", 6));
    EXPECT_FALSE(bf->test_bytes("РИВ", 6));

    delete reader;
}

TEST_F(BloomFilterIndexReaderWriterTest, test_ngram_ascii_case_insensitive) {
    BloomFilterOptions bf_options;
    bf_options.use_ngram = true;
    bf_options.gram_num = 3;
    bf_options.case_sensitive = false;

    TypeInfoPtr type_info = get_type_info(TYPE_VARCHAR);
    const std::string file_name = "bloom_filter_ngram_ascii";
    const std::string fname = kTestDir + "/" + file_name;
    ColumnIndexMetaPB meta;

    std::string s1 = "HELLO";
    Slice slices[] = {Slice(s1)};

    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
        std::unique_ptr<BloomFilterIndexWriter> writer;
        ASSERT_OK(BloomFilterIndexWriter::create(bf_options, type_info, &writer));
        writer->add_values(slices, 1);
        ASSERT_OK(writer->flush());
        ASSERT_OK(writer->finish(wfile.get(), &meta));
        ASSERT_TRUE(wfile->close().ok());
    }

    std::unique_ptr<RandomAccessFile> rfile;
    BloomFilterIndexReader* reader = nullptr;
    std::unique_ptr<BloomFilterIndexIterator> iter;
    get_bloom_filter_reader_iter(file_name, meta, &rfile, &reader, &iter);

    std::unique_ptr<BloomFilter> bf;
    ASSERT_OK(iter->read_bloom_filter(0, &bf));

    // ASCII fast-path: Slice::tolower turns "HELLO" into "hello"; trigrams are 3 bytes each.
    EXPECT_TRUE(bf->test_bytes("hel", 3));
    EXPECT_TRUE(bf->test_bytes("ell", 3));
    EXPECT_TRUE(bf->test_bytes("llo", 3));
    EXPECT_FALSE(bf->test_bytes("HEL", 3));
    EXPECT_FALSE(bf->test_bytes("LLO", 3));

    delete reader;
}

TEST_F(BloomFilterIndexReaderWriterTest, test_ngram_utf8_case_sensitive_preserves_case) {
    BloomFilterOptions bf_options;
    bf_options.use_ngram = true;
    bf_options.gram_num = 3;
    bf_options.case_sensitive = true;

    TypeInfoPtr type_info = get_type_info(TYPE_VARCHAR);
    const std::string file_name = "bloom_filter_ngram_utf8_sensitive";
    const std::string fname = kTestDir + "/" + file_name;
    ColumnIndexMetaPB meta;

    std::string s1 = "ПРИВЕТ";
    Slice slices[] = {Slice(s1)};

    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
        std::unique_ptr<BloomFilterIndexWriter> writer;
        ASSERT_OK(BloomFilterIndexWriter::create(bf_options, type_info, &writer));
        writer->add_values(slices, 1);
        ASSERT_OK(writer->flush());
        ASSERT_OK(writer->finish(wfile.get(), &meta));
        ASSERT_TRUE(wfile->close().ok());
    }

    std::unique_ptr<RandomAccessFile> rfile;
    BloomFilterIndexReader* reader = nullptr;
    std::unique_ptr<BloomFilterIndexIterator> iter;
    get_bloom_filter_reader_iter(file_name, meta, &rfile, &reader, &iter);

    std::unique_ptr<BloomFilter> bf;
    ASSERT_OK(iter->read_bloom_filter(0, &bf));

    // case_sensitive: trigrams are stored as written, no lowering branch is exercised.
    EXPECT_TRUE(bf->test_bytes("ПРИ", 6));
    EXPECT_TRUE(bf->test_bytes("РИВ", 6));
    EXPECT_FALSE(bf->test_bytes("при", 6));

    delete reader;
}

// The reader lowercases the whole needle before splitting it into ngrams, so the writer must do the
// same: fold the whole value first, then split. For a length-changing case mapping the two orders
// diverge -- U+0130 (LATIN CAPITAL LETTER I WITH DOT ABOVE) lowercases to 'i' + U+0307 (combining
// dot above) in the root locale, turning one source character into two. Splitting "Aİ" before
// folding yields a single 2-char gram that folds to a 4-byte ngram, while the reader, folding
// first, sees three characters ('a','i',U+0307) and probes the 2-char grams "ai" and "i"+U+0307.
// Per-ngram folding would never store those, so the index would drop matching pages.
TEST_F(BloomFilterIndexReaderWriterTest, test_ngram_utf8_case_insensitive_length_changing_fold) {
    BloomFilterOptions bf_options;
    bf_options.use_ngram = true;
    bf_options.gram_num = 2;
    bf_options.case_sensitive = false;

    TypeInfoPtr type_info = get_type_info(TYPE_VARCHAR);
    const std::string file_name = "bloom_filter_ngram_utf8_fold_order";
    const std::string fname = kTestDir + "/" + file_name;
    ColumnIndexMetaPB meta;

    std::string s1 = "Aİ";
    Slice slices[] = {Slice(s1)};

    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
        std::unique_ptr<BloomFilterIndexWriter> writer;
        ASSERT_OK(BloomFilterIndexWriter::create(bf_options, type_info, &writer));
        writer->add_values(slices, 1);
        ASSERT_OK(writer->flush());
        ASSERT_OK(writer->finish(wfile.get(), &meta));
        ASSERT_TRUE(wfile->close().ok());
    }

    std::unique_ptr<RandomAccessFile> rfile;
    BloomFilterIndexReader* reader = nullptr;
    std::unique_ptr<BloomFilterIndexIterator> iter;
    get_bloom_filter_reader_iter(file_name, meta, &rfile, &reader, &iter);

    std::unique_ptr<BloomFilter> bf;
    ASSERT_OK(iter->read_bloom_filter(0, &bf));

    // utf8_tolower("Aİ") == 'a' 'i' U+0307 (bytes 61 69 cc 87, three characters). These are the
    // 2-char ngrams the reader probes; the writer must store exactly them.
    EXPECT_TRUE(bf->test_bytes("\x61\x69", 2));     // "ai"
    EXPECT_TRUE(bf->test_bytes("\x69\xcc\x87", 3)); // "i" + U+0307
    // The pre-fix per-ngram path stored the whole gram folded into one 4-byte ngram; fold-before
    // -split no longer produces it.
    EXPECT_FALSE(bf->test_bytes("\x61\x69\xcc\x87", 4));

    delete reader;
}

// Without prefetching, which is how the filter read before, every filter page is fetched by the read that needs it, one
// after another: a cold read waits for each of them in turn.
TEST_F(BloomFilterIndexReaderWriterTest, without_prefetch_each_filter_page_is_fetched_by_its_read) {
    std::unique_ptr<RecordingBloomFilterInputStream> stream;
    std::unique_ptr<BloomFilterIndexReader> reader;
    std::unique_ptr<BloomFilterIndexIterator> iter;
    open_prefetch_index("prefetch_off", false, &stream, &reader, &iter);

    std::set<int32_t> ordinals;
    for (int32_t i = 0; i < kPrefetchFilters; i++) ordinals.insert(i);
    const auto pages = filter_pages(*reader, ordinals);
    ASSERT_GT(pages.size(), 4);

    iter->prefetch_bloom_filters(ordinals);
    EXPECT_TRUE(stream->events.empty());
    read_filters(iter.get(), ordinals);
    EXPECT_TRUE(stream->of('w').empty());
    std::set<int64_t> read_pages;
    for (const auto& e : stream->of('r')) read_pages.insert(e.offset);
    EXPECT_EQ(pages, read_pages);
    EXPECT_EQ(0, _stats.bloom_filter_index_prefetch_pages);
}

// prefetch_bloom_filters() asks, without any read, for exactly the pages the reads that follow read: runs of pages next
// to each other in the file in one request each, and a page shared by two runs once.
TEST_F(BloomFilterIndexReaderWriterTest, prefetch_asks_for_exactly_the_filter_pages_the_reads_read) {
    std::unique_ptr<RecordingBloomFilterInputStream> stream;
    std::unique_ptr<BloomFilterIndexReader> reader;
    std::unique_ptr<BloomFilterIndexIterator> iter;
    open_prefetch_index("prefetch_exact", true, &stream, &reader, &iter);

    // Two long runs far apart, and single filters in between.
    std::set<int32_t> ordinals;
    for (int32_t i = 0; i < 20; i++) ordinals.insert(i);
    for (int32_t i : {30, 31, 40}) ordinals.insert(i);
    for (int32_t i = 50; i < kPrefetchFilters; i++) ordinals.insert(i);
    const auto pages = filter_pages(*reader, ordinals);

    iter->prefetch_bloom_filters(ordinals);
    EXPECT_TRUE(stream->of('r').empty());
    const auto warms = stream->of('w');
    ASSERT_FALSE(warms.empty());
    // Fewer requests than pages: the pages of a run are asked for together.
    EXPECT_LT(warms.size(), pages.size());
    // The requests do not overlap, and cover exactly the pages to read.
    std::set<int64_t> covered;
    for (size_t i = 0; i < warms.size(); i++) {
        if (i > 0) {
            EXPECT_GE(warms[i].offset, warms[i - 1].offset + warms[i - 1].length);
        }
    }
    std::set<int32_t> all;
    for (int32_t i = 0; i < kPrefetchFilters; i++) all.insert(i);
    for (int64_t page : filter_pages(*reader, all)) {
        for (const auto& w : warms) {
            if (page >= w.offset && page < w.offset + w.length) covered.insert(page);
        }
    }
    EXPECT_EQ(pages, covered);
    EXPECT_EQ(static_cast<int64_t>(pages.size()), _stats.bloom_filter_index_prefetch_pages);
    EXPECT_EQ(static_cast<int64_t>(warms.size()), _stats.bloom_filter_index_prefetch_blocks);

    stream->events.clear();
    read_filters(iter.get(), ordinals);
    std::set<int64_t> read_pages;
    for (const auto& e : stream->of('r')) read_pages.insert(e.offset);
    EXPECT_EQ(pages, read_pages);
}

// The filters of a single page gain nothing from a request ahead of their read, which fetches the page at once.
TEST_F(BloomFilterIndexReaderWriterTest, prefetch_skips_a_single_filter_page) {
    std::unique_ptr<RecordingBloomFilterInputStream> stream;
    std::unique_ptr<BloomFilterIndexReader> reader;
    std::unique_ptr<BloomFilterIndexIterator> iter;
    open_prefetch_index("prefetch_single", true, &stream, &reader, &iter);

    const std::set<int32_t> ordinals{5};
    ASSERT_EQ(1, filter_pages(*reader, ordinals).size());
    iter->prefetch_bloom_filters(ordinals);
    EXPECT_TRUE(stream->events.empty());
}

// A file that cannot fill its cache in the background is asked once; the reads and the filters are unchanged.
TEST_F(BloomFilterIndexReaderWriterTest, prefetch_stops_when_the_file_cannot_fill_in_the_background) {
    std::unique_ptr<RecordingBloomFilterInputStream> stream;
    std::unique_ptr<BloomFilterIndexReader> reader;
    std::unique_ptr<BloomFilterIndexIterator> iter;
    open_prefetch_index("prefetch_unsupported", true, &stream, &reader, &iter);
    stream->warm_supported = false;

    // Pages far apart, so that a working file would get more than one request.
    const std::set<int32_t> ordinals{0, 30, kPrefetchFilters - 1};
    ASSERT_EQ(3, filter_pages(*reader, ordinals).size());
    iter->prefetch_bloom_filters(ordinals);
    EXPECT_EQ(1, stream->of('w').size());
    EXPECT_EQ(0, _stats.bloom_filter_index_prefetch_pages);
    EXPECT_EQ(0, _stats.bloom_filter_index_prefetch_blocks);
    read_filters(iter.get(), ordinals);
}

// At most _max_prefetch_pages pages are asked for ahead of the page being read: prefetch_bloom_filters() asks for the
// first ones, and each read asks for the pages that keep the window full. Every page is still asked for, once.
TEST_F(BloomFilterIndexReaderWriterTest, prefetch_keeps_a_bounded_window_ahead_of_the_reads) {
    std::unique_ptr<RecordingBloomFilterInputStream> stream;
    std::unique_ptr<BloomFilterIndexReader> reader;
    std::unique_ptr<BloomFilterIndexIterator> iter;
    open_prefetch_index("prefetch_window", true, &stream, &reader, &iter);
    iter->_max_prefetch_pages = 2;

    std::set<int32_t> ordinals;
    for (int32_t i = 0; i < kPrefetchFilters; i++) ordinals.insert(i);
    std::set<int32_t> all = ordinals;
    const auto pages = filter_pages(*reader, all);
    ASSERT_GT(pages.size(), 4);
    const std::vector<int64_t> page_list(pages.begin(), pages.end());

    // The pages asked for so far, by the requests recorded in |stream|.
    auto asked = [&]() {
        std::set<int64_t> result;
        for (const auto& w : stream->of('w')) {
            for (int64_t page : pages) {
                if (page >= w.offset && page < w.offset + w.length) result.insert(page);
            }
        }
        return result;
    };

    iter->prefetch_bloom_filters(ordinals);
    EXPECT_EQ(std::set<int64_t>(page_list.begin(), page_list.begin() + 2), asked());

    for (int32_t ordinal : ordinals) {
        std::unique_ptr<BloomFilter> bf;
        ASSERT_OK(iter->read_bloom_filter(ordinal, &bf));
        // The page being read and at most one page after it.
        const auto read_page = *filter_pages(*reader, {ordinal}).begin();
        const auto pos = std::find(page_list.begin(), page_list.end(), read_page) - page_list.begin();
        const auto window_end = std::min<size_t>(page_list.size(), pos + 2);
        EXPECT_EQ(std::set<int64_t>(page_list.begin(), page_list.begin() + window_end), asked()) << ordinal;
    }
    EXPECT_EQ(pages, asked());
    EXPECT_EQ(static_cast<int64_t>(pages.size()), _stats.bloom_filter_index_prefetch_pages);
}

} // namespace starrocks
