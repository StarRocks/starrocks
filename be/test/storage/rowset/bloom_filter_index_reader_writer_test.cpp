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

#include <cstdio>
#include <cstring>
#include <set>
#include <string>
#include <vector>

#include "base/hash/murmur_hash3.h"
#include "base/string/utf8.h"
#include "base/testutil/assert.h"
#include "common/bloom_filter.h"
#include "common/logging.h"
#include "fs/fs_memory.h"
#include "runtime/mem_tracker.h"
#include "storage/olap_common.h"
#include "storage/rowset/bloom_filter_index_reader.h"
#include "storage/rowset/bloom_filter_index_writer.h"
#include "storage/types.h"
#include "storage_primitive/key_coder.h"

namespace starrocks {

const std::string kTestDir = "/bloom_filter_index_reader_writer_test";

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

// Reference implementation mirroring the pre-optimization algorithm on main (whole-value case
// folding when case_sensitive=false, ordered set of distinct ngrams per page, then add_bytes()
// each distinct ngram). The hash-dedup writer must produce a byte-identical bloom filter per page.
static std::unique_ptr<BloomFilter> build_reference_ngram_bf(const std::vector<std::string>& rows,
                                                             const BloomFilterOptions& opts, bool has_null = false) {
    std::set<std::string> grams;
    for (const auto& row : rows) {
        Slice value(row);
        std::string lower_buf;
        if (!opts.case_sensitive) {
            if (validate_ascii_fast(value.get_data(), value.get_size())) {
                value.tolower(lower_buf);
            } else {
                utf8_tolower(value.get_data(), value.get_size(), lower_buf);
            }
            value = Slice(lower_buf.data(), lower_buf.size());
        }
        std::vector<size_t> index;
        size_t n = get_utf8_index(value, &index);
        for (size_t j = 0; j + opts.gram_num <= n; ++j) {
            size_t len = j + opts.gram_num < n ? index[j + opts.gram_num] - index[j] : value.get_size() - index[j];
            grams.emplace(value.get_data() + index[j], len);
        }
    }
    std::unique_ptr<BloomFilter> bf;
    CHECK(BloomFilter::create(BLOCK_BLOOM_FILTER, &bf).ok());
    CHECK(bf->init(grams.size(), opts.fpp, opts.strategy).ok());
    bf->set_has_null(has_null);
    for (const auto& g : grams) {
        bf->add_bytes(g.data(), g.size());
    }
    return bf;
}

static std::vector<std::vector<std::string>> make_ngram_test_pages() {
    std::vector<std::vector<std::string>> pages;
    // Page 0: plain ASCII with mixed case and heavy repetition.
    pages.push_back({"GET /index.php?id=1 union select 1,2,3", "GET /index.php?id=1 UNION SELECT 1,2,3", "/etc/passwd",
                     "<script>alert(1)</script>", "a", "", "ab", "abc", "abc"});
    // Page 1: multi-byte UTF-8 (2/3/4-byte chars, length-changing Turkish 'İ' and German 'ß', Cyrillic)
    // mixed with ASCII and rows shorter than gram_num.
    pages.push_back(
            {"用户登录失败", "deviceId=设备号123", "Ünïcödé ÀÉÎ Straße Aİ ПРИВЕТ", "emoji😀😁😂end", "中", "中文"});
    // Page 2: arbitrary binary bytes with embedded NUL, high bytes, and truncated UTF-8 tails.
    std::string bin1("\x00\x01\x02\x00\xff\xfe\x80\x81zz\x00", 11);
    std::string bin2("abc\xe4\xb8", 5);
    std::string bin3("\xf0\x9f\x98", 3);
    pages.push_back({bin1, bin2, bin3, std::string(64, '\0')});
    // Page 3: a long mixed-UTF-8 row followed by short rows in the same page.
    std::string long_row;
    for (int i = 0; i < 20000; ++i) {
        long_row.push_back(static_cast<char>('a' + (i * 7919) % 26));
        if (i % 97 == 0) {
            long_row += "汉字";
        }
    }
    pages.push_back({long_row, "xy", "Hello", "hello", "HELLO"});
    // Page 4: rows containing only short values (0 ngrams when gram_num >= 2).
    pages.push_back({"a", "b", "", "c"});
    // Page 5: trailing unflushed page finalized directly via finish().
    pages.push_back({"trailing_page_ASCII_123", "尾页UTF8测试Aİ"});
    return pages;
}

template <LogicalType FType>
static void check_ngram_writer_matches_reference(MemoryFileSystem* fs, size_t gram_num, bool case_sensitive) {
    BloomFilterOptions opts;
    opts.use_ngram = true;
    opts.gram_num = gram_num;
    opts.case_sensitive = case_sensitive;
    opts.fpp = 0.01;

    std::unique_ptr<BloomFilterIndexWriter> writer;
    ASSERT_OK(BloomFilterIndexWriter::create(opts, get_type_info(FType), &writer));

    auto pages = make_ngram_test_pages();
    for (size_t p = 0; p < pages.size(); ++p) {
        auto& rows = pages[p];
        std::vector<Slice> slices(rows.begin(), rows.end());
        // Split each page across two add_values() batches to exercise multi-batch page accumulation.
        size_t half = slices.size() / 2;
        writer->add_values(slices.data(), half);
        writer->add_values(slices.data() + half, slices.size() - half);
        if (p == 2) {
            writer->add_nulls(1);
        }
        // Leave the final page unflushed so finish() flushes pending hashes automatically.
        if (p + 1 < pages.size()) {
            ASSERT_OK(writer->flush());
        }
    }

    std::string fname = kTestDir + "/ngram_ref_" + std::to_string(static_cast<int>(FType)) + "_" +
                        std::to_string(gram_num) + "_" + std::to_string(case_sensitive);
    ColumnIndexMetaPB meta;
    {
        ASSIGN_OR_ABORT(auto wfile, fs->new_writable_file(fname));
        ASSERT_OK(writer->finish(wfile.get(), &meta));
        ASSERT_OK(wfile->close());
    }

    ASSIGN_OR_ABORT(auto rfile, fs->new_random_access_file(fname));
    OlapReaderStatistics stats;
    IndexReadOptions ropts;
    ropts.use_page_cache = false;
    ropts.stats = &stats;
    ropts.read_file = rfile.get();
    BloomFilterIndexReader reader;
    ASSIGN_OR_ABORT(auto loaded, reader.load(ropts, meta.bloom_filter_index()));
    ASSERT_TRUE(loaded);
    std::unique_ptr<BloomFilterIndexIterator> iter;
    ASSERT_OK(reader.new_iterator(ropts, &iter));

    for (size_t p = 0; p < pages.size(); ++p) {
        std::unique_ptr<BloomFilter> actual;
        ASSERT_OK(iter->read_bloom_filter(p, &actual));
        // Note: OriginalBloomFilterIndexWriterImpl carries _has_null across subsequent pages once set.
        auto expected = build_reference_ngram_bf(pages[p], opts, p >= 2);
        ASSERT_EQ(expected->size(), actual->size()) << "type=" << FType << " gram_num=" << gram_num
                                                    << " case_sensitive=" << case_sensitive << " page=" << p;
        ASSERT_EQ(0, memcmp(expected->data(), actual->data(), expected->size()))
                << "type=" << FType << " gram_num=" << gram_num << " case_sensitive=" << case_sensitive
                << " page=" << p;
    }
}

TEST_F(BloomFilterIndexReaderWriterTest, test_ngram_bloom_filter_matches_reference) {
    for (size_t gram_num = 1; gram_num <= 5; ++gram_num) {
        for (bool case_sensitive : {true, false}) {
            check_ngram_writer_matches_reference<TYPE_VARCHAR>(_fs.get(), gram_num, case_sensitive);
            check_ngram_writer_matches_reference<TYPE_CHAR>(_fs.get(), gram_num, case_sensitive);
        }
    }
}

// Verifies that NGRAMBF writer does not accumulate per-page distinct ngram strings in MemPool across
// pages, and releases oversized per-row scratch buffers (_index / _lower_buf) and hash-set capacity
// once subsequent pages are empty.
TEST_F(BloomFilterIndexReaderWriterTest, test_ngram_bloom_filter_scratch_memory_bounded_across_pages) {
    BloomFilterOptions opts;
    opts.use_ngram = true;
    opts.gram_num = 4;
    opts.case_sensitive = false;
    opts.fpp = 0.05;

    std::unique_ptr<BloomFilterIndexWriter> writer;
    ASSERT_OK(BloomFilterIndexWriter::create(opts, get_type_info(TYPE_VARCHAR), &writer));

    constexpr size_t kNormalPages = 32;
    for (size_t p = 0; p < kNormalPages; ++p) {
        std::vector<std::string> rows;
        rows.reserve(256);
        for (size_t r = 0; r < 256; ++r) {
            rows.push_back("page_" + std::to_string(p) + "_row_" + std::to_string(r) + "_payload_ABCD_1234");
        }
        std::vector<Slice> slices(rows.begin(), rows.end());
        writer->add_values(slices.data(), slices.size());
        ASSERT_OK(writer->flush());
    }

    // One page containing an oversized non-ASCII UTF-8 row (> 65,536 code points, and src_len * 2 >
    // 512 KiB temporary ICU buffer in _lower_buf) plus 256 distinct rows (> 127 hash capacity) to
    // exercise _index, _lower_buf, and _hashes growth and post-flush cap release.
    std::vector<std::string> huge_page_rows;
    huge_page_rows.reserve(257);
    std::string huge_utf8;
    huge_utf8.reserve(120000 * 3);
    for (int i = 0; i < 120000; ++i) {
        huge_utf8 += (i % 2 == 0) ? "漢" : "İ";
    }
    huge_page_rows.push_back(std::move(huge_utf8));
    for (size_t r = 0; r < 256; ++r) {
        huge_page_rows.push_back("huge_tail_row_" + std::to_string(r) + "_distinct_token");
    }
    std::vector<Slice> huge_page_slices(huge_page_rows.begin(), huge_page_rows.end());
    writer->add_values(huge_page_slices.data(), huge_page_slices.size());
    EXPECT_GT(writer->size(), 512 * 1024);
    ASSERT_OK(writer->flush());

    // Flushing an empty page must also release the reserved hash table from the previous page.
    writer->add_values(nullptr, 0);
    ASSERT_OK(writer->flush());

    const uint64_t writer_size_after_empty_page = writer->size();

    const std::string file_name = "bloom_filter_ngram_mem_bound";
    const std::string fname = kTestDir + "/" + file_name;
    ColumnIndexMetaPB meta;
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
        ASSERT_OK(writer->finish(wfile.get(), &meta));
        ASSERT_OK(wfile->close());
    }

    std::unique_ptr<RandomAccessFile> rfile;
    BloomFilterIndexReader* reader = nullptr;
    std::unique_ptr<BloomFilterIndexIterator> iter;
    get_bloom_filter_reader_iter(file_name, meta, &rfile, &reader, &iter);

    uint64_t persisted_bf_bytes = 0;
    const size_t total_pages = kNormalPages + 2;
    for (size_t p = 0; p < total_pages; ++p) {
        std::unique_ptr<BloomFilter> bf;
        ASSERT_OK(iter->read_bloom_filter(p, &bf));
        persisted_bf_bytes += bf->size();
    }
    delete reader;

    // With hash dedup and scratch capping, zero MemPool bytes accumulate across pages and oversized
    // scratch capacity is released, so writer->size() equals exact buffered BloomFilter bytes.
    EXPECT_EQ(persisted_bf_bytes, writer_size_after_empty_page);
}

// Exercises >= 8-byte ngram windows starting at unaligned byte offsets (1..7) for both ASCII and
// multi-byte UTF-8 so murmur_hash3_x64_64's 8-byte block loop is tested on unaligned addresses.
TEST_F(BloomFilterIndexReaderWriterTest, test_ngram_bloom_filter_unaligned_long_grams) {
    static constexpr char kPattern[] = "0123456789abcdefABCDEF_unaligned_payload";
    alignas(16) char aligned_buf[64] = {};
    for (size_t len : {1UL, 7UL, 8UL, 9UL, 15UL, 16UL, 23UL}) {
        std::memcpy(aligned_buf, kPattern, len);
        uint64_t expected = 0;
        murmur_hash3_x64_64(aligned_buf, static_cast<uint32_t>(len), BloomFilter::DEFAULT_SEED, &expected);
        for (size_t offset = 1; offset < 8; ++offset) {
            std::memset(aligned_buf, 0x5a, sizeof(aligned_buf));
            std::memcpy(aligned_buf + offset, kPattern, len);
            uint64_t actual = 0;
            murmur_hash3_x64_64(aligned_buf + offset, static_cast<uint32_t>(len), BloomFilter::DEFAULT_SEED, &actual);
            ASSERT_EQ(expected, actual) << "len=" << len << " offset=" << offset;
        }
    }

    for (size_t gram_num : {3UL, 8UL, 9UL}) {
        for (bool case_sensitive : {true, false}) {
            check_ngram_writer_matches_reference<TYPE_VARCHAR>(_fs.get(), gram_num, case_sensitive);
        }
    }
}

// Verifies collision safety when two distinct 9-grams on the same page share the same 64-bit
// MurmurHash3_x64_64 value under BloomFilter::DEFAULT_SEED ("000000220" and "As@]:ZC<l" both hash
// to 0xce6382b0efb07629), including right across a power-of-two bloom-filter sizing boundary.
TEST_F(BloomFilterIndexReaderWriterTest, test_ngram_bloom_filter_hash_collision_no_false_negative) {
    const std::string kCollideA = "000000220";
    const std::string kCollideB = "As@]:ZC<l";
    uint64_t h_a = 0;
    uint64_t h_b = 0;
    murmur_hash3_x64_64(kCollideA.data(), static_cast<uint32_t>(kCollideA.size()), BloomFilter::DEFAULT_SEED, &h_a);
    murmur_hash3_x64_64(kCollideB.data(), static_cast<uint32_t>(kCollideB.size()), BloomFilter::DEFAULT_SEED, &h_b);
    ASSERT_EQ(h_a, h_b);

    BloomFilterOptions opts;
    opts.use_ngram = true;
    opts.gram_num = 9;
    opts.case_sensitive = true;
    opts.fpp = 0.01;

    std::vector<std::string> rows = {kCollideA, kCollideB};
    for (int i = 0; i < 25; ++i) {
        char buf[16];
        std::snprintf(buf, sizeof(buf), "0001%05d", i);
        rows.emplace_back(buf, 9);
    }
    std::vector<Slice> slices(rows.begin(), rows.end());

    const std::string file_name = "bloom_filter_ngram_collision";
    const std::string fname = kTestDir + "/" + file_name;
    ColumnIndexMetaPB meta;
    {
        ASSIGN_OR_ABORT(auto wfile, _fs->new_writable_file(fname));
        std::unique_ptr<BloomFilterIndexWriter> writer;
        ASSERT_OK(BloomFilterIndexWriter::create(opts, get_type_info(TYPE_VARCHAR), &writer));
        writer->add_values(slices.data(), slices.size());
        ASSERT_OK(writer->flush());
        ASSERT_OK(writer->finish(wfile.get(), &meta));
        ASSERT_OK(wfile->close());
    }

    std::unique_ptr<RandomAccessFile> rfile;
    BloomFilterIndexReader* reader = nullptr;
    std::unique_ptr<BloomFilterIndexIterator> iter;
    get_bloom_filter_reader_iter(file_name, meta, &rfile, &reader, &iter);

    std::unique_ptr<BloomFilter> bf;
    ASSERT_OK(iter->read_bloom_filter(0, &bf));
    for (const auto& g : rows) {
        EXPECT_TRUE(bf->test_bytes(g.data(), static_cast<uint32_t>(g.size()))) << "false negative on " << g;
    }
    delete reader;
}

} // namespace starrocks
