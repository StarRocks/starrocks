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

#include "storage/rowset/page_io.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <new>
#include <set>
#include <string>
#include <string_view>

#include "base/compression/block_compression.h"
#include "base/string/faststring.h"
#include "base/testutil/assert.h"
#include "base/utility/defer_op.h"
#include "cache/datacache.h"
#include "cache/mem_cache/lrucache_engine.h"
#include "cache/mem_cache/page_cache.h"
#include "cache/scan/shared_buffered_input_stream.h"
#include "common/config_starlet_fwd.h"
#include "fs/bundle_file.h"
#include "fs/fs_memory.h"
#include "io/seekable_input_stream.h"
#include "runtime/current_thread.h"
#include "storage/rowset/binary_plain_page.h"
#include "storage/rowset/bitshuffle_page.h"

namespace starrocks {

namespace {

class FailingPageCodec final : public BlockCompressionCodec {
public:
    explicit FailingPageCodec(CompressionTypePB type, size_t output_size = 0)
            : BlockCompressionCodec(type), _output_size(output_size) {}

    Status compress(const Slice&, Slice* output, bool, size_t, faststring*, raw::RawString*,
                    const BlockCompressionOptions&) const override {
        if (_output_size > 0) {
            // Pooled codecs set the compressed length before copying into the page buffer.
            output->size = _output_size;
        }
        throw std::bad_alloc();
    }

    Status decompress(const Slice&, Slice*) const override { return Status::NotSupported("unused"); }
    size_t max_compressed_len(size_t len) const override { return len + 64; }

private:
    size_t _output_size;
};

} // namespace

TEST(PageIOCompressionTest, allocation_failure_clears_output_and_returns_error) {
    const std::string input(1024, 'x');
    for (auto type : {LZ4_FRAME, SNAPPY}) {
        FailingPageCodec codec(type, 42);
        faststring output(input.size());
        output.append("old", 3);
        auto st = PageIO::compress_page_body(&codec, 0.1, {Slice(input)}, &output);
        EXPECT_EQ(TStatusCode::MEM_ALLOC_FAILED, st.code());
        EXPECT_NE(std::string_view::npos, st.message().find("codec=" + CompressionTypePB_Name(type)));
        EXPECT_NE(std::string_view::npos, st.message().find("input_bytes=1024"));
        EXPECT_NE(std::string_view::npos, st.message().find("max_compressed_bytes=1088"));
        EXPECT_NE(std::string_view::npos, st.message().find("output_slice_bytes=42"));
        EXPECT_EQ(0, output.size());
        EXPECT_EQ(faststring::kInitialCapacity, output.capacity());
    }

    // When allocation fails before the codec publishes an output slice length, omit output_slice_bytes.
    FailingPageCodec pooled_resize_fail_codec(LZ4_FRAME, 0);
    faststring output(input.size());
    output.append("old", 3);
    auto st = PageIO::compress_page_body(&pooled_resize_fail_codec, 0.1, {Slice(input)}, &output);
    EXPECT_EQ(TStatusCode::MEM_ALLOC_FAILED, st.code());
    EXPECT_NE(std::string_view::npos, st.message().find("codec=LZ4_FRAME"));
    EXPECT_NE(std::string_view::npos, st.message().find("input_bytes=1024"));
    EXPECT_NE(std::string_view::npos, st.message().find("max_compressed_bytes=1088"));
    EXPECT_EQ(std::string_view::npos, st.message().find("output_slice_bytes="));
    EXPECT_EQ(0, output.size());
    EXPECT_EQ(faststring::kInitialCapacity, output.capacity());
}

TEST(PageIOCompressionTest, preserves_enclosing_memory_limit_handler) {
    FailingPageCodec codec(LZ4_FRAME);
    faststring output;
    output.append("old", 3);
    SCOPED_SET_CATCHED(true);
    EXPECT_THROW((void)PageIO::compress_page_body(&codec, 0.1, {Slice("input")}, &output), std::bad_alloc);
    EXPECT_EQ(0, output.size());
}

#if defined(USE_STAROS) && !defined(BUILD_FORMAT_LIB)
TEST(PageIODropLocalCacheDataTest, test_guard_conditions) {
    const bool old_clear_corrupted_cache_data = config::lake_clear_corrupted_cache_data;
    DeferOp restore([&] { config::lake_clear_corrupted_cache_data = old_clear_corrupted_cache_data; });

    config::lake_clear_corrupted_cache_data = false;
    EXPECT_TRUE(drop_local_cache_data("staros://1/cache.dat").is_not_supported());

    config::lake_clear_corrupted_cache_data = true;
    EXPECT_TRUE(drop_local_cache_data("cache.dat").is_not_supported());
}
#endif

class PageIOTest : public testing::Test {
public:
    void SetUp() override;
    void TearDown() override;

protected:
    OwnedSlice _build_data_page(const std::vector<int32_t>& values) const;
    void _compress_data_page(const Slice& slice, faststring* compressed_body);
    PageFooterPB _build_page_footer(uint64_t uncompressed_size);
    PageReadOptions _build_read_options(io::SeekableInputStream*, size_t offset, size_t size, bool use_page_cache);

    size_t _cache_size = 10 * 1024 * 1024;
    std::shared_ptr<StoragePageCache> _prev_page_cache;

    std::shared_ptr<LRUCacheEngine> _lru_cache;
    std::shared_ptr<StoragePageCache> _page_cache;

    std::shared_ptr<MemoryFileSystem> _fs;
    const BlockCompressionCodec* _codec = nullptr;
    OlapReaderStatistics _stats;
};

void PageIOTest::SetUp() {
    _prev_page_cache = DataCache::GetInstance()->page_cache_ptr();
    MemCacheOptions options{.mem_space_size = _cache_size};
    _lru_cache = std::make_shared<LRUCacheEngine>();
    ASSERT_OK(_lru_cache->init(options));
    _page_cache = std::make_shared<StoragePageCache>(_lru_cache.get());
    DataCache::GetInstance()->set_page_cache(_page_cache);

    _fs = std::make_shared<MemoryFileSystem>();
    ASSERT_OK(get_block_compression_codec(CompressionTypePB::LZ4, &_codec));
}

void PageIOTest::TearDown() {
    DataCache::GetInstance()->set_page_cache(_prev_page_cache);
}

OwnedSlice PageIOTest::_build_data_page(const std::vector<int32_t>& values) const {
    PageBuilderOptions options;
    options.data_page_size = 256 * 1024;
    PageBuilderOptions build_opts;
    BitshufflePageBuilder<TYPE_INT> builder(build_opts);
    builder.add((const uint8_t*)values.data(), 3);
    return builder.finish()->build();
}

void PageIOTest::_compress_data_page(const Slice& slice, faststring* compressed_body) {
    std::vector<Slice> src_slices{slice};
    ASSERT_OK(PageIO::compress_page_body(_codec, 0, src_slices, compressed_body));
    uint64_t uncompressed_size = slice.size;
    uint64_t compressed_size = compressed_body->size();
    ASSERT_LT(compressed_size, uncompressed_size);
}

PageFooterPB PageIOTest::_build_page_footer(uint64_t uncompressed_size) {
    PageFooterPB footer;
    footer.set_type(DATA_PAGE);
    auto* data_page_footer = footer.mutable_data_page_footer();
    data_page_footer->set_nullmap_size(0);
    footer.set_uncompressed_size(uncompressed_size);

    return footer;
}

PageReadOptions PageIOTest::_build_read_options(io::SeekableInputStream* file, size_t offset, size_t size,
                                                bool use_page_cache) {
    PageReadOptions read_opts;
    read_opts.page_pointer.offset = offset;
    read_opts.page_pointer.size = size;
    read_opts.codec = _codec;
    read_opts.stats = &_stats;
    read_opts.encoding_type = EncodingTypePB::BIT_SHUFFLE;
    read_opts.use_page_cache = use_page_cache;
    read_opts.read_file = file;

    return read_opts;
}

TEST_F(PageIOTest, test_use_no_cache_compress) {
    std::vector<int32_t> values{1, 2, 3};
    OwnedSlice page = _build_data_page(values);
    size_t uncompressed_size = page.slice().size;

    // compress
    faststring compressed_body;
    _compress_data_page(page.slice(), &compressed_body);

    // page footer
    PageFooterPB footer = _build_page_footer(uncompressed_size);

    // write
    WritableFileOptions write_opts;
    write_opts.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE;
    ASSIGN_OR_ASSERT_FAIL(auto write_file, _fs->new_writable_file(write_opts, "/test_use_no_cache_compress"));

    PagePointer result;
    std::vector<Slice> compressed_page{compressed_body};
    ASSERT_OK(PageIO::write_page(write_file.get(), compressed_page, footer, &result));
    ASSERT_OK(write_file->close());
    uint64_t file_size = write_file->size();

    // read
    ASSIGN_OR_ASSERT_FAIL(auto read_file, _fs->new_random_access_file("/test_use_no_cache_compress"));

    PageReadOptions read_opts = _build_read_options(read_file.get(), 0, file_size, false);

    PageHandle handle;
    Slice body;
    PageFooterPB read_footer;
    ASSERT_OK(PageIO::read_and_decompress_page(read_opts, &handle, &body, &read_footer));
    ASSERT_EQ(_stats.uncompressed_bytes_read, uncompressed_size + footer.ByteSizeLong() + 4);

    // check
    BitShufflePageDecoder<TYPE_INT> decoder(body);
    ASSERT_OK(decoder.init());

    size_t size = 10;
    Int32Column col;
    ASSERT_OK(decoder.next_batch(&size, &col));
    ASSERT_EQ(col.debug_string(), "[1, 2, 3]");
}

TEST_F(PageIOTest, test_use_no_cache_uncompress) {
    std::vector<int32_t> values{1, 2, 3};
    OwnedSlice page = _build_data_page(values);
    size_t uncompressed_size = page.slice().size;

    // page footer
    PageFooterPB footer = _build_page_footer(uncompressed_size);

    // write
    WritableFileOptions write_opts;
    write_opts.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE;
    ASSIGN_OR_ASSERT_FAIL(auto write_file, _fs->new_writable_file(write_opts, "/test_use_no_cache"));

    PagePointer result;
    std::vector<Slice> compressed_page{page.slice()};
    ASSERT_OK(PageIO::write_page(write_file.get(), compressed_page, footer, &result));
    ASSERT_OK(write_file->close());
    uint64_t file_size = write_file->size();

    // read
    ASSIGN_OR_ASSERT_FAIL(auto read_file, _fs->new_random_access_file("/test_use_no_cache"));

    PageReadOptions read_opts = _build_read_options(read_file.get(), 0, file_size, false);

    PageHandle handle;
    Slice body;
    PageFooterPB read_footer;
    ASSERT_OK(PageIO::read_and_decompress_page(read_opts, &handle, &body, &read_footer));
    ASSERT_EQ(_stats.uncompressed_bytes_read, uncompressed_size + footer.ByteSizeLong() + 4);

    // check
    BitShufflePageDecoder<TYPE_INT> decoder(body);
    ASSERT_OK(decoder.init());

    size_t size = 10;
    Int32Column col;
    ASSERT_OK(decoder.next_batch(&size, &col));
    ASSERT_EQ(col.debug_string(), "[1, 2, 3]");
}

TEST_F(PageIOTest, test_use_cache_hit) {
    std::vector<int32_t> values{1, 2, 3};
    OwnedSlice page = _build_data_page(values);
    size_t uncompressed_size = page.slice().size;

    // compress
    faststring compressed_body;
    _compress_data_page(page.slice(), &compressed_body);

    // page footer
    PageFooterPB footer = _build_page_footer(uncompressed_size);

    // write
    WritableFileOptions write_opts;
    write_opts.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE;
    ASSIGN_OR_ASSERT_FAIL(auto write_file, _fs->new_writable_file(write_opts, "/test_use_cache_hit"));

    PagePointer result;
    std::vector<Slice> compressed_page{compressed_body};
    ASSERT_OK(PageIO::write_page(write_file.get(), compressed_page, footer, &result));
    ASSERT_OK(write_file->close());
    uint64_t file_size = write_file->size();

    // read
    ASSIGN_OR_ASSERT_FAIL(auto read_file, _fs->new_random_access_file("/test_use_cache_hit"));
    PageReadOptions read_opts = _build_read_options(read_file.get(), 0, file_size, true);

    {
        PageHandle handle;
        Slice body;
        PageFooterPB read_footer;
        ASSERT_OK(PageIO::read_and_decompress_page(read_opts, &handle, &body, &read_footer));
        ASSERT_EQ(_stats.uncompressed_bytes_read, uncompressed_size + footer.ByteSizeLong() + 4);
        ASSERT_EQ(_stats.cached_pages_num, 0);
        ASSERT_GT(_stats.page_decode_ns, 0);
    }
    const auto decode_ns = _stats.page_decode_ns;

    {
        PageHandle handle;
        Slice body;
        PageFooterPB read_footer;
        ASSERT_OK(PageIO::read_and_decompress_page(read_opts, &handle, &body, &read_footer));
        ASSERT_EQ(_stats.uncompressed_bytes_read, uncompressed_size + footer.ByteSizeLong() + 4);
        ASSERT_EQ(_stats.cached_pages_num, 1);
        // The cached page is already decoded.
        ASSERT_EQ(_stats.page_decode_ns, decode_ns);

        // check
        BitShufflePageDecoder<TYPE_INT> decoder(body);
        ASSERT_OK(decoder.init());

        size_t size = 10;
        Int32Column col;
        ASSERT_OK(decoder.next_batch(&size, &col));
        ASSERT_EQ(col.debug_string(), "[1, 2, 3]");
    }
}

// When use_page_cache = false, PageIO should not insert the page into StoragePageCache.
// Otherwise a later read with use_page_cache = true may hit a stale page from cache.
TEST_F(PageIOTest, test_no_cache_not_insert_into_cache) {
    std::vector<int32_t> values{1, 2, 3};
    OwnedSlice page = _build_data_page(values);
    size_t uncompressed_size = page.slice().size;

    // write an uncompressed page
    WritableFileOptions write_opts;
    write_opts.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE;
    ASSIGN_OR_ASSERT_FAIL(auto write_file, _fs->new_writable_file(write_opts, "/test_no_cache_not_insert_into_cache"));

    PageFooterPB footer = _build_page_footer(uncompressed_size);
    PagePointer result;
    std::vector<Slice> page_body{page.slice()};
    ASSERT_OK(PageIO::write_page(write_file.get(), page_body, footer, &result));
    ASSERT_OK(write_file->close());
    uint64_t file_size = write_file->size();

    // first read with use_page_cache = false, this must NOT insert into cache
    ASSIGN_OR_ASSERT_FAIL(auto read_file, _fs->new_random_access_file("/test_no_cache_not_insert_into_cache"));
    PageReadOptions read_opts_no_cache = _build_read_options(read_file.get(), 0, file_size, false);
    {
        PageHandle handle;
        Slice body;
        PageFooterPB read_footer;
        ASSERT_OK(PageIO::read_and_decompress_page(read_opts_no_cache, &handle, &body, &read_footer));
    }

    // second read with use_page_cache = true.
    // If the first read had incorrectly inserted the page into cache, this read would hit cache
    // and increase cached_pages_num to 1. With the correct behavior, cached_pages_num should remain 0.
    PageReadOptions read_opts_use_cache = _build_read_options(read_file.get(), 0, file_size, true);
    {
        PageHandle handle;
        Slice body;
        PageFooterPB read_footer;
        ASSERT_OK(PageIO::read_and_decompress_page(read_opts_use_cache, &handle, &body, &read_footer));
        ASSERT_EQ(_stats.cached_pages_num, 0);
    }
}

TEST_F(PageIOTest, test_corrupted_cache) {
    // open file
    WritableFileOptions write_opts;
    write_opts.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE;
    ASSIGN_OR_ASSERT_FAIL(auto write_file, _fs->new_writable_file(write_opts, "/test_corrupt"));

    // corrupt file with no footer
    std::vector<int32_t> values{1, 2, 3};
    OwnedSlice page = _build_data_page(values);
    ASSERT_OK(write_file->append(page.slice()));
    ASSERT_OK(write_file->close());
    uint64_t file_size = write_file->size();

    // read
    ASSIGN_OR_ASSERT_FAIL(auto read_file, _fs->new_random_access_file("/test_corrupt"));
    PageReadOptions read_opts = _build_read_options(read_file.get(), 0, file_size, false);
    PageHandle handle;
    Slice body;
    PageFooterPB read_footer;
    Status s = PageIO::read_and_decompress_page(read_opts, &handle, &body, &read_footer);
    ASSERT_TRUE(s.is_corruption());
}

// Two slices of the same bundled data file must not collide in the page cache.
//
// Pre-fix, the page cache key was (filename, page_pointer.offset). page_pointer.offset is
// stream-relative for BundleSeekableInputStream, so two slices at different bundle offsets
// produced identical keys at equal intra-slice positions. A cross-boundary UPSERT that
// packs multiple child tablets' writes into one physical file (and a subsequent MERGE that
// collects those slices into one tablet) therefore made slice B return slice A's cached
// bytes — silently duplicating slice A and erasing slice B from query results.
//
// Fix: mix in the stream's bundle_file_offset so the key names the page's unique absolute
// position in the physical file. This test writes two distinct pages back-to-back into one
// file, exposes them via BundleSeekableInputStream wrappers at offsets 0 and page_a_size,
// and confirms a cache warm on slice A does not bleed into slice B.
TEST_F(PageIOTest, test_bundle_slices_do_not_collide_in_page_cache) {
    WritableFileOptions write_opts;
    write_opts.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE;
    ASSIGN_OR_ASSERT_FAIL(auto write_file, _fs->new_writable_file(write_opts, "/test_bundle_slices"));

    PagePointer result_a;
    std::vector<int32_t> values_a{1, 2, 3};
    OwnedSlice page_a = _build_data_page(values_a);
    PageFooterPB footer_a = _build_page_footer(page_a.slice().size);
    std::vector<Slice> page_a_body{page_a.slice()};
    ASSERT_OK(PageIO::write_page(write_file.get(), page_a_body, footer_a, &result_a));
    uint64_t slice_a_size = write_file->size();

    PagePointer result_b;
    std::vector<int32_t> values_b{10, 20, 30};
    OwnedSlice page_b = _build_data_page(values_b);
    PageFooterPB footer_b = _build_page_footer(page_b.slice().size);
    std::vector<Slice> page_b_body{page_b.slice()};
    ASSERT_OK(PageIO::write_page(write_file.get(), page_b_body, footer_b, &result_b));
    ASSERT_OK(write_file->close());
    const uint64_t slice_b_size = write_file->size() - slice_a_size;
    ASSERT_GT(slice_a_size, 0u);
    ASSERT_GT(slice_b_size, 0u);

    ASSIGN_OR_ASSERT_FAIL(auto raw_a, _fs->new_random_access_file("/test_bundle_slices"));
    ASSIGN_OR_ASSERT_FAIL(auto raw_b, _fs->new_random_access_file("/test_bundle_slices"));
    auto slice_a = std::make_shared<BundleSeekableInputStream>(raw_a->stream(), /*offset=*/0, slice_a_size);
    auto slice_b = std::make_shared<BundleSeekableInputStream>(raw_b->stream(),
                                                               /*offset=*/slice_a_size, slice_b_size);
    ASSERT_OK(slice_a->init());
    ASSERT_OK(slice_b->init());

    // Sanity: the two slices must produce different page-cache keys for the same stream-relative
    // offset; otherwise the fix being tested is not even exercised.
    ASSERT_NE(slice_a->page_cache_key(0), slice_b->page_cache_key(0));

    // Warm the cache with slice A's page at stream-relative offset 0.
    PageReadOptions read_opts_a = _build_read_options(slice_a.get(), 0, slice_a_size, true);
    {
        PageHandle handle;
        Slice body;
        PageFooterPB read_footer;
        ASSERT_OK(PageIO::read_and_decompress_page(read_opts_a, &handle, &body, &read_footer));
    }
    {
        // second read is a cache hit on slice A
        PageHandle handle;
        Slice body;
        PageFooterPB read_footer;
        ASSERT_OK(PageIO::read_and_decompress_page(read_opts_a, &handle, &body, &read_footer));
        ASSERT_EQ(_stats.cached_pages_num, 1);
    }

    // Now read slice B at stream-relative offset 0. The stream's bundle_file_offset is
    // slice_a_size, so the key must differ from slice A's — otherwise this lookup hits slice
    // A's cached bytes and decodes `{1,2,3}` instead of `{10,20,30}`.
    PageReadOptions read_opts_b = _build_read_options(slice_b.get(), 0, slice_b_size, true);
    const auto cached_before = _stats.cached_pages_num;
    {
        PageHandle handle;
        Slice body;
        PageFooterPB read_footer;
        ASSERT_OK(PageIO::read_and_decompress_page(read_opts_b, &handle, &body, &read_footer));

        // This must be a cache miss: the cache key included slice B's bundle offset.
        ASSERT_EQ(_stats.cached_pages_num, cached_before);

        // And the decoded bytes must be slice B's content, not slice A's.
        BitShufflePageDecoder<TYPE_INT> decoder(body);
        ASSERT_OK(decoder.init());
        size_t size = 10;
        Int32Column col;
        ASSERT_OK(decoder.next_batch(&size, &col));
        ASSERT_EQ(col.debug_string(), "[10, 20, 30]");
    }
}

// Production wraps a BundleSeekableInputStream inside a RandomAccessFile carrying the physical
// path, so the slice base offset is held by an inner stream the outer wrapper does not consult
// when producing a key. RandomAccessFile must therefore carry the bundle offset itself and fold
// it into page_cache_key — otherwise two slices of the same physical file produce identical
// (path, stream_offset) keys at the same intra-slice offset and collide in the page cache.
TEST_F(PageIOTest, test_random_access_file_carries_bundle_offset_into_cache_key) {
    WritableFileOptions write_opts;
    write_opts.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE;
    ASSIGN_OR_ASSERT_FAIL(auto wf, _fs->new_writable_file(write_opts, "/bundle_via_rfile"));
    const std::string payload_a(1024, 'A');
    const std::string payload_b(2048, 'B');
    ASSERT_OK(wf->append(payload_a));
    ASSERT_OK(wf->append(payload_b));
    ASSERT_OK(wf->close());

    ASSIGN_OR_ASSERT_FAIL(auto raw_a, _fs->new_random_access_file("/bundle_via_rfile"));
    ASSIGN_OR_ASSERT_FAIL(auto raw_b, _fs->new_random_access_file("/bundle_via_rfile"));
    auto bundle_a = std::make_shared<BundleSeekableInputStream>(raw_a->stream(), /*offset=*/0, payload_a.size());
    auto bundle_b = std::make_shared<BundleSeekableInputStream>(raw_b->stream(),
                                                                /*offset=*/payload_a.size(), payload_b.size());

    RandomAccessFile rf_a(std::move(bundle_a), "/bundle_via_rfile", /*is_cache_hit=*/false, /*bundle_offset=*/0);
    RandomAccessFile rf_b(std::move(bundle_b), "/bundle_via_rfile", /*is_cache_hit=*/false,
                          /*bundle_offset=*/static_cast<int64_t>(payload_a.size()));

    ASSERT_EQ(rf_a.filename(), rf_b.filename());
    ASSERT_NE(rf_a.page_cache_key(0), rf_b.page_cache_key(0));
}

// A coalesced lake scan reads through a SharedBufferedInputStream laid over the RandomAccessFile of
// a bundled slice, while a primary key publish reads the same pages through the RandomAccessFile
// itself. Both must name a page by its absolute position in the physical file: otherwise a page of
// slice B cached by the scan is returned for the page at the same offset of slice A, which starts
// at offset 0 of the file.
TEST_F(PageIOTest, test_shared_buffered_stream_keys_bundle_slices_like_random_access_file) {
    WritableFileOptions write_opts;
    write_opts.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE;
    ASSIGN_OR_ASSERT_FAIL(auto wf, _fs->new_writable_file(write_opts, "/bundle_via_shared_buffer"));
    const std::string payload_a(1024, 'A');
    const std::string payload_b(2048, 'B');
    ASSERT_OK(wf->append(payload_a));
    ASSERT_OK(wf->append(payload_b));
    ASSERT_OK(wf->close());

    auto open_slice = [&](int64_t offset, int64_t size) -> std::unique_ptr<RandomAccessFile> {
        auto raw = _fs->new_random_access_file("/bundle_via_shared_buffer");
        EXPECT_TRUE(raw.ok());
        auto bundle = std::make_shared<BundleSeekableInputStream>((*raw)->stream(), offset, size);
        EXPECT_OK(bundle->init());
        return std::make_unique<RandomAccessFile>(std::move(bundle), "/bundle_via_shared_buffer",
                                                  /*is_cache_hit=*/false, offset);
    };
    auto rf_a = open_slice(0, payload_a.size());
    auto rf_b = open_slice(payload_a.size(), payload_b.size());
    SharedBufferedInputStream coalesced_a(rf_a->stream(), "/bundle_via_shared_buffer", payload_a.size());
    SharedBufferedInputStream coalesced_b(rf_b->stream(), "/bundle_via_shared_buffer", payload_b.size());

    for (int64_t offset : {int64_t{0}, int64_t{512}}) {
        EXPECT_EQ(rf_a->page_cache_key(offset), coalesced_a.page_cache_key(offset));
        EXPECT_EQ(rf_b->page_cache_key(offset), coalesced_b.page_cache_key(offset));
        EXPECT_NE(rf_a->page_cache_key(offset), coalesced_b.page_cache_key(offset));
    }
}

// Two distinct physical files must produce different page-cache keys at the same offset,
// even though most concrete SeekableInputStream subclasses (S3InputStream, MemoryFileInputStream,
// HdfsInputStream, ...) leave the inherited _filename member empty and only override the virtual
// filename(). A naive default that reads _filename would collapse every file's keys to
// (empty, offset) and let production page-cache lookups for file A return file B's bytes.
TEST_F(PageIOTest, test_distinct_files_do_not_collide_in_page_cache) {
    std::vector<int32_t> values_a{1, 2, 3};
    std::vector<int32_t> values_b{10, 20, 30};
    OwnedSlice page_a = _build_data_page(values_a);
    OwnedSlice page_b = _build_data_page(values_b);
    PageFooterPB footer_a = _build_page_footer(page_a.slice().size);
    PageFooterPB footer_b = _build_page_footer(page_b.slice().size);

    WritableFileOptions write_opts;
    write_opts.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE;
    ASSIGN_OR_ASSERT_FAIL(auto write_a, _fs->new_writable_file(write_opts, "/distinct_files_A"));
    PagePointer result_a;
    std::vector<Slice> page_a_body{page_a.slice()};
    ASSERT_OK(PageIO::write_page(write_a.get(), page_a_body, footer_a, &result_a));
    ASSERT_OK(write_a->close());
    uint64_t file_a_size = write_a->size();

    ASSIGN_OR_ASSERT_FAIL(auto write_b, _fs->new_writable_file(write_opts, "/distinct_files_B"));
    PagePointer result_b;
    std::vector<Slice> page_b_body{page_b.slice()};
    ASSERT_OK(PageIO::write_page(write_b.get(), page_b_body, footer_b, &result_b));
    ASSERT_OK(write_b->close());
    uint64_t file_b_size = write_b->size();

    ASSIGN_OR_ASSERT_FAIL(auto read_a, _fs->new_random_access_file("/distinct_files_A"));
    ASSIGN_OR_ASSERT_FAIL(auto read_b, _fs->new_random_access_file("/distinct_files_B"));

    // Pre-condition: the wrappers report distinct names. If they didn't, the test below could
    // trivially pass for a different reason.
    ASSERT_NE(read_a->filename(), read_b->filename());

    // The keys must differ at the same stream-relative offset 0; otherwise file B's lookup at
    // offset 0 would hit file A's cached bytes in production. page_cache_key must dispatch
    // through the virtual filename() so it picks up RandomAccessFile's _name rather than the
    // empty _filename member buried on the underlying stream.
    ASSERT_NE(read_a->page_cache_key(0), read_b->page_cache_key(0));

    // End-to-end: warm the cache from file A, then read file B at the same offset and confirm
    // we decode B's bytes (not A's).
    PageReadOptions read_opts_a = _build_read_options(read_a.get(), 0, file_a_size, true);
    {
        PageHandle handle;
        Slice body;
        PageFooterPB read_footer;
        ASSERT_OK(PageIO::read_and_decompress_page(read_opts_a, &handle, &body, &read_footer));
    }
    {
        PageHandle handle;
        Slice body;
        PageFooterPB read_footer;
        ASSERT_OK(PageIO::read_and_decompress_page(read_opts_a, &handle, &body, &read_footer));
        ASSERT_EQ(_stats.cached_pages_num, 1);
    }

    PageReadOptions read_opts_b = _build_read_options(read_b.get(), 0, file_b_size, true);
    const auto cached_before = _stats.cached_pages_num;
    {
        PageHandle handle;
        Slice body;
        PageFooterPB read_footer;
        ASSERT_OK(PageIO::read_and_decompress_page(read_opts_b, &handle, &body, &read_footer));
        ASSERT_EQ(_stats.cached_pages_num, cached_before);

        BitShufflePageDecoder<TYPE_INT> decoder(body);
        ASSERT_OK(decoder.init());
        size_t size = 10;
        Int32Column col;
        ASSERT_OK(decoder.next_batch(&size, &col));
        ASSERT_EQ(col.debug_string(), "[10, 20, 30]");
    }
}

// Regression for StarRocksTest#11468 RC#1: the lake ADD INDEX (IDG) read path
// must hand the page cache the .idx file's NAMED identity (the RandomAccessFile
// wrapper), not its inner SeekableInputStream. On shared-data the inner stream
// (StarletInputStream) leaves filename() empty, so page_cache_key() collapses to
// ("", offset); the global StoragePageCache then returns a CRC-valid page from an
// unrelated .idx file/column -> "Failed to decode value at position 0" or wrong
// rows. column_reader.cpp previously passed idx_file->stream().get(); the fix
// passes idx_file.get(). Here a base io::SeekableInputStreamWrapper plays the
// nameless inner stream: it reproduces the collision, while the named wrapper
// avoids it. (test_distinct_files_do_not_collide_in_page_cache covers the named
// side; this adds the nameless-inner-stream half that the fix actually removes.)
TEST_F(PageIOTest, test_idg_read_file_must_use_named_wrapper) {
    WritableFileOptions write_opts;
    write_opts.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE;

    // Two distinct .idx-like files, each one uncompressed page at offset 0.
    // _build_data_page encodes exactly 3 values, so use 3 distinct values per
    // file (equal encoded size keeps the two pages the same length).
    OwnedSlice page_a = _build_data_page({11, 12, 13});
    OwnedSlice page_b = _build_data_page({21, 22, 23});
    PageFooterPB footer_a = _build_page_footer(page_a.slice().size);
    PageFooterPB footer_b = _build_page_footer(page_b.slice().size);

    ASSIGN_OR_ASSERT_FAIL(auto write_a, _fs->new_writable_file(write_opts, "/idg_a.idx"));
    PagePointer pp_a;
    std::vector<Slice> body_a{page_a.slice()};
    ASSERT_OK(PageIO::write_page(write_a.get(), body_a, footer_a, &pp_a));
    ASSERT_OK(write_a->close());
    uint64_t size_a = write_a->size();

    ASSIGN_OR_ASSERT_FAIL(auto write_b, _fs->new_writable_file(write_opts, "/idg_b.idx"));
    PagePointer pp_b;
    std::vector<Slice> body_b{page_b.slice()};
    ASSERT_OK(PageIO::write_page(write_b.get(), body_b, footer_b, &pp_b));
    ASSERT_OK(write_b->close());
    uint64_t size_b = write_b->size();

    ASSIGN_OR_ASSERT_FAIL(auto file_a, _fs->new_random_access_file("/idg_a.idx"));
    ASSIGN_OR_ASSERT_FAIL(auto file_b, _fs->new_random_access_file("/idg_b.idx"));

    // Simulate the lake StarletInputStream: a base io::SeekableInputStreamWrapper
    // forwards reads to the real inner stream but carries no name, so
    // page_cache_key() falls back to ("", offset).
    io::SeekableInputStreamWrapper nameless_a(file_a->stream().get(), kDontTakeOwnership);
    io::SeekableInputStreamWrapper nameless_b(file_b->stream().get(), kDontTakeOwnership);

    // Bug precondition (nameless inner streams collide) vs fix invariant
    // (named wrappers stay distinct).
    ASSERT_EQ(nameless_a.page_cache_key(0), nameless_b.page_cache_key(0));
    ASSERT_NE(file_a->page_cache_key(0), file_b->page_cache_key(0));

    auto decode_values = [](const Slice& body) -> std::string {
        BitShufflePageDecoder<TYPE_INT> decoder(body);
        Status st = decoder.init();
        EXPECT_TRUE(st.ok()) << st.to_string();
        size_t n = 16;
        Int32Column col;
        st = decoder.next_batch(&n, &col);
        EXPECT_TRUE(st.ok()) << st.to_string();
        return col.debug_string();
    };

    // Buggy choice (inner nameless stream): warm the cache from file B, then read
    // file A at offset 0 -> collides on ("", 0) and returns file B's page.
    {
        PageReadOptions ro = _build_read_options(&nameless_b, 0, size_b, true);
        PageHandle handle;
        Slice body;
        PageFooterPB read_footer;
        ASSERT_OK(PageIO::read_and_decompress_page(ro, &handle, &body, &read_footer));
        ASSERT_EQ(decode_values(body), "[21, 22, 23]");
    }
    {
        PageReadOptions ro = _build_read_options(&nameless_a, 0, size_a, true);
        PageHandle handle;
        Slice body;
        PageFooterPB read_footer;
        ASSERT_OK(PageIO::read_and_decompress_page(ro, &handle, &body, &read_footer));
        // Collision: reading file A returns file B's cached page.
        ASSERT_EQ(decode_values(body), "[21, 22, 23]");
    }

    // Fixed choice (named wrapper): distinct keys, so each file reads its own page
    // even though the cache is warm with the ("", 0) collision entry.
    {
        PageReadOptions ro = _build_read_options(file_a.get(), 0, size_a, true);
        PageHandle handle;
        Slice body;
        PageFooterPB read_footer;
        ASSERT_OK(PageIO::read_and_decompress_page(ro, &handle, &body, &read_footer));
        ASSERT_EQ(decode_values(body), "[11, 12, 13]");
    }
    {
        PageReadOptions ro = _build_read_options(file_b.get(), 0, size_b, true);
        PageHandle handle;
        Slice body;
        PageFooterPB read_footer;
        ASSERT_OK(PageIO::read_and_decompress_page(ro, &handle, &body, &read_footer));
        ASSERT_EQ(decode_values(body), "[21, 22, 23]");
    }
}

// Models how the fslib cache stream accounts a read: the file is split into fixed-size blocks; a
// block that is cached adds the requested bytes to bytes_read_local_disk, a block that is not
// adds the whole block to bytes_read_remote and is cached from then on.
class BlockCacheAccountingStream final : public io::SeekableInputStreamWrapper {
public:
    BlockCacheAccountingStream(io::SeekableInputStream* impl, int64_t block_size, std::set<int64_t> cached_blocks)
            : io::SeekableInputStreamWrapper(impl, kDontTakeOwnership),
              _block_size(block_size),
              _cached_blocks(std::move(cached_blocks)) {}

    Status read_at_fully(int64_t offset, void* out, int64_t count) override {
        RETURN_IF_ERROR(io::SeekableInputStreamWrapper::read_at_fully(offset, out, count));
        for (int64_t pos = offset; pos < offset + count;) {
            const int64_t block = pos / _block_size;
            const int64_t block_end = (block + 1) * _block_size;
            const int64_t len = std::min(block_end, offset + count) - pos;
            if (_cached_blocks.count(block) > 0) {
                _stats.bytes_read_local_disk += len;
            } else {
                _stats.bytes_read_remote += _block_size;
                _cached_blocks.insert(block);
            }
            pos += len;
        }
        // Remote bytes an async prefetch adds from another thread while this read is in flight.
        _stats.bytes_read_remote += _remote_noise_per_read;
        return Status::OK();
    }

    io::IoStatsSnapshot get_io_stats_snapshot() const override { return _stats; }

    void set_remote_noise_per_read(int64_t bytes) { _remote_noise_per_read = bytes; }

private:
    const int64_t _block_size;
    std::set<int64_t> _cached_blocks;
    int64_t _remote_noise_per_read = 0;
    io::IoStatsSnapshot _stats;
};

TEST_F(PageIOTest, test_pages_from_local_disk_follows_each_read) {
    OwnedSlice page = _build_data_page({1, 2, 3});
    PageFooterPB footer = _build_page_footer(page.slice().size);
    WritableFileOptions write_opts;
    write_opts.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE;
    ASSIGN_OR_ASSERT_FAIL(auto write_file, _fs->new_writable_file(write_opts, "/test_pages_from_local_disk"));
    PagePointer pp;
    std::vector<Slice> body_slices{page.slice()};
    ASSERT_OK(PageIO::write_page(write_file.get(), body_slices, footer, &pp));
    ASSERT_OK(write_file->close());
    const int64_t page_size = write_file->size();
    ASSIGN_OR_ASSERT_FAIL(auto read_file, _fs->new_random_access_file("/test_pages_from_local_disk"));

    // A block size that makes the page span blocks 0 and 1.
    const int64_t block_size = page_size / 2 + 1;
    ASSERT_GT(page_size, block_size);

    auto read_page = [&](io::SeekableInputStream* file) {
        _stats = OlapReaderStatistics();
        PageReadOptions ro = _build_read_options(file, 0, page_size, false);
        PageHandle handle;
        Slice body;
        PageFooterPB read_footer;
        ASSERT_OK(PageIO::read_and_decompress_page(ro, &handle, &body, &read_footer));
        ASSERT_EQ(1, _stats.total_pages_num);
    };

    // Hit: every block of the page is cached.
    {
        BlockCacheAccountingStream file(read_file.get(), block_size, {0, 1});
        read_page(&file);
        EXPECT_EQ(1, _stats.pages_from_local_disk);
    }
    // Miss: nothing is cached. The miss fills the cache, so reading the page again is a hit.
    {
        BlockCacheAccountingStream file(read_file.get(), block_size, {});
        read_page(&file);
        EXPECT_EQ(0, _stats.pages_from_local_disk);
        read_page(&file);
        EXPECT_EQ(1, _stats.pages_from_local_disk);
    }
    // Partial hit: the first block is cached and the second is not, so the page counts as remote.
    {
        BlockCacheAccountingStream file(read_file.get(), block_size, {0});
        read_page(&file);
        EXPECT_EQ(0, _stats.pages_from_local_disk);
    }
    // A full hit stays local even if a background prefetch adds remote bytes during the read.
    {
        BlockCacheAccountingStream file(read_file.get(), block_size, {0, 1});
        file.set_remote_noise_per_read(block_size);
        read_page(&file);
        EXPECT_EQ(1, _stats.pages_from_local_disk);
    }
    // A stream that reports no IO stats never counts a page as local disk.
    {
        read_page(read_file.get());
        EXPECT_EQ(0, _stats.pages_from_local_disk);
    }
}

TEST_F(PageIOTest, test_coalesced_read_does_not_count_neighbor_hits) {
    // Page A fills cache block 0, which misses; page B sits in cached blocks 1 and 2.
    WritableFileOptions write_opts;
    write_opts.mode = FileSystem::CREATE_OR_OPEN_WITH_TRUNCATE;
    ASSIGN_OR_ASSERT_FAIL(auto write_file, _fs->new_writable_file(write_opts, "/test_coalesced_pages"));
    OwnedSlice page_a = _build_data_page({1, 2, 3});
    OwnedSlice page_b = _build_data_page({4, 5, 6});
    PageFooterPB footer_a = _build_page_footer(page_a.slice().size);
    PageFooterPB footer_b = _build_page_footer(page_b.slice().size);
    PagePointer pp_a;
    PagePointer pp_b;
    std::vector<Slice> body_a{page_a.slice()};
    std::vector<Slice> body_b{page_b.slice()};
    ASSERT_OK(PageIO::write_page(write_file.get(), body_a, footer_a, &pp_a));
    ASSERT_OK(PageIO::write_page(write_file.get(), body_b, footer_b, &pp_b));
    ASSERT_OK(write_file->close());
    // The encoded pages can differ by a byte; B only has to be large enough for its hit to cover A.
    ASSERT_GE(pp_b.size, pp_a.size);
    const int64_t file_size = write_file->size();
    ASSIGN_OR_ASSERT_FAIL(auto read_file, _fs->new_random_access_file("/test_coalesced_pages"));

    auto cache_stream =
            std::make_shared<BlockCacheAccountingStream>(read_file.get(), pp_b.offset, std::set<int64_t>{1, 2});
    SharedBufferedInputStream coalesced(cache_stream, "/test_coalesced_pages", file_size);
    ASSERT_OK(coalesced.set_io_ranges({SharedBufferedInputStream::IORange(pp_a.offset, pp_a.size),
                                       SharedBufferedInputStream::IORange(pp_b.offset, pp_b.size)}));

    // Reading page A fills the merged range, so the local delta (page B's hit) covers a whole page
    // even though page A itself missed.
    PageReadOptions ro = _build_read_options(&coalesced, pp_a.offset, pp_a.size, false);
    PageHandle handle;
    Slice body;
    PageFooterPB read_footer;
    ASSERT_OK(PageIO::read_and_decompress_page(ro, &handle, &body, &read_footer));
    ASSERT_GE(cache_stream->get_io_stats_snapshot().bytes_read_local_disk, static_cast<int64_t>(pp_a.size));
    EXPECT_EQ(0, _stats.pages_from_local_disk);
}

} // namespace starrocks
