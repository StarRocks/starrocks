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

#pragma once

#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "common/status.h"
#include "io/seekable_input_stream.h"

namespace starrocks {

class SharedBufferedInputStream : public io::SeekableInputStream {
public:
    struct IORange {
        IORange(const int64_t offset, const int64_t size, const bool is_active = true)
                : offset(offset), size(size), is_active(is_active) {}
        int64_t offset;
        int64_t size;
        bool is_active = true;
        bool operator<(const IORange& x) const { return offset < x.offset; }
    };
    struct CoalesceOptions {
        static constexpr int64_t MB = 1024 * 1024;
        int64_t max_dist_size = 1 * MB;
        int64_t max_buffer_size = 8 * MB;
    };
    struct SharedBuffer {
        // request range
        int64_t raw_offset;
        int64_t raw_size;
        // request range after alignment
        int64_t offset;
        int64_t size;
        int64_t ref_count;
        std::vector<uint8_t> buffer;
        void align(int64_t align_size, int64_t file_size);
        std::string debug_string() const;
    };
    using SharedBufferPtr = std::shared_ptr<SharedBuffer>;

    SharedBufferedInputStream(std::shared_ptr<io::SeekableInputStream> stream, std::string filename, size_t file_size);
    ~SharedBufferedInputStream() override = default;

    Status seek(int64_t position) override {
        _offset = position;
        return _stream->seek(position);
    }

    // The stream underneath may be one slice of a bundle file, and every offset this class
    // reports is relative to that slice while filename() names the physical file. A reader
    // translating between the two -- the cache dump narrowing itself to the blocks that
    // failed -- has to see the slice base, so pass it through rather than inheriting 0.
    int64_t bundle_offset() const override { return _stream->bundle_offset(); }
    // Name a page by its absolute position in the physical file, the same key RandomAccessFile and
    // BundleSeekableInputStream produce for it. With the slice-relative offset, a page of one slice
    // and the page at the same relative offset of the slice at the start of the file share a key.
    std::string page_cache_key(int64_t stream_offset) const override {
        return io::SeekableInputStream::page_cache_key(bundle_offset() + stream_offset);
    }
    StatusOr<int64_t> position() override { return _offset; }
    StatusOr<int64_t> read(void* data, int64_t count) override;
    Status read_at_fully(int64_t offset, void* out, int64_t count) override;
    StatusOr<int64_t> get_size() override;
    Status skip(int64_t count) override {
        _offset += count;
        return _stream->skip(count);
    }

    StatusOr<SharedBufferPtr> find_shared_buffer(size_t offset, size_t count);
    // Get bytes from shared buffer or remote storage, when the shared_buffer is not NULL, the function
    // will use it directely instead of finding it repeatedly.
    Status get_bytes(const uint8_t** buffer, size_t offset, size_t count, SharedBufferPtr shared_buffer);

    StatusOr<std::unique_ptr<io::NumericStatistics>> get_numeric_statistics() override {
        return _stream->get_numeric_statistics();
    }

    io::IoStatsSnapshot get_io_stats_snapshot() const override;

    Status set_io_ranges(const std::vector<IORange>& ranges, bool coalesce_lazy_column = true);
    void release_to_offset(int64_t offset);
    void release();
    // Drop the buffers serving |ranges|, so that ranges planned later do not overlap them.
    void release_io_ranges(const std::vector<IORange>& ranges);
    void set_coalesce_options(const CoalesceOptions& options) { _options = options; }
    void set_align_size(int64_t size) { _align_size = size; }

    int64_t shared_io_count() const { return _shared_io_count; }
    int64_t shared_io_bytes() const { return _shared_io_bytes; }
    int64_t shared_align_io_bytes() const { return _shared_align_io_bytes; }
    int64_t shared_io_timer() const { return _shared_io_timer; }
    int64_t direct_io_count() const { return _direct_io_count; }
    int64_t direct_io_bytes() const { return _direct_io_bytes; }
    int64_t direct_io_timer() const { return _direct_io_timer; }
    int64_t estimated_mem_usage() const { return _estimated_mem_usage; }
    // each SharedBuffer may contain several ranges, the return the ref sum
    int64_t current_range_ref_sum() const;

    StatusOr<std::string_view> peek(int64_t count) override;
    const std::string& filename() const override { return _filename; }
    bool is_cache_hit() const override { return false; }
    StatusOr<std::string_view> peek_shared_buffer(int64_t count, SharedBufferPtr* shared_buffer);

private:
    void _update_estimated_mem_usage();
    Status _sort_and_check_overlap(std::vector<IORange>& ranges);
    void _merge_small_ranges(const std::vector<IORange>& ranges);
    Status _set_io_ranges_all_columns(const std::vector<IORange>& ranges);
    Status _set_io_ranges_active_and_lazy_columns(const std::vector<IORange>& ranges);
    const std::shared_ptr<io::SeekableInputStream> _stream;
    const std::string _filename;
    std::map<int64_t, SharedBufferPtr> _map;
    CoalesceOptions _options;
    int64_t _offset = 0;
    int64_t _file_size = 0;
    int64_t _shared_io_count = 0;
    int64_t _shared_io_bytes = 0;
    int64_t _shared_align_io_bytes = 0;
    int64_t _shared_io_timer = 0;
    int64_t _direct_io_count = 0;
    int64_t _direct_io_bytes = 0;
    int64_t _direct_io_timer = 0;
    int64_t _align_size = 0;
    int64_t _estimated_mem_usage = 0;
};

} // namespace starrocks
