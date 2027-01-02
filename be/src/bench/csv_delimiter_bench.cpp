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

#include <benchmark/benchmark.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "formats/csv/csv_reader.h"

namespace starrocks {

namespace {

constexpr const char* kMultiColDelim = "|^col+|";
constexpr const char* kMultiRowDelim = "|^delim+|";

// In-memory CSVReader mirroring CSVScanner::ScannerCSVReader's v1 buffer-fill and
// line-delimiter path without disk I/O jitter.
class BenchCSVReader final : public CSVReader {
public:
    BenchCSVReader(const CSVParseOptions& opts, const std::string& data, size_t max_read_chunk = SIZE_MAX)
            : CSVReader(opts), _data(data), _max_read_chunk(max_read_chunk) {}

    void reset() {
        _offset = 0;
        _buff.set_position_offset(0);
        _buff.set_limit_offset(0);
    }

protected:
    Status _fill_buffer() override {
        DCHECK(_buff.free_space() > 0);
        size_t remaining = _data.size() - _offset;
        size_t to_copy = std::min({_buff.free_space(), remaining, _max_read_chunk});
        if (to_copy > 0) {
            std::memcpy(_buff.limit(), _data.data() + _offset, to_copy);
            _buff.add_limit(to_copy);
            _offset += to_copy;
            return Status::OK();
        }
        auto n = _buff.available();
        if (n < _row_delimiter_length ||
            _buff.find(_parse_options.row_delimiter, n - _row_delimiter_length) == nullptr) {
            if (_buff.free_space() < _row_delimiter_length) {
                return Status::InternalError("CSV line length exceed limit");
            }
            for (char ch : _parse_options.row_delimiter) {
                _buff.append(ch);
            }
        }
        if (n == 0) {
            _buff.skip(_row_delimiter_length);
            return Status::EndOfFile("bench-eof");
        }
        return Status::OK();
    }

    char* _find_line_delimiter(CSVBuffer& buffer, size_t pos) override { return _find_row_delimiter(buffer, pos); }

private:
    const std::string& _data;
    size_t _offset = 0;
    size_t _max_read_chunk = SIZE_MAX;
};

// Generates a realistic Flink -> StarRocks Stream Load row containing pretty-printed
// nested JSON fields with embedded newlines and partial-prefix decoys (|^c, |^col+, |).
std::string make_pretty_json_row(size_t row_idx, const std::string& col_delim, const std::string& row_delim) {
    std::string row;
    row.reserve(640);
    row.append(std::to_string(10000000 + row_idx));
    row.append(col_delim);
    row.append("2026-12-07 06:30:16.");
    row.append(std::to_string(100 + (row_idx % 900)));
    row.append(col_delim);
    row.append("{\n  \"event_id\": \"evt-");
    row.append(std::to_string(row_idx));
    row.append("\",\n  \"actor\": {\n    \"id\": ");
    row.append(std::to_string(row_idx % 100000));
    row.append(
            ",\n    \"region\": \"ap-southeast-2\",\n    \"tag\": \"pipe|decoy|^c|^col+\"\n  },\n  \"items\": [\n"
            "    {\"sku\": \"SKU-001\", \"qty\": 2, \"price\": 19.95},\n"
            "    {\"sku\": \"SKU-002\", \"qty\": 1, \"price\": 49.50}\n  ]\n}");
    row.append(col_delim);
    row.append("order_checkout_v2");
    row.append(col_delim);
    row.append("{\n  \"trace\": {\n    \"span\": \"sp-");
    row.append(std::to_string(row_idx % 9999));
    row.append("\",\n    \"flags\": \"|^delim+partial|end\",\n    \"nested\": {\"ok\": true, \"retries\": ");
    row.append(std::to_string(row_idx % 5));
    row.append("}\n  }\n}");
    row.append(col_delim);
    row.append(std::to_string(100 + (row_idx % 9000)));
    row.append(".75");
    row.append(row_delim);
    return row;
}

std::string make_single_byte_row(size_t row_idx) {
    std::string row;
    row.reserve(256);
    row.append(std::to_string(10000000 + row_idx));
    row.push_back(',');
    row.append("2026-12-07 06:30:16.123,");
    row.append("{\"event_id\":\"evt-");
    row.append(std::to_string(row_idx));
    row.append("\";\"region\":\"ap-southeast-2\"},");
    row.append("order_checkout_v2,");
    row.append("{\"span\":\"sp-");
    row.append(std::to_string(row_idx % 9999));
    row.append("\";\"ok\":true},");
    row.append(std::to_string(100 + (row_idx % 9000)));
    row.append(".75\n");
    return row;
}

const std::string& get_multibyte_dataset_by_rows(size_t num_rows) {
    static std::unordered_map<size_t, std::string> cache;
    auto it = cache.find(num_rows);
    if (it != cache.end()) {
        return it->second;
    }
    // Build a 64-row varied template block and repeat to keep setup fast for 1M rows.
    std::string block;
    block.reserve(64 * 600);
    for (size_t i = 0; i < 64; ++i) {
        block.append(make_pretty_json_row(i, kMultiColDelim, kMultiRowDelim));
    }
    std::string data;
    data.reserve((num_rows / 64 + 1) * block.size());
    size_t full_blocks = num_rows / 64;
    for (size_t b = 0; b < full_blocks; ++b) {
        data.append(block);
    }
    for (size_t i = full_blocks * 64; i < num_rows; ++i) {
        data.append(make_pretty_json_row(i, kMultiColDelim, kMultiRowDelim));
    }
    return cache.emplace(num_rows, std::move(data)).first->second;
}

const std::string& get_multibyte_dataset_by_bytes(size_t target_bytes) {
    static std::unordered_map<size_t, std::string> cache;
    auto it = cache.find(target_bytes);
    if (it != cache.end()) {
        return it->second;
    }
    std::string block;
    for (size_t i = 0; i < 16; ++i) {
        block.append(make_pretty_json_row(i, kMultiColDelim, kMultiRowDelim));
    }
    std::string data;
    data.reserve(target_bytes + block.size());
    while (data.size() < target_bytes) {
        data.append(block);
    }
    return cache.emplace(target_bytes, std::move(data)).first->second;
}

const std::string& get_singlebyte_dataset_by_rows(size_t num_rows) {
    static std::unordered_map<size_t, std::string> cache;
    auto it = cache.find(num_rows);
    if (it != cache.end()) {
        return it->second;
    }
    std::string block;
    for (size_t i = 0; i < 64; ++i) {
        block.append(make_single_byte_row(i));
    }
    std::string data;
    data.reserve((num_rows / 64 + 1) * block.size());
    size_t full_blocks = num_rows / 64;
    for (size_t b = 0; b < full_blocks; ++b) {
        data.append(block);
    }
    for (size_t i = full_blocks * 64; i < num_rows; ++i) {
        data.append(make_single_byte_row(i));
    }
    return cache.emplace(num_rows, std::move(data)).first->second;
}

void run_v1_scan_bench(benchmark::State& state, const std::string& data, const CSVParseOptions& opts,
                       size_t max_read_chunk = SIZE_MAX) {
    BenchCSVReader reader(opts, data, max_read_chunk);
    CSVReader::Record record;
    CSVReader::Fields fields;
    fields.reserve(8);
    size_t total_rows = 0;
    size_t total_fields = 0;

    for (auto _ : state) {
        reader.reset();
        size_t iter_rows = 0;
        size_t iter_fields = 0;
        while (true) {
            Status st = reader.next_record(&record);
            if (st.is_end_of_file()) {
                break;
            }
            CHECK(st.ok()) << st.to_string();
            fields.clear();
            reader.split_record(record, &fields);
            iter_rows++;
            iter_fields += fields.size();
        }
        total_rows += iter_rows;
        total_fields += iter_fields;
        benchmark::DoNotOptimize(iter_fields);
    }
    state.SetBytesProcessed(static_cast<int64_t>(state.iterations()) * static_cast<int64_t>(data.size()));
    state.SetItemsProcessed(static_cast<int64_t>(total_rows));
    benchmark::DoNotOptimize(total_fields);
}

void BM_MultiByte_Rows(benchmark::State& state) {
    const size_t num_rows = static_cast<size_t>(state.range(0));
    const std::string& data = get_multibyte_dataset_by_rows(num_rows);
    CSVParseOptions opts(kMultiRowDelim, kMultiColDelim);
    run_v1_scan_bench(state, data, opts);
}

void BM_MultiByte_Bytes(benchmark::State& state) {
    const size_t target_bytes = static_cast<size_t>(state.range(0));
    const std::string& data = get_multibyte_dataset_by_bytes(target_bytes);
    CSVParseOptions opts(kMultiRowDelim, kMultiColDelim);
    run_v1_scan_bench(state, data, opts);
}

void BM_SingleByte_Rows(benchmark::State& state) {
    const size_t num_rows = static_cast<size_t>(state.range(0));
    const std::string& data = get_singlebyte_dataset_by_rows(num_rows);
    CSVParseOptions opts("\n", ",");
    run_v1_scan_bench(state, data, opts);
}

void BM_TwoByte_Rows(benchmark::State& state) {
    static std::string data = [] {
        std::string block;
        for (size_t i = 0; i < 64; ++i) {
            block.append(make_pretty_json_row(i, "||", "\r\n"));
        }
        std::string out;
        out.reserve(1024 * block.size());
        for (size_t b = 0; b < 1024; ++b) {
            out.append(block);
        }
        return out;
    }();
    CSVParseOptions opts("\r\n", "||");
    run_v1_scan_bench(state, data, opts);
}

void BM_FourByte_Rows(benchmark::State& state) {
    static std::string data = [] {
        std::string block;
        for (size_t i = 0; i < 64; ++i) {
            block.append(make_pretty_json_row(i, "|::|", "|;;|"));
        }
        std::string out;
        out.reserve(1024 * block.size());
        for (size_t b = 0; b < 1024; ++b) {
            out.append(block);
        }
        return out;
    }();
    CSVParseOptions opts("|;;|", "|::|");
    run_v1_scan_bench(state, data, opts);
}

void BM_ShortFields_Rows(benchmark::State& state) {
    static std::string data = [] {
        const std::string row = "1234||abcd||99.5||ok||xy||42\r\n";
        std::string out;
        out.reserve(65536 * row.size());
        for (size_t i = 0; i < 65536; ++i) {
            out.append(row);
        }
        return out;
    }();
    CSVParseOptions opts("\r\n", "||");
    run_v1_scan_bench(state, data, opts);
}

void BM_Dense3AnchorDecoys_Rows(benchmark::State& state) {
    // Every row is packed with 3-anchor decoys ("|XXoXX|" for "|^col+|" and "|XXXlXXX|" for "|^delim+|")
    // that pass the 3-anchor SIMD filter and exercise _verify_candidate() rejection.
    static std::string data = [] {
        const std::string row =
                "100|^col+|a|XXoXX|b|XXoXX|c|XXXlXXX|d|XXoXX|e|^col+|f|XXXlXXX|g|XXoXX|h|XXXlXXX|i|^col+|99.5|^delim+|";
        std::string out;
        out.reserve(65536 * row.size());
        for (size_t i = 0; i < 65536; ++i) {
            out.append(row);
        }
        return out;
    }();
    CSVParseOptions opts(kMultiRowDelim, kMultiColDelim);
    run_v1_scan_bench(state, data, opts);
}

void BM_LongRecordSmallReads(benchmark::State& state) {
    // 64 KiB records delivered in 4 KiB _fill_buffer() chunks to isolate the next_record()
    // refill backup fix (O(N) vs O(N^2) rescan from pos=0).
    static std::string data = [] {
        const std::string big_field(64 * 1024, 'J');
        const std::string row = "1|^col+|" + big_field + "|^col+|tail|^delim+|";
        std::string out;
        out.reserve(64 * row.size());
        for (size_t i = 0; i < 64; ++i) {
            out.append(row);
        }
        return out;
    }();
    CSVParseOptions opts(kMultiRowDelim, kMultiColDelim);
    run_v1_scan_bench(state, data, opts, /*max_read_chunk=*/4096);
}

} // namespace

BENCHMARK(BM_MultiByte_Rows)
        ->Arg(4096)
        ->Arg(16384)
        ->Arg(65536)
        ->Arg(262144)
        ->Arg(1000000)
        ->Unit(benchmark::kMillisecond);

BENCHMARK(BM_MultiByte_Bytes)
        ->Arg(64 * 1024)
        ->Arg(8 * 1024 * 1024)
        ->Arg(128 * 1024 * 1024)
        ->Unit(benchmark::kMillisecond);

BENCHMARK(BM_SingleByte_Rows)->Arg(65536)->Unit(benchmark::kMillisecond);
BENCHMARK(BM_TwoByte_Rows)->Unit(benchmark::kMillisecond);
BENCHMARK(BM_FourByte_Rows)->Unit(benchmark::kMillisecond);
BENCHMARK(BM_ShortFields_Rows)->Unit(benchmark::kMillisecond);
BENCHMARK(BM_Dense3AnchorDecoys_Rows)->Unit(benchmark::kMillisecond);
BENCHMARK(BM_LongRecordSmallReads)->Unit(benchmark::kMillisecond);

} // namespace starrocks

BENCHMARK_MAIN();
