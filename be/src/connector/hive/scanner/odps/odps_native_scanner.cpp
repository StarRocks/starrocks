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

#include "connector/hive/scanner/odps/odps_native_scanner.h"

#include <arrow/record_batch.h>
#include <arrow/util/byte_size.h>

#include <algorithm>
#include <charconv>
#include <new>
#include <string_view>
#include <system_error>
#include <utility>

#include "base/time/timezone_utils.h"
#include "base/utility/defer_op.h"
#include "column/chunk.h"
#include "fs/credential/cloud_configuration_factory.h"
#include "runtime/current_thread.h"
#include "runtime/descriptors_ext.h"
#include "runtime/runtime_state.h"

namespace starrocks {
namespace {

std::string get_param(const std::map<std::string, std::string>& params, const char* key) {
    auto it = params.find(key);
    return it == params.end() ? std::string() : it->second;
}

StatusOr<int64_t> parse_param(const std::map<std::string, std::string>& params, const char* key) {
    const auto value = get_param(params, key);
    int64_t number = 0;
    const auto end = value.data() + value.size();
    const auto parsed = std::from_chars(value.data(), end, number);
    if (parsed.ec != std::errc() || parsed.ptr != end || number < 0) {
        return Status::InvalidArgument(std::string("Invalid ODPS split parameter: ") + key);
    }
    return number;
}

// OdpsTable sends a region, Z, or a normalized ZoneOffset. Java permits seconds
// and offsets up to 18 hours, beyond the fixed offsets accepted by TimezoneUtils.
bool resolve_session_timezone(std::string_view zone, cctz::time_zone& result) {
    if (zone == "Z") {
        result = cctz::utc_time_zone();
        return true;
    }
    if (!zone.starts_with('+') && !zone.starts_with('-')) {
        return TimezoneUtils::find_cctz_time_zone(zone, result);
    }
    if (zone.size() != 6 && zone.size() != 9) return false;
    int seconds = 0;
    for (size_t i = 1; i < zone.size(); i += 3) {
        if (i > 1 && zone[i - 1] != ':') return false;
        const unsigned tens = zone[i] - '0';
        const unsigned units = zone[i + 1] - '0';
        if (tens > 5 || units > 9) return false;
        seconds = seconds * 60 + tens * 10 + units;
    }
    if (zone.size() == 6) seconds *= 60;
    if (seconds > 18 * 3600) return false;
    result = cctz::fixed_time_zone(cctz::seconds(zone.front() == '-' ? -seconds : seconds));
    return true;
}

Status from_arrow(const arrow::Status& status) {
    if (status.ok()) {
        return Status::OK();
    }
    if (status.IsCancelled()) {
        return Status::Cancelled(status.ToString());
    }
    if (status.IsOutOfMemory()) {
        return Status::MemoryLimitExceeded(status.ToString());
    }
    if (status.IsNotImplemented()) {
        return Status::NotSupported(status.ToString());
    }
    return Status::IOError(status.ToString());
}

} // namespace

OdpsNativeScanner::OdpsNativeScanner(OdpsReadSplit split, std::string access_id, std::string access_key,
                                     std::stop_token scan_stop)
        : _split(std::move(split)),
          _access_id(std::move(access_id)),
          _access_key(std::move(access_key)),
          _scan_stop(std::move(scan_stop)) {}

StatusOr<std::unique_ptr<OdpsNativeScanner>> OdpsNativeScanner::create(const std::map<std::string, std::string>& params,
                                                                       const TCloudConfiguration* cloud_configuration,
                                                                       std::stop_token scan_stop) {
    if (cloud_configuration == nullptr) {
        return Status::InvalidArgument("Missing ODPS cloud configuration");
    }
    if (!cloud_configuration->__isset.cloud_type || cloud_configuration->cloud_type != TCloudType::ALIYUN) {
        return Status::InvalidArgument("ODPS native scan requires an Aliyun cloud configuration");
    }
    OdpsReadSplit split;
    split.endpoint = get_param(params, "tunnel_endpoint");
    split.table_data_resource = get_param(params, "table_data_resource");
    split.session_id = get_param(params, "session_id");
    split.quota = get_param(params, "quota_name");
    auto policy = get_param(params, "split_policy");
    if (policy == "size") {
        if (params.contains("start_index") || params.contains("num_record")) {
            return Status::InvalidArgument("ODPS size split cannot contain a row range");
        }
        ASSIGN_OR_RETURN(split.index, parse_param(params, "split_index"));
    } else if (policy == "row_offset") {
        if (params.contains("split_index")) {
            return Status::InvalidArgument("ODPS row_offset split cannot contain split_index");
        }
        ASSIGN_OR_RETURN(split.offset, parse_param(params, "start_index"));
        ASSIGN_OR_RETURN(split.count, parse_param(params, "num_record"));
    } else {
        return Status::InvalidArgument("Unsupported ODPS split policy");
    }
    auto cloud = CloudConfigurationFactory::create_aliyun(*cloud_configuration);
    auto& credentials = cloud.aliyun_cloud_credential;
    return std::unique_ptr<OdpsNativeScanner>(new OdpsNativeScanner(std::move(split), std::move(credentials.access_key),
                                                                    std::move(credentials.secret_key),
                                                                    std::move(scan_stop)));
}

Status OdpsNativeScanner::do_init(RuntimeState* state, const HdfsScannerContext&) {
    // Amortize IPC and ZSTD work over two chunks without enlarging already large batches.
    // read_chunk() still emits at most one SR chunk. Keep the byte limit for wide projections.
    constexpr int kMaxBatchRowsForTwoChunks = 8192;
    constexpr int kTunnelMaxBatchRows = 20000;
    const int rows = state->chunk_size();
    const int batch_rows = rows > 0 && rows <= kMaxBatchRowsForTwoChunks / 2 ? rows * 2 : rows;
    _split.batch_rows = std::min(batch_rows, kTunnelMaxBatchRows);
    _split.batch_raw_size = 4 * 1024 * 1024;
    return Status::OK();
}

bool OdpsNativeScanner::scan_stopped(RuntimeState* state) const {
    return state->is_cancelled() || _scan_stop.stop_requested();
}

Status OdpsNativeScanner::scan_status(const Status& status, RuntimeState* state, std::string_view phase) const {
    if (status.ok() || status.is_end_of_file()) {
        return status;
    }
    if (status.is_cancelled()) {
        if (!state->is_cancelled() && _scan_stop.stop_requested()) {
            return Status::EndOfFile("ODPS scan finished");
        }
        return status;
    }
    auto location = _split.index ? "split_index=" + std::to_string(*_split.index)
                                 : "row_index=" + std::to_string(_split.offset);
    auto context = "ODPS " + std::string(phase) + " " + location +
                   " batches_read=" + std::to_string(_reader_stats->arrow_batches);
    // Open/read failures are annotated at the HTTP boundary. Conversion happens after that boundary.
    if (_batch && !_reader_stats->request_id.empty()) {
        context += " request ID: " + _reader_stats->request_id;
    }
    return status.clone_and_prepend(context);
}

Status OdpsNativeScanner::do_open(RuntimeState* state) try {
    // HiveDataSource only retains successfully opened scanners. Flush failed
    // attempts via the same idempotent close path, after the init timer stops.
    CancelableDefer close_on_error([this] { close(); });
    SCOPED_RAW_TIMER(&_app_stats.reader_init_ns);
    DeferOp record_io([this] {
        _app_stats.io_ns = _reader_stats->io_ns;
        _app_stats.io_count = _reader_stats->http_requests;
    });
    // ODPS returns every projected column (including partition columns) in Arrow.
    // File readers reserve names such as _pos and ___count___ for synthetic columns.
    // They are ordinary physical columns in MaxCompute.
    const auto* tuple = _scanner_ctx->tuple_desc;
    if (tuple &&
        (_scanner_ctx->materialize_slots.empty() || _scanner_ctx->materialize_slots.size() != tuple->slots().size())) {
        return Status::InvalidArgument("ODPS native scan requires a nonempty projection of physical columns");
    }
    const auto* table = tuple ? down_cast<const OdpsTableDescriptor*>(tuple->table_desc()) : nullptr;
    // Read the same normalized session zone as JNI. Query globals can still contain the original spelling.
    std::string_view zone = table ? table->get_time_zone() : std::string_view{};
    if (zone.empty()) zone = state->timezone();
    auto timezone = state->timezone_obj();
    if (!zone.empty() && !resolve_session_timezone(zone, timezone)) {
        return Status::InvalidArgument("Unknown ODPS session time zone: " + std::string(zone));
    }
    _converter = std::make_unique<OdpsArrowConverter>(_scanner_ctx->materialize_slots, table, timezone, &_pool);
    auto opened = OdpsRestReader::open(
            _split, _access_id, _access_key, [this, state] { return scan_stopped(state); }, _reader_stats, &_pool);
    RETURN_IF_ERROR(scan_status(from_arrow(opened.status()), state, "open"));
    _reader = std::move(opened).ValueUnsafe();
    close_on_error.cancel();
    return Status::OK();
} catch (const std::bad_alloc&) {
    return scan_status(Status::MemoryLimitExceeded("ODPS reader allocation failed"), state, "open");
}

Status OdpsNativeScanner::read_chunk(int64_t chunk_size, const std::function<bool()>& cancelled,
                                     const NextBatch& next_batch, Chunk* chunk) try {
    if (cancelled()) {
        return Status::Cancelled("ODPS scan cancelled");
    }
    while (!_batch) {
        ASSIGN_OR_RETURN(auto batch, next_batch());
        if (cancelled()) {
            return Status::Cancelled("ODPS scan cancelled");
        }
        if (!batch) {
            return Status::EndOfFile("ODPS split exhausted");
        }
        // Count the full batch once, before projection and chunk slicing.
        const int64_t batch_bytes = arrow::util::TotalBufferSize(*batch);
        _app_stats.bytes_read += batch_bytes;
        _peak_arrow_batch_bytes = std::max(_peak_arrow_batch_bytes, batch_bytes);
        if (batch->num_rows() > 0) {
            _batch = std::move(batch);
            _batch_offset = 0;
        }
    }

    const int64_t rows = std::min(chunk_size, _batch->num_rows() - _batch_offset);
    {
        SCOPED_RAW_TIMER(&_app_stats.column_convert_ns);
        // Apply SR's allocation guard to materialization, outside the curl and Arrow callbacks.
        TRY_CATCH_BAD_ALLOC(RETURN_IF_ERROR(_converter->convert(*_batch, _batch_offset, rows, chunk, cancelled)));
    }
    if (cancelled()) {
        // HdfsScanner::get_next counts the output rows even on EOF or cancellation.
        chunk->reset();
        return Status::Cancelled("ODPS scan cancelled");
    }
    _batch_offset += rows;
    if (_batch_offset == _batch->num_rows()) {
        _batch.reset();
    }
    _app_stats.raw_rows_read += rows;
    return Status::OK();
} catch (const std::bad_alloc&) {
    return Status::MemoryLimitExceeded("ODPS batch allocation failed");
}

Status OdpsNativeScanner::do_get_next(RuntimeState* state, ChunkPtr* chunk) {
    const auto next_batch = [&]() -> StatusOr<OdpsRestReader::BatchPtr> {
        SCOPED_RAW_TIMER(&_app_stats.column_read_ns);
        auto next = _reader->next();
        _app_stats.io_ns = _reader_stats->io_ns;
        RETURN_IF_ERROR(from_arrow(next.status()));
        return std::move(next).ValueUnsafe();
    };
    const auto stopped = [this, state] { return scan_stopped(state); };
    auto status = read_chunk(state->chunk_size(), stopped, next_batch, chunk->get());
    if (!status.ok()) {
        return scan_status(status, state, _batch ? "convert" : "read");
    }
    // RawRowsRead is committed. Only publish RowsRead if the chunk survives filtering and cancellation.
    CancelableDefer discard_on_error([chunk] { (*chunk)->reset(); });
    // No file side columns: synthesizing a count here would overwrite a physical ___count___.
    TRY_CATCH_BAD_ALLOC(RETURN_IF_ERROR(_scanner_ctx->format_scan_context.evaluate_all_predicates(chunk)));
    if (UNLIKELY(stopped())) {
        return scan_status(Status::Cancelled("ODPS scan cancelled"), state, "filter");
    }
    discard_on_error.cancel();
    return Status::OK();
}

int64_t OdpsNativeScanner::estimated_mem_usage() const {
    // ConnectorChunkSource accounts for the output chunk separately.
    const auto arrow_bytes = std::max(_pool.max_memory(), _peak_arrow_batch_bytes);
    return arrow_bytes + _reader_stats->peak_receive_bytes + (_converter ? _converter->scratch_bytes() : 0);
}

void OdpsNativeScanner::do_update_counter(HdfsScannerProfile* profile) {
    auto* root = profile->runtime_profile;
    const auto& stats = *_reader_stats;
    if (!root || !stats.http_requests) {
        return;
    }
    COUNTER_UPDATE(ADD_COUNTER(root, "OdpsHttpRequests", TUnit::UNIT), stats.http_requests);
    // Requests are counted per split, including failed opens. Exclude the initial attempt.
    COUNTER_UPDATE(ADD_COUNTER(root, "OdpsHttpRetries", TUnit::UNIT), stats.http_requests - 1);
    COUNTER_UPDATE(ADD_COUNTER(root, "OdpsHttpBodyBytes", TUnit::BYTES), stats.body_bytes);
    COUNTER_UPDATE(ADD_TIMER(root, "OdpsHttpFirstByteTime"), stats.first_byte_ns);
    COUNTER_UPDATE(ADD_TIMER(root, "OdpsHttpResponseTime"), stats.response_ns);
    COUNTER_UPDATE(ADD_TIMER(root, "OdpsHttpBodyReadTime"), stats.body_ns);
    COUNTER_UPDATE(ADD_TIMER(root, "OdpsHttpFinishTime"), stats.finish_ns);
    COUNTER_UPDATE(ADD_TIMER(root, "OdpsArrowFirstBatchTime"), stats.first_batch_ns);
    COUNTER_UPDATE(ADD_TIMER(root, "OdpsArrowDecodeTime"), stats.decode_ns);
    COUNTER_UPDATE(ADD_COUNTER(root, "OdpsArrowBatches", TUnit::UNIT), stats.arrow_batches);
    COUNTER_UPDATE(ADD_COUNTER(root, "OdpsExtendedIpcSplits", TUnit::UNIT), stats.extended_ipc);
    COUNTER_UPDATE(ADD_COUNTER(root, "OdpsDictionaryBatches", TUnit::UNIT), stats.dictionary_batches);
    // Multiple splits can reuse one profile. The Arrow pool also includes temporary allocations.
    COUNTER_SET(ADD_PEAK_COUNTER(root, "OdpsPeakArrowBatchBytes", TUnit::BYTES), _peak_arrow_batch_bytes);
    COUNTER_SET(ADD_PEAK_COUNTER(root, "OdpsPeakArrowPoolBytes", TUnit::BYTES), _pool.max_memory());
    COUNTER_UPDATE(ADD_TIMER(root, "OdpsRetryBackoffTime"), stats.retry_backoff_ns);
    COUNTER_UPDATE(ADD_COUNTER(root, "OdpsMetricsFrames", TUnit::UNIT), stats.metrics_frames);
    COUNTER_UPDATE(ADD_COUNTER(root, "OdpsServerProcessingSamples", TUnit::UNIT), stats.server_processing_samples);
    COUNTER_UPDATE(ADD_COUNTER(root, "OdpsRateLimitSamples", TUnit::UNIT), stats.rate_limit_samples);
    if (stats.server_processing_samples > 0) {
        COUNTER_UPDATE(ADD_TIMER(root, "OdpsServerProcessingTime"), stats.server_processing_ns);
    }
    if (stats.rate_limit_samples > 0) {
        COUNTER_UPDATE(ADD_TIMER(root, "OdpsRateLimitTime"), stats.rate_limit_ns);
    }
}

void OdpsNativeScanner::do_close(RuntimeState*) noexcept {
    _converter.reset();
    _batch.reset();
    _reader.reset();
}

} // namespace starrocks
