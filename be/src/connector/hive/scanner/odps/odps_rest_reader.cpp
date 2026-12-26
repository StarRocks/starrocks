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

#include "connector/hive/scanner/odps/odps_rest_reader.h"

#include <arrow/buffer.h>
#include <arrow/io/interfaces.h>
#include <arrow/type.h>
#include <arrow/util/key_value_metadata.h>
#include <curl/curl.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>
#include <rapidjson/document.h>
#include <strings.h>

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <ctime>
#include <limits>
#include <map>
#include <new>
#include <random>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#ifdef BE_TEST
#include "base/testutil/sync_point.h"
#endif

namespace starrocks {
namespace {

using Clock = std::chrono::steady_clock;

constexpr int64_t kMaxIpcReadBytes = 64 * 1024 * 1024;
constexpr size_t kReceiveBufferBytes = 64 * 1024;
constexpr size_t kMaxErrorBodyBytes = 16 * 1024;
constexpr int kOpenAttempts = 3;
constexpr std::array<uint8_t, 8> kIpcEnd = {255, 255, 255, 255, 0, 0, 0, 0};

int64_t elapsed_ns(Clock::time_point start) {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count();
}

arrow::Status curl_status(CURLcode code) {
    return code == CURLE_OK ? arrow::Status::OK() : arrow::Status::IOError(curl_easy_strerror(code));
}

arrow::Status curl_status(CURLMcode code) {
    return code == CURLM_OK ? arrow::Status::OK() : arrow::Status::IOError(curl_multi_strerror(code));
}

arrow::Result<std::string> date_header() {
    constexpr const char* days[] = {"Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"};
    constexpr const char* months[] = {"Jan", "Feb", "Mar", "Apr", "May", "Jun",
                                      "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"};
    const auto now = std::time(nullptr);
    std::tm utc{};
    char date[40]{};
    if (!gmtime_r(&now, &utc)) {
        return arrow::Status::Invalid("Cannot format ODPS request date");
    }
    const auto size =
            std::snprintf(date, sizeof(date), "%s, %02d %s %04d %02d:%02d:%02d GMT", days[utc.tm_wday], utc.tm_mday,
                          months[utc.tm_mon], utc.tm_year + 1900, utc.tm_hour, utc.tm_min, utc.tm_sec);
    if (size < 0 || static_cast<size_t>(size) >= sizeof(date)) {
        return arrow::Status::Invalid("Cannot format ODPS request date");
    }
    return std::string(date);
}

bool valid_header(std::string_view value) {
    return std::none_of(value.begin(), value.end(), [](unsigned char ch) { return ch < 32 || ch == 127; });
}

arrow::Status validate(const OdpsReadSplit& split, std::string_view access_id, std::string_view access_key) {
    if (access_id.empty() || access_key.empty() || !valid_header(access_id) ||
        access_key.size() > std::numeric_limits<int>::max() || split.session_id.empty()) {
        return arrow::Status::Invalid("Missing or invalid ODPS credentials or session");
    }
    // A catalog supplies the endpoint. Disallow URL userinfo, fragments and query parameters.
    const auto& endpoint = split.endpoint;
    const size_t host = endpoint.starts_with("https://") ? 8 : endpoint.starts_with("http://") ? 7 : 0;
    if (host == 0 || host >= endpoint.size() || endpoint[host] == '/' || !valid_header(endpoint) ||
        endpoint.find_first_of("@?#\\") != std::string::npos) {
        return arrow::Status::Invalid("Invalid ODPS Tunnel endpoint");
    }
    if (!valid_header(split.table_data_resource) || !split.table_data_resource.starts_with("/api/storage/v1/") ||
        split.table_data_resource.find_first_of("?#") != std::string::npos) {
        return arrow::Status::Invalid("Invalid ODPS v1 resource");
    }
    if (split.index) {
        if (*split.index < 0 || *split.index > INT32_MAX || split.offset != 0 || split.count != 0) {
            return arrow::Status::Invalid("Invalid ODPS indexed split");
        }
    } else if (split.offset < 0 || split.count <= 0 || split.count > INT64_MAX - split.offset) {
        return arrow::Status::Invalid("Invalid ODPS row range");
    }
    if (split.batch_rows <= 0 || split.batch_raw_size < 0 || split.connect_timeout_s <= 0 ||
        split.read_timeout_s <= 0) {
        return arrow::Status::Invalid("Invalid ODPS batch size or timeout");
    }
    return arrow::Status::OK();
}

arrow::Result<std::string> authorize(std::string_view resource, std::string_view date, std::string_view access_id,
                                     std::string_view access_key) {
    std::string canonical("GET\n\n\n");
    canonical.append(date).append("\n").append(resource);

    std::array<unsigned char, EVP_MAX_MD_SIZE> digest{};
    unsigned int size = 0;
    if (!HMAC(EVP_sha1(), access_key.data(), static_cast<int>(access_key.size()),
              reinterpret_cast<const unsigned char*>(canonical.data()), canonical.size(), digest.data(), &size)) {
        return arrow::Status::IOError("Cannot sign ODPS read request");
    }
    std::array<unsigned char, 4 * ((EVP_MAX_MD_SIZE + 2) / 3) + 1> encoded{};
    const auto len = EVP_EncodeBlock(encoded.data(), digest.data(), static_cast<int>(size));
    return std::string("ODPS ").append(access_id).append(":").append(reinterpret_cast<char*>(encoded.data()), len);
}

arrow::Result<std::string> escape(CURL* easy, const std::string& value) {
    if (value.size() > std::numeric_limits<int>::max()) {
        return arrow::Status::Invalid("ODPS request parameter is too large");
    }
    std::unique_ptr<char, decltype(&curl_free)> escaped(
            curl_easy_escape(easy, value.c_str(), static_cast<int>(value.size())), curl_free);
    if (!escaped) {
        return arrow::Status::OutOfMemory("Cannot encode ODPS read parameter");
    }
    return std::string(escaped.get());
}

struct SignedRequest {
    std::string url;
    std::string date;
    std::string authorization;
};

arrow::Result<SignedRequest> build_request(CURL* easy, const OdpsReadSplit& split, std::string_view access_id,
                                           std::string_view access_key) {
    int size = 0;
    auto encoded_resource = split.table_data_resource;
    // AliyunRequestSigner decodes the resource with Java URLDecoder.
    std::replace(encoded_resource.begin(), encoded_resource.end(), '+', ' ');
    std::unique_ptr<char, decltype(&curl_free)> decoded(curl_easy_unescape(easy, encoded_resource.c_str(), 0, &size),
                                                        curl_free);
    if (!decoded) {
        return arrow::Status::OutOfMemory("Cannot decode ODPS resource for signing");
    }
    std::string canonical(decoded.get(), size);

    std::map<std::string, std::string> params = {{"data_format_type", "ARROW"},
                                                 {"data_format_version", "V5"},
                                                 {"max_batch_rows", std::to_string(split.batch_rows)},
                                                 {"session_id", split.session_id}};
    if (split.batch_raw_size != 0) {
        params.emplace("max_batch_raw_size", std::to_string(split.batch_raw_size));
    }
    if (!split.quota.empty()) {
        params.emplace("quotaName", split.quota);
    }
    if (split.index) {
        params.emplace("split_index", std::to_string(*split.index));
    } else {
        params.emplace("row_index", std::to_string(split.offset));
        params.emplace("row_count", std::to_string(split.count));
    }

    std::string url = split.endpoint;
    if (url.back() == '/') {
        url.pop_back();
    }
    url += split.table_data_resource;
    char sep = '?';
    for (const auto& [key, value] : params) {
        const std::string prefix = sep + key + "=";
        ARROW_ASSIGN_OR_RAISE(auto escaped, escape(easy, value));
        canonical += prefix + value;
        url += prefix + escaped;
        sep = '&';
    }

    ARROW_ASSIGN_OR_RAISE(auto date, date_header());
    ARROW_ASSIGN_OR_RAISE(auto signature, authorize(canonical, date, access_id, access_key));
    return SignedRequest{std::move(url), std::move(date), std::move(signature)};
}

struct TunnelError {
    std::string detail;
    int64_t hold_ms = 0;
};

// Read only the fields used by the Java SDK's TunnelException. Never dump a raw proxy response.
TunnelError parse_tunnel_error(std::string_view body, std::string_view access_id, std::string_view access_key,
                               std::string_view session_id) {
    if (body.empty() || body.find('\0') != std::string_view::npos) return {};
    rapidjson::Document doc;
    doc.Parse<rapidjson::kParseIterativeFlag | rapidjson::kParseValidateEncodingFlag |
              rapidjson::kParseNumbersAsStringsFlag>(body.data(), body.size());
    if (doc.HasParseError() || !doc.IsObject()) return {};

    auto field = [&](const char* name) -> std::string_view {
        const auto it = doc.FindMember(name);
        if (it == doc.MemberEnd() || !it->value.IsString()) return {};
        return {it->value.GetString(), it->value.GetStringLength()};
    };
    TunnelError error;
    for (const char* name : {"Code", "Message"}) {
        const auto value = field(name);
        if (value.empty()) continue;
        error.detail.append(", Error").append(name).append("=");
        if (value.find(access_id) != std::string_view::npos || value.find(access_key) != std::string_view::npos ||
            value.find(session_id) != std::string_view::npos) {
            error.detail.append("[redacted]");
            continue;
        }
        // Bound the diagnostic without splitting a UTF-8 character or emitting control characters.
        size_t n = std::min<size_t>(value.size(), 1024);
        while (n < value.size() && (value[n] & 0xc0) == 0x80) --n;
        for (unsigned char c : value.substr(0, n)) error.detail += c < 32 || c == 127 ? ' ' : c;
        if (n < value.size()) error.detail += "...";
    }
    if (auto hold = field("HoldClientMillis"); !hold.empty()) {
        const auto* end = hold.data() + hold.size();
        int64_t ms = 0;
        auto [ptr, ec] = std::from_chars(hold.data(), end, ms);
        if (ptr == end && ec == std::errc() && ms > 0) error.hold_ms = ms;
    }
    return error;
}

// Tag 2 carries optional Java Table API timings in the schema, once per stream.
// A malformed diagnostic field must not invalidate rows or overflow the profile.
void collect_metrics(const arrow::Schema& schema, OdpsRestReader::Stats& stats) {
    ++stats.metrics_frames;
    const auto& metadata = schema.metadata();
    if (!metadata) {
        return;
    }
    auto add_duration = [&](const char* name, int64_t& total_ns, int64_t& samples) {
        const int index = metadata->FindKey(name);
        if (index < 0) {
            return;
        }
        const auto& value = metadata->value(index);
        int64_t us = 0;
        const auto* end = value.data() + value.size();
        auto [ptr, ec] = std::from_chars(value.data(), end, us);
        if (ec == std::errc() && ptr == end && us >= 0 && us <= (INT64_MAX - total_ns) / 1000) {
            total_ns += us * 1000;
            ++samples;
        }
    };
    add_duration("server_processing_duration_us", stats.server_processing_ns, stats.server_processing_samples);
    add_duration("rate_limit_duration_us", stats.rate_limit_ns, stats.rate_limit_samples);
}

} // namespace

class OdpsRestReader::HttpInput final : public arrow::io::InputStream {
public:
    HttpInput(std::function<bool()> cancelled, std::shared_ptr<Stats> stats, arrow::MemoryPool* pool,
              Clock::time_point started)
            : _started(started), _pool(pool), _cancelled(std::move(cancelled)), _stats(std::move(stats)) {}

    ~HttpInput() override {
        static_cast<void>(Close());
        curl_slist_free_all(_headers);
    }

    arrow::Status start(const OdpsReadSplit& split, std::string_view access_id, std::string_view access_key) {
        if (!_easy || !_multi) {
            return arrow::Status::OutOfMemory("Cannot allocate ODPS HTTP handles");
        }
        _stats->request_id.clear();
        auto* easy = _easy.get();
        ARROW_ASSIGN_OR_RAISE(auto request, build_request(easy, split, access_id, access_key));
        ARROW_RETURN_NOT_OK(header("Date: " + request.date));
        ARROW_RETURN_NOT_OK(header("Authorization: " + request.authorization));
        ARROW_RETURN_NOT_OK(header("Accept-Encoding: ZSTD"));
        ARROW_RETURN_NOT_OK(curl_status(curl_easy_setopt(easy, CURLOPT_URL, request.url.c_str())));
        ARROW_RETURN_NOT_OK(curl_status(curl_easy_setopt(easy, CURLOPT_HTTPHEADER, _headers)));
        ARROW_RETURN_NOT_OK(curl_status(curl_easy_setopt(easy, CURLOPT_NOSIGNAL, 1L)));
        ARROW_RETURN_NOT_OK(curl_status(curl_easy_setopt(easy, CURLOPT_CONNECTTIMEOUT, split.connect_timeout_s)));
        _read_timeout = std::chrono::seconds(split.read_timeout_s);
        ARROW_RETURN_NOT_OK(curl_status(curl_easy_setopt(easy, CURLOPT_WRITEFUNCTION, &HttpInput::receive)));
        ARROW_RETURN_NOT_OK(curl_status(curl_easy_setopt(easy, CURLOPT_WRITEDATA, this)));
        ARROW_RETURN_NOT_OK(curl_status(curl_multi_add_handle(_multi.get(), easy)));
        _attached = true;
        return arrow::Status::OK();
    }

    arrow::Status Close() override {
        if (!_attached) {
            return arrow::Status::OK();
        }
        _attached = false;
        return curl_status(curl_multi_remove_handle(_multi.get(), _easy.get()));
    }

    bool closed() const override { return !_attached; }
    arrow::Result<int64_t> Tell() const override { return _position; }

    arrow::Result<int64_t> Read(int64_t size, void* output) override {
        ARROW_RETURN_NOT_OK(validate_read(size));
        auto* destination = static_cast<uint8_t*>(output);
        int64_t copied = 0;
        while (copied < size) {
            if (available() == 0) {
                _buffer.clear();
                _offset = 0;
                ARROW_RETURN_NOT_OK(pump(_stats->body_ns));
                if (available() == 0) {
                    break;
                }
            }
            const auto take = std::min<int64_t>(size - copied, available());
            std::memcpy(destination + copied, _buffer.data() + _offset, take);
            _offset += take;
            copied += take;
            _position += take;
        }
        if (size != 0 && copied == 0) {
            _read_eof = true;
        }
        if (_extended_ipc && copied != 0) {
            const size_t tail_bytes = std::min<size_t>(copied, _tail.size());
            std::memmove(_tail.data(), _tail.data() + tail_bytes, _tail.size() - tail_bytes);
            std::memcpy(_tail.data() + _tail.size() - tail_bytes, destination + copied - tail_bytes, tail_bytes);
        }
        return copied;
    }

    arrow::Result<std::shared_ptr<arrow::Buffer>> Read(int64_t size) override {
        ARROW_RETURN_NOT_OK(validate_read(size));
        ARROW_ASSIGN_OR_RAISE(auto buffer, arrow::AllocateResizableBuffer(size, _pool));
        ARROW_ASSIGN_OR_RAISE(auto bytes, Read(size, buffer->mutable_data()));
        ARROW_RETURN_NOT_OK(buffer->Resize(bytes, false));
        return std::shared_ptr<arrow::Buffer>(std::move(buffer));
    }

    arrow::Status read_response() {
        auto status = pump(_stats->response_ns);
        // Preserve the request ID on HTTP errors as well as successful reads.
        const auto id = response_header("x-odps-request-id");
        if (!id.empty() && id.size() <= 128 && valid_header(id)) {
            _stats->request_id.assign(id);
        }
        _extended_ipc = response_header("extended-arrow-ipc-enabled") == "true";
        curl_off_t first_byte_us = 0;
        if (curl_easy_getinfo(_easy.get(), CURLINFO_STARTTRANSFER_TIME_T, &first_byte_us) == CURLE_OK) {
            _stats->first_byte_ns += first_byte_us * 1000;
        }
        return status;
    }

    arrow::MemoryPool* pool() const { return _pool; }

    void record_batch(int64_t rows) {
        ++_stats->arrow_batches;
        if (rows > 0 && _stats->first_batch_ns == 0) {
            _stats->first_batch_ns = elapsed_ns(_started);
        }
    }

    bool extended_ipc() const { return _extended_ipc; }

    // Each extended frame is a tag and a complete Arrow IPC stream.
    arrow::Result<int> next_stream_tag() {
        uint8_t tag;
        ARROW_ASSIGN_OR_RAISE(auto size, Read(1, &tag));
        _tail.fill(0);
        return size == 0 ? -1 : tag;
    }

    arrow::Status finish_stream() {
        if (_extended_ipc) {
            // At implicit EOF the final data bytes could themselves look like an EOS marker.
            if (_read_eof || _tail != kIpcEnd) {
                return arrow::Status::IOError("Incomplete ODPS Arrow stream");
            }
            return arrow::Status::OK();
        }

        // An explicit IPC end marker stops the decoder without a read returning EOF.
        return finish_http(!_read_eof);
    }

    arrow::Status finish_http(bool explicit_ipc_end) {
        ARROW_RETURN_NOT_OK(pump(_stats->finish_ns));
        if (!_done || available() != 0) {
            return arrow::Status::IOError("Unexpected bytes after ODPS Arrow stream");
        }
        // With HTTP/1.x close-delimiting, a disconnect at a message boundary looks like a clean EOF.
        if (!explicit_ipc_end && !has_http_framing()) {
            return arrow::Status::IOError("Unverified ODPS stream end: HTTP reply closed without framing or Arrow EOS");
        }
        return arrow::Status::OK();
    }

    arrow::Status check_cancelled() const {
        return _cancelled && _cancelled() ? arrow::Status::Cancelled("ODPS scan cancelled") : arrow::Status::OK();
    }

    Stats& stats() { return *_stats; }

    arrow::Status with_request_id(const arrow::Status& status) const {
        if (status.ok() || status.IsCancelled() || _stats->request_id.empty()) {
            return status;
        }
        return status.WithMessage(status.message(), ", request ID: ", _stats->request_id);
    }

    std::string_view error_body() const {
        return _done && _result == CURLE_OK ? std::string_view(_error_body) : std::string_view{};
    }

    std::optional<std::chrono::milliseconds> retry_delay(int attempt, int64_t hold_ms) const {
        if (attempt >= kOpenAttempts || !retryable_open_failure()) {
            return std::nullopt;
        }
        curl_off_t retry_after = 0;
        curl_easy_getinfo(_easy.get(), CURLINFO_RETRY_AFTER, &retry_after);
        // Do not occupy a scan thread for a long quota cooldown or retry before the server permits.
        if (retry_after > 2 || hold_ms > 2000) {
            return std::nullopt;
        }
        const int base_ms = attempt == 1 ? 100 : 300;
        thread_local std::minstd_rand rng(static_cast<unsigned>(Clock::now().time_since_epoch().count()) ^
                                          std::hash<std::thread::id>{}(std::this_thread::get_id()));
        const auto jitter = std::uniform_int_distribution<int>(base_ms, 3 * base_ms)(rng);
        const auto cooldown_ms = retry_after > 0 ? std::max<int64_t>(hold_ms, retry_after * 1000) : hold_ms;
        return std::chrono::milliseconds(cooldown_ms + jitter);
    }

private:
    // Record callback failures without allocating or throwing across the libcurl boundary.
    enum class ReceiveFailure { NONE, OUT_OF_MEMORY, ERROR_BODY_TOO_LARGE };

    bool retryable_open_failure() const {
        // An incomplete error body may hide a server cooldown. Never retry a local receive failure.
        if (_receive_failure != ReceiveFailure::NONE || !_done || _position != 0 || available() != 0 ||
            _http_status == 200) {
            return false;
        }
        switch (_http_status) {
        case 408:
        case 429:
        case 500:
        case 502:
        case 503:
        case 504:
            return _result == CURLE_OK;
        default:
            return _http_status == 0 && (_result == CURLE_COULDNT_CONNECT || _result == CURLE_COULDNT_RESOLVE_HOST ||
                                         _result == CURLE_OPERATION_TIMEDOUT || _result == CURLE_GOT_NOTHING ||
                                         _result == CURLE_RECV_ERROR || _result == CURLE_SEND_ERROR);
        }
    }

    arrow::Status validate_read(int64_t size) const {
        if (closed() || size < 0 || size > kMaxIpcReadBytes) {
            return arrow::Status::Invalid("Invalid ODPS Arrow read size: ", size);
        }
        return arrow::Status::OK();
    }

    bool has_http_framing() const {
        long version = 0;
        curl_easy_getinfo(_easy.get(), CURLINFO_HTTP_VERSION, &version);
        if (version == CURL_HTTP_VERSION_2_0 || version == CURL_HTTP_VERSION_3) {
            return true;
        }
        curl_header* transfer = nullptr;
        // Use the final response headers. Transfer-Encoding takes precedence over Content-Length.
        if (curl_easy_header(_easy.get(), "Transfer-Encoding", 0, CURLH_HEADER, -1, &transfer) != CURLHE_OK) {
            curl_off_t content_length = -1;
            curl_easy_getinfo(_easy.get(), CURLINFO_CONTENT_LENGTH_DOWNLOAD_T, &content_length);
            return content_length >= 0;
        }
        if (transfer->amount > 1 && curl_easy_header(_easy.get(), "Transfer-Encoding", transfer->amount - 1,
                                                     CURLH_HEADER, -1, &transfer) != CURLHE_OK) {
            return false;
        }
        std::string_view coding(transfer->value);
        if (const auto comma = coding.rfind(','); comma != std::string_view::npos) {
            coding.remove_prefix(comma + 1);
        }
        const auto first = coding.find_first_not_of(" \t");
        const auto last = coding.find_last_not_of(" \t");
        constexpr std::string_view chunked = "chunked";
        return first != std::string_view::npos && last - first + 1 == chunked.size() &&
               strncasecmp(coding.data() + first, chunked.data(), chunked.size()) == 0;
    }

    arrow::Status header(const std::string& value) {
        auto* list = curl_slist_append(_headers, value.c_str());
        if (!list) {
            return arrow::Status::OutOfMemory("Cannot allocate ODPS HTTP header");
        }
        _headers = list;
        return arrow::Status::OK();
    }

    size_t available() const { return _buffer.size() - _offset; }

    static size_t receive(char* data, size_t size, size_t count, void* context) {
        auto& input = *static_cast<HttpInput*>(context);
        const size_t bytes = size * count;
        // curl may deliver the body before poll() returns. Keep error responses out of the
        // Arrow buffer so a fragmented error is read to completion and remains retryable.
        if (input._http_status == 0 &&
            curl_easy_getinfo(input._easy.get(), CURLINFO_RESPONSE_CODE, &input._http_status) != CURLE_OK) {
            return 0;
        }
        if (input.available() >= kReceiveBufferBytes) {
            input._paused = true;
            return CURL_WRITEFUNC_PAUSE;
        }
        try {
#ifdef BE_TEST
            TEST_SYNC_POINT_CALLBACK("OdpsRestReader::receive", input._stats.get());
#endif
            if (input._http_status >= 400) {
                if (bytes > kMaxErrorBodyBytes - input._error_body.size()) {
                    input._receive_failure = ReceiveFailure::ERROR_BODY_TOO_LARGE;
                    return 0;
                }
                input._error_body.append(data, bytes);
                return bytes;
            }
            input._buffer.insert(input._buffer.end(), data, data + bytes);
        } catch (const std::bad_alloc&) {
            input._receive_failure = ReceiveFailure::OUT_OF_MEMORY;
            return 0;
        }
        input._stats->body_bytes += bytes;
        input._stats->peak_receive_bytes =
                std::max<int64_t>(input._stats->peak_receive_bytes, input._buffer.capacity());
        return bytes;
    }

    // Ignore provisional responses, CONNECT headers and trailers. The view is borrowed from curl.
    std::string_view response_header(const char* name) const {
        curl_header* header = nullptr;
        if (curl_easy_header(_easy.get(), name, 0, CURLH_HEADER, -1, &header) != CURLHE_OK) {
            return {};
        }
        return header->value;
    }

    arrow::Status pump(int64_t& phase_ns) {
        const auto start = Clock::now();
        auto status = poll(start);
        const auto elapsed = elapsed_ns(start);
        phase_ns += elapsed;
        _stats->io_ns += elapsed;
        // Both curl_multi_perform and curl_easy_pause can synchronously invoke receive().
        if (_receive_failure == ReceiveFailure::OUT_OF_MEMORY) {
            return arrow::Status::OutOfMemory("Cannot buffer ODPS HTTP ", _http_status, " response");
        }
        if (_receive_failure == ReceiveFailure::ERROR_BODY_TOO_LARGE) {
            return arrow::Status::IOError("ODPS split read HTTP ", _http_status, " error body exceeds ",
                                          kMaxErrorBodyBytes, " bytes");
        }
        return status;
    }

    arrow::Status poll(Clock::time_point start) {
        ARROW_RETURN_NOT_OK(check_cancelled());
        if (available() == 0 && _paused) {
            _paused = false;
            ARROW_RETURN_NOT_OK(curl_status(curl_easy_pause(_easy.get(), CURLPAUSE_CONT)));
        }
        while (available() == 0 && !_done) {
            int running = 0;
            ARROW_RETURN_NOT_OK(curl_status(curl_multi_perform(_multi.get(), &running)));
            int queued = 0;
            if (auto* message = curl_multi_info_read(_multi.get(), &queued)) {
                _done = true;
                _result = message->data.result;
            }
            if (available() == 0 && !_done) {
                if (running == 0) {
                    return arrow::Status::IOError("ODPS HTTP transfer ended without a result");
                }
                const auto remaining = _read_timeout - (Clock::now() - start);
                if (remaining <= Clock::duration::zero()) {
                    return arrow::Status::IOError("ODPS HTTP read idle timeout");
                }
                const int wait_ms =
                        std::min<int64_t>(100, std::chrono::ceil<std::chrono::milliseconds>(remaining).count());
                const auto rc = curl_multi_poll(_multi.get(), nullptr, 0, wait_ms, nullptr);
                ARROW_RETURN_NOT_OK(curl_status(rc));
                ARROW_RETURN_NOT_OK(check_cancelled());
            }
        }
        ARROW_RETURN_NOT_OK(curl_status(curl_easy_getinfo(_easy.get(), CURLINFO_RESPONSE_CODE, &_http_status)));
        if (_done && _result != CURLE_OK) {
            return arrow::Status::IOError("ODPS split read HTTP ", _http_status, " (curl ", static_cast<int>(_result),
                                          ")");
        }
        if (_http_status != 200) return arrow::Status::IOError("ODPS split read HTTP ", _http_status);
        return arrow::Status::OK();
    }

    const Clock::time_point _started;
    arrow::MemoryPool* const _pool;
    std::unique_ptr<CURL, decltype(&curl_easy_cleanup)> _easy{curl_easy_init(), curl_easy_cleanup};
    std::unique_ptr<CURLM, decltype(&curl_multi_cleanup)> _multi{curl_multi_init(), curl_multi_cleanup};
    curl_slist* _headers = nullptr;
    std::function<bool()> _cancelled;
    std::shared_ptr<Stats> _stats;
    std::chrono::seconds _read_timeout{};
    std::vector<uint8_t> _buffer;
    std::string _error_body;
    std::array<uint8_t, 8> _tail{};
    size_t _offset = 0;
    int64_t _position = 0;
    long _http_status = 0;
    CURLcode _result = CURLE_OK;
    ReceiveFailure _receive_failure = ReceiveFailure::NONE;
    bool _attached = false;
    bool _paused = false;
    bool _done = false;
    bool _extended_ipc = false;
    bool _read_eof = false;
};

OdpsRestReader::OdpsRestReader(std::shared_ptr<HttpInput> input, IpcReaderPtr reader,
                               std::optional<int64_t> remaining_rows)
        : _input(std::move(input)), _reader(std::move(reader)), _remaining_rows(remaining_rows) {}

auto OdpsRestReader::open_ipc_stream(const std::shared_ptr<HttpInput>& input) -> arrow::Result<IpcReaderPtr> {
    auto options = arrow::ipc::IpcReadOptions::Defaults();
    options.use_threads = false;
    options.memory_pool = input->pool();
    return arrow::ipc::RecordBatchStreamReader::Open(input, options);
}

auto OdpsRestReader::open_first_stream(const std::shared_ptr<HttpInput>& input) -> arrow::Result<IpcReaderPtr> {
    ARROW_RETURN_NOT_OK(input->read_response());
    // Extended IPC begins with a tag. read_next_batch opens each tagged stream.
    if (input->extended_ipc()) {
        return IpcReaderPtr{};
    }
    return open_ipc_stream(input);
}

arrow::Result<std::unique_ptr<OdpsRestReader>> OdpsRestReader::open(
        const OdpsReadSplit& split, std::string_view access_id, std::string_view access_key,
        std::function<bool()> cancelled, std::shared_ptr<Stats> stats, arrow::MemoryPool* pool) {
    if (!pool) return arrow::Status::Invalid("Missing ODPS Arrow memory pool");
    if (!stats) {
        return arrow::Status::Invalid("Missing ODPS reader statistics");
    }
    ARROW_RETURN_NOT_OK(validate(split, access_id, access_key));
    const auto started = Clock::now();
    for (int attempt = 1;; ++attempt) {
        auto input = std::make_shared<HttpInput>(cancelled, stats, pool, started);
        ARROW_RETURN_NOT_OK(input->check_cancelled());
        ARROW_RETURN_NOT_OK(input->start(split, access_id, access_key));
        ++stats->http_requests;
        auto opened = open_first_stream(input);
        if (opened.ok()) {
            stats->extended_ipc = input->extended_ipc();
            std::optional<int64_t> remaining_rows;
            if (!split.index) {
                remaining_rows = split.count;
            }
            return std::unique_ptr<OdpsRestReader>(
                    new OdpsRestReader(std::move(input), std::move(opened).ValueUnsafe(), remaining_rows));
        }
        const auto error = parse_tunnel_error(input->error_body(), access_id, access_key, split.session_id);
        auto delay = input->retry_delay(attempt, error.hold_ms);
        if (!delay) {
            const auto& status = opened.status();
            return input->with_request_id(error.detail.empty() ? status
                                                               : status.WithMessage(status.message(), error.detail));
        }
        ARROW_RETURN_NOT_OK(input->Close());
        const auto deadline = Clock::now() + *delay;
        while (Clock::now() < deadline) {
            ARROW_RETURN_NOT_OK(input->check_cancelled());
            const auto start = Clock::now();
            std::this_thread::sleep_until(std::min(deadline, start + std::chrono::milliseconds(100)));
            const auto elapsed = elapsed_ns(start);
            stats->retry_backoff_ns += elapsed;
            stats->io_ns += elapsed;
        }
    }
}

auto OdpsRestReader::read_next_batch() -> arrow::Result<BatchPtr> {
    for (;;) {
        ARROW_RETURN_NOT_OK(_input->check_cancelled());
        if (!_reader) {
            ARROW_ASSIGN_OR_RAISE(int tag, _input->next_stream_tag());
            if (tag < 0) {
                // A frame EOS does not indicate that all extended frames arrived.
                ARROW_RETURN_NOT_OK(_input->finish_http(false));
                _finished = true;
                return BatchPtr{};
            }
            // Only expose known data frames as rows, even if a new tag contains valid Arrow IPC.
            switch (tag) {
            case 1:
                _metrics_stream = false;
                break;
            case 2:
                _metrics_stream = true;
                break;
            default:
                return arrow::Status::IOError("Unsupported ODPS extended Arrow IPC tag: ", tag);
            }
            ARROW_ASSIGN_OR_RAISE(_reader, open_ipc_stream(_input));
        }
        ARROW_ASSIGN_OR_RAISE(auto next_batch, _reader->Next());
        if (next_batch) {
            if (_metrics_stream) {
                if (next_batch->num_rows() != 0) {
                    return arrow::Status::IOError("Unexpected data rows in ODPS metrics stream");
                }
                continue;
            }
            ARROW_RETURN_NOT_OK(next_batch->Validate());
            return next_batch;
        }
        ARROW_RETURN_NOT_OK(_input->finish_stream());
        if (!_input->extended_ipc()) {
            _finished = true;
            return BatchPtr{};
        }
        if (_metrics_stream) {
            collect_metrics(*_reader->schema(), _input->stats());
        }
        _reader.reset();
    }
}

arrow::Status OdpsRestReader::check_row_count(const arrow::RecordBatch* data) {
    if (!_remaining_rows) {
        return arrow::Status::OK();
    }
    if (!data && *_remaining_rows != 0) {
        return arrow::Status::IOError("ODPS ROW_OFFSET split returned too few rows: ", *_remaining_rows,
                                      " rows missing");
    } else if (data && data->num_rows() > *_remaining_rows) {
        return arrow::Status::IOError("ODPS ROW_OFFSET split returned too many rows: received ", data->num_rows(),
                                      " rows with ", *_remaining_rows, " remaining");
    } else if (data) {
        *_remaining_rows -= data->num_rows();
    }
    return arrow::Status::OK();
}

auto OdpsRestReader::next() -> arrow::Result<BatchPtr> {
    ARROW_RETURN_NOT_OK(_failure);
    if (_finished) {
        return BatchPtr{};
    }
    auto& stats = _input->stats();
    const auto io_before = stats.io_ns;
    const auto start = Clock::now();
    auto batch = read_next_batch();
    stats.decode_ns += elapsed_ns(start) - (stats.io_ns - io_before);
    _failure = _input->with_request_id(batch.ok() ? check_row_count(batch.ValueUnsafe().get()) : batch.status());
    if (!_failure.ok()) {
        static_cast<void>(_input->Close());
        return _failure;
    }
    if (*batch) {
        _input->record_batch((*batch)->num_rows());
        // Each stream has a fixed schema. A dictionary can serve many batches or be replaced.
        if (_reader->stats().num_dictionary_batches > 0) ++stats.dictionary_batches;
    }
    return batch;
}

} // namespace starrocks
