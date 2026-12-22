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

#include <Poco/Base64Encoder.h>
#include <Poco/HMACEngine.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/NetException.h>
#include <Poco/Net/SocketStream.h>
#include <Poco/Net/TCPServer.h>
#include <Poco/Net/TCPServerConnectionFactory.h>
#include <Poco/SHA1Engine.h>
#include <arrow/api.h>
#include <arrow/io/memory.h>
#include <arrow/ipc/writer.h>
#include <arrow/util/compression.h>
#include <arrow/util/key_value_metadata.h>
#include <curl/curl.h>
#include <fmt/format.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <future>
#include <initializer_list>
#include <iterator>
#include <mutex>
#include <new>
#include <optional>
#include <sstream>
#include <stop_token>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "cache/datacache.h"
#include "cache/disk_cache/block_cache.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "common/util/thrift_util.h"
#include "compute_env/global_dict/fragment_dict_state.h"
#include "compute_env/query/fragment_runtime_state.h"
#include "connector/hive/hive_connector.h"
#include "connector/hive/scanner/odps/odps_native_scanner.h"
#include "connector/hive/scanner/odps/odps_scanner_test_context.h"
#include "exprs/expr_context.h"
#include "exprs/expr_factory.h"
#include "runtime/descriptor_helper.h"
#include "runtime/runtime_state.h"
#include "types/timestamp_value.h"

namespace starrocks {
namespace {

using Reply = std::function<std::string(const Poco::Net::HTTPRequest&, std::string_view, int)>;
using AfterReply = std::function<void(Poco::Net::StreamSocket&)>;

struct TunnelScript {
    TunnelScript(Reply reply, AfterReply after_reply) : reply(std::move(reply)), after_reply(std::move(after_reply)) {}

    Reply reply;
    AfterReply after_reply;
    std::atomic<int> attempts{0};
};

class TunnelConnection final : public Poco::Net::TCPServerConnection {
public:
    TunnelConnection(const Poco::Net::StreamSocket& socket, std::shared_ptr<TunnelScript> script)
            : TCPServerConnection(socket), _script(std::move(script)) {}

    void run() override {
        socket().setReceiveTimeout(Poco::Timespan(3, 0));
        socket().setSendTimeout(Poco::Timespan(3, 0));
        Poco::Net::SocketStream stream(socket());
        Poco::Net::HTTPRequest request;
        request.read(stream);
        std::string body;
        if (request.getContentLength64() > 0) {
            body.resize(request.getContentLength64());
            stream.read(body.data(), body.size());
        }
        const auto response = _script->reply(request, body, ++_script->attempts);
        stream.write(response.data(), response.size());
        stream.flush();
        if (_script->after_reply) {
            _script->after_reply(socket());
        }
    }

private:
    std::shared_ptr<TunnelScript> _script;
};

class TunnelConnectionFactory final : public Poco::Net::TCPServerConnectionFactory {
public:
    explicit TunnelConnectionFactory(std::shared_ptr<TunnelScript> script) : _script(std::move(script)) {}

    Poco::Net::TCPServerConnection* createConnection(const Poco::Net::StreamSocket& socket) override {
        return new TunnelConnection(socket, _script);
    }

private:
    std::shared_ptr<TunnelScript> _script;
};

class LocalTunnel {
public:
    explicit LocalTunnel(Reply reply, AfterReply after_reply = {})
            : _script(std::make_shared<TunnelScript>(std::move(reply), std::move(after_reply))),
              _server(new TunnelConnectionFactory(_script),
                      Poco::Net::ServerSocket(Poco::Net::SocketAddress("127.0.0.1", 0))) {
        _server.start();
    }

    int attempts() const { return _script->attempts.load(); }

    OdpsReadSplit v1_split() const {
        OdpsReadSplit split;
        split.endpoint = "http://127.0.0.1:" + std::to_string(_server.port());
        split.session_id = "offline-session";
        split.table_data_resource = "/api/storage/v1/projects/local/schemas/default/tables/offline/data";
        split.index = 0;
        split.connect_timeout_s = 2;
        split.read_timeout_s = 2;
        return split;
    }

private:
    std::shared_ptr<TunnelScript> _script;
    Poco::Net::TCPServer _server;
};

enum class Framing { LENGTH, CHUNKED, CLOSE, TRUNCATED_CHUNKED };

std::string response(std::string_view body, Framing framing = Framing::LENGTH, int status = 200,
                     std::string_view headers = {}, bool keep_alive = false) {
    std::string wire = fmt::format("HTTP/1.1 {} Test\r\nConnection: {}\r\nX-ODPS-Request-Id: loopback\r\n{}", status,
                                   keep_alive ? "keep-alive" : "close", headers);
    if (framing == Framing::CHUNKED || framing == Framing::TRUNCATED_CHUNKED) {
        wire += "Transfer-Encoding: chunked\r\n\r\n";
        for (size_t start = 0; start < body.size(); start += 7001) {
            const auto part = body.substr(start, 7001);
            fmt::format_to(std::back_inserter(wire), "{:x}\r\n{}\r\n", part.size(), part);
        }
        if (framing == Framing::CHUNKED) {
            wire += "0\r\n\r\n";
        }
    } else {
        if (framing == Framing::LENGTH) {
            fmt::format_to(std::back_inserter(wire), "Content-Length: {}\r\n", body.size());
        }
        wire += "\r\n";
        wire.append(body);
    }
    return wire;
}

arrow::Result<std::string> ipc(std::initializer_list<int64_t> counts, bool write_eos = true,
                               arrow::Compression::type compression = arrow::Compression::UNCOMPRESSED,
                               int64_t first_id = 0, std::shared_ptr<arrow::KeyValueMetadata> metadata = nullptr) {
    auto schema = arrow::schema({arrow::field("id", arrow::int64())}, std::move(metadata));
    auto options = arrow::ipc::IpcWriteOptions::Defaults();
    if (compression != arrow::Compression::UNCOMPRESSED) {
        ARROW_ASSIGN_OR_RAISE(options.codec, arrow::util::Codec::Create(compression));
    }
    ARROW_ASSIGN_OR_RAISE(auto sink, arrow::io::BufferOutputStream::Create());
    ARROW_ASSIGN_OR_RAISE(auto writer, arrow::ipc::MakeStreamWriter(sink, schema, options));
    int64_t id = first_id;
    for (int64_t count : counts) {
        arrow::Int64Builder builder;
        ARROW_RETURN_NOT_OK(builder.Reserve(count));
        for (int64_t i = 0; i < count; ++i) {
            builder.UnsafeAppend(id++);
        }
        ARROW_ASSIGN_OR_RAISE(auto column, builder.Finish());
        ARROW_RETURN_NOT_OK(writer->WriteRecordBatch(*arrow::RecordBatch::Make(schema, count, {column})));
    }
    ARROW_RETURN_NOT_OK(writer->Close());
    ARROW_ASSIGN_OR_RAISE(auto buffer, sink->Finish());
    const auto size = write_eos ? buffer->size() : buffer->size() - 8;
    return std::string(reinterpret_cast<const char*>(buffer->data()), size);
}

arrow::Result<std::unique_ptr<OdpsRestReader>> open(
        const OdpsReadSplit& split, std::function<bool()> cancelled = {},
        std::shared_ptr<OdpsRestReader::Stats> stats = std::make_shared<OdpsRestReader::Stats>()) {
    return OdpsRestReader::open(split, "test-ak", "test-sk", std::move(cancelled), std::move(stats));
}

arrow::Status drain(arrow::Result<std::unique_ptr<OdpsRestReader>> result) {
    ARROW_ASSIGN_OR_RAISE(auto reader, std::move(result));
    for (;;) {
        ARROW_ASSIGN_OR_RAISE(auto batch, reader->next());
        if (!batch) {
            return arrow::Status::OK();
        }
    }
}

void expect_rows(OdpsRestReader& reader, std::initializer_list<int64_t> counts) {
    int64_t id = 0;
    for (int64_t count : counts) {
        auto batch = reader.next();
        ASSERT_TRUE(batch.ok()) << batch.status();
        ASSERT_NE(nullptr, *batch);
        ASSERT_EQ(count, (*batch)->num_rows());
        const auto& ids = static_cast<const arrow::Int64Array&>(*(*batch)->column(0));
        for (int64_t i = 0; i < count; ++i) {
            ASSERT_EQ(id++, ids.Value(i));
        }
    }
}

void expect_eof(OdpsRestReader& reader) {
    auto batch = reader.next();
    ASSERT_TRUE(batch.ok()) << batch.status();
    EXPECT_EQ(nullptr, *batch);
}

void expect_error(OdpsRestReader& reader, std::string_view message) {
    const auto error = reader.next().status();
    ASSERT_TRUE(error.IsIOError()) << error;
    EXPECT_NE(std::string::npos, error.message().find(message)) << error;
    EXPECT_NE(std::string::npos, error.message().find("request ID: loopback")) << error;
    EXPECT_EQ(error, reader.next().status());
}

class OdpsRestReaderTest : public testing::Test {
public:
    static void SetUpTestSuite() { ASSERT_EQ(CURLE_OK, curl_global_init(CURL_GLOBAL_DEFAULT)); }
    static void TearDownTestSuite() { curl_global_cleanup(); }
};

TEST_F(OdpsRestReaderTest, RejectsMixedSplitParametersBeforeSendingRequest) {
    LocalTunnel tunnel([](const auto&, auto, int) { return response(""); });
    auto split = tunnel.v1_split();
    split.count = 1;
    EXPECT_TRUE(open(split).status().IsInvalid());
    split.count = 0;
    split.offset = 1;
    EXPECT_TRUE(open(split).status().IsInvalid());
    EXPECT_EQ(0, tunnel.attempts());
}

TEST_F(OdpsRestReaderTest, RejectsInvalidEndpointAndResourceBeforeSendingRequest) {
    LocalTunnel tunnel([](const auto&, auto, int) { return response(""); });
    auto stats = std::make_shared<OdpsRestReader::Stats>();
    auto split = tunnel.v1_split();
    for (const auto* endpoint : {"ftp://localhost", "http://", "https:///missing", "http://user@localhost",
                                 "http://local\thost", "https://localhost\\path", "http://localhost?query"}) {
        split.endpoint = endpoint;
        EXPECT_TRUE(open(split, {}, stats).status().IsInvalid()) << endpoint;
    }
    split = tunnel.v1_split();
    for (const auto* suffix : {"\r", "\n", "?", "#"}) {
        split.table_data_resource = tunnel.v1_split().table_data_resource + suffix;
        EXPECT_TRUE(open(split, {}, stats).status().IsInvalid());
    }
    EXPECT_EQ(0, stats->http_requests);
}

void expect_authorization(const Poco::Net::HTTPRequest& request, const std::string& canonical_resource) {
    const auto date = request.get("Date", "");
    EXPECT_FALSE(date.empty());
    Poco::HMACEngine<Poco::SHA1Engine> mac("test-sk");
    mac.update("GET\n\n\n" + date + "\n" + canonical_resource);
    const auto& digest = mac.digest();
    std::ostringstream encoded;
    Poco::Base64Encoder encoder(encoded);
    encoder.write(reinterpret_cast<const char*>(digest.data()), digest.size());
    encoder.close();
    EXPECT_EQ("ODPS test-ak:" + encoded.str(), request.get("Authorization", ""));
}

StatusOr<std::unique_ptr<OdpsNativeScanner>> make_scanner(
        const LocalTunnel& tunnel, std::stop_token scan_stop = {},
        const TCloudConfiguration& cloud = OdpsScannerTestContext::cloud_configuration()) {
    const auto split = tunnel.v1_split();
    return OdpsNativeScanner::create({{"split_policy", "size"},
                                      {"split_index", "0"},
                                      {"tunnel_endpoint", split.endpoint},
                                      {"table_data_resource", split.table_data_resource},
                                      {"session_id", split.session_id}},
                                     &cloud, std::move(scan_stop));
}

TEST_F(OdpsRestReaderTest, RejectsIncompleteCloudCredentialsBeforeSendingRequest) {
    LocalTunnel tunnel([](const auto&, auto, int) { return response(""); });
    for (const auto* missing : {"aliyun.oss.access_key", "aliyun.oss.secret_key"}) {
        auto cloud = OdpsScannerTestContext::cloud_configuration();
        cloud.cloud_properties.erase(missing);
        auto scanner = make_scanner(tunnel, {}, cloud);
        ASSERT_TRUE(scanner.ok()) << scanner.status();
        RuntimeState state;
        state.set_chunk_size(4096);
        OdpsScannerTestContext params;
        ASSERT_TRUE((*scanner)->init(&state, &params).ok());
        const auto status = (*scanner)->do_open(&state);
        EXPECT_TRUE(status.is_io_error()) << status;
        EXPECT_NE(std::string::npos, status.to_string().find("Missing or invalid ODPS credentials"));
    }
    EXPECT_EQ(0, tunnel.attempts());
}

// Slot 0 is the physical ___count___ column in the filtered scan.
TExpr count_greater_than(int64_t threshold) {
    TExprNode gt;
    gt.__set_node_type(TExprNodeType::BINARY_PRED);
    gt.__set_child_type(TPrimitiveType::BIGINT);
    gt.__set_type(TYPE_BOOLEAN_DESC.to_thrift());
    gt.__set_opcode(TExprOpcode::GT);
    gt.__set_num_children(2);
    TExprNode column;
    column.__set_node_type(TExprNodeType::SLOT_REF);
    column.__set_type(TYPE_BIGINT_DESC.to_thrift());
    TSlotRef ref;
    ref.__set_slot_id(0);
    ref.__set_tuple_id(0);
    column.__set_slot_ref(ref);
    TExprNode literal;
    literal.__set_node_type(TExprNodeType::INT_LITERAL);
    literal.__set_type(TYPE_BIGINT_DESC.to_thrift());
    TIntLiteral value;
    value.__set_value(threshold);
    literal.__set_int_literal(value);
    TExpr expr;
    expr.__set_nodes({gt, column, literal});
    return expr;
}

void check_hive_scan(const std::vector<std::string>& names, std::optional<int64_t> row_offset = {},
                     const TExpr* predicate = nullptr, int filtered = 0) {
    // The standalone connector test binary does not install the process block cache.
    auto* cache = DataCache::GetInstance();
    const bool install_cache = cache->block_cache() == nullptr;
    if (install_cache) cache->set_block_cache(std::make_shared<BlockCache>());
    DeferOp restore_cache([&] {
        if (install_cache) cache->set_block_cache(nullptr);
    });
    SCOPED_TRACE(names.empty() ? "empty projection" : names.front());
    TDescriptorTableBuilder builder;
    TTupleDescriptorBuilder tuple;
    arrow::FieldVector fields;
    arrow::ArrayVector arrays;
    for (int i = 0; i < names.size(); ++i) {
        tuple.add_slot(TSlotDescriptorBuilder().column_name(names[i]).id(i).nullable(true).type(TYPE_BIGINT).build());
        arrow::Int64Builder values;
        ASSERT_TRUE(values.AppendValues({100 + i, 200 + i, 300 + i}).ok());
        auto array = values.Finish();
        ASSERT_TRUE(array.ok());
        fields.push_back(arrow::field(names[i], arrow::int64()));
        arrays.push_back(*array);
    }
    tuple.build(&builder);
    auto descriptors = builder.desc_tbl();
    TTableDescriptor table;
    table.__set_id(1);
    table.__set_tableType(TTableType::ODPS_TABLE);
    table.__set_hdfsTable(THdfsTable());
    descriptors.__set_tableDescriptors({table});
    descriptors.tupleDescriptors[0].__set_tableId(1);

    std::reverse(fields.begin(), fields.end());
    std::reverse(arrays.begin(), arrays.end());
    auto batch = arrow::RecordBatch::Make(arrow::schema(fields), 3, arrays);
    auto sink = arrow::io::BufferOutputStream::Create().ValueOrDie();
    auto writer = arrow::ipc::MakeStreamWriter(sink, batch->schema()).ValueOrDie();
    ASSERT_TRUE(writer->WriteRecordBatch(*batch).ok());
    ASSERT_TRUE(writer->Close().ok());
    auto body = sink->Finish().ValueOrDie()->ToString();
    LocalTunnel tunnel([&](const auto& request, auto, int) {
        expect_authorization(request, request.getURI());
        if (row_offset) {
            EXPECT_NE(std::string::npos, request.getURI().find(fmt::format("row_index={}", *row_offset)));
            EXPECT_NE(std::string::npos, request.getURI().find("row_count=3"));
            EXPECT_EQ(std::string::npos, request.getURI().find("split_index="));
        }
        return response(body);
    });
    const auto split = tunnel.v1_split();
    THdfsScanRange range;
    range.__set_file_length(1);
    range.__set_length(1);
    range.__set_use_odps_jni_reader(false);
    range.__set_odps_split_infos({{"tunnel_endpoint", split.endpoint},
                                  {"table_data_resource", split.table_data_resource},
                                  {"session_id", split.session_id}});
    auto& info = range.odps_split_infos;
    if (row_offset) {
        info["split_policy"] = "row_offset";
        info["start_index"] = std::to_string(*row_offset);
        info["num_record"] = "3";
    } else {
        info["split_policy"] = "size";
        info["split_index"] = "0";
    }
    ThriftSerializer serializer(false, 1024);
    uint32_t length;
    uint8_t* bytes;
    ASSERT_TRUE(serializer.serialize(&range, &length, &bytes).ok());
    THdfsScanRange decoded;
    ASSERT_TRUE(deserialize_thrift_msg(bytes, &length, TProtocolType::BINARY, &decoded).ok());
    ASSERT_TRUE(decoded.__isset.use_odps_jni_reader);
    ASSERT_FALSE(decoded.use_odps_jni_reader);

    FragmentDictState dict;
    pipeline::FragmentRuntimeState fragment;
    fragment.set_pred_tree_params({true, true});
    RuntimeState state(TUniqueId(), TQueryOptions(), TQueryGlobals(), nullptr);
    state.set_fragment_dict_state(&dict);
    state.set_fragment_runtime_state(&fragment);
    state.init_instance_mem_tracker();
    state.set_chunk_size(2);
    DescriptorTbl* tbl = nullptr;
    ASSERT_TRUE(DescriptorTbl::create(&state, state.obj_pool(), descriptors, &tbl, 2).ok());
    state.set_desc_tbl(tbl);
    THdfsScanNode node;
    node.__set_tuple_id(0);
    node.__set_cloud_configuration(OdpsScannerTestContext::cloud_configuration());
    connector::HiveDataSourceProvider provider(0, node);
    TScanRange scan;
    scan.__set_hdfs_scan_range(decoded);
    RuntimeProfile profile("ODPS");
    ExprContext* filter = nullptr;
    DeferOp close_filter([&] {
        if (filter) filter->close(&state);
    });
    auto source = provider.create_data_source(scan);
    if (predicate) {
        ASSERT_TRUE(ExprFactory::create_expr_tree(state.obj_pool(), *predicate, &filter, nullptr).ok());
        ASSERT_TRUE(filter->prepare(&state).ok());
        ASSERT_TRUE(filter->open(&state).ok());
        source->set_predicates({filter});
    }
    source->set_runtime_profile(&profile);
    DeferOp close([&] { source->close(&state); });
    auto status = source->open(&state);
    if (names.empty()) {
        EXPECT_TRUE(status.is_invalid_argument()) << status;
        EXPECT_EQ(0, tunnel.attempts());
        return;
    }
    ASSERT_TRUE(status.ok()) << status;
    int rows = 0;
    for (;;) {
        ChunkPtr chunk;
        status = source->get_next(&state, &chunk);
        if (status.is_end_of_file()) break;
        ASSERT_TRUE(status.ok()) << status;
        ASSERT_GT(chunk->num_rows(), 0);
        for (int i = 0; i < names.size(); ++i) {
            const auto& column = chunk->get_column_by_slot_id(i);
            ASSERT_EQ(chunk->num_rows(), column->size());
            for (int j = 0; j < chunk->num_rows(); ++j) {
                EXPECT_EQ((filtered + rows + j + 1) * 100 + i, column->get(j).get_int64()) << names[i];
            }
        }
        rows += chunk->num_rows();
    }
    EXPECT_EQ(3 - filtered, rows);
    EXPECT_EQ(rows, source->num_rows_read());
    EXPECT_EQ(3, source->raw_rows_read());
    EXPECT_EQ(1, tunnel.attempts());
    EXPECT_GT(source->estimated_mem_usage(), 3 * names.size() * sizeof(int64_t));
}

TEST_F(OdpsRestReaderTest, RoutesThriftRangesThroughHiveWithoutSynthesizingPhysicalColumns) {
    check_hive_scan({});
    check_hive_scan({"_row_id"});
    check_hive_scan({"___count___"});
    check_hive_scan({"id", "_pos", "_row_source_id", "_scan_range_id", "_last_updated_sequence_number", "_row_id",
                     "___count___"});
}

TEST_F(OdpsRestReaderTest, FiltersPhysicalCountAfterValidatingUnfilteredRowRange) {
    // Filtering out the entire first chunk must not end the split or change the expected wire row count.
    auto predicate = count_greater_than(250);
    check_hive_scan({"___count___", "id"}, 7, &predicate, 2);
    auto reject_all = count_greater_than(300);
    check_hive_scan({"___count___", "id"}, 0, &reject_all, 3);
}

TEST_F(OdpsRestReaderTest, TimesFirstNonemptyBatchAndReleasesBorrowedPoolBuffers) {
    auto body = ipc({0, 4096}, true, arrow::Compression::ZSTD);
    ASSERT_TRUE(body.ok());
    LocalTunnel tunnel([&](const auto&, auto, int) { return response(*body); });
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    auto stats = std::make_shared<OdpsRestReader::Stats>();
    {
        auto reader = OdpsRestReader::open(tunnel.v1_split(), "test-ak", "test-sk", {}, stats, &pool);
        ASSERT_TRUE(reader.ok()) << reader.status();
        expect_rows(**reader, {0});
        EXPECT_EQ(0, stats->first_batch_ns);
        expect_rows(**reader, {4096});
        EXPECT_EQ(2, stats->arrow_batches);
        EXPECT_GT(stats->first_batch_ns, 0);
        EXPECT_GE(pool.max_memory(), 4096 * sizeof(int64_t));
        expect_eof(**reader);
    }
    EXPECT_EQ(0, pool.bytes_allocated());
}

TEST_F(OdpsRestReaderTest, RetainsReturnedBatchUntilConsumerReleasesItAfterFailureOrCancellation) {
    auto data = ipc({4096}, true, arrow::Compression::ZSTD);
    ASSERT_TRUE(data.ok());
    const auto body = "\x01" + *data + "\x03";
    LocalTunnel tunnel([&](const auto&, auto, int) {
        return response(body, Framing::CHUNKED, 200, "Extended-Arrow-IPC-Enabled: true\r\n");
    });
    arrow::ProxyMemoryPool pool(arrow::default_memory_pool());
    for (bool cancel : {false, true}) {
        SCOPED_TRACE(cancel);
        bool stopped = false;
        auto stats = std::make_shared<OdpsRestReader::Stats>();
        auto reader = OdpsRestReader::open(
                tunnel.v1_split(), "test-ak", "test-sk", [&] { return stopped; }, stats, &pool);
        ASSERT_TRUE(reader.ok()) << reader.status();
        auto first = (*reader)->next();
        ASSERT_TRUE(first.ok()) << first.status();
        ASSERT_NE(nullptr, *first);
        stopped = cancel;
        auto status = (*reader)->next().status();
        ASSERT_TRUE(cancel ? status.IsCancelled() : status.IsIOError()) << status;
        EXPECT_EQ(status, (*reader)->next().status());
        EXPECT_EQ(1, stats->arrow_batches);
        EXPECT_EQ(1, stats->http_requests);
        reader->reset();
        EXPECT_GT(pool.bytes_allocated(), 0);
        ASSERT_EQ(4096, (*first)->num_rows());
        EXPECT_EQ(4095, static_cast<const arrow::Int64Array&>(*(*first)->column(0)).Value(4095));
        first->reset();
        EXPECT_EQ(0, pool.bytes_allocated());
    }
    EXPECT_EQ(2, tunnel.attempts());
}

TEST_F(OdpsRestReaderTest, BoundsArrowBatchIndependentlyOfOutputChunkSize) {
    auto body = ipc({});
    ASSERT_TRUE(body.ok()) << body.status();
    const std::pair<int, int> cases[] = {{4096, 8192},   {8192, 8192},   {16384, 16384}, {20000, 20000},
                                         {20001, 20000}, {24576, 20000}, {65535, 20000}};
    for (const auto& [chunk_rows, batch_rows] : cases) {
        SCOPED_TRACE(chunk_rows);
        LocalTunnel tunnel([&](const auto& request, auto, int) {
            EXPECT_NE(std::string::npos, request.getURI().find("max_batch_raw_size=4194304"));
            EXPECT_NE(std::string::npos, request.getURI().find(fmt::format("max_batch_rows={}&", batch_rows)));
            return response(*body);
        });
        auto scanner = make_scanner(tunnel);
        ASSERT_TRUE(scanner.ok()) << scanner.status();
        RuntimeState state;
        state.set_chunk_size(chunk_rows);
        OdpsScannerTestContext params;
        ASSERT_TRUE((*scanner)->init(&state, &params).ok());
        ASSERT_TRUE((*scanner)->do_open(&state).ok());
        EXPECT_EQ(chunk_rows, state.chunk_size());
        (*scanner)->do_close(&state);
    }
}

TEST_F(OdpsRestReaderTest, ReportsHttpBodySeparatelyFromDecodedScanBytes) {
    auto body = ipc({}, false);
    ASSERT_TRUE(body.ok()) << body.status();
    LocalTunnel tunnel([&](const auto&, auto, int) { return response(*body); });
    auto scanner = make_scanner(tunnel);
    ASSERT_TRUE(scanner.ok()) << scanner.status();
    RuntimeState state;
    state.set_chunk_size(4096);
    OdpsScannerTestContext params;
    ASSERT_TRUE((*scanner)->init(&state, &params).ok());
    auto status = (*scanner)->do_open(&state);
    ASSERT_TRUE(status.ok()) << status;
    RuntimeProfile profile("ODPS");
    HdfsScannerProfile scan_profile{};
    scan_profile.runtime_profile = &profile;
    (*scanner)->do_update_counter(&scan_profile);
    auto* counter = profile.get_counter("OdpsHttpBodyBytes");
    ASSERT_NE(nullptr, counter);
    EXPECT_EQ(body->size(), counter->value());
    ASSERT_NE(nullptr, profile.get_counter("OdpsHttpRequests"));
    EXPECT_EQ(1, profile.get_counter("OdpsHttpRequests")->value());
    ASSERT_NE(nullptr, profile.get_counter("OdpsArrowBatches"));
    EXPECT_EQ(0, profile.get_counter("OdpsArrowBatches")->value());
    EXPECT_EQ(nullptr, profile.get_counter("OdpsRateLimitTime"));
    EXPECT_EQ(0, (*scanner)->num_bytes_read());
    (*scanner)->do_close(&state);
}

void bind_odps_table(RuntimeState* state, OdpsScannerTestContext* params, const std::string& zone,
                     std::initializer_list<TSlotDescriptor> slots) {
    TDescriptorTableBuilder builder;
    TTupleDescriptorBuilder tuple;
    for (const auto& slot : slots) tuple.add_slot(slot);
    tuple.build(&builder);
    auto descriptors = builder.desc_tbl();
    TTableDescriptor table;
    table.__set_id(1);
    table.__set_tableType(TTableType::ODPS_TABLE);
    THdfsTable hdfs;
    hdfs.__set_time_zone(zone);
    table.__set_hdfsTable(hdfs);
    descriptors.__set_tableDescriptors({table});
    descriptors.tupleDescriptors[0].__set_tableId(1);
    DescriptorTbl* tbl = nullptr;
    ASSERT_TRUE(DescriptorTbl::create(state, state->obj_pool(), descriptors, &tbl, state->chunk_size()).ok());
    params->tuple_desc = tbl->get_tuple_descriptor(0);
    ASSERT_NE(nullptr, params->tuple_desc);
    params->materialize_slots = params->tuple_desc->slots();
}

TEST_F(OdpsRestReaderTest, RejectsUnresolvableSessionTimeZoneBeforeOpeningTunnel) {
    LocalTunnel tunnel([](const auto&, auto, int) { return response(""); });
    for (auto zone : {"Missing/Region", "UTC+", "GMT+18:01", "+08:60", "-01:0203", "+0800001", "+18:00:01", "-19:00",
                      "+0x:00", "+08:00:60", "-03:0-"}) {
        SCOPED_TRACE(zone);
        auto scanner = make_scanner(tunnel);
        ASSERT_TRUE(scanner.ok()) << scanner.status();
        TQueryGlobals globals;
        globals.__set_time_zone("UTC");
        RuntimeState state(globals);
        OdpsScannerTestContext params;
        ASSERT_NO_FATAL_FAILURE(bind_odps_table(
                &state, &params, zone, {TSlotDescriptorBuilder().id(0).column_name("t").type(TYPE_DATETIME).build()}));
        ASSERT_TRUE((*scanner)->init(&state, &params).ok());
        EXPECT_TRUE((*scanner)->do_open(&state).is_invalid_argument());
    }
    EXPECT_EQ(0, tunnel.attempts());
}

TEST_F(OdpsRestReaderTest, ReadsReplacementDictionariesAcrossChunksUsingSessionTimeZone) {
    auto make_body = []() -> arrow::Result<std::string> {
        auto timestamp = arrow::timestamp(arrow::TimeUnit::MILLI, "UTC");
        auto schema = arrow::schema(
                {arrow::field("s", arrow::dictionary(arrow::int32(), arrow::utf8())), arrow::field("t", timestamp)});
        auto options = arrow::ipc::IpcWriteOptions::Defaults();
        ARROW_ASSIGN_OR_RAISE(options.codec, arrow::util::Codec::Create(arrow::Compression::ZSTD));
        ARROW_ASSIGN_OR_RAISE(auto sink, arrow::io::BufferOutputStream::Create());
        ARROW_ASSIGN_OR_RAISE(auto writer, arrow::ipc::MakeStreamWriter(sink, schema, options));
        for (std::string_view label : {"first", "second"}) {
            // Reuse dictionary index 0 for a different string without changing the schema.
            arrow::Dictionary32Builder<arrow::StringType> strings;
            ARROW_RETURN_NOT_OK(strings.Append(label));
            ARROW_RETURN_NOT_OK(strings.AppendNull());
            ARROW_RETURN_NOT_OK(strings.Append(label));
            ARROW_ASSIGN_OR_RAISE(auto encoded, strings.Finish());
            arrow::TimestampBuilder times(timestamp, arrow::default_memory_pool());
            // 1990-07-01 00:00 UTC. The Shanghai offset was +09:00 during DST.
            ARROW_RETURN_NOT_OK(times.AppendValues({646790400000, 646790400000, 646790400000}));
            ARROW_ASSIGN_OR_RAISE(auto epochs, times.Finish());
            ARROW_RETURN_NOT_OK(writer->WriteRecordBatch(*arrow::RecordBatch::Make(schema, 3, {encoded, epochs})));
        }
        ARROW_RETURN_NOT_OK(writer->Close());
        ARROW_ASSIGN_OR_RAISE(auto buffer, sink->Finish());
        return buffer->ToString();
    };
    auto data = make_body();
    auto metrics = ipc({});
    ASSERT_TRUE(data.ok()) << data.status();
    ASSERT_TRUE(metrics.ok()) << metrics.status();
    struct Case {
        const char* query_zone;
        const char* zone;
        const char* expected;
        bool extended;
    };
    const Case cases[] = {
            {"PRC", "Asia/Shanghai", "1990-07-01 09:00:00", true},
            {"CST", "Asia/Shanghai", "1990-07-01 09:00:00", false},
            {"UTC+08:00", "+08:00", "1990-07-01 08:00:00", true},
            {"GMT+8", "+08:00", "1990-07-01 08:00:00", false},
            {"+08", "+08:00", "1990-07-01 08:00:00", true},
            {"Asia/Shanghai", "Z", "1990-07-01 00:00:00", false},
            {"UT-0530", "-05:30", "1990-06-30 18:30:00", true},
            {"UTC", "-02:30:01", "1990-06-30 21:29:59", false},
            {"+180000", "+18:00", "1990-07-01 18:00:00", true},
            {"-05:30", "", "1990-06-30 18:30:00", false},
    };
    for (const auto& [query_zone, zone, expected, extended] : cases) {
        SCOPED_TRACE(query_zone);
        const auto body = extended ? "\x01" + *data + "\x02" + *metrics : *data;
        LocalTunnel tunnel([&](const auto&, auto, int) {
            return response(body, Framing::CHUNKED, 200, extended ? "Extended-Arrow-IPC-Enabled: true\r\n" : "");
        });
        auto scanner = make_scanner(tunnel);
        ASSERT_TRUE(scanner.ok()) << scanner.status();
        TQueryGlobals globals;
        globals.__set_time_zone(query_zone);
        RuntimeState state(globals);
        state.set_chunk_size(2);
        OdpsScannerTestContext params;
        ASSERT_NO_FATAL_FAILURE(bind_odps_table(
                &state, &params, zone,
                {TSlotDescriptorBuilder().id(0).column_name("s").string_type(16).nullable(true).build(),
                 TSlotDescriptorBuilder().id(1).column_name("t").type(TYPE_DATETIME).nullable(true).build()}));
        ASSERT_TRUE((*scanner)->init(&state, &params).ok());
        ASSERT_TRUE((*scanner)->do_open(&state).ok());
        auto chunk = std::make_shared<Chunk>();
        for (auto* slot : params.materialize_slots) {
            chunk->append_column(ColumnHelper::create_column(slot->type(), true), slot->id());
        }
        for (const char* label : {"first", "second"}) {
            for (int rows : {2, 1}) {
                chunk->reset();
                auto status = (*scanner)->do_get_next(&state, &chunk);
                ASSERT_TRUE(status.ok()) << status;
                ASSERT_EQ(rows, chunk->num_rows());
                const auto& values = chunk->get_column_by_slot_id(0);
                EXPECT_EQ(label, values->get(0).get_slice().to_string());
                if (rows == 2) {
                    EXPECT_TRUE(values->get(1).is_null());
                }
                EXPECT_EQ(expected, chunk->get_column_by_slot_id(1)->get(0).get_timestamp().to_string());
            }
        }
        chunk->reset();
        EXPECT_TRUE((*scanner)->do_get_next(&state, &chunk).is_end_of_file());
        RuntimeProfile profile("ODPS");
        HdfsScannerProfile scan_profile{};
        scan_profile.runtime_profile = &profile;
        (*scanner)->do_update_counter(&scan_profile);
        ASSERT_NE(nullptr, profile.get_counter("OdpsExtendedIpcSplits"));
        ASSERT_NE(nullptr, profile.get_counter("OdpsDictionaryBatches"));
        EXPECT_EQ(extended ? 1 : 0, profile.get_counter("OdpsExtendedIpcSplits")->value());
        // Two data batches, four chunks. Metrics frames are not data batches.
        EXPECT_EQ(2, profile.get_counter("OdpsDictionaryBatches")->value());
        (*scanner)->do_close(&state);
    }
}

TEST_F(OdpsRestReaderTest, CountsNestedDictionaryBatchesOnlyWithinTheirIpcStream) {
    auto nested_stream = []() -> arrow::Result<std::string> {
        auto items = std::make_shared<arrow::Dictionary32Builder<arrow::StringType>>();
        arrow::ListBuilder lists(arrow::default_memory_pool(), items);
        ARROW_RETURN_NOT_OK(lists.Append());
        ARROW_RETURN_NOT_OK(items->Append("x"));
        ARROW_ASSIGN_OR_RAISE(auto values, lists.Finish());
        auto schema = arrow::schema({arrow::field("a", values->type())});
        auto batch = arrow::RecordBatch::Make(schema, 1, {values});
        ARROW_ASSIGN_OR_RAISE(auto sink, arrow::io::BufferOutputStream::Create());
        ARROW_ASSIGN_OR_RAISE(auto writer, arrow::ipc::MakeStreamWriter(sink, schema));
        ARROW_RETURN_NOT_OK(writer->WriteRecordBatch(*batch));
        ARROW_RETURN_NOT_OK(writer->WriteRecordBatch(*batch));
        ARROW_RETURN_NOT_OK(writer->Close());
        ARROW_ASSIGN_OR_RAISE(auto buffer, sink->Finish());
        return buffer->ToString();
    };
    auto nested = nested_stream();
    auto plain = ipc({1});
    ASSERT_TRUE(nested.ok()) << nested.status();
    ASSERT_TRUE(plain.ok()) << plain.status();
    LocalTunnel tunnel([&](const auto&, auto, int) {
        return response("\x01" + *nested + "\x01" + *plain, Framing::CHUNKED, 200,
                        "Extended-Arrow-IPC-Enabled: true\r\n");
    });
    auto stats = std::make_shared<OdpsRestReader::Stats>();
    auto status = drain(open(tunnel.v1_split(), {}, stats));
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_TRUE(stats->extended_ipc);
    EXPECT_EQ(3, stats->arrow_batches);
    EXPECT_EQ(2, stats->dictionary_batches);
}

TEST_F(OdpsRestReaderTest, TracksPeakDecodedBatchAcrossChunkSlicesSplitsAndProfiles) {
    auto scan = [](RuntimeProfile* profile, std::initializer_list<int64_t> batches) {
        auto body = ipc(batches, true, arrow::Compression::ZSTD);
        ASSERT_TRUE(body.ok()) << body.status();
        LocalTunnel tunnel([&](const auto&, auto, int) { return response(*body); });
        auto scanner = make_scanner(tunnel);
        ASSERT_TRUE(scanner.ok()) << scanner.status();
        RuntimeState state;
        state.set_chunk_size(2);
        SlotDescriptor id(TSlotDescriptorBuilder().id(0).column_name("id").type(TYPE_BIGINT).nullable(false).build());
        OdpsScannerTestContext params;
        params.materialize_slots.push_back(&id);
        ASSERT_TRUE((*scanner)->init(&state, &params).ok());
        ASSERT_TRUE((*scanner)->do_open(&state).ok());
        auto chunk = std::make_shared<Chunk>();
        chunk->append_column(ColumnHelper::create_column(id.type(), false), id.id());
        int64_t rows = 0;
        for (int64_t count : batches) {
            for (int64_t i = 0; i < count; i += state.chunk_size()) {
                chunk->reset();
                ASSERT_TRUE((*scanner)->do_get_next(&state, &chunk).ok());
                ASSERT_EQ(std::min<int64_t>(count - i, state.chunk_size()), chunk->num_rows());
            }
            rows += count;
        }
        chunk->reset();
        ASSERT_TRUE((*scanner)->do_get_next(&state, &chunk).is_end_of_file());
        EXPECT_EQ(rows * 8, (*scanner)->num_bytes_read());
        HdfsScannerProfile scan_profile{};
        scan_profile.runtime_profile = profile;
        (*scanner)->do_update_counter(&scan_profile);
        (*scanner)->do_close(&state);
    };

    // IPC contains one non-null INT64 column. A smaller split reuses the first I/O slot.
    RuntimeProfile first("ODPS");
    RuntimeProfile second("ODPS");
    constexpr auto kPoolPeak = "OdpsPeakArrowPoolBytes";
    scan(&first, {2, 8, 1});
    ASSERT_NE(nullptr, first.get_counter(kPoolPeak));
    const auto first_peak = first.get_counter(kPoolPeak)->value();
    EXPECT_GE(first_peak, 64);
    scan(&first, {3});
    EXPECT_EQ(first_peak, first.get_counter(kPoolPeak)->value());
    scan(&second, {4});
    constexpr auto kPeak = "OdpsPeakArrowBatchBytes";
    ASSERT_NE(nullptr, first.get_counter(kPeak));
    EXPECT_EQ(64, first.get_counter(kPeak)->value());
    ObjectPool pool;
    std::vector<RuntimeProfile*> profiles{&first, &second};
    auto* merged = RuntimeProfile::merge_isomorphic_profiles(&pool, profiles, false);
    auto* peak = merged->get_counter(kPeak);
    ASSERT_NE(nullptr, peak);
    EXPECT_EQ(48, peak->value());
    EXPECT_EQ(64, peak->max_value());
    ASSERT_NE(nullptr, merged->get_counter(kPoolPeak));
    ASSERT_NE(nullptr, second.get_counter(kPoolPeak));
    EXPECT_EQ(std::max(first_peak, second.get_counter(kPoolPeak)->value()),
              merged->get_counter(kPoolPeak)->max_value());
    // The first attempt of each split must not count as a retry on a shared profile.
    ASSERT_NE(nullptr, merged->get_counter("OdpsHttpRetries"));
    EXPECT_EQ(0, merged->get_counter("OdpsHttpRetries")->value());
}

int64_t counter_value(RuntimeProfile& profile, const char* name) {
    auto* counter = profile.get_counter(name);
    EXPECT_NE(nullptr, counter) << name;
    return counter ? counter->value() : -1;
}

void profile_empty_split(const LocalTunnel& tunnel, RuntimeProfile& profile) {
    auto scanner = make_scanner(tunnel);
    ASSERT_TRUE(scanner.ok()) << scanner.status();
    RuntimeState state;
    state.set_chunk_size(4096);
    OdpsScannerTestContext params;
    ASSERT_TRUE((*scanner)->init(&state, &params).ok());
    ASSERT_TRUE((*scanner)->do_open(&state).ok());
    auto chunk = std::make_shared<Chunk>();
    ASSERT_TRUE((*scanner)->do_get_next(&state, &chunk).is_end_of_file());
    HdfsScannerProfile counters{};
    counters.runtime_profile = &profile;
    (*scanner)->do_update_counter(&counters);
    EXPECT_EQ((*scanner)->io_time_spent(),
              counter_value(profile, "OdpsHttpResponseTime") + counter_value(profile, "OdpsHttpBodyReadTime") +
                      counter_value(profile, "OdpsHttpFinishTime") + counter_value(profile, "OdpsRetryBackoffTime"));
    EXPECT_GT((*scanner)->io_time_spent(), counter_value(profile, "OdpsRetryBackoffTime"));
    (*scanner)->do_close(&state);
}

TEST_F(OdpsRestReaderTest, DistinguishesMissingMetricsFromExplicitZero) {
    auto metrics = ipc({}, true, arrow::Compression::UNCOMPRESSED, 0,
                       arrow::key_value_metadata({"rate_limit_duration_us"}, {"0"}));
    ASSERT_TRUE(metrics.ok()) << metrics.status();
    LocalTunnel tunnel([&](const auto&, auto, int) {
        return response("\x02" + *metrics, Framing::LENGTH, 200, "Extended-Arrow-IPC-Enabled: true\r\n");
    });
    RuntimeProfile profile("ODPS");
    ASSERT_NO_FATAL_FAILURE(profile_empty_split(tunnel, profile));
    EXPECT_EQ(nullptr, profile.get_counter("OdpsServerProcessingTime"));
    EXPECT_EQ(0, counter_value(profile, "OdpsServerProcessingSamples"));
    EXPECT_EQ(0, counter_value(profile, "OdpsRateLimitTime"));
    EXPECT_EQ(1, counter_value(profile, "OdpsRateLimitSamples"));
}

TEST_F(OdpsRestReaderTest, ProfilesRetryAndMetricsThroughScannerEvenWithoutDataBatches) {
    auto metrics =
            ipc({}, true, arrow::Compression::UNCOMPRESSED, 0,
                arrow::key_value_metadata({"server_processing_duration_us", "rate_limit_duration_us"}, {"75", "6"}));
    ASSERT_TRUE(metrics.ok()) << metrics.status();
    LocalTunnel tunnel([&](const auto&, auto, int attempt) {
        if (attempt == 1) {
            return response("", Framing::LENGTH, 503);
        }
        return response("\x02" + *metrics, Framing::LENGTH, 200, "Extended-Arrow-IPC-Enabled: true\r\n");
    });
    RuntimeProfile profile("ODPS");
    ASSERT_NO_FATAL_FAILURE(profile_empty_split(tunnel, profile));
    EXPECT_EQ(2, counter_value(profile, "OdpsHttpRequests"));
    EXPECT_EQ(1, counter_value(profile, "OdpsHttpRetries"));
    EXPECT_EQ(0, counter_value(profile, "OdpsArrowFirstBatchTime"));
    EXPECT_GT(counter_value(profile, "OdpsHttpResponseTime"), 0);
    EXPECT_GT(counter_value(profile, "OdpsArrowDecodeTime"), 0);
    EXPECT_EQ(0, counter_value(profile, "OdpsArrowBatches"));
    EXPECT_EQ(1, counter_value(profile, "OdpsExtendedIpcSplits"));
    EXPECT_EQ(0, counter_value(profile, "OdpsDictionaryBatches"));
    EXPECT_EQ(0, counter_value(profile, "OdpsPeakArrowBatchBytes"));
    EXPECT_EQ(1, counter_value(profile, "OdpsMetricsFrames"));
    EXPECT_EQ(1, counter_value(profile, "OdpsServerProcessingSamples"));
    EXPECT_EQ(1, counter_value(profile, "OdpsRateLimitSamples"));
    EXPECT_EQ(75000, counter_value(profile, "OdpsServerProcessingTime"));
    EXPECT_EQ(6000, counter_value(profile, "OdpsRateLimitTime"));
    EXPECT_GE(counter_value(profile, "OdpsRetryBackoffTime"), 100000000);
}

TEST_F(OdpsRestReaderTest, FailedScannerOpenPublishesAttemptsExactlyOnce) {
    LocalTunnel tunnel([](const auto&, auto, int) { return response("", Framing::LENGTH, 503); });
    auto scanner = make_scanner(tunnel);
    ASSERT_TRUE(scanner.ok()) << scanner.status();
    RuntimeState state;
    state.set_chunk_size(4096);
    RuntimeProfile profile("ODPS");
    OdpsScannerTestContext params;
    auto& counters = params.profile;
    counters.runtime_profile = &profile;
    counters.app_io_counter = ADD_COUNTER(&profile, "AppIOCounter", TUnit::UNIT);
    counters.app_io_timer = ADD_TIMER(&profile, "AppIOTime");
    counters.reader_init_timer = ADD_TIMER(&profile, "ReaderInit");
    // HdfsScanner::close also publishes the common scan counters.
    auto* unused = ADD_COUNTER(&profile, "Unused", TUnit::UNIT);
    counters.raw_rows_read_counter = counters.rows_read_counter = counters.late_materialize_skip_rows_counter = unused;
    counters.expr_filter_timer = counters.column_read_timer = counters.column_convert_timer = unused;
    counters.app_io_bytes_read_counter = counters.fs_bytes_read_counter = unused;
    counters.fs_io_timer = counters.fs_io_counter = unused;
    counters.parquet_lazy_col_skip_rows_counter = counters.parquet_lazy_slot_triggered_counter = unused;
    counters.parquet_lazy_read_count_counter = counters.parquet_lazy_read_timer = unused;
    counters.parquet_lazy_full_trigger_count_counter = unused;
    counters.parquet_variant_typed_only_rows_counter = unused;
    counters.parquet_variant_fast_path_fallback_rows_counter = unused;
    counters.parquet_variant_base_payload_rows_counter = unused;
    ASSERT_TRUE((*scanner)->init(&state, &params).ok());
    ASSERT_TRUE((*scanner)->do_open(&state).is_io_error());
    auto* requests = profile.get_counter("OdpsHttpRequests");
    ASSERT_NE(nullptr, requests);
    EXPECT_EQ(3, requests->value());
    auto* retries = profile.get_counter("OdpsHttpRetries");
    ASSERT_NE(nullptr, retries);
    EXPECT_EQ(2, retries->value());
    EXPECT_EQ(3, counters.app_io_counter->value());
    EXPECT_GE(counters.app_io_timer->value(), 300000000);
    EXPECT_GT(counters.reader_init_timer->value(), 0);
    (*scanner)->close();
    EXPECT_EQ(3, requests->value());
    EXPECT_EQ(2, retries->value());
}

TEST_F(OdpsRestReaderTest, SignsDecodedResourceAndRawParametersButEscapesWireValues) {
    auto body = ipc({});
    ASSERT_TRUE(body.ok()) << body.status();
    LocalTunnel tunnel([&](const auto& request, auto, int) {
        EXPECT_EQ(
                "/api/storage/v1/projects/p/schemas/default/tables/a+b%2Bc%2Fd/data"
                "?data_format_type=ARROW&data_format_version=V5&max_batch_raw_size=4194304&max_batch_rows=4096"
                "&quotaName=q%20%2B%2F%25&session_id=s%2B%2F%3D%20%26&split_index=0",
                request.getURI());
        // Java AliyunRequestSigner URL-decodes only the resource before signing.
        expect_authorization(
                request,
                "/api/storage/v1/projects/p/schemas/default/tables/a b+c/d/data"
                "?data_format_type=ARROW&data_format_version=V5&max_batch_raw_size=4194304&max_batch_rows=4096"
                "&quotaName=q +/%&session_id=s+/= &&split_index=0");
        return response(*body);
    });
    auto split = tunnel.v1_split();
    split.table_data_resource = "/api/storage/v1/projects/p/schemas/default/tables/a+b%2Bc%2Fd/data";
    split.batch_raw_size = 4194304;
    split.quota = "q +/%";
    split.session_id = "s+/= &";
    ASSERT_TRUE(drain(open(split)).ok());
}

TEST_F(OdpsRestReaderTest, ReadsV1CompressedRowRangesAcrossBatches) {
    auto body = ipc({2, 0, 3}, true, arrow::Compression::ZSTD);
    ASSERT_TRUE(body.ok()) << body.status();
    LocalTunnel tunnel([&](const auto& request, auto, int) {
        EXPECT_EQ("GET", request.getMethod());
        EXPECT_NE(std::string::npos, request.getURI().find("row_index=7"));
        EXPECT_NE(std::string::npos, request.getURI().find("row_count=5"));
        EXPECT_EQ("ZSTD", request.get("Accept-Encoding"));
        return response(*body);
    });
    auto split = tunnel.v1_split();
    split.index.reset();
    split.offset = 7;
    split.count = 5;
    auto stats = std::make_shared<OdpsRestReader::Stats>();
    auto reader = open(split, {}, stats);
    ASSERT_TRUE(reader.ok()) << reader.status();
    expect_rows(**reader, {2, 0, 3});
    expect_eof(**reader);
    EXPECT_EQ(3, stats->arrow_batches);
    EXPECT_FALSE(stats->extended_ipc);
    EXPECT_EQ(0, stats->dictionary_batches);
    EXPECT_EQ(1, stats->http_requests);
    EXPECT_EQ(body->size(), stats->body_bytes);
    EXPECT_EQ(1, tunnel.attempts());
}

TEST_F(OdpsRestReaderTest, SeparatesHttpFinishFromFirstBatchAndDecode) {
    auto body = ipc({2, 3});
    ASSERT_TRUE(body.ok()) << body.status();
    LocalTunnel tunnel([&](const auto&, auto, int) { return response(*body, Framing::TRUNCATED_CHUNKED); },
                       [](auto& socket) {
                           std::this_thread::sleep_for(std::chrono::milliseconds(50));
                           socket.sendBytes("0\r\n\r\n", 5);
                       });
    auto split = tunnel.v1_split();
    auto stats = std::make_shared<OdpsRestReader::Stats>();
    auto reader = open(split, {}, stats);
    ASSERT_TRUE(reader.ok()) << reader.status();
    expect_rows(**reader, {2, 3});
    const auto first = stats->first_batch_ns;
    EXPECT_GT(first, 0);
    EXPECT_EQ(0, stats->finish_ns);
    expect_eof(**reader);
    EXPECT_EQ(first, stats->first_batch_ns);
    EXPECT_GT(stats->finish_ns, 0);
    EXPECT_EQ(stats->io_ns, stats->response_ns + stats->body_ns + stats->finish_ns);
}

TEST_F(OdpsRestReaderTest, RejectsCorruptZstdFrameAfterValidBatch) {
    auto body = ipc({1024, 1024}, true, arrow::Compression::ZSTD);
    ASSERT_TRUE(body.ok()) << body.status();
    const std::string_view zstd_magic = "\x28\xb5\x2f\xfd";
    const auto first = body->find(zstd_magic);
    ASSERT_NE(std::string::npos, first);
    const auto second = body->find(zstd_magic, first + zstd_magic.size());
    ASSERT_NE(std::string::npos, second);
    (*body)[second] = '\0';

    LocalTunnel tunnel([&](const auto&, auto, int) { return response(*body); });
    auto reader = open(tunnel.v1_split());
    ASSERT_TRUE(reader.ok()) << reader.status();
    expect_rows(**reader, {1024});
    const auto error = (*reader)->next().status();
    ASSERT_TRUE(error.IsIOError()) << error;
    EXPECT_NE(std::string::npos, error.message().find("ZSTD decompression failed")) << error;
    EXPECT_NE(std::string::npos, error.message().find("request ID: loopback")) << error;
    EXPECT_EQ(error, (*reader)->next().status());
    EXPECT_EQ(1, tunnel.attempts());
}

TEST_F(OdpsRestReaderTest, ReadsV1ChunkedBodyLargerThanReceiveBuffer) {
    auto body = ipc({32768, 5}, false);
    ASSERT_TRUE(body.ok()) << body.status();
    LocalTunnel tunnel([&](const auto& request, auto, int) {
        EXPECT_EQ("GET", request.getMethod());
        EXPECT_EQ(0, request.getURI().find("/api/storage/v1/"));
        EXPECT_NE(std::string::npos, request.getURI().find("split_index=3"));
        EXPECT_NE(std::string::npos, request.getURI().find("max_batch_rows=4096"));
        EXPECT_EQ("ZSTD", request.get("Accept-Encoding"));
        return response(*body, Framing::CHUNKED);
    });
    auto split = tunnel.v1_split();
    split.index = 3;
    auto stats = std::make_shared<OdpsRestReader::Stats>();
    auto reader = open(split, {}, stats);
    ASSERT_TRUE(reader.ok()) << reader.status();
    expect_rows(**reader, {32768, 5});
    expect_eof(**reader);
    expect_eof(**reader);
    EXPECT_EQ(body->size(), stats->body_bytes);
    EXPECT_EQ(1, tunnel.attempts());
}

TEST_F(OdpsRestReaderTest, ReadsConcurrentV1SplitsExactlyOnce) {
    constexpr int split_count = 8;
    constexpr int64_t rows_per_split = 32768;
    std::vector<std::string> bodies;
    for (int split = 0; split < split_count; ++split) {
        auto body = ipc({20480, rows_per_split - 20480}, true, arrow::Compression::ZSTD, split * rows_per_split);
        ASSERT_TRUE(body.ok()) << body.status();
        bodies.push_back(std::move(*body));
    }

    std::mutex mutex;
    std::condition_variable ready;
    int started = 0;
    LocalTunnel tunnel([&](const auto& request, auto, int) {
        const auto& uri = request.getURI();
        constexpr std::string_view key = "split_index=";
        const auto pos = uri.find(key);
        if (pos == std::string::npos) {
            return response("", Framing::LENGTH, 400);
        }
        int split = -1;
        const auto result = std::from_chars(uri.data() + pos + key.size(), uri.data() + uri.size(), split);
        if (result.ec != std::errc{} || split < 0 || split >= split_count) {
            return response("", Framing::LENGTH, 400);
        }
        {
            std::unique_lock lock(mutex);
            ++started;
            ready.notify_all();
            if (!ready.wait_for(lock, std::chrono::seconds(2), [&] { return started >= split_count; })) {
                return response("", Framing::LENGTH, 503);
            }
        }
        return response(bodies[split], Framing::CHUNKED);
    });

    std::vector<std::future<arrow::Result<std::vector<int64_t>>>> reads;
    for (int index = 0; index < split_count; ++index) {
        auto split = tunnel.v1_split();
        split.index = index;
        reads.push_back(std::async(std::launch::async, [split]() -> arrow::Result<std::vector<int64_t>> {
            ARROW_ASSIGN_OR_RAISE(auto reader, open(split));
            std::vector<int64_t> result;
            for (;;) {
                ARROW_ASSIGN_OR_RAISE(auto batch, reader->next());
                if (!batch) {
                    return result;
                }
                const auto& ids = static_cast<const arrow::Int64Array&>(*batch->column(0));
                for (int64_t row = 0; row < ids.length(); ++row) {
                    result.push_back(ids.Value(row));
                }
            }
        }));
    }
    for (int split = 0; split < split_count; ++split) {
        auto rows = reads[split].get();
        ASSERT_TRUE(rows.ok()) << rows.status();
        ASSERT_EQ(rows_per_split, rows->size());
        for (int64_t row = 0; row < rows_per_split; ++row) {
            ASSERT_EQ(split * rows_per_split + row, (*rows)[row]);
        }
    }
    EXPECT_EQ(split_count, tunnel.attempts());
}

TEST_F(OdpsRestReaderTest, AcceptsNoArrowEndMarkerWhenHttpBodyHasContentLength) {
    auto body = ipc({2}, false);
    ASSERT_TRUE(body.ok()) << body.status();
    LocalTunnel tunnel([&](const auto&, auto, int) { return response(*body); });
    auto reader = open(tunnel.v1_split());
    ASSERT_TRUE(reader.ok()) << reader.status();
    expect_rows(**reader, {2});
    expect_eof(**reader);
}

TEST_F(OdpsRestReaderTest, RequiresExplicitArrowEndForCloseDelimitedBody) {
    for (const bool write_eos : {false, true}) {
        SCOPED_TRACE(write_eos);
        auto body = ipc({2}, write_eos);
        ASSERT_TRUE(body.ok()) << body.status();
        LocalTunnel tunnel([&](const auto&, auto, int) { return response(*body, Framing::CLOSE); });
        auto reader = open(tunnel.v1_split());
        ASSERT_TRUE(reader.ok()) << reader.status();
        expect_rows(**reader, {2});
        if (write_eos) {
            expect_eof(**reader);
        } else {
            expect_error(**reader, "Unverified ODPS stream end");
        }
        EXPECT_EQ(1, tunnel.attempts());
    }
}

TEST_F(OdpsRestReaderTest, RejectsIncompleteChunkedTransferEvenWithArrowEnd) {
    auto body = ipc({2});
    ASSERT_TRUE(body.ok()) << body.status();
    LocalTunnel tunnel([&](const auto&, auto, int) { return response(*body, Framing::TRUNCATED_CHUNKED); });
    const auto error = drain(open(tunnel.v1_split()));
    EXPECT_TRUE(error.IsIOError()) << error;
    EXPECT_NE(std::string::npos, error.message().find("request ID: loopback"));
    EXPECT_EQ(1, tunnel.attempts());
}

TEST_F(OdpsRestReaderTest, RejectsEveryPrematureCloseWithDeclaredContentLength) {
    auto body = ipc({2, 3});
    ASSERT_TRUE(body.ok()) << body.status();
    const auto length_header = fmt::format("Content-Length: {}\r\n", body->size());
    LocalTunnel tunnel([&](const auto&, auto, int attempt) {
        return response(std::string_view(*body).substr(0, attempt - 1), Framing::CLOSE, 200, length_header);
    });
    const auto split = tunnel.v1_split();
    for (size_t cut = 0; cut < body->size(); ++cut) {
        SCOPED_TRACE(cut);
        const auto error = drain(open(split));
        ASSERT_TRUE(error.IsIOError()) << error;
        ASSERT_EQ(cut + 1, tunnel.attempts());
    }
    ASSERT_TRUE(drain(open(split)).ok());
    EXPECT_EQ(body->size() + 1, tunnel.attempts());
}

TEST_F(OdpsRestReaderTest, RejectsTrailingBytesAfterArrowEnd) {
    auto body = ipc({2});
    ASSERT_TRUE(body.ok()) << body.status();
    LocalTunnel tunnel([&](const auto&, auto, int) { return response(*body + "trailing"); });
    auto reader = open(tunnel.v1_split());
    ASSERT_TRUE(reader.ok()) << reader.status();
    expect_rows(**reader, {2});
    expect_error(**reader, "Unexpected bytes after ODPS Arrow stream");
}

TEST_F(OdpsRestReaderTest, AccumulatesCompletedMetricsFramesOnceWithoutCountingThemAsData) {
    auto metrics = [](std::string server, std::string limit) {
        return ipc({}, true, arrow::Compression::UNCOMPRESSED, 0,
                   arrow::key_value_metadata({"server_processing_duration_us", "rate_limit_duration_us"},
                                             {server, limit}));
    };
    auto first = metrics("125", "3");
    auto second = metrics("7", "-1");
    auto invalid = metrics("12us", "9223372036854776");
    auto data = ipc({2});
    ASSERT_TRUE(first.ok() && second.ok() && invalid.ok() && data.ok());
    const auto body = "\x02" + *first + "\x01" + *data + "\x02" + *second + "\x02" + *invalid;
    LocalTunnel tunnel([&](const auto&, auto, int) {
        return response(body, Framing::CHUNKED, 200, "Extended-Arrow-IPC-Enabled: true\r\n");
    });
    auto stats = std::make_shared<OdpsRestReader::Stats>();
    auto reader = open(tunnel.v1_split(), {}, stats);
    ASSERT_TRUE(reader.ok()) << reader.status();
    expect_rows(**reader, {2});
    EXPECT_EQ(1, stats->metrics_frames);
    expect_eof(**reader);
    expect_eof(**reader);
    EXPECT_EQ(3, stats->metrics_frames);
    EXPECT_EQ(2, stats->server_processing_samples);
    EXPECT_EQ(1, stats->rate_limit_samples);
    EXPECT_EQ(132000, stats->server_processing_ns);
    EXPECT_EQ(3000, stats->rate_limit_ns);
    EXPECT_EQ(1, stats->arrow_batches);
}

TEST_F(OdpsRestReaderTest, RejectsRowsInMetricsFrameAfterValidData) {
    auto data = ipc({3}, true, arrow::Compression::ZSTD);
    ASSERT_TRUE(data.ok()) << data.status();
    LocalTunnel tunnel([&](const auto&, auto, int) {
        return response("\x01" + *data + "\x02" + *data, Framing::CHUNKED, 200, "Extended-Arrow-IPC-Enabled: true\r\n");
    });
    auto stats = std::make_shared<OdpsRestReader::Stats>();
    auto reader = open(tunnel.v1_split(), {}, stats);
    ASSERT_TRUE(reader.ok()) << reader.status();
    expect_rows(**reader, {3});
    expect_error(**reader, "Unexpected data rows in ODPS metrics stream");
    EXPECT_EQ(1, stats->arrow_batches);
    EXPECT_EQ(0, stats->metrics_frames);
    EXPECT_EQ(1, tunnel.attempts());
}

TEST_F(OdpsRestReaderTest, RejectsUnknownExtendedTagsBeforeDecodingRows) {
    auto data = ipc({3});
    ASSERT_TRUE(data.ok()) << data.status();
    for (int tag : {0, 3, 255}) {
        SCOPED_TRACE(tag);
        const auto body = "\x01" + *data + static_cast<char>(tag) + *data;
        LocalTunnel tunnel([&](const auto&, auto, int) {
            return response(body, Framing::LENGTH, 200, "Extended-Arrow-IPC-Enabled: true\r\n");
        });
        auto stats = std::make_shared<OdpsRestReader::Stats>();
        auto reader = open(tunnel.v1_split(), {}, stats);
        ASSERT_TRUE(reader.ok()) << reader.status();
        expect_rows(**reader, {3});
        expect_error(**reader, "Unsupported ODPS extended Arrow IPC tag: " + std::to_string(tag));
        EXPECT_EQ(1, stats->arrow_batches);
        EXPECT_EQ(0, stats->metrics_frames);
        EXPECT_EQ(1, tunnel.attempts());
    }
}

TEST_F(OdpsRestReaderTest, UsesOnlyFinalResponseHeadersForIpcAndRequestId) {
    auto body = ipc({3});
    ASSERT_TRUE(body.ok()) << body.status();
    LocalTunnel tunnel([&](const auto&, auto, int) {
        auto reply = response(*body, Framing::CHUNKED);
        reply.resize(reply.size() - 2);
        return "HTTP/1.1 103 Early Hints\r\nExtended-Arrow-IPC-Enabled: true\r\n\r\n" + reply +
               "Extended-Arrow-IPC-Enabled: true\r\nX-ODPS-Request-Id: trailer\r\n\r\n";
    });
    auto stats = std::make_shared<OdpsRestReader::Stats>();
    auto reader = open(tunnel.v1_split(), {}, stats);
    ASSERT_TRUE(reader.ok()) << reader.status();
    expect_rows(**reader, {3});
    expect_eof(**reader);
    EXPECT_EQ("loopback", stats->request_id);
}

TEST_F(OdpsRestReaderTest, EmptyFramedExtendedResponseStillChecksExpectedRowCount) {
    // Like the Java extended reader, allow EOF before the first tag if the HTTP response is complete.
    for (auto framing : {Framing::LENGTH, Framing::CHUNKED}) {
        LocalTunnel tunnel([&](const auto&, auto, int) {
            return response("", framing, 200, "Extended-Arrow-IPC-Enabled: true\r\n");
        });
        auto split = tunnel.v1_split();
        auto reader = open(split);
        ASSERT_TRUE(reader.ok()) << reader.status();
        expect_eof(**reader);
        split.index.reset();
        split.count = 1;
        auto range = open(split);
        ASSERT_TRUE(range.ok()) << range.status();
        expect_error(**range, "too few rows");
    }
}

TEST_F(OdpsRestReaderTest, ChecksExtendedFramesAndSkipsMetrics) {
    auto data = ipc({256, 129}, true, arrow::Compression::ZSTD);
    auto metrics = ipc({});
    ASSERT_TRUE(data.ok()) << data.status();
    ASSERT_TRUE(metrics.ok()) << metrics.status();
    const std::string body = "\x01" + *data + "\x02" + *metrics + "\x01" + *data;
    for (const auto framing : {Framing::CHUNKED, Framing::CLOSE}) {
        LocalTunnel tunnel([&](const auto&, auto, int) {
            return response(body, framing, 200, "Extended-Arrow-IPC-Enabled: true\r\n");
        });
        auto reader = open(tunnel.v1_split());
        ASSERT_TRUE(reader.ok()) << reader.status();
        expect_rows(**reader, {256, 129});
        expect_rows(**reader, {256, 129});
        if (framing == Framing::CHUNKED) {
            expect_eof(**reader);
        } else {
            expect_error(**reader, "Unverified ODPS stream end");
        }
        EXPECT_EQ(1, tunnel.attempts());
    }
}

TEST_F(OdpsRestReaderTest, RejectsAnExtendedFrameEndingInDataThatLooksLikeEos) {
    constexpr int64_t end_marker_as_int64 = 0xffffffff;
    auto data = ipc({1}, false, arrow::Compression::UNCOMPRESSED, end_marker_as_int64);
    ASSERT_TRUE(data.ok()) << data.status();
    LocalTunnel tunnel([&](const auto&, auto, int) {
        return response("\x01" + *data, Framing::LENGTH, 200, "Extended-Arrow-IPC-Enabled: true\r\n");
    });
    auto reader = open(tunnel.v1_split());
    ASSERT_TRUE(reader.ok()) << reader.status();
    auto batch = (*reader)->next();
    ASSERT_TRUE(batch.ok()) << batch.status();
    ASSERT_NE(nullptr, *batch);
    ASSERT_EQ(end_marker_as_int64, static_cast<const arrow::Int64Array&>(*(*batch)->column(0)).Value(0));
    expect_error(**reader, "Incomplete ODPS Arrow stream");
}

TEST_F(OdpsRestReaderTest, ReportsRowCountMismatchAfterSuccessfulTransfer) {
    auto body = ipc({2});
    ASSERT_TRUE(body.ok()) << body.status();
    for (int64_t count : {1, 3}) {
        LocalTunnel tunnel([&](const auto&, auto, int) { return response(*body); });
        auto split = tunnel.v1_split();
        split.index.reset();
        split.count = count;
        auto reader = open(split);
        ASSERT_TRUE(reader.ok()) << reader.status();
        if (count == 1) {
            expect_error(**reader, "too many rows");
        } else {
            expect_rows(**reader, {2});
            expect_error(**reader, "too few rows");
        }
        EXPECT_EQ(1, tunnel.attempts());
    }
}

TEST_F(OdpsRestReaderTest, RejectsNon200SuccessWithOrWithoutBufferedData) {
    // A body larger than the receive buffer forces poll to return before transfer completion.
    auto body = ipc({32768});
    ASSERT_TRUE(body.ok()) << body.status();
    for (int status : {204, 206}) {
        const std::string_view payload = status == 204 ? "" : std::string_view(*body);
        LocalTunnel tunnel([=](const auto&, auto, int) { return response(payload, Framing::LENGTH, status); });
        auto stats = std::make_shared<OdpsRestReader::Stats>();
        const auto error = open(tunnel.v1_split(), {}, stats).status();
        ASSERT_TRUE(error.IsIOError()) << error;
        EXPECT_NE(std::string::npos, error.message().find(fmt::format("HTTP {}", status))) << error;
        EXPECT_NE(std::string::npos, error.message().find("request ID: loopback")) << error;
        if (status == 206) {
            EXPECT_GT(stats->body_bytes, 0);
            EXPECT_LT(stats->body_bytes, body->size());
        } else {
            EXPECT_EQ(0, stats->body_bytes);
        }
        EXPECT_EQ(0, stats->arrow_batches);
        EXPECT_EQ(1, tunnel.attempts());
    }
}

TEST_F(OdpsRestReaderTest, MatchesJavaRestClientTimeoutDefaults) {
    OdpsReadSplit split;
    EXPECT_EQ(10, split.connect_timeout_s);
    EXPECT_EQ(120, split.read_timeout_s);
}

TEST_F(OdpsRestReaderTest, ReportsCompleteTunnelErrorAcrossNetworkReads) {
    const std::string body = R"({"Code":"NoPermission","Message":"access\r\ndenied","Extra":"private"})";
    const auto wire = response(body, Framing::LENGTH, 403);
    const auto cut = wire.find("denied");
    ASSERT_NE(std::string::npos, cut);
    LocalTunnel tunnel([&](const auto&, auto, int) { return wire.substr(0, cut); },
                       [&](Poco::Net::StreamSocket& socket) {
                           std::this_thread::sleep_for(std::chrono::milliseconds(50));
                           socket.sendBytes(wire.data() + cut, static_cast<int>(wire.size() - cut));
                       });
    auto stats = std::make_shared<OdpsRestReader::Stats>();
    const auto status = open(tunnel.v1_split(), {}, stats).status();
    ASSERT_TRUE(status.IsIOError()) << status;
    for (const auto* text :
         {"HTTP 403", "ErrorCode=NoPermission", "ErrorMessage=access  denied", "request ID: loopback"}) {
        EXPECT_NE(std::string::npos, status.message().find(text)) << status;
    }
    EXPECT_EQ(std::string::npos, status.message().find("private"));
    EXPECT_EQ(0, stats->arrow_batches);
    EXPECT_EQ(0, stats->body_bytes);
    EXPECT_EQ(1, tunnel.attempts());
}

TEST_F(OdpsRestReaderTest, BoundsAndRedactsTunnelDiagnostics) {
    const auto long_prefix = std::string(1023, 'a');
    struct Case {
        std::string wire;
        std::string expected;
    };
    const std::vector<Case> cases = {
            {response("<html>private</html>", Framing::LENGTH, 403), ""},
            {response(R"({"Message":"private"})", Framing::TRUNCATED_CHUNKED, 403), ""},
            {response(R"({"Message":"private","padding":")" + std::string(32768, 'x') + R"("})", Framing::LENGTH, 403),
             ""},
            {response(R"({"Code":403,"Message":"test-ak"})", Framing::CHUNKED, 403),
             "ErrorCode=403, ErrorMessage=[redacted]"},
            {response(R"({"Message":"test-sk"})", Framing::LENGTH, 403), "ErrorMessage=[redacted]"},
            {response(R"({"Message":"offline-session"})", Framing::LENGTH, 403), "ErrorMessage=[redacted]"},
            {response(R"({"Message":")" + long_prefix + R"(末尾"})", Framing::LENGTH, 403),
             "ErrorMessage=" + long_prefix + "..."}};
    LocalTunnel tunnel([&](const auto&, auto, int attempt) { return cases.at(attempt - 1).wire; });
    for (const auto& test : cases) {
        const auto status = open(tunnel.v1_split()).status();
        ASSERT_TRUE(status.IsIOError()) << status;
        const auto& message = status.message();
        EXPECT_NE(std::string::npos, message.find("HTTP 403"));
        EXPECT_NE(std::string::npos, message.find("request ID: loopback"));
        EXPECT_EQ(std::string::npos, message.find("private"));
        if (test.expected.empty()) {
            EXPECT_EQ(std::string::npos, message.find("ErrorMessage="));
        } else {
            EXPECT_NE(std::string::npos, message.find(test.expected + ", request ID:"));
        }
    }
    EXPECT_EQ(cases.size(), tunnel.attempts());
}

TEST_F(OdpsRestReaderTest, DoesNotRetryOversizedTunnelErrorsWithAnUnreadCooldown) {
    const auto body = R"({"Message":"private","padding":")" + std::string(16384, 'x') + R"(","HoldClientMillis":5000})";
    LocalTunnel tunnel([&](const auto&, auto, int) { return response(body, Framing::CHUNKED, 429); });
    auto stats = std::make_shared<OdpsRestReader::Stats>();
    const auto status = open(tunnel.v1_split(), {}, stats).status();
    ASSERT_TRUE(status.IsIOError()) << status;
    EXPECT_NE(std::string::npos, status.message().find("HTTP 429 error body exceeds 16384 bytes"));
    EXPECT_NE(std::string::npos, status.message().find("request ID: loopback"));
    EXPECT_EQ(std::string::npos, status.message().find("private"));
    EXPECT_EQ(1, tunnel.attempts());
    EXPECT_EQ(0, stats->retry_backoff_ns);
}

TEST_F(OdpsRestReaderTest, DoesNotRetryTruncatedTunnelErrorsWithAnUnreadCooldown) {
    for (int code : {429, 503}) {
        SCOPED_TRACE(code);
        LocalTunnel tunnel([&](const auto&, auto, int) {
            return response(R"({"Code":"Busy","HoldClientMillis":)", Framing::TRUNCATED_CHUNKED, code);
        });
        auto stats = std::make_shared<OdpsRestReader::Stats>();
        const auto status = open(tunnel.v1_split(), {}, stats).status();
        ASSERT_TRUE(status.IsIOError()) << status;
        EXPECT_NE(std::string::npos, status.message().find("request ID: loopback"));
        EXPECT_EQ(1, tunnel.attempts());
        EXPECT_EQ(0, stats->retry_backoff_ns);
    }
}

TEST_F(OdpsRestReaderTest, ReportsReceiveAllocationFailuresWithoutRetrying) {
    // Force at least one refill after the first batch, even if curl buffers the entire initial window.
    auto data = ipc({1, 32768});
    ASSERT_TRUE(data.ok());
    for (int code : {503, 200}) {
        SCOPED_TRACE(code);
        LocalTunnel tunnel([&](const auto&, auto, int) {
            return code == 200 ? response(*data) : response("Busy", Framing::LENGTH, code);
        });
        auto stats = std::make_shared<OdpsRestReader::Stats>();
        auto* sync = SyncPoint::GetInstance();
        sync->SetCallBack("OdpsRestReader::receive", [stats, code](void* arg) {
            if (arg == stats.get() && (code == 503 || stats->arrow_batches == 1)) throw std::bad_alloc();
        });
        sync->EnableProcessing();
        DeferOp cleanup([&] {
            sync->DisableProcessing();
            sync->ClearCallBack("OdpsRestReader::receive");
        });
        const auto status = drain(open(tunnel.v1_split(), {}, stats));
        ASSERT_TRUE(status.IsOutOfMemory()) << status;
        EXPECT_NE(std::string::npos, status.message().find("request ID: loopback"));
        EXPECT_EQ(code == 200 ? 1 : 0, stats->arrow_batches);
        EXPECT_EQ(1, tunnel.attempts());
        EXPECT_EQ(0, stats->retry_backoff_ns);
    }
}

TEST_F(OdpsRestReaderTest, CancelsDuringAnIncompleteTunnelErrorWithoutRetrying) {
    std::promise<void> sent;
    LocalTunnel tunnel(
            [](const auto&, auto, int) {
                return response(R"({"Code":"Busy")", Framing::CLOSE, 503, "Content-Length: 256\r\n", true);
            },
            [&](Poco::Net::StreamSocket& socket) {
                sent.set_value();
                socket.poll(Poco::Timespan(3, 0), Poco::Net::Socket::SELECT_READ);
            });
    std::stop_source stop;
    auto pending = std::async(std::launch::async,
                              [&] { return open(tunnel.v1_split(), [&] { return stop.stop_requested(); }).status(); });
    ASSERT_EQ(std::future_status::ready, sent.get_future().wait_for(std::chrono::seconds(2)));
    EXPECT_EQ(std::future_status::timeout, pending.wait_for(std::chrono::milliseconds(150)));
    stop.request_stop();
    EXPECT_TRUE(pending.get().IsCancelled());
    EXPECT_EQ(1, tunnel.attempts());
}

TEST_F(OdpsRestReaderTest, RetriesTransientOpenFailuresWithABoundedBudget) {
    auto body = ipc({2});
    ASSERT_TRUE(body.ok()) << body.status();
    LocalTunnel recovers([&](const auto&, auto, int attempt) {
        if (attempt == 1) return response(R"({"Code":"Busy","HoldClientMillis":350})", Framing::CHUNKED, 503);
        if (attempt == 2) return response(R"({"Code":"Throttled"})", Framing::LENGTH, 429);
        return response(*body);
    });
    auto stats = std::make_shared<OdpsRestReader::Stats>();
    auto reader = open(recovers.v1_split(), {}, stats);
    ASSERT_TRUE(reader.ok()) << reader.status();
    expect_rows(**reader, {2});
    expect_eof(**reader);
    EXPECT_EQ(3, recovers.attempts());
    EXPECT_EQ(3, stats->http_requests);
    EXPECT_EQ(1, stats->arrow_batches);
    EXPECT_EQ(body->size(), stats->body_bytes);
    EXPECT_GE(stats->retry_backoff_ns, 750000000);
    EXPECT_GT(stats->first_batch_ns, stats->retry_backoff_ns);
    EXPECT_GT(stats->io_ns, stats->retry_backoff_ns);

    for (int status : {403, 503}) {
        LocalTunnel rejects([&](const auto&, auto, int) { return response("", Framing::LENGTH, status); });
        auto failed = std::make_shared<OdpsRestReader::Stats>();
        const auto error = open(rejects.v1_split(), {}, failed).status();
        EXPECT_EQ(rejects.attempts(), failed->http_requests);
        EXPECT_EQ(status == 503, failed->retry_backoff_ns > 0);
        EXPECT_GT(failed->io_ns, failed->retry_backoff_ns);
        ASSERT_TRUE(error.IsIOError()) << error;
        EXPECT_NE(std::string::npos, error.message().find(std::to_string(status)));
        EXPECT_EQ(status == 403 ? 1 : 3, rejects.attempts());
    }
}

TEST_F(OdpsRestReaderTest, DoesNotRetryBeforeLongServerCooldown) {
    LocalTunnel tunnel(
            [](const auto&, auto, int) { return response("", Framing::LENGTH, 429, "Retry-After: 60\r\n"); });
    auto scanner = make_scanner(tunnel);
    ASSERT_TRUE(scanner.ok());
    RuntimeState state;
    state.set_chunk_size(4096);
    OdpsScannerTestContext params;
    ASSERT_TRUE((*scanner)->init(&state, &params).ok());
    auto status = (*scanner)->do_open(&state);
    EXPECT_TRUE(status.is_io_error()) << status;
    EXPECT_NE(std::string_view::npos, status.message().find("open split_index=0")) << status;
    EXPECT_NE(std::string_view::npos, status.message().find("request ID: loopback")) << status;
    EXPECT_EQ(1, tunnel.attempts());
}

TEST_F(OdpsRestReaderTest, HonorsTunnelCooldownAndReportsOnlyTheLastAttempt) {
    LocalTunnel tunnel([](const auto&, auto, int attempt) {
        if (attempt == 1) return response(R"({"Code":"Busy"})", Framing::LENGTH, 503);
        return response(R"({"Code":"Throttled","Message":"quota full","HoldClientMillis":"5000"})", Framing::LENGTH,
                        429, "Retry-After: 1\r\n");
    });
    const auto status = open(tunnel.v1_split()).status();
    ASSERT_TRUE(status.IsIOError()) << status;
    EXPECT_EQ(2, tunnel.attempts());
    EXPECT_NE(std::string::npos, status.message().find("HTTP 429"));
    EXPECT_NE(std::string::npos, status.message().find("ErrorCode=Throttled, ErrorMessage=quota full"));
    EXPECT_EQ(std::string::npos, status.message().find("Busy"));
}

TEST_F(OdpsRestReaderTest, ScanStopBeforeOpenSkipsTunnelRequest) {
    LocalTunnel tunnel([](const auto&, auto, int) { return response(""); });
    std::stop_source stop;
    stop.request_stop();
    auto scanner = make_scanner(tunnel, stop.get_token());
    ASSERT_TRUE(scanner.ok()) << scanner.status();
    RuntimeState state;
    state.set_chunk_size(4096);
    OdpsScannerTestContext params;
    ASSERT_TRUE((*scanner)->init(&state, &params).ok());
    auto status = (*scanner)->do_open(&state);
    EXPECT_TRUE(status.is_end_of_file()) << status;
    EXPECT_FALSE(state.is_cancelled());
    EXPECT_EQ(0, tunnel.attempts());
}

TEST_F(OdpsRestReaderTest, ScanStopInterruptsRetryWithoutCancellingQuery) {
    LocalTunnel tunnel([](const auto&, auto, int) { return response("", Framing::LENGTH, 503, "Retry-After: 2\r\n"); });
    std::stop_source stop;
    auto scanner = make_scanner(tunnel, stop.get_token());
    ASSERT_TRUE(scanner.ok());
    RuntimeState state;
    state.set_chunk_size(4096);
    OdpsScannerTestContext params;
    ASSERT_TRUE((*scanner)->init(&state, &params).ok());
    auto pending = std::async(std::launch::async, [&] { return (*scanner)->do_open(&state); });
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (tunnel.attempts() == 0 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    stop.request_stop();
    EXPECT_EQ(std::future_status::ready, pending.wait_for(std::chrono::seconds(1)));
    EXPECT_TRUE(pending.get().is_end_of_file());
    EXPECT_FALSE(state.is_cancelled());
    EXPECT_EQ(1, tunnel.attempts());
}

TEST_F(OdpsRestReaderTest, ScanStopInterruptsStalledSplitButQueryCancellationWins) {
    for (bool cancel_query : {false, true}) {
        std::promise<void> sent;
        LocalTunnel tunnel(
                [](const auto&, auto, int) {
                    return response("\x01", Framing::CLOSE, 200,
                                    "Content-Length: 4096\r\nExtended-Arrow-IPC-Enabled: true\r\n", true);
                },
                [&](Poco::Net::StreamSocket& socket) {
                    sent.set_value();
                    socket.poll(Poco::Timespan(3, 0), Poco::Net::Socket::SELECT_READ);
                });
        std::stop_source stop;
        auto scanner = make_scanner(tunnel, stop.get_token());
        ASSERT_TRUE(scanner.ok());
        RuntimeState state;
        state.set_chunk_size(4096);
        OdpsScannerTestContext params;
        ASSERT_TRUE((*scanner)->init(&state, &params).ok());
        ASSERT_TRUE((*scanner)->do_open(&state).ok());
        ASSERT_EQ(std::future_status::ready, sent.get_future().wait_for(std::chrono::seconds(2)));
        auto pending = std::async(std::launch::async, [&] {
            auto chunk = std::make_shared<Chunk>();
            return (*scanner)->do_get_next(&state, &chunk);
        });
        EXPECT_EQ(std::future_status::timeout, pending.wait_for(std::chrono::milliseconds(150)));
        state.set_is_cancelled(cancel_query);
        stop.request_stop();
        EXPECT_EQ(std::future_status::ready, pending.wait_for(std::chrono::seconds(1)));
        auto status = pending.get();
        EXPECT_EQ(cancel_query, status.is_cancelled()) << status;
        EXPECT_EQ(!cancel_query, status.is_end_of_file()) << status;
        EXPECT_EQ(cancel_query, state.is_cancelled());
        EXPECT_EQ(1, tunnel.attempts());
        (*scanner)->do_close(&state);
    }
}

TEST_F(OdpsRestReaderTest, TimesOutOnStalledBodyWithoutReplayingAcceptedRead) {
    auto prefix = ipc({2}, false);
    ASSERT_TRUE(prefix.ok()) << prefix.status();
    LocalTunnel tunnel(
            [&](const auto&, auto, int) {
                return response(*prefix, Framing::CLOSE, 200, fmt::format("Content-Length: {}\r\n", prefix->size() + 8),
                                true);
            },
            [](Poco::Net::StreamSocket& socket) { socket.poll(Poco::Timespan(3, 0), Poco::Net::Socket::SELECT_READ); });
    auto split = tunnel.v1_split();
    split.read_timeout_s = 1;
    auto reader = open(split);
    ASSERT_TRUE(reader.ok()) << reader.status();
    expect_rows(**reader, {2});
    expect_error(**reader, "read idle timeout");
    EXPECT_EQ(1, tunnel.attempts());
}

TEST_F(OdpsRestReaderTest, ConsumerPauseDoesNotTimeOutTheNextRefill) {
    auto body = ipc({2, 32768});
    ASSERT_TRUE(body.ok()) << body.status();
    LocalTunnel tunnel([&](const auto&, auto, int) { return response(*body); });
    auto split = tunnel.v1_split();
    split.read_timeout_s = 1;
    auto reader = open(split);
    ASSERT_TRUE(reader.ok()) << reader.status();
    expect_rows(**reader, {2});
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    auto next = (*reader)->next();
    ASSERT_TRUE(next.ok()) << next.status();
    ASSERT_NE(nullptr, *next);
    EXPECT_EQ(32768, (*next)->num_rows());
    expect_eof(**reader);
}

TEST_F(OdpsRestReaderTest, CancelsDuringPartialNextBatchAndClosesTheConnection) {
    constexpr int64_t first_rows = 32768;
    auto complete = ipc({first_rows, 5});
    auto first = ipc({first_rows}, false);
    ASSERT_TRUE(complete.ok()) << complete.status();
    ASSERT_TRUE(first.ok()) << first.status();
    ASSERT_EQ(0, complete->compare(0, first->size(), *first));
    const auto prefix = std::string_view(*complete).substr(0, first->size() + 2);
    const auto length_header = fmt::format("Content-Length: {}\r\n", complete->size());
    auto disconnected = std::make_shared<std::promise<bool>>();
    auto peer_closed = disconnected->get_future();
    LocalTunnel tunnel(
            [&](const auto&, auto, int) { return response(prefix, Framing::CLOSE, 200, length_header, true); },
            [disconnected](Poco::Net::StreamSocket& socket) {
                bool closed = false;
                if (socket.poll(Poco::Timespan(2, 500000), Poco::Net::Socket::SELECT_READ)) {
                    char byte;
                    try {
                        closed = socket.receiveBytes(&byte, 1) == 0;
                    } catch (const Poco::Net::NetException&) {
                        closed = true;
                    }
                }
                disconnected->set_value(closed);
            });
    auto split = tunnel.v1_split();
    split.read_timeout_s = 5;
    using Clock = std::chrono::steady_clock;
    auto cancel_at = Clock::time_point::max();
    auto reader = open(split, [&] { return Clock::now() >= cancel_at; });
    ASSERT_TRUE(reader.ok()) << reader.status();
    expect_rows(**reader, {first_rows});
    cancel_at = Clock::now() + std::chrono::milliseconds(200);
    const auto failure = (*reader)->next().status();
    ASSERT_TRUE(failure.IsCancelled()) << failure;
    EXPECT_EQ(failure, (*reader)->next().status());
    // Verify peer shutdown with the failed reader still alive.
    ASSERT_EQ(std::future_status::ready, peer_closed.wait_for(std::chrono::seconds(3)));
    EXPECT_TRUE(peer_closed.get());
    EXPECT_EQ(1, tunnel.attempts());
}

TEST_F(OdpsRestReaderTest, CancelsBeforeDeliveringAnotherBufferedBatch) {
    auto body = ipc({2, 3});
    ASSERT_TRUE(body.ok()) << body.status();
    LocalTunnel tunnel([&](const auto&, auto, int) { return response(*body); });
    bool cancelled = false;
    auto reader = open(tunnel.v1_split(), [&] { return cancelled; });
    ASSERT_TRUE(reader.ok()) << reader.status();
    expect_rows(**reader, {2});
    cancelled = true;
    const auto error = (*reader)->next().status();
    ASSERT_TRUE(error.IsCancelled()) << error;
    EXPECT_EQ(error, (*reader)->next().status());
    EXPECT_EQ(1, tunnel.attempts());
}

} // namespace
} // namespace starrocks
