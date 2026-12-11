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

// End-to-end tests for build_tablet_bm25_stats: the storage-agnostic BM25 Phase-1 helper. Unlike
// bm25_scoring_test (which drives TabletLocalProvider directly off hand-opened GIN readers), these build
// REAL segments through SegmentWriter from a TabletSchema that declares a builtin GIN index, then let the
// helper resolve the column, tokenize with the index analyzer, open each segment's GIN reader, and fold
// N / avgdl / idf. Covers the happy path (values), k1/b passthrough, multi-segment folding + null-segment
// skip, empty-query early return, and the missing-column / no-GIN / docs-only error paths.

#include "storage/index/inverted/builtin/bm25_stats_provider.h"

#include <gtest/gtest.h>

#include <atomic>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "base/string/slice.h"
#include "base/testutil/assert.h"
#include "column/chunk.h"
#include "column/chunk_factory.h"
#include "fmt/format.h"
#include "fs/fs_memory.h"
#include "storage/chunk_helper.h"
#include "storage/delta_column_group.h"
#include "storage/index/inverted/builtin/bm25_scoring.h"
#include "storage/index/inverted/inverted_index_common.h"
#include "storage/options.h"
#include "storage/rowset/segment.h"
#include "storage/rowset/segment_options.h"
#include "storage/rowset/segment_writer.h"
#include "storage/tablet_index.h"
#include "storage/tablet_schema.h"
#include "storage_primitive/bm25_search_option.h"
#include "types/datum.h"

namespace starrocks {

class Bm25StatsProviderTest : public testing::Test {
public:
    const std::string kTestDir = "/bm25_stats_provider_test";

protected:
    void SetUp() override {
        _fs = std::make_shared<MemoryFileSystem>();
        ASSERT_TRUE(_fs->create_dir(kTestDir).ok());
    }

    // (k1 INT key, doc VARCHAR) DUP_KEYS. When with_gin, `doc` (uid 2) carries a builtin GIN index whose
    // index_options is `options_value` (docs_and_freqs by default; pass "docs" for a freqs-less index) and
    // whose tokenizer is `parser_value` (english by default; pass "standard" for the Lucene StandardAnalyzer).
    std::shared_ptr<TabletSchema> make_schema(bool with_gin,
                                              const std::string& options_value = INVERTED_INDEX_OPTIONS_DOCS_AND_FREQS,
                                              const std::string& parser_value = INVERTED_INDEX_PARSER_ENGLISH) {
        TabletSchemaPB schema_pb;
        schema_pb.set_keys_type(DUP_KEYS);
        schema_pb.set_num_short_key_columns(1);
        schema_pb.set_num_rows_per_row_block(1024);
        schema_pb.set_next_column_unique_id(3);

        ColumnPB* k1 = schema_pb.add_column();
        k1->set_unique_id(1);
        k1->set_name("k1");
        k1->set_type("INT");
        k1->set_is_key(true);
        k1->set_length(4);
        k1->set_index_length(4);
        k1->set_is_nullable(false);

        ColumnPB* doc = schema_pb.add_column();
        doc->set_unique_id(2);
        doc->set_name("doc");
        doc->set_type("VARCHAR");
        doc->set_is_key(false);
        doc->set_length(1024);
        doc->set_index_length(4);
        doc->set_is_nullable(true);
        doc->set_aggregation("NONE");

        if (with_gin) {
            // Build the serialized index_properties JSON the same way a real schema does: populate a
            // TabletIndex and reuse its properties_to_json(); index_type + col_unique_id are separate PB fields.
            TabletIndex props;
            props.add_common_properties(INVERTED_IMP_KEY, TYPE_BUILTIN);
            props.add_index_properties(INVERTED_INDEX_PARSER_KEY, parser_value);
            if (!options_value.empty()) {
                props.add_index_properties(INVERTED_INDEX_OPTIONS_KEY, options_value);
            }
            TabletIndexPB* idx = schema_pb.add_table_indices();
            idx->set_index_id(1);
            idx->set_index_name("gin_doc");
            idx->set_index_type(GIN);
            idx->add_col_unique_id(2);
            idx->set_index_properties(props.properties_to_json());
        }
        return std::make_shared<TabletSchema>(schema_pb);
    }

    std::shared_ptr<TabletSchema> make_pk_schema(bool with_gin = true) {
        TabletSchemaPB schema_pb;
        auto schema = make_schema(with_gin);
        schema->to_schema_pb(&schema_pb);
        schema_pb.set_keys_type(PRIMARY_KEYS);
        ColumnPB other;
        schema->column(schema->field_index("doc")).to_schema_pb(&other);
        other.set_unique_id(schema_pb.next_column_unique_id());
        other.set_name("other");
        *schema_pb.add_column() = std::move(other);
        schema_pb.set_next_column_unique_id(schema_pb.next_column_unique_id() + 1);
        return std::make_shared<TabletSchema>(schema_pb);
    }

    class RecordingDcgLoader : public DeltaColumnGroupLoader {
    public:
        Status load(const TabletSegmentId& id, int64_t version, DeltaColumnGroupList* out) override {
            requests.emplace_back(id, version);
            if (cancel_after_load != nullptr) {
                cancel_after_load->store(true);
            }
            *out = groups;
            return result;
        }
        Status load(int64_t, RowsetId, uint32_t, int64_t, DeltaColumnGroupList*) override {
            ADD_FAILURE() << "BM25 PK resolution must use the tablet-segment loader";
            return Status::NotSupported("non-PK DCG load");
        }

        DeltaColumnGroupList groups;
        Status result;
        std::vector<std::pair<TabletSegmentId, int64_t>> requests;
        std::atomic<bool>* cancel_after_load = nullptr;
    };

    DeltaColumnGroupPtr build_doc_dcg(const std::shared_ptr<TabletSchema>& schema, const std::string& filename,
                                      int64_t version, const std::vector<std::string>& docs) {
        const auto doc_uid = schema->column(schema->field_index("doc")).unique_id();
        auto partial_schema = TabletSchema::create_with_uid(schema, {doc_uid});
        auto file = _fs->new_writable_file(kTestDir + "/" + filename);
        CHECK(file.ok()) << file.status();
        SegmentWriter writer(std::move(file.value()), 0, partial_schema, SegmentWriterOptions{});
        CHECK_OK(writer.init(/*has_key=*/false));
        auto chunk = ChunkFactory::new_chunk(ChunkHelper::convert_schema(partial_schema), docs.size());
        for (const auto& doc : docs) {
            chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(Slice(doc)));
        }
        CHECK_OK(writer.append_chunk(*chunk));
        uint64_t file_size = 0, index_size = 0, footer_position = 0;
        CHECK_OK(writer.finalize(&file_size, &index_size, &footer_position));
        auto group = std::make_shared<DeltaColumnGroup>();
        group->init(version, {{doc_uid}}, {filename});
        return group;
    }

    // Write a full segment (k1 = row index, VARCHAR values = docs[i]) via SegmentWriter, then reopen it. A unique file
    // name per call avoids the (filename,offset) page-cache returning a stale segment.
    std::shared_ptr<Segment> build_segment(const std::shared_ptr<TabletSchema>& schema,
                                           const std::vector<std::string>& docs) {
        const auto segment_id = _seg_id++;
        std::string filename = fmt::format("{}/seg_{}.dat", kTestDir, segment_id);
        auto wfile_or = _fs->new_writable_file(filename);
        CHECK(wfile_or.ok());
        SegmentWriterOptions opts;
        SegmentWriter writer(std::move(wfile_or.value()), segment_id, schema, opts);
        CHECK_OK(writer.init());

        auto chunk_schema = ChunkHelper::convert_schema(schema);
        auto chunk = ChunkFactory::new_chunk(chunk_schema, docs.size());
        auto cols = chunk->columns();
        for (size_t rid = 0; rid < docs.size(); ++rid) {
            cols[0]->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(rid)));
            for (size_t cid = schema->num_key_columns(); cid < cols.size(); ++cid) {
                cols[cid]->as_mutable_ptr()->append_datum(Datum(Slice(docs[rid])));
            }
        }
        CHECK_OK(writer.append_chunk(*chunk));
        uint64_t file_size = 0, index_size = 0, footer_position = 0;
        CHECK_OK(writer.finalize(&file_size, &index_size, &footer_position));

        auto seg_or = Segment::open(_fs, FileInfo{filename}, segment_id, schema);
        CHECK(seg_or.ok()) << seg_or.status();
        return std::move(seg_or.value());
    }

    static BM25SearchOption option(const std::string& query, double k1 = 1.2, double b = 0.75,
                                   const std::string& column_id = "doc") {
        BM25SearchOption opt;
        opt.enable = true;
        opt.query = query;
        opt.column_id = column_id;
        opt.k1 = k1;
        opt.b = b;
        return opt;
    }

    std::shared_ptr<MemoryFileSystem> _fs;
    int _seg_id = 0;
};

// Happy path: one segment, corpus mirrors bm25_scoring's; the helper must resolve the column, tokenize
// "apple cherry", and return exact N / avgdl / idf / terms plus a fresh zero-seeded shared_threshold.
TEST_F(Bm25StatsProviderTest, single_segment_stats_are_exact) {
    auto schema = make_schema(/*with_gin=*/true);
    auto seg = build_segment(schema, {"apple banana apple", "banana cherry", "apple cherry cherry cherry"});
    ASSERT_EQ(3u, seg->num_rows());

    OlapReaderStatistics stats;
    auto opt = option("apple cherry");
    ASSIGN_OR_ABORT(auto result,
                    build_tablet_bm25_stats(*schema, opt, {seg}, LakeIOOptions{}, /*use_page_cache=*/true, &stats));
    ASSERT_NE(nullptr, result);

    EXPECT_EQ(3, result->N);
    EXPECT_NEAR(9.0 / 3.0, result->avgdl, 1e-9);
    ASSERT_EQ((std::vector<std::string>{"apple", "cherry"}), result->terms);
    ASSERT_EQ(2u, result->idf.size());
    EXPECT_NEAR(bm25_idf(3, 2), result->idf[0], 1e-9); // apple df 2 (rows 0,2)
    EXPECT_NEAR(bm25_idf(3, 2), result->idf[1], 1e-9); // cherry df 2 (rows 1,2)
    EXPECT_DOUBLE_EQ(1.2, result->k1);
    EXPECT_DOUBLE_EQ(0.75, result->b);
    // A tablet scan shares one WAND threshold across its segments; Phase-1 must hand back a fresh 0.0 one.
    ASSERT_NE(nullptr, result->shared_threshold);
    EXPECT_DOUBLE_EQ(0.0, result->shared_threshold->load());
}

// The option's k1/b are corpus-independent tuning knobs; they must reach the stats verbatim.
TEST_F(Bm25StatsProviderTest, k1_and_b_are_passed_through) {
    auto schema = make_schema(/*with_gin=*/true);
    auto seg = build_segment(schema, {"apple", "apple banana"});

    OlapReaderStatistics stats;
    auto opt = option("apple", /*k1=*/1.5, /*b=*/0.6);
    ASSIGN_OR_ABORT(auto result,
                    build_tablet_bm25_stats(*schema, opt, {seg}, LakeIOOptions{}, /*use_page_cache=*/true, &stats));
    EXPECT_DOUBLE_EQ(1.5, result->k1);
    EXPECT_DOUBLE_EQ(0.6, result->b);
}

// N / sum_len / per-term df must fold across the whole segment set, and a null (dropped) segment in the
// list is silently skipped. The tablet idf therefore differs from either segment computed alone.
TEST_F(Bm25StatsProviderTest, folds_across_segments_and_skips_null) {
    auto schema = make_schema(/*with_gin=*/true);
    auto seg1 = build_segment(schema, {"apple", "apple banana", "banana"}); // sum_len 4
    auto seg2 = build_segment(schema, {"apple cherry", "cherry"});          // sum_len 3

    OlapReaderStatistics stats;
    auto opt = option("apple banana cherry zzz");
    // A null segment (e.g. concurrently compacted away) between the two real ones must be dropped.
    ASSIGN_OR_ABORT(auto result, build_tablet_bm25_stats(*schema, opt, {seg1, nullptr, seg2}, LakeIOOptions{},
                                                         /*use_page_cache=*/true, &stats));

    EXPECT_EQ(5, result->N);
    EXPECT_NEAR(7.0 / 5.0, result->avgdl, 1e-9);
    ASSERT_EQ(4u, result->idf.size());
    EXPECT_NEAR(bm25_idf(5, 3), result->idf[0], 1e-9); // apple  df 2+1
    EXPECT_NEAR(bm25_idf(5, 2), result->idf[1], 1e-9); // banana df 2+0
    EXPECT_NEAR(bm25_idf(5, 2), result->idf[2], 1e-9); // cherry df 0+2
    EXPECT_NEAR(bm25_idf(5, 0), result->idf[3], 1e-9); // zzz    absent everywhere
    // Real folding happened: the tablet idf is not the single-segment idf.
    EXPECT_NE(bm25_idf(3, 2), result->idf[0]);
}

// Empty / stopword-only query tokenizes to nothing: the helper returns OK with empty N/avgdl/idf/terms
// (every score is then 0) and, per the early-return contract, does NOT allocate a shared_threshold.
TEST_F(Bm25StatsProviderTest, empty_query_returns_empty_stats) {
    auto schema = make_schema(/*with_gin=*/true);
    auto seg = build_segment(schema, {"apple banana", "cherry"});

    OlapReaderStatistics stats;
    auto opt = option("");
    ASSIGN_OR_ABORT(auto result,
                    build_tablet_bm25_stats(*schema, opt, {seg}, LakeIOOptions{}, /*use_page_cache=*/true, &stats));
    ASSERT_NE(nullptr, result);
    EXPECT_EQ(0, result->N);
    EXPECT_DOUBLE_EQ(0.0, result->avgdl);
    EXPECT_TRUE(result->idf.empty());
    EXPECT_TRUE(result->terms.empty());
    EXPECT_DOUBLE_EQ(1.2, result->k1);
    EXPECT_EQ(nullptr, result->shared_threshold);
}

// A column_id absent from the schema fails fast (field_index -> npos) rather than mis-scoring.
TEST_F(Bm25StatsProviderTest, unknown_column_id_errors) {
    auto schema = make_schema(/*with_gin=*/true);
    auto seg = build_segment(schema, {"apple", "banana"});

    OlapReaderStatistics stats;
    auto opt = option("apple", 1.2, 0.75, /*column_id=*/"does_not_exist");
    auto st = build_tablet_bm25_stats(*schema, opt, {seg}, LakeIOOptions{}, /*use_page_cache=*/true, &stats);
    ASSERT_FALSE(st.ok());
    EXPECT_TRUE(st.status().is_internal_error()) << st.status();

    auto loader = std::make_shared<RecordingDcgLoader>();
    SegmentReadOptions read_opts;
    read_opts.tablet_schema = schema;
    read_opts.stats = &stats;
    read_opts.dcg_loader = loader;
    std::vector<std::shared_ptr<Segment>> segments{seg};
    auto resolve_status = resolve_bm25_pk_segments(opt, read_opts, &segments);
    EXPECT_TRUE(resolve_status.is_internal_error()) << resolve_status;
    EXPECT_NE(std::string_view::npos, resolve_status.message().find(opt.column_id));
    EXPECT_TRUE(loader->requests.empty());
    EXPECT_EQ(seg, segments.front());
}

// A real column that carries no builtin GIN index cannot be BM25-scored: fail fast.
TEST_F(Bm25StatsProviderTest, column_without_gin_index_errors) {
    auto schema = make_schema(/*with_gin=*/false);

    OlapReaderStatistics stats;
    auto opt = option("apple");
    // The error fires during column/index resolution, before any segment is opened.
    auto st = build_tablet_bm25_stats(*schema, opt, {}, LakeIOOptions{}, /*use_page_cache=*/true, &stats);
    ASSERT_FALSE(st.ok());
    EXPECT_TRUE(st.status().is_internal_error()) << st.status();
}

// A GIN index built DOCS-only (no freqs) cannot be scored: the provider must reject it end-to-end rather
// than fold partial statistics. Exercises the has_freqs() gate through the full segment path.
TEST_F(Bm25StatsProviderTest, docs_only_index_errors) {
    auto schema = make_schema(/*with_gin=*/true, /*options_value=*/INVERTED_INDEX_OPTIONS_DOCS);
    auto seg = build_segment(schema, {"apple banana", "cherry"});

    OlapReaderStatistics stats;
    auto opt = option("apple");
    auto st = build_tablet_bm25_stats(*schema, opt, {seg}, LakeIOOptions{}, /*use_page_cache=*/true, &stats);
    ASSERT_FALSE(st.ok());
}

// A GIN index built with parser=standard tokenizes both the corpus (at write time) and the query (in
// Phase-1) through the Lucene StandardAnalyzer. Same simple corpus/query as the happy path, so the folded
// N / avgdl / idf are identical -- what this pins is that the standard-analyzer tokenizer branch is taken.
TEST_F(Bm25StatsProviderTest, standard_parser_tokenizes_query) {
    auto schema = make_schema(/*with_gin=*/true, INVERTED_INDEX_OPTIONS_DOCS_AND_FREQS, INVERTED_INDEX_PARSER_STANDARD);
    auto seg = build_segment(schema, {"apple banana apple", "banana cherry", "apple cherry cherry cherry"});

    OlapReaderStatistics stats;
    auto opt = option("apple cherry");
    ASSIGN_OR_ABORT(auto result,
                    build_tablet_bm25_stats(*schema, opt, {seg}, LakeIOOptions{}, /*use_page_cache=*/true, &stats));
    ASSERT_NE(nullptr, result);

    EXPECT_EQ(3, result->N);
    EXPECT_NEAR(9.0 / 3.0, result->avgdl, 1e-9);
    ASSERT_EQ((std::vector<std::string>{"apple", "cherry"}), result->terms);
    ASSERT_EQ(2u, result->idf.size());
    EXPECT_NEAR(bm25_idf(3, 2), result->idf[0], 1e-9); // apple df 2 (rows 0,2)
    EXPECT_NEAR(bm25_idf(3, 2), result->idf[1], 1e-9); // cherry df 2 (rows 1,2)
}

TEST_F(Bm25StatsProviderTest, pk_resolver_uses_latest_target_column_group) {
    auto schema = make_pk_schema();
    auto empty = build_segment(schema, {});
    auto segment = build_segment(schema, {"apple", "banana", "banana"});
    constexpr int64_t kReadVersion = 5;
    auto latest_doc =
            build_doc_dcg(schema, "latest_doc.cols", kReadVersion - 1, {"apple apple apple", "apple banana", "banana"});
    const auto doc_uid = schema->column(schema->field_index("doc")).unique_id();
    const auto other_uid = schema->column(schema->field_index("other")).unique_id();
    auto unrelated = std::make_shared<DeltaColumnGroup>();
    unrelated->init(kReadVersion, {{other_uid}}, {"unrelated.cols"});
    auto older_doc = std::make_shared<DeltaColumnGroup>();
    older_doc->init(kReadVersion - 2, {{doc_uid}}, {"older_doc.cols"});
    auto loader = std::make_shared<RecordingDcgLoader>();
    // Neither file exists: an unrelated update must be skipped, and the older target must not be opened.
    loader->groups = {unrelated, latest_doc, older_doc};

    OlapReaderStatistics stats;
    SegmentReadOptions opts;
    opts.tablet_schema = schema;
    opts.stats = &stats;
    opts.dcg_loader = loader;
    opts.tablet_id = 17;
    opts.rowset_id = 23;
    opts.version = kReadVersion;
    std::vector<std::shared_ptr<Segment>> segments{nullptr, empty, segment};
    auto opt = option("apple");
    ASSERT_OK(resolve_bm25_pk_segments(opt, opts, &segments));
    EXPECT_EQ(nullptr, segments[0]);
    EXPECT_EQ(empty, segments[1]);
    ASSERT_EQ(1, loader->requests.size());
    EXPECT_EQ(TabletSegmentId(opts.tablet_id, opts.rowset_id + segment->id()), loader->requests[0].first);
    EXPECT_EQ(kReadVersion, loader->requests[0].second);
    EXPECT_EQ(kTestDir + "/latest_doc.cols", segments.back()->file_name());

    ASSIGN_OR_ABORT(auto result,
                    build_tablet_bm25_stats(*schema, opt, segments, LakeIOOptions{}, /*use_page_cache=*/true, &stats));
    EXPECT_EQ(3, result->N);
    EXPECT_DOUBLE_EQ(2.0, result->avgdl);
    ASSERT_EQ(1, result->idf.size());
    EXPECT_NEAR(bm25_idf(3, 2), result->idf.front(), 1e-9);
}

TEST_F(Bm25StatsProviderTest, pk_resolver_stops_loading_after_cancellation) {
    auto schema = make_pk_schema();
    auto first = build_segment(schema, {"apple"});
    auto second = build_segment(schema, {"banana"});
    std::vector<std::shared_ptr<Segment>> segments{first, second};
    auto loader = std::make_shared<RecordingDcgLoader>();
    std::atomic<bool> cancelled{true};
    OlapReaderStatistics stats;
    SegmentReadOptions opts;
    opts.tablet_schema = schema;
    opts.stats = &stats;
    opts.dcg_loader = loader;
    opts.is_cancelled = &cancelled;

    auto status = resolve_bm25_pk_segments(option("apple"), opts, &segments);
    EXPECT_TRUE(status.is_cancelled()) << status;
    EXPECT_TRUE(loader->requests.empty());
    EXPECT_EQ((std::vector<std::shared_ptr<Segment>>{first, second}), segments);

    cancelled.store(false);
    loader->cancel_after_load = &cancelled;
    status = resolve_bm25_pk_segments(option("apple"), opts, &segments);
    EXPECT_TRUE(status.is_cancelled()) << status;
    EXPECT_EQ(1, loader->requests.size());
    EXPECT_EQ((std::vector<std::shared_ptr<Segment>>{first, second}), segments);
}

TEST_F(Bm25StatsProviderTest, pk_resolver_propagates_load_and_file_errors) {
    auto schema = make_pk_schema();
    auto segment = build_segment(schema, {"apple"});
    std::vector<std::shared_ptr<Segment>> segments{segment};
    auto loader = std::make_shared<RecordingDcgLoader>();
    loader->result = Status::IOError("DCG metadata read failed");
    OlapReaderStatistics stats;
    SegmentReadOptions opts;
    opts.tablet_schema = schema;
    opts.stats = &stats;
    opts.dcg_loader = loader;

    auto status = resolve_bm25_pk_segments(option("apple"), opts, &segments);
    EXPECT_TRUE(status.is_io_error()) << status;
    EXPECT_EQ(loader->result.message(), status.message());
    EXPECT_EQ(segment, segments.front());

    loader->result = Status::OK();
    const auto doc_uid = schema->column(schema->field_index("doc")).unique_id();
    auto missing = std::make_shared<DeltaColumnGroup>();
    missing->init(1, {{doc_uid}}, {"missing.cols"});
    loader->groups = {missing};
    status = resolve_bm25_pk_segments(option("apple"), opts, &segments);
    EXPECT_TRUE(status.is_not_found()) << status;
    EXPECT_NE(std::string_view::npos, status.message().find("missing.cols"));
    EXPECT_EQ(segment, segments.front());
}

TEST_F(Bm25StatsProviderTest, pk_resolver_rejects_updated_column_without_gin) {
    auto schema = make_pk_schema();
    auto segment = build_segment(schema, {"apple", "banana"});
    std::vector<std::shared_ptr<Segment>> segments{segment};
    auto loader = std::make_shared<RecordingDcgLoader>();
    loader->groups = {
            build_doc_dcg(make_pk_schema(/*with_gin=*/false), "unindexed.cols", 1, {"banana", "apple apple"})};
    OlapReaderStatistics stats;
    SegmentReadOptions opts;
    opts.tablet_schema = schema;
    opts.stats = &stats;
    opts.dcg_loader = loader;

    auto status = resolve_bm25_pk_segments(option("apple"), opts, &segments);
    EXPECT_TRUE(status.is_internal_error()) << status;
    EXPECT_NE(std::string_view::npos, status.message().find("no builtin GIN index"));
    EXPECT_NE(std::string_view::npos, status.message().find("unindexed.cols"));
    EXPECT_EQ(segment, segments.front());
}

} // namespace starrocks
