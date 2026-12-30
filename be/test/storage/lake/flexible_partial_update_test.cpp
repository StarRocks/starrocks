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

// Flexible partial update on a shared-data primary key table: every row of one load updates only the columns
// of its own column set, and keeps the current value of the others (a new key takes the defaults). The load
// carries each row's set-id in the hidden "__cset__" column and the dictionary of sets in the txn meta; the
// update file holds a placeholder in every cell a row did not declare, which must never reach the table.
//
// The load is applied in row mode (partial_update_mode=flexible_row), which rewrites whole rows. The
// column-mode apply is not supported yet: the writer refuses a flexible load in column mode.

#include "common/flexible_partial_update.h"

#include <fmt/format.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "base/testutil/assert.h"
#include "base/testutil/id_generator.h"
#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "column/binary_column.h"
#include "column/chunk.h"
#include "column/chunk_factory.h"
#include "column/column_helper.h"
#include "column/fixed_length_column.h"
#include "column/nullable_column.h"
#include "column/schema.h"
#include "common/config_ingest_fwd.h"
#include "common/config_rowset_fwd.h"
#include "fs/fs_factory.h"
#include "gen_cpp/Types_types.h"
#include "storage/chunk_helper.h"
#include "storage/lake/delta_writer.h"
#include "storage/lake/rowset.h"
#include "storage/lake/tablet_manager.h"
#include "storage/lake/tablet_reader.h"
#include "storage/lake/test_util.h"
#include "storage/rowset/segment.h"
#include "storage/tablet_schema.h"
#include "storage_primitive/column_predicate_factory.h"
#include "storage_primitive/olap_tuple.h"
#include "storage_primitive/predicate_tree/predicate_tree.hpp"
#include "storage_primitive/storage_stats.h"
#include "types/type_info.h"

namespace starrocks::lake {

namespace {

constexpr int kNumValueColumns = 3;
// Default values of c1, c2, c3: what an omitted column of a NEW key must read as. In the NOT NULL table c1 has
// no default, and reads as the type's zero value.
constexpr std::array<int, kNumValueColumns> kDefaults = {0, 0, 7};
// What a row carries in a column it does not declare. Must never be read back.
constexpr int kPlaceholder = -999999;

struct Row {
    int key;
    // The value columns this row declares, a subset of {"c1", "c2", "c3"}.
    std::vector<std::string> cols;
    // New values of c1..c3; only the declared ones count.
    std::array<int, kNumValueColumns> vals{};
    bool del = false;
    // The op the row carries in place of the one `del` gives, such as one that is neither an upsert nor a delete.
    // The model ignores it, so only a load that fails may use it.
    std::optional<int8_t> raw_op = std::nullopt;
};

using Table = std::map<int, std::array<int, kNumValueColumns>>;

bool declares(const Row& row, int value_column) {
    const std::string name = "c" + std::to_string(value_column + 1);
    return std::find(row.cols.begin(), row.cols.end(), name) != row.cols.end();
}

// Applies |rows| to |table| in load order: a declared column takes the row's value, an undeclared column
// keeps the current value, or the default for a key that does not exist yet.
void apply_to_model(const std::vector<Row>& rows, Table* table) {
    for (const auto& row : rows) {
        if (row.del) {
            table->erase(row.key);
            continue;
        }
        auto it = table->find(row.key);
        if (it == table->end()) {
            it = table->emplace(row.key, kDefaults).first;
        }
        for (int c = 0; c < kNumValueColumns; ++c) {
            if (declares(row, c)) {
                it->second[c] = row.vals[c];
            }
        }
    }
}

// The rows of one memtable that decide the result: a delete followed by more rows of its key is dropped
// together with the rows of the key before it, as the memtable of a plain load drops them.
std::vector<Row> rows_kept_by_memtable(const std::vector<Row>& rows) {
    std::map<int, size_t> last_delete;
    std::map<int, size_t> last_row;
    for (size_t i = 0; i < rows.size(); ++i) {
        if (rows[i].del) {
            last_delete[rows[i].key] = i;
        }
        last_row[rows[i].key] = i;
    }
    std::vector<Row> kept;
    for (size_t i = 0; i < rows.size(); ++i) {
        auto it = last_delete.find(rows[i].key);
        if (it != last_delete.end() && it->second < last_row[rows[i].key] && i <= it->second) {
            continue;
        }
        kept.push_back(rows[i]);
    }
    return kept;
}

// Rows that repeat keys of the base table [0, 100) and new keys, by occurrence: batch i holds the i-th row
// of every key that has one.
std::vector<std::vector<Row>> repeated_rows_by_occurrence() {
    return {
            {
                    {5, {"c1"}, {501, 0, 0}},
                    {6, {"c1", "c2"}, {601, 602, 0}},
                    {7, {"c1"}, {701, 0, 0}},
                    {8, {"c1", "c2", "c3"}, {801, 802, 803}},
                    {9, {"c1"}, {901, 0, 0}},
                    {10, {}, {0, 0, 0}},
                    {11, {"c3"}, {0, 0, 1103}},
                    {1000, {"c1"}, {1, 0, 0}},
                    {1001, {"c2"}, {0, 2, 0}},
                    {1002, {"c1", "c2"}, {1, 2, 0}},
            },
            {
                    {5, {"c2"}, {0, 502, 0}},                 // disjoint
                    {6, {"c2", "c3"}, {0, 612, 613}},         // overlapping
                    {7, {"c1", "c2", "c3"}, {711, 712, 713}}, // superset
                    {8, {"c2"}, {0, 822, 0}},                 // subset
                    {9, {"c2"}, {0, 902, 0}},                 // disjoint, then a third row
                    {10, {"c3"}, {0, 0, 1003}},               // after a row declaring only the key
                    {11, {}, {0, 0, 0}},                      // declaring only the key
                    {1000, {"c3"}, {0, 0, 3}},                // new key, disjoint
                    {1001, {"c2"}, {0, 22, 0}},               // new key, the same set
                    {1002, {"c2", "c3"}, {0, 12, 13}},        // new key, overlapping, then a third row
            },
            {
                    {9, {"c1"}, {911, 0, 0}},
                    {1002, {"c1"}, {21, 0, 0}},
            },
    };
}

} // namespace

// Table: c0 INT key; c1, c2 INT nullable default 0; c3 INT nullable default 7.
class LakeFlexiblePartialUpdateTest : public TestBase {
public:
    LakeFlexiblePartialUpdateTest() : LakeFlexiblePartialUpdateTest(/*value_column_in_sort_key=*/false) {}

    // |value_column_in_sort_key|: the table is created with ORDER BY (c3, c0), a sort key that leads with a value
    // column, recorded by the columns' unique ids as FE sends an explicit ORDER BY. Every row that is not a delete
    // must declare c3 (see LakeFlexiblePartialUpdateSortKeyTest).
    // |not_null_value_columns|: c1, c2 and c3 are NOT NULL, and c1 has no default.
    // |key_sort_key_by_unique_id|: the table is created with ORDER BY (c0), a sort key of key columns only,
    // recorded by the columns' unique ids as FE sends an explicit ORDER BY (see key_sort_key_is_applied).
    explicit LakeFlexiblePartialUpdateTest(bool value_column_in_sort_key, bool not_null_value_columns = false,
                                           bool key_sort_key_by_unique_id = false)
            : TestBase(kTestDirectory), _not_null_value_columns(not_null_value_columns) {
        _tablet_metadata = std::make_shared<TabletMetadata>();
        _tablet_metadata->set_id(next_id());
        _tablet_metadata->set_version(1);
        _tablet_metadata->set_next_rowset_id(1);
        auto schema = _tablet_metadata->mutable_schema();
        schema->set_id(next_id());
        schema->set_num_short_key_columns(1);
        schema->set_keys_type(PRIMARY_KEYS);
        schema->set_num_rows_per_row_block(65535);
        auto c0 = schema->add_column();
        c0->set_unique_id(next_id());
        c0->set_name("c0");
        c0->set_type("INT");
        c0->set_is_key(true);
        c0->set_is_nullable(false);
        for (int c = 0; c < kNumValueColumns; ++c) {
            auto col = schema->add_column();
            col->set_unique_id(next_id());
            col->set_name("c" + std::to_string(c + 1));
            col->set_type("INT");
            col->set_is_key(false);
            col->set_is_nullable(!not_null_value_columns);
            col->set_aggregation("REPLACE");
            if (!not_null_value_columns || c != 0) {
                col->set_default_value(std::to_string(kDefaults[c]));
            }
        }
        if (value_column_in_sort_key) {
            // As FE sets it, so that the short key index holds the encoded c3 and a seek finds its block by value.
            schema->mutable_column(kNumValueColumns)->set_index_length(sizeof(int32_t));
            schema->add_sort_key_unique_ids(schema->column(kNumValueColumns).unique_id());
            schema->add_sort_key_unique_ids(c0->unique_id());
        }
        if (key_sort_key_by_unique_id) {
            schema->add_sort_key_unique_ids(c0->unique_id());
        }
        _tablet_schema = TabletSchema::create(*schema);
        _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));

        // The load's slots: the key, every value column any row declares, then the hidden per-row
        // column-set id right before "__op", as FE plans a flexible load.
        _slots.emplace_back(0, "c0", TypeDescriptor{LogicalType::TYPE_INT});
        for (int c = 0; c < kNumValueColumns; ++c) {
            _slots.emplace_back(c + 1, "c" + std::to_string(c + 1), TypeDescriptor{LogicalType::TYPE_INT});
        }
        _slots.emplace_back(4, LOAD_CSET_COLUMN, TypeDescriptor{LogicalType::TYPE_SMALLINT});
        _slots.emplace_back(5, "__op", TypeDescriptor{LogicalType::TYPE_TINYINT});
        for (auto& slot : _slots) {
            _slot_pointers.emplace_back(&slot);
        }
        for (int i = 0; i < static_cast<int>(_slots.size()); ++i) {
            _slot_cid_map.emplace(i, i);
        }
    }

    void SetUp() override {
        clear_and_init_test_dir();
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
        CHECK_OK(_tablet_mgr->create_schema_file(_tablet_metadata->id(), _tablet_metadata->schema()));
    }

    void TearDown() override { remove_test_dir_or_die(); }

protected:
    // Base rows for keys [0, n): c1 = k * 11, c2 = k * 12, c3 = k * 13.
    void write_base(int n, int64_t* version, Table* model) {
        auto c0 = Int32Column::create();
        std::array<MutableColumnPtr, kNumValueColumns> values;
        for (auto& v : values) {
            v = Int32Column::create();
        }
        for (int k = 0; k < n; ++k) {
            c0->append(k);
            for (int c = 0; c < kNumValueColumns; ++c) {
                down_cast<Int32Column*>(values[c].get())->append(k * (11 + c));
            }
            (*model)[k] = {k * 11, k * 12, k * 13};
        }
        Chunk::SlotHashMap slot_map;
        for (int i = 0; i <= kNumValueColumns; ++i) {
            slot_map.emplace(i, i);
        }
        Columns columns;
        columns.emplace_back(std::move(c0));
        for (auto& v : values) {
            columns.emplace_back(std::move(v));
        }
        Chunk chunk(std::move(columns), slot_map);
        std::vector<uint32_t> indexes(n);
        for (int i = 0; i < n; ++i) indexes[i] = i;
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(_tablet_metadata->id())
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .build());
        CHECK_OK(delta_writer->open());
        CHECK_OK(delta_writer->write(chunk, indexes.data(), indexes.size()));
        CHECK_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        CHECK_OK(publish_single_version(_tablet_metadata->id(), *version + 1, txn_id).status());
        ++(*version);
    }

    // Builds the chunk of one batch: every row carries every value column (a placeholder where it declares
    // nothing), its set-id interned into |dict| (the json scanner's job), and its op. A NOT NULL column comes
    // without its null flags, as the sink hands it over (OlapTableSink::_validate_data). With
    // |declared_columns_only| the chunk holds only the value columns that some of its rows declare, as the sink
    // sends it (PTabletWriterAddChunkRequest.flexible_column_subset).
    Chunk build_chunk(const std::vector<Row>& rows, ColumnSetDict* dict, bool upper_case_names,
                      bool declared_columns_only = false) {
        auto c0 = Int32Column::create();
        std::array<MutableColumnPtr, kNumValueColumns> values;
        for (auto& v : values) {
            if (_not_null_value_columns) {
                v = Int32Column::create();
            } else {
                v = NullableColumn::create(Int32Column::create(), NullColumn::create());
            }
        }
        auto cset = Int16Column::create();
        auto op = Int8Column::create();
        for (const auto& row : rows) {
            c0->append(row.key);
            for (int c = 0; c < kNumValueColumns; ++c) {
                values[c]->append_datum(Datum(declares(row, c) ? row.vals[c] : kPlaceholder));
            }
            std::vector<std::string> names = row.cols;
            names.emplace_back("c0");
            if (upper_case_names) {
                for (auto& name : names) {
                    std::transform(name.begin(), name.end(), name.begin(), ::toupper);
                }
            }
            const ColumnSetId set_id = dict->intern(names);
            CHECK_NE(kInvalidColumnSetId, set_id);
            cset->append(static_cast<int16_t>(set_id));
            op->append(row.raw_op.has_value() ? *row.raw_op
                                              : static_cast<int8_t>(row.del ? TOpType::DELETE : TOpType::UPSERT));
        }
        Columns columns;
        columns.emplace_back(std::move(c0));
        for (auto& v : values) {
            columns.emplace_back(std::move(v));
        }
        columns.emplace_back(std::move(cset));
        columns.emplace_back(std::move(op));
        if (!declared_columns_only) {
            return Chunk(std::move(columns), _slot_cid_map);
        }
        // Slot i is column i of the full chunk.
        Columns declared;
        Chunk::SlotHashMap slot_map;
        for (int i = 0; i < static_cast<int>(columns.size()); ++i) {
            const bool value_column = i >= 1 && i <= kNumValueColumns;
            if (value_column &&
                std::none_of(rows.begin(), rows.end(), [&](const Row& row) { return declares(row, i - 1); })) {
                continue;
            }
            slot_map.emplace(i, declared.size());
            declared.emplace_back(std::move(columns[i]));
        }
        return Chunk(std::move(declared), slot_map);
    }

    struct LoadOptions {
        // Put the load's dictionary in the registry, as the json scanner of the load does.
        bool register_dictionary = true;
        // Intern the column names in upper case, as a `columns` header written in another case would.
        bool upper_case_names = false;
        std::string merge_condition;
        // Flush after every batch, so that every batch becomes its own segment.
        bool flush_each_batch = true;
        // When set, receives the number of table columns that each segment of the load holds.
        std::vector<int>* segment_columns = nullptr;
        // Each batch's chunk holds only the value columns that some of its rows declare.
        bool declared_columns_only = false;
    };

    // Writes |batches| as ONE flexible load, by default flushing after each batch so that every batch
    // becomes its own segment, and publishes it.
    Status flexible_load(const std::vector<std::vector<Row>>& batches, PartialUpdateMode mode, int64_t* version,
                         const LoadOptions& options) {
        auto txn_id = next_id();
        ColumnSetDict unregistered;
        ColumnSetDictPtr dict;
        if (options.register_dictionary) {
            dict = FlexiblePartialUpdateRegistry::instance()->retain(txn_id);
        }
        DeferOp release([&]() {
            if (options.register_dictionary) {
                FlexiblePartialUpdateRegistry::instance()->release(txn_id);
            }
        });
        ASSIGN_OR_RETURN(auto delta_writer, DeltaWriterBuilder()
                                                    .set_tablet_manager(_tablet_mgr.get())
                                                    .set_tablet_id(_tablet_metadata->id())
                                                    .set_txn_id(txn_id)
                                                    .set_partition_id(_partition_id)
                                                    .set_mem_tracker(_mem_tracker.get())
                                                    .set_schema_id(_tablet_schema->id())
                                                    .set_slot_descriptors(&_slot_pointers)
                                                    .set_merge_condition(options.merge_condition)
                                                    .set_flexible_partial_update(true)
                                                    .set_partial_update_mode(mode)
                                                    .build());
        DeferOp close([&]() { delta_writer->close(); });
        RETURN_IF_ERROR(delta_writer->open());
        for (const auto& rows : batches) {
            auto chunk = build_chunk(rows, dict != nullptr ? dict.get() : &unregistered, options.upper_case_names,
                                     options.declared_columns_only);
            std::vector<uint32_t> indexes(rows.size());
            for (size_t i = 0; i < rows.size(); ++i) indexes[i] = static_cast<uint32_t>(i);
            RETURN_IF_ERROR(delta_writer->write(chunk, indexes.data(), indexes.size()));
            if (options.flush_each_batch) {
                RETURN_IF_ERROR(delta_writer->flush());
            }
        }
        ASSIGN_OR_RETURN(auto txn_log, delta_writer->finish_with_txnlog());
        if (options.segment_columns != nullptr) {
            ASSIGN_OR_RETURN(auto fs, FileSystemFactory::CreateSharedFromString(kTestDirectory));
            const auto& rowset = txn_log->op_write().rowset();
            for (int i = 0; i < rowset.segment_metas_size(); ++i) {
                auto path = _tablet_mgr->segment_location(_tablet_metadata->id(), rowset.segment_metas(i).filename());
                ASSIGN_OR_RETURN(auto segment, Segment::open(fs, FileInfo{path}, i, _tablet_schema));
                options.segment_columns->push_back(static_cast<int>(segment->num_columns()));
            }
        }
        RETURN_IF_ERROR(publish_single_version(_tablet_metadata->id(), *version + 1, txn_id).status());
        ++(*version);
        return Status::OK();
    }

    Status flexible_load(const std::vector<std::vector<Row>>& batches, PartialUpdateMode mode, int64_t* version) {
        return flexible_load(batches, mode, version, LoadOptions{});
    }

    Table read_table(int64_t version) { return read_table(version, TabletReaderParams()); }

    Table read_table(int64_t version, const TabletReaderParams& params) {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(_tablet_metadata->id(), version));
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *_schema);
        CHECK_OK(reader->prepare());
        CHECK_OK(reader->open(params));
        auto chunk = ChunkFactory::new_chunk(*_schema, 256);
        Table table;
        while (true) {
            chunk->reset();
            auto st = reader->get_next(chunk.get());
            if (st.is_end_of_file()) break;
            CHECK_OK(st);
            for (size_t i = 0; i < chunk->num_rows(); ++i) {
                const int key = chunk->get_column_by_index(0)->get(i).get_int32();
                CHECK(table.count(key) == 0) << "duplicate key " << key;
                auto& values = table[key];
                for (int c = 0; c < kNumValueColumns; ++c) {
                    const auto datum = chunk->get_column_by_index(c + 1)->get(i);
                    // NULL is never expected: read it as the placeholder so that a mismatch names it.
                    values[c] = datum.is_null() ? kPlaceholder : datum.get_int32();
                }
            }
        }
        return table;
    }

    static void expect_table_eq(const Table& expected, const Table& actual) {
        EXPECT_EQ(expected.size(), actual.size());
        for (const auto& [key, values] : expected) {
            auto it = actual.find(key);
            ASSERT_TRUE(it != actual.end()) << "missing key " << key;
            for (int c = 0; c < kNumValueColumns; ++c) {
                EXPECT_EQ(values[c], it->second[c]) << "key " << key << " column c" << (c + 1);
            }
        }
        for (const auto& [key, values] : actual) {
            EXPECT_TRUE(expected.count(key) > 0) << "unexpected key " << key;
        }
    }

    // The delta column group files of |version|: every one of them must be an ordinary `.cols` file.
    int count_cols_files(int64_t version) {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(_tablet_metadata->id(), version));
        int files = 0;
        for (const auto& [rssid, dcg] : metadata->dcg_meta().dcgs()) {
            for (const auto& file : dcg.column_files()) {
                EXPECT_TRUE(file.size() > 5 && file.compare(file.size() - 5, 5, ".cols") == 0) << file;
                ++files;
            }
        }
        return files;
    }

    // Rows over the base table [0, 100): different column sets, new keys, and deletes.
    static std::vector<Row> mixed_rows() {
        return {
                {5, {"c1"}, {5001, 0, 0}},
                {9, {"c2", "c3"}, {0, 9002, 9003}},
                {20, {"c1", "c3"}, {20001, 0, 20003}},
                {21, {}, {0, 0, 0}}, // declares only the key: nothing changes
                {30, {"c1", "c2", "c3"}, {30001, 30002, 30003}},
                {40, {}, {0, 0, 0}, true},
                {1000, {"c2"}, {0, 1000002, 0}}, // new key: c1 and c3 take their defaults
                {1001, {"c1", "c3"}, {1001001, 0, 1001003}},
                {1002, {}, {0, 0, 0}}, // new key declaring nothing but the key: all defaults
        };
    }

    // Suffix with PID so concurrent processes (e.g. gtest-parallel) never share this dir: the suites of this
    // file run at once, and every SetUp/TearDown wipes the directory.
    inline static const std::string kTestDirectory = "test_lake_flexible_partial_update_" + std::to_string(getpid());
    constexpr static int kBaseRows = 100;

    const bool _not_null_value_columns;
    std::shared_ptr<TabletMetadata> _tablet_metadata;
    std::shared_ptr<TabletSchema> _tablet_schema;
    std::shared_ptr<Schema> _schema;
    int64_t _partition_id = 4461;
    std::vector<SlotDescriptor> _slots;
    std::vector<SlotDescriptor*> _slot_pointers;
    Chunk::SlotHashMap _slot_cid_map;
};

// Row mode: the same load, applied by rewriting the full rows.
TEST_F(LakeFlexiblePartialUpdateTest, row_mode_applies_each_row_to_its_own_columns) {
    int64_t version = 1;
    Table model;
    write_base(kBaseRows, &version, &model);

    const auto rows = mixed_rows();
    ASSERT_OK(flexible_load({rows}, PartialUpdateMode::ROW_MODE, &version));
    apply_to_model(rows, &model);
    expect_table_eq(model, read_table(version));
    EXPECT_EQ(0, count_cols_files(version));
}

// The sink sends of each chunk only the value columns that some of its rows declare
// (PTabletWriterAddChunkRequest.flexible_column_subset). Batches that each lack some of the columns that the rows
// of the batches before them declare give the same table as chunks with every column: in one memtable, where a
// batch takes a placeholder in the columns it lacks, and in one segment per batch.
TEST_F(LakeFlexiblePartialUpdateTest, chunks_hold_only_the_declared_columns) {
    int64_t version = 1;
    Table model;
    write_base(kBaseRows, &version, &model);
    for (const bool flush_each_batch : {false, true}) {
        SCOPED_TRACE(fmt::format("flush_each_batch={}", flush_each_batch));
        // The last batch declares only c1, after batches that declare c2 and c3.
        const auto batches = repeated_rows_by_occurrence();
        LoadOptions options;
        options.flush_each_batch = flush_each_batch;
        options.declared_columns_only = true;
        ASSERT_OK(flexible_load(batches, PartialUpdateMode::ROW_MODE, &version, options));
        for (const auto& rows : batches) {
            apply_to_model(rows, &model);
        }
        expect_table_eq(model, read_table(version));

        // A batch that declares only c3, then one that declares only c1: the memtable widens with c1 while the
        // second chunk lacks c3.
        const std::vector<std::vector<Row>> disjoint = {
                {{5, {"c3"}, {0, 0, 5003}}, {6, {"c3"}, {0, 0, 6003}}, {2000, {"c3"}, {0, 0, 2003}}},
                {{5, {"c1"}, {5101, 0, 0}}, {7, {"c1"}, {7101, 0, 0}}, {2001, {"c1"}, {2101, 0, 0}}},
        };
        ASSERT_OK(flexible_load(disjoint, PartialUpdateMode::ROW_MODE, &version, options));
        for (const auto& rows : disjoint) {
            apply_to_model(rows, &model);
        }
        expect_table_eq(model, read_table(version));
    }
}

// A chunk always holds the key columns, "__cset__" and "__op". One without its key column fails the write
// before the memtable takes any of its rows.
TEST_F(LakeFlexiblePartialUpdateTest, chunk_without_its_key_column_fails) {
    int64_t version = 1;
    Table model;
    write_base(kBaseRows, &version, &model);

    auto txn_id = next_id();
    auto dict = FlexiblePartialUpdateRegistry::instance()->retain(txn_id);
    DeferOp release([&]() { FlexiblePartialUpdateRegistry::instance()->release(txn_id); });
    ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                               .set_tablet_manager(_tablet_mgr.get())
                                               .set_tablet_id(_tablet_metadata->id())
                                               .set_txn_id(txn_id)
                                               .set_partition_id(_partition_id)
                                               .set_mem_tracker(_mem_tracker.get())
                                               .set_schema_id(_tablet_schema->id())
                                               .set_slot_descriptors(&_slot_pointers)
                                               .set_flexible_partial_update(true)
                                               .set_partial_update_mode(PartialUpdateMode::ROW_MODE)
                                               .build());
    DeferOp close([&]() { delta_writer->close(); });
    ASSERT_OK(delta_writer->open());

    auto full = build_chunk({{5, {"c1"}, {5001, 0, 0}}}, dict.get(), false);
    // Slot 0, c0, left out.
    Columns columns;
    Chunk::SlotHashMap slot_map;
    for (const SlotId slot_id : {1, 4, 5}) {
        slot_map.emplace(slot_id, columns.size());
        columns.emplace_back(full.get_column_by_slot_id(slot_id));
    }
    Chunk chunk(std::move(columns), slot_map);
    const uint32_t index = 0;
    auto st = delta_writer->write(chunk, &index, 1);
    ASSERT_FALSE(st.ok());
    EXPECT_NE(std::string::npos, st.message().find("lacks column 'c0'")) << st;
}

// Parameterized by the apply mode. Row mode is the only one supported today; the column-mode apply joins the
// list once it is supported.
class LakeFlexiblePartialUpdateModeTest : public LakeFlexiblePartialUpdateTest,
                                          public ::testing::WithParamInterface<PartialUpdateMode> {};

INSTANTIATE_TEST_SUITE_P(FlexibleModes, LakeFlexiblePartialUpdateModeTest,
                         ::testing::Values(PartialUpdateMode::ROW_MODE));

// Every row declaring the same single column behaves like a plain partial update of that column.
TEST_P(LakeFlexiblePartialUpdateModeTest, homogeneous_column_set) {
    int64_t version = 1;
    Table model;
    write_base(kBaseRows, &version, &model);
    std::vector<Row> rows;
    for (int k : {3, 50, 99}) {
        rows.push_back({k, {"c2"}, {0, k * 1000, 0}});
    }
    ASSERT_OK(flexible_load({rows}, GetParam(), &version));
    apply_to_model(rows, &model);
    expect_table_eq(model, read_table(version));
}

// The same existing key updated by two segments of one load, each declaring other columns: the later
// segment wins only for the columns it declares.
TEST_P(LakeFlexiblePartialUpdateModeTest, existing_key_in_two_segments_of_one_load) {
    int64_t version = 1;
    Table model;
    write_base(kBaseRows, &version, &model);
    const std::vector<std::vector<Row>> batches = {
            {{7, {"c1"}, {7001, 0, 0}}, {8, {"c1", "c2"}, {8001, 8002, 0}}},
            {{7, {"c2"}, {0, 7002, 0}}, {8, {"c3"}, {0, 0, 8003}}},
    };
    ASSERT_OK(flexible_load(batches, GetParam(), &version));
    apply_to_model(batches[0], &model);
    apply_to_model(batches[1], &model);
    expect_table_eq(model, read_table(version));
}

// A new key written by two segments of one load keeps what the first one declared and the second one did
// not.
TEST_P(LakeFlexiblePartialUpdateModeTest, new_key_in_two_segments_of_one_load) {
    int64_t version = 1;
    Table model;
    write_base(kBaseRows, &version, &model);
    const std::vector<std::vector<Row>> batches = {
            {{2000, {"c1"}, {2000001, 0, 0}}},
            {{2000, {"c3"}, {0, 0, 2000003}}},
    };
    ASSERT_OK(flexible_load(batches, GetParam(), &version));
    apply_to_model(batches[0], &model);
    apply_to_model(batches[1], &model);
    expect_table_eq(model, read_table(version));
}

// Rows of one memtable that repeat a key are merged column by column: every column takes the value of the
// last row that declares it.
TEST_P(LakeFlexiblePartialUpdateModeTest, repeated_key_in_one_memtable) {
    int64_t version = 1;
    Table model;
    write_base(kBaseRows, &version, &model);
    std::vector<Row> rows;
    for (const auto& batch : repeated_rows_by_occurrence()) {
        rows.insert(rows.end(), batch.begin(), batch.end());
    }
    ASSERT_OK(flexible_load({rows}, GetParam(), &version));
    apply_to_model(rows, &model);
    expect_table_eq(model, read_table(version));
}

// The same rows, every occurrence of a key in its own segment.
TEST_P(LakeFlexiblePartialUpdateModeTest, repeated_key_across_segments) {
    int64_t version = 1;
    Table model;
    write_base(kBaseRows, &version, &model);
    const auto batches = repeated_rows_by_occurrence();
    ASSERT_OK(flexible_load(batches, GetParam(), &version));
    for (const auto& batch : batches) {
        apply_to_model(batch, &model);
    }
    expect_table_eq(model, read_table(version));
}

// A memtable that fills up is flushed without the early merge of a plain load, whose aggregation would let
// the last row of a key replace the rows before it.
TEST_P(LakeFlexiblePartialUpdateModeTest, repeated_key_when_memtable_fills_up) {
    const auto saved_write_buffer_size = config::write_buffer_size;
    config::write_buffer_size = 1;
    DeferOp restore([&]() { config::write_buffer_size = saved_write_buffer_size; });
    int64_t version = 1;
    Table model;
    write_base(kBaseRows, &version, &model);
    const auto batches = repeated_rows_by_occurrence();
    LoadOptions options;
    options.flush_each_batch = false;
    ASSERT_OK(flexible_load(batches, GetParam(), &version, options));
    for (const auto& batch : batches) {
        apply_to_model(batch, &model);
    }
    expect_table_eq(model, read_table(version));
}

// Deletes among the rows of a key keep the semantics of a plain load: a key whose last row is a delete is
// deleted, and a delete followed by more rows is dropped with the rows before it.
TEST_P(LakeFlexiblePartialUpdateModeTest, repeated_key_with_deletes_in_one_memtable) {
    int64_t version = 1;
    Table model;
    write_base(kBaseRows, &version, &model);
    const std::vector<Row> rows = {
            {12, {"c1"}, {1201, 0, 0}},  {13, {"c1"}, {1301, 0, 0}}, {14, {}, {0, 0, 0}, true},
            {15, {"c1"}, {1501, 0, 0}},  {16, {"c1"}, {1601, 0, 0}}, {2000, {"c1"}, {1, 0, 0}},
            {2001, {"c1"}, {1, 0, 0}},   {12, {}, {0, 0, 0}, true}, // deleted
            {13, {}, {0, 0, 0}, true},                              // then updated again: c1 keeps the table's value
            {14, {"c3"}, {0, 0, 1403}},                             // updated after a delete
            {15, {"c2"}, {0, 1502, 0}},                             // deleted after two updates
            {16, {}, {0, 0, 0}, true},   // then updated twice: both updates count, c1 keeps the table's value
            {2000, {}, {0, 0, 0}, true}, // a new key deleted again
            {2001, {}, {0, 0, 0}, true}, // a new key deleted, then inserted again
            {13, {"c2"}, {0, 1302, 0}},  {15, {}, {0, 0, 0}, true},  {16, {"c2"}, {0, 1602, 0}},
            {2001, {"c2"}, {0, 2, 0}},   {16, {"c3"}, {0, 0, 1603}},
    };
    ASSERT_OK(flexible_load({rows}, GetParam(), &version));
    apply_to_model(rows_kept_by_memtable(rows), &model);
    EXPECT_EQ(0, model.count(12));
    EXPECT_EQ(13 * 11, model[13][0]);
    EXPECT_EQ((std::array<int, kNumValueColumns>{16 * 11, 1602, 1603}), model[16]);
    EXPECT_EQ(0, model.count(2000));
    EXPECT_EQ(kDefaults[0], model[2001][0]);
    expect_table_eq(model, read_table(version));
}

// A flush holding only deletes leaves a segment without rows; the publish must still succeed and apply
// the other segments.
TEST_P(LakeFlexiblePartialUpdateModeTest, delete_only_segment) {
    int64_t version = 1;
    Table model;
    write_base(kBaseRows, &version, &model);
    const std::vector<std::vector<Row>> batches = {
            {{10, {}, {0, 0, 0}, true}, {11, {}, {0, 0, 0}, true}},
            {{12, {"c2"}, {0, 12002, 0}}, {3000, {"c1"}, {3000001, 0, 0}}},
    };
    ASSERT_OK(flexible_load(batches, GetParam(), &version));
    apply_to_model(batches[0], &model);
    apply_to_model(batches[1], &model);
    expect_table_eq(model, read_table(version));
}

// The dictionary names the load's source columns, which FE matched to the table's columns ignoring case.
TEST_P(LakeFlexiblePartialUpdateModeTest, column_set_names_match_ignoring_case) {
    int64_t version = 1;
    Table model;
    write_base(kBaseRows, &version, &model);
    const auto rows = mixed_rows();
    LoadOptions options;
    options.upper_case_names = true;
    ASSERT_OK(flexible_load({rows}, GetParam(), &version, options));
    apply_to_model(rows, &model);
    expect_table_eq(model, read_table(version));
}

// Rows carrying set-ids without the dictionary to decode them cannot be applied: as a plain partial update
// they would overwrite every column a row did not declare. The load fails instead.
TEST_P(LakeFlexiblePartialUpdateModeTest, missing_dictionary_fails_the_load) {
    int64_t version = 1;
    Table model;
    write_base(kBaseRows, &version, &model);
    LoadOptions options;
    options.register_dictionary = false;
    auto st = flexible_load({mixed_rows()}, GetParam(), &version, options);
    ASSERT_FALSE(st.ok());
    EXPECT_TRUE(st.message().find("column-set dictionary") != std::string::npos) << st;
    EXPECT_EQ(2, version);
    expect_table_eq(model, read_table(version));
}

// There is no flexible-aware conditional apply.
TEST_F(LakeFlexiblePartialUpdateTest, merge_condition_is_rejected) {
    int64_t version = 1;
    Table model;
    write_base(kBaseRows, &version, &model);
    LoadOptions options;
    options.merge_condition = "c1";
    auto st = flexible_load({mixed_rows()}, PartialUpdateMode::ROW_MODE, &version, options);
    ASSERT_TRUE(st.is_not_supported()) << st;
    expect_table_eq(model, read_table(version));
}

// The column-mode apply is not supported yet: the writer refuses a flexible load in column mode before anything
// is written, so the update files' NULL placeholders can never be merged onto the columns a row did not declare.
TEST_F(LakeFlexiblePartialUpdateTest, column_mode_is_rejected) {
    int64_t version = 1;
    Table model;
    write_base(kBaseRows, &version, &model);
    auto st = flexible_load({mixed_rows()}, PartialUpdateMode::COLUMN_UPDATE_MODE, &version);
    ASSERT_TRUE(st.is_not_supported()) << st;
    EXPECT_TRUE(st.message().find("row mode") != std::string::npos) << st;
    EXPECT_EQ(2, version);
    expect_table_eq(model, read_table(version));
}

// Table: c0 INT key; c1 INT NOT NULL without a default; c2 INT NOT NULL default 0; c3 INT NOT NULL default 7.
class LakeFlexiblePartialUpdateNotNullTest : public LakeFlexiblePartialUpdateTest {
public:
    LakeFlexiblePartialUpdateNotNullTest()
            : LakeFlexiblePartialUpdateTest(/*value_column_in_sort_key=*/false, /*not_null_value_columns=*/true) {}
};

// NOT NULL value columns, which the sink hands over without null flags once it has let the placeholder of an
// omitted column through. The storage side only: that sink check is covered by OlapTableSinkFlexibleTest. An
// omitted column keeps its current value, a delete that carries only the key deletes, and a new key takes the
// column's default, or the type's zero value for c1, which has none, as in a plain partial update. The
// placeholder is never read back, in a single row or in rows of one key merged in the memtable.
TEST_F(LakeFlexiblePartialUpdateNotNullTest, omitted_columns_keep_their_values) {
    int64_t version = 1;
    Table model;
    write_base(kBaseRows, &version, &model);

    const auto rows = mixed_rows();
    ASSERT_OK(flexible_load({rows}, PartialUpdateMode::ROW_MODE, &version));
    apply_to_model(rows, &model);
    EXPECT_EQ(0, model.count(40));
    EXPECT_EQ((std::array<int, kNumValueColumns>{0, 1000002, 7}), model[1000]);
    expect_table_eq(model, read_table(version));

    std::vector<Row> repeated;
    for (const auto& batch : repeated_rows_by_occurrence()) {
        repeated.insert(repeated.end(), batch.begin(), batch.end());
    }
    ASSERT_OK(flexible_load({repeated}, PartialUpdateMode::ROW_MODE, &version));
    apply_to_model(repeated, &model);
    expect_table_eq(model, read_table(version));
}

// A segment holds the key, "__cset__" and only the value columns that rows written to the writer declare, and the
// publish reads from it only the columns its rows declare. No row here declares c1, which is NOT NULL without a
// default, so no segment has it.
// A NOT NULL column that a chunk lacks takes the type's zero value as its placeholder, which no row reads.
TEST_F(LakeFlexiblePartialUpdateNotNullTest, chunks_hold_only_the_declared_columns) {
    int64_t version = 1;
    Table model;
    write_base(kBaseRows, &version, &model);

    const auto batches = repeated_rows_by_occurrence();
    LoadOptions options;
    options.flush_each_batch = false;
    options.declared_columns_only = true;
    ASSERT_OK(flexible_load(batches, PartialUpdateMode::ROW_MODE, &version, options));
    for (const auto& rows : batches) {
        apply_to_model(rows, &model);
    }
    expect_table_eq(model, read_table(version));
}

TEST_F(LakeFlexiblePartialUpdateNotNullTest, segments_hold_only_the_declared_columns) {
    int64_t version = 1;
    Table model;
    write_base(kBaseRows, &version, &model);

    const std::vector<std::vector<Row>> batches = {
            {{5, {"c2"}, {0, 502, 0}}, {6, {"c2"}, {0, 602, 0}}, {1000, {"c2"}, {0, 1000002, 0}}},
            {{7, {"c3"}, {0, 0, 703}}, {5, {"c2", "c3"}, {0, 512, 513}}, {1001, {}, {0, 0, 0}}},
    };
    for (bool flush_each_batch : {true, false}) {
        SCOPED_TRACE(flush_each_batch ? "a memtable per batch" : "one memtable");
        std::vector<int> segment_columns;
        LoadOptions options;
        options.flush_each_batch = flush_each_batch;
        options.segment_columns = &segment_columns;
        ASSERT_OK(flexible_load(batches, PartialUpdateMode::ROW_MODE, &version, options));
        // A memtable per batch: c0 and c2, then c0, c2 and c3, as the second memtable starts from the columns
        // declared before it and widens. One memtable widens with rows in it, which take a placeholder in c3.
        EXPECT_EQ(flush_each_batch ? std::vector<int>({2, 3}) : std::vector<int>({3}), segment_columns);
        for (const auto& rows : batches) {
            apply_to_model(rows, &model);
        }
        expect_table_eq(model, read_table(version));
    }
}

// Table: c0 INT key; c1, c2, c3 as above; ORDER BY (c3, c0), recorded by unique id. The base rows are in sort
// key order too: c3 = c0 * 13.
//
// The memtable orders the rows of a segment by (c3, c0), and the publish keeps that order when it fills in the
// columns a row omits. So every row that is not a delete must declare c3: a row that omitted it would be placed
// by its placeholder, and the segment would be out of order for its short key index.
class LakeFlexiblePartialUpdateSortKeyTest : public LakeFlexiblePartialUpdateTest {
public:
    LakeFlexiblePartialUpdateSortKeyTest() : LakeFlexiblePartialUpdateTest(/*value_column_in_sort_key=*/true) {}

protected:
    // Every segment of |version| holds its rows in sort key order, NULL first, which its short key index is built
    // on. That covers every physical row, also those a later load deleted.
    void expect_segments_in_sort_key_order(int64_t version) {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(_tablet_metadata->id(), version));
        int segments = 0;
        for (int r = 0; r < metadata->rowsets_size(); ++r) {
            auto rowset = std::make_shared<Rowset>(_tablet_mgr.get(), metadata, r, /*compaction_segment_limit=*/0);
            OlapReaderStatistics stats;
            ASSIGN_OR_ABORT(auto iters, rowset->get_each_segment_iterator(*_schema, false, &stats));
            for (size_t s = 0; s < iters.size(); ++s) {
                if (iters[s] == nullptr) {
                    continue;
                }
                ++segments;
                DeferOp close_iter([&]() { iters[s]->close(); });
                // (c3 is not NULL, c3, c0) of the previous row.
                std::optional<std::tuple<bool, int, int>> prev;
                auto chunk = ChunkFactory::new_chunk(*_schema, 256);
                while (true) {
                    chunk->reset();
                    auto st = iters[s]->get_next(chunk.get());
                    if (st.is_end_of_file()) break;
                    ASSERT_OK(st);
                    for (size_t i = 0; i < chunk->num_rows(); ++i) {
                        const auto c3 = chunk->get_column_by_index(kNumValueColumns)->get(i);
                        const std::tuple<bool, int, int> cur{!c3.is_null(), c3.is_null() ? 0 : c3.get_int32(),
                                                             chunk->get_column_by_index(0)->get(i).get_int32()};
                        if (prev.has_value()) {
                            EXPECT_TRUE(*prev <= cur) << "rowset " << r << " segment " << s << ": (c3, c0) = ("
                                                      << std::get<1>(cur) << ", " << std::get<2>(cur) << ") follows ("
                                                      << std::get<1>(*prev) << ", " << std::get<2>(*prev) << ")";
                        }
                        prev = cur;
                    }
                }
            }
        }
        EXPECT_GT(segments, 0);
    }

    // The keys of |version| whose c3 is in [lo, hi], read through a seek on the sort key, which every segment
    // resolves through its short key index.
    Table read_sort_key_range(int64_t version, int lo, int hi) {
        TabletReaderParams params;
        params.range = TabletReaderParams::RangeStartOperation::GE;
        params.end_range = TabletReaderParams::RangeEndOperation::LE;
        params.start_key = {OlapTuple({std::to_string(lo)})};
        params.end_key = {OlapTuple({std::to_string(hi)})};
        return read_table(version, params);
    }

    // A seek for c3 in [lo, hi] returns the rows of |model| in that range.
    void expect_sort_key_range(const Table& model, int64_t version, int lo, int hi) {
        SCOPED_TRACE(fmt::format("c3 in [{}, {}]", lo, hi));
        Table expected;
        for (const auto& [key, values] : model) {
            if (values[kNumValueColumns - 1] >= lo && values[kNumValueColumns - 1] <= hi) {
                expected.emplace(key, values);
            }
        }
        expect_table_eq(expected, read_sort_key_range(version, lo, hi));
    }

    // Checks |version| against |model|: the whole table, the row order of every segment, and seeks on c3.
    void expect_table_in_sort_key_order(const Table& model, int64_t version) {
        expect_table_eq(model, read_table(version));
        expect_segments_in_sort_key_order(version);
        for (const auto& [lo, hi] : std::vector<std::pair<int, int>>{{0, 10}, {60, 100}, {900, 2000}, {0, 100000}}) {
            expect_sort_key_range(model, version, lo, hi);
        }
    }
};

// Rows of one memtable that repeat a key, every one declaring c3: the merged row takes c3 from the last row of
// the key, like any other column, and the memtable orders the merged rows by it. Keys 5, 6 and 7 move away from
// c3 in [60, 100], where the base rows put them.
TEST_F(LakeFlexiblePartialUpdateSortKeyTest, rows_of_a_key_are_merged_and_ordered_by_sort_key) {
    int64_t version = 1;
    Table model;
    write_base(kBaseRows, &version, &model);
    const std::vector<Row> rows = {
            {5, {"c1", "c3"}, {501, 0, 1000}},
            {6, {"c2", "c3"}, {0, 602, 3}},
            {7, {"c3"}, {0, 0, 2}},
            {1000, {"c1", "c3"}, {1, 0, 40}},
            {1001, {"c3"}, {0, 0, 1}},
            {5, {"c2", "c3"}, {0, 502, 4}},
            {6, {"c1", "c3"}, {611, 0, 3}},
            {1000, {"c2", "c3"}, {0, 2, 900}},
            {7, {"c1", "c2", "c3"}, {711, 712, 2000}},
    };
    ASSERT_OK(flexible_load({rows}, PartialUpdateMode::ROW_MODE, &version));
    apply_to_model(rows, &model);
    EXPECT_EQ((std::array<int, kNumValueColumns>{501, 502, 4}), model[5]);
    EXPECT_EQ((std::array<int, kNumValueColumns>{611, 602, 3}), model[6]);
    EXPECT_EQ((std::array<int, kNumValueColumns>{1, 2, 900}), model[1000]);
    EXPECT_EQ((std::array<int, kNumValueColumns>{0, 0, 1}), model[1001]);
    expect_table_in_sort_key_order(model, version);
}

// The same keys updated by three segments of one load, each giving c3 another value: every segment is in sort
// key order on its own, and a key is found only under the c3 of its last update.
TEST_F(LakeFlexiblePartialUpdateSortKeyTest, sort_key_changes_across_segments) {
    int64_t version = 1;
    Table model;
    write_base(kBaseRows, &version, &model);
    const std::vector<std::vector<Row>> batches = {
            {{20, {"c1", "c3"}, {2001, 0, 5}}, {21, {"c3"}, {0, 0, 1500}}, {3000, {"c2", "c3"}, {0, 3002, 7}}},
            {{20, {"c2", "c3"}, {0, 2002, 1600}},
             {21, {"c1", "c3"}, {2101, 0, 6}},
             {3000, {"c3"}, {0, 0, 8}},
             {22, {"c3"}, {0, 0, 22 * 13}}},
            {{20, {"c3"}, {0, 0, 9}}},
    };
    ASSERT_OK(flexible_load(batches, PartialUpdateMode::ROW_MODE, &version));
    for (const auto& batch : batches) {
        apply_to_model(batch, &model);
    }
    EXPECT_EQ((std::array<int, kNumValueColumns>{2001, 2002, 9}), model[20]);
    EXPECT_EQ((std::array<int, kNumValueColumns>{2101, 21 * 12, 6}), model[21]);
    EXPECT_EQ((std::array<int, kNumValueColumns>{0, 3002, 8}), model[3000]);
    expect_table_in_sort_key_order(model, version);
    EXPECT_TRUE(read_sort_key_range(version, 1500, 1600).empty());
}

// A row that is not a delete and omits c3 fails the load before anything is written, also when a later row of
// its key declares c3, also for a new key, which would otherwise take the default of c3, and also when its op is
// neither an upsert nor a delete, which a memtable without a delete writes as an upsert. The error names the
// column but not the row's key, which is the user's data.
TEST_F(LakeFlexiblePartialUpdateSortKeyTest, row_omitting_a_sort_key_column_fails_the_load) {
    int64_t version = 1;
    Table model;
    write_base(kBaseRows, &version, &model);
    const std::vector<Row> later_row_declares = {
            {5, {"c3"}, {0, 0, 1}},
            {6, {"c1"}, {601, 0, 0}},
            {6, {"c3"}, {0, 0, 2}},
    };
    auto st = flexible_load({later_row_declares}, PartialUpdateMode::ROW_MODE, &version);
    ASSERT_TRUE(st.is_not_supported()) << st;
    EXPECT_TRUE(st.message().find("a row omits sort key column 'c3'") != std::string::npos) << st;
    EXPECT_TRUE(st.message().find("c0=") == std::string::npos) << st;

    const std::vector<Row> new_key = {{2000, {"c1", "c2"}, {1, 2, 0}}};
    st = flexible_load({new_key}, PartialUpdateMode::ROW_MODE, &version);
    ASSERT_TRUE(st.is_not_supported()) << st;
    EXPECT_TRUE(st.message().find("a row omits sort key column 'c3'") != std::string::npos) << st;

    const std::vector<Row> unknown_op = {{6, {"c1"}, {601, 0, 0}, false, int8_t{2}}};
    st = flexible_load({unknown_op}, PartialUpdateMode::ROW_MODE, &version);
    ASSERT_TRUE(st.is_not_supported()) << st;
    EXPECT_TRUE(st.message().find("a row omits sort key column 'c3'") != std::string::npos) << st;

    EXPECT_EQ(2, version);
    expect_table_in_sort_key_order(model, version);
}

// A load whose columns lack c3 writes its rows without c3, so check_partial_update_with_sort_key() takes it only
// when every row is a delete. A row whose op is neither an upsert nor a delete counts as an upsert there too: a
// memtable without a delete writes it as one.
TEST_F(LakeFlexiblePartialUpdateSortKeyTest, columns_without_a_sort_key_column_take_only_deletes) {
    // The load's slots: the key, c1, then "__cset__" and "__op"; no c3.
    std::vector<SlotDescriptor> slots;
    slots.emplace_back(0, "c0", TypeDescriptor{LogicalType::TYPE_INT});
    slots.emplace_back(1, "c1", TypeDescriptor{LogicalType::TYPE_INT});
    slots.emplace_back(2, LOAD_CSET_COLUMN, TypeDescriptor{LogicalType::TYPE_SMALLINT});
    slots.emplace_back(3, "__op", TypeDescriptor{LogicalType::TYPE_TINYINT});
    std::vector<SlotDescriptor*> slot_pointers;
    Chunk::SlotHashMap slot_map;
    for (int i = 0; i < static_cast<int>(slots.size()); ++i) {
        slot_pointers.emplace_back(&slots[i]);
        slot_map.emplace(i, i);
    }
    const std::vector<std::pair<int8_t, bool>> op_and_accepted = {{static_cast<int8_t>(TOpType::UPSERT), false},
                                                                  {int8_t{2}, false},
                                                                  {static_cast<int8_t>(TOpType::DELETE), true}};
    for (const auto& [op_value, accepted] : op_and_accepted) {
        const int64_t txn_id = next_id();
        auto dict = FlexiblePartialUpdateRegistry::instance()->retain(txn_id);
        DeferOp release([&]() { FlexiblePartialUpdateRegistry::instance()->release(txn_id); });
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(_tablet_metadata->id())
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .set_slot_descriptors(&slot_pointers)
                                                   .set_flexible_partial_update(true)
                                                   .set_partial_update_mode(PartialUpdateMode::ROW_MODE)
                                                   .build());
        DeferOp close([&]() { delta_writer->close(); });
        ASSERT_OK(delta_writer->open());
        // A delete declares only the key, as build_chunk() interns it.
        const std::vector<std::string> names =
                op_value == TOpType::DELETE ? std::vector<std::string>{"c0"} : std::vector<std::string>{"c0", "c1"};
        const ColumnSetId set_id = dict->intern(names);
        ASSERT_NE(kInvalidColumnSetId, set_id);
        auto c0 = Int32Column::create();
        auto c1 = NullableColumn::create(Int32Column::create(), NullColumn::create());
        auto cset = Int16Column::create();
        auto op = Int8Column::create();
        for (int key : {1, 2}) {
            c0->append(key);
            c1->append_datum(Datum(key * 100));
            cset->append(static_cast<int16_t>(set_id));
            op->append(op_value);
        }
        Columns columns;
        columns.emplace_back(std::move(c0));
        columns.emplace_back(std::move(c1));
        columns.emplace_back(std::move(cset));
        columns.emplace_back(std::move(op));
        Chunk chunk(std::move(columns), slot_map);
        const std::vector<uint32_t> indexes = {0, 1};
        auto st = delta_writer->write(chunk, indexes.data(), indexes.size());
        if (accepted) {
            ASSERT_OK(st);
        } else {
            ASSERT_TRUE(st.is_not_supported()) << "op " << static_cast<int>(op_value) << ": " << st;
            EXPECT_TRUE(st.message().find("partial update on table with sort key must provide all sort key columns") !=
                        std::string::npos)
                    << st;
        }
    }
}

// A delete needs only the key: it is not checked for c3, in a memtable of upserts or in one of its own. The
// publish applies a segment's deletes right after the segment, so a key deleted by one segment and written again
// by a later one is a new key there.
TEST_F(LakeFlexiblePartialUpdateSortKeyTest, delete_rows_need_only_the_key) {
    int64_t version = 1;
    Table model;
    write_base(kBaseRows, &version, &model);
    const std::vector<std::vector<Row>> batches = {
            {
                    {30, {}, {0, 0, 0}, true},        // an existing key
                    {3001, {}, {0, 0, 0}, true},      // a key that does not exist
                    {31, {"c1", "c3"}, {3101, 0, 2}}, // updated, then deleted
                    {31, {}, {0, 0, 0}, true},
                    {32, {}, {0, 0, 0}, true}, // deleted, then updated: c1 and c2 keep the table's values
                    {32, {"c3"}, {0, 0, 3}},
                    {34, {}, {0, 0, 0}, true},        // deleted here, written again by the third segment
                    {35, {"c1", "c3"}, {3501, 0, 6}}, // updated here, deleted by the second segment
            },
            {{33, {}, {0, 0, 0}, true}, {35, {}, {0, 0, 0}, true}}, // a segment of deletes only
            {{34, {"c3"}, {0, 0, 4}}},
    };
    ASSERT_OK(flexible_load(batches, PartialUpdateMode::ROW_MODE, &version));
    for (const auto& batch : batches) {
        apply_to_model(rows_kept_by_memtable(batch), &model);
    }
    EXPECT_EQ(0, model.count(30));
    EXPECT_EQ(0, model.count(31));
    EXPECT_EQ((std::array<int, kNumValueColumns>{32 * 11, 32 * 12, 3}), model[32]);
    EXPECT_EQ(0, model.count(33));
    EXPECT_EQ((std::array<int, kNumValueColumns>{kDefaults[0], kDefaults[1], 4}), model[34]);
    EXPECT_EQ(0, model.count(35));
    expect_table_in_sort_key_order(model, version);
}

// One segment of three short key blocks (a block holds 100 rows in a BE test). c3 falls as the key grows, so the
// memtable has to reorder the rows, and a seek has to pick its block by the c3 values in the short key index.
TEST_F(LakeFlexiblePartialUpdateSortKeyTest, seeks_pick_their_block_by_the_short_key_index) {
    int64_t version = 1;
    Table model;
    write_base(kBaseRows, &version, &model);
    constexpr int kRows = 300;
    std::vector<Row> rows;
    rows.reserve(kRows);
    for (int k = 0; k < kRows; ++k) {
        rows.push_back({k, {"c3"}, {0, 0, (kRows - k) * 10}});
    }
    ASSERT_OK(flexible_load({rows}, PartialUpdateMode::ROW_MODE, &version));
    apply_to_model(rows, &model);
    expect_table_in_sort_key_order(model, version);

    ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(_tablet_metadata->id(), version));
    auto rowset = std::make_shared<Rowset>(_tablet_mgr.get(), metadata, metadata->rowsets_size() - 1,
                                           /*compaction_segment_limit=*/0);
    ASSIGN_OR_ABORT(auto segments, rowset->segments(/*fill_cache=*/false));
    ASSERT_EQ(1u, segments.size());
    std::vector<std::string> short_keys;
    ASSERT_OK(segments[0]->get_short_key_index(&short_keys));
    ASSERT_EQ(3u, short_keys.size());
    EXPECT_LT(short_keys[0], short_keys[1]);
    EXPECT_LT(short_keys[1], short_keys[2]);

    // The rows are ordered by c3 = 10, 20, ..., 3000, so 1000 and 2000 end a block and 1010 and 2010 start one.
    for (const auto& [lo, hi] : std::vector<std::pair<int, int>>{{10, 10},
                                                                 {1000, 1000},
                                                                 {1010, 1010},
                                                                 {2000, 2000},
                                                                 {2010, 2010},
                                                                 {3000, 3000},
                                                                 {995, 1015},
                                                                 {1995, 2015},
                                                                 {1005, 1005},
                                                                 {1, 9},
                                                                 {3001, 3100}}) {
        expect_sort_key_range(model, version, lo, hi);
    }
}

// Every chunk brings a column set the writer has not seen. The writer copies only the new sets of the load's
// dictionary, so what it copies adds up to the number of sets instead of growing with their square. It also
// decodes each set once: the sort key check enters the set into the writer's dictionary, and the merge at flush
// finds it there.
TEST_F(LakeFlexiblePartialUpdateSortKeyTest, each_column_set_is_copied_and_decoded_once) {
    int64_t version = 1;
    Table model;
    write_base(kBaseRows, &version, &model);
    std::atomic<size_t> copied{0};
    std::atomic<size_t> decoded{0};
    SyncPoint::GetInstance()->SetCallBack("FlexibleRowMerger::_refresh_load_sets:new_sets", [&](void* arg) {
        copied += static_cast<std::vector<std::vector<std::string>>*>(arg)->size();
    });
    SyncPoint::GetInstance()->SetCallBack("FlexibleRowMerger::_members_of_load_set", [&](void*) { ++decoded; });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp disable_sync_point([]() {
        SyncPoint::GetInstance()->ClearCallBack("FlexibleRowMerger::_refresh_load_sets:new_sets");
        SyncPoint::GetInstance()->ClearCallBack("FlexibleRowMerger::_members_of_load_set");
        SyncPoint::GetInstance()->DisableProcessing();
    });
    const std::vector<std::vector<Row>> batches = {
            {{1, {"c3"}, {0, 0, 101}}},
            {{2, {"c1", "c3"}, {201, 0, 202}}},
            {{3, {"c2", "c3"}, {0, 301, 302}}},
            {{4, {"c1", "c2", "c3"}, {401, 402, 403}}},
    };
    ASSERT_OK(flexible_load(batches, PartialUpdateMode::ROW_MODE, &version));
    EXPECT_EQ(batches.size(), copied.load());
    EXPECT_EQ(batches.size(), decoded.load());
    for (const auto& batch : batches) {
        apply_to_model(batch, &model);
    }
    expect_table_in_sort_key_order(model, version);
}

// Table: c0 INT key; c1, c2, c3 as above; ORDER BY (c0), recorded by unique id.
class LakeFlexiblePartialUpdateKeySortKeyTest : public LakeFlexiblePartialUpdateTest {
public:
    LakeFlexiblePartialUpdateKeySortKeyTest()
            : LakeFlexiblePartialUpdateTest(/*value_column_in_sort_key=*/false, /*not_null_value_columns=*/false,
                                            /*key_sort_key_by_unique_id=*/true) {}
};

// A sort key of key columns only is allowed: every row carries the whole key. The publish reads the per-row
// column-set ids of each segment through a one-column schema, which must not inherit the table's sort key:
// resolving its unique ids in that schema threw std::out_of_range and aborted the node. Two segments, the
// second updating keys of the first, so the publish applies them one over the other.
TEST_F(LakeFlexiblePartialUpdateKeySortKeyTest, key_sort_key_is_applied) {
    int64_t version = 1;
    Table model;
    write_base(kBaseRows, &version, &model);
    ASSERT_EQ(1, _tablet_schema->sort_key_idxes().size());
    const auto first = mixed_rows();
    const std::vector<Row> second = {
            {5, {"c2"}, {0, 5002, 0}},
            {1000, {"c3"}, {0, 0, 1000003}},
            {60, {"c1", "c2"}, {60001, 60002, 0}},
    };
    ASSERT_OK(flexible_load({first, second}, PartialUpdateMode::ROW_MODE, &version));
    apply_to_model(first, &model);
    apply_to_model(second, &model);
    expect_table_eq(model, read_table(version));
}

// Table: c0 INT key; c1 CHAR(8) with a bitmap index; c2 CHAR(8) with a bloom filter and the default 'dflt'.
//
// A CHAR value is stored zero-padded to the column's length, and a predicate probes the column's bitmap index and
// bloom filter with the padded value. The publish rewrites whole rows, so every value of the rewritten segment has
// to be padded: the one the load wrote, the one the table kept, and the default of a new key.
class LakeFlexiblePartialUpdateCharTest : public TestBase {
public:
    LakeFlexiblePartialUpdateCharTest() : TestBase(kTestDirectory) {
        _tablet_metadata = std::make_shared<TabletMetadata>();
        _tablet_metadata->set_id(next_id());
        _tablet_metadata->set_version(1);
        _tablet_metadata->set_next_rowset_id(1);
        auto schema = _tablet_metadata->mutable_schema();
        schema->set_id(next_id());
        schema->set_num_short_key_columns(1);
        schema->set_keys_type(PRIMARY_KEYS);
        schema->set_num_rows_per_row_block(65535);
        auto c0 = schema->add_column();
        c0->set_unique_id(next_id());
        c0->set_name("c0");
        c0->set_type("INT");
        c0->set_is_key(true);
        c0->set_is_nullable(false);
        auto add_char_column = [&](const std::string& name) {
            auto col = schema->add_column();
            col->set_unique_id(next_id());
            col->set_name(name);
            col->set_type("CHAR");
            col->set_length(kCharLength);
            col->set_is_key(false);
            col->set_is_nullable(true);
            col->set_aggregation("REPLACE");
            return col;
        };
        add_char_column("c1")->set_has_bitmap_index(true);
        auto c2 = add_char_column("c2");
        c2->set_is_bf_column(true);
        c2->set_default_value("dflt");
        _tablet_schema = TabletSchema::create(*schema);
        _schema = std::make_shared<Schema>(ChunkHelper::convert_schema(_tablet_schema));

        _slots.emplace_back(0, "c0", TypeDescriptor{LogicalType::TYPE_INT});
        _slots.emplace_back(1, "c1", TypeDescriptor::create_char_type(kCharLength));
        _slots.emplace_back(2, "c2", TypeDescriptor::create_char_type(kCharLength));
        _slots.emplace_back(3, LOAD_CSET_COLUMN, TypeDescriptor{LogicalType::TYPE_SMALLINT});
        _slots.emplace_back(4, "__op", TypeDescriptor{LogicalType::TYPE_TINYINT});
        for (auto& slot : _slots) {
            _slot_pointers.emplace_back(&slot);
        }
        for (int i = 0; i < static_cast<int>(_slots.size()); ++i) {
            _slot_cid_map.emplace(i, i);
        }
    }

    void SetUp() override {
        clear_and_init_test_dir();
        CHECK_OK(_tablet_mgr->put_tablet_metadata(*_tablet_metadata));
        CHECK_OK(_tablet_mgr->create_schema_file(_tablet_metadata->id(), _tablet_metadata->schema()));
    }

    void TearDown() override { remove_test_dir_or_die(); }

protected:
    struct CharRow {
        int key;
        // A column the row does not declare is nullopt.
        std::optional<std::string> c1;
        std::optional<std::string> c2;
    };
    // c1 and c2 of every key, as a scan returns them, without the padding; kNull for a NULL.
    using CharTable = std::map<int, std::pair<std::string, std::string>>;
    inline static const std::string kNull = "<NULL>";

    // A CHAR value as OlapTableSink hands it to the writer.
    static std::string padded(const std::string& value) {
        std::string result = value;
        result.resize(kCharLength, '\0');
        return result;
    }

    void write_base(const std::vector<CharRow>& rows, int64_t* version) {
        auto c0 = Int32Column::create();
        auto c1 = BinaryColumn::create();
        auto c2 = BinaryColumn::create();
        for (const auto& row : rows) {
            c0->append(row.key);
            c1->append(Slice(padded(*row.c1)));
            c2->append(Slice(padded(*row.c2)));
        }
        Chunk::SlotHashMap slot_map;
        for (int i = 0; i < 3; ++i) {
            slot_map.emplace(i, i);
        }
        Columns columns;
        columns.emplace_back(std::move(c0));
        columns.emplace_back(std::move(c1));
        columns.emplace_back(std::move(c2));
        Chunk chunk(std::move(columns), slot_map);
        std::vector<uint32_t> indexes(rows.size());
        for (size_t i = 0; i < rows.size(); ++i) indexes[i] = static_cast<uint32_t>(i);
        auto txn_id = next_id();
        ASSIGN_OR_ABORT(auto delta_writer, DeltaWriterBuilder()
                                                   .set_tablet_manager(_tablet_mgr.get())
                                                   .set_tablet_id(_tablet_metadata->id())
                                                   .set_txn_id(txn_id)
                                                   .set_partition_id(_partition_id)
                                                   .set_mem_tracker(_mem_tracker.get())
                                                   .set_schema_id(_tablet_schema->id())
                                                   .build());
        CHECK_OK(delta_writer->open());
        CHECK_OK(delta_writer->write(chunk, indexes.data(), indexes.size()));
        CHECK_OK(delta_writer->finish_with_txnlog());
        delta_writer->close();
        CHECK_OK(publish_single_version(_tablet_metadata->id(), *version + 1, txn_id).status());
        ++(*version);
    }

    Status flexible_load(const std::vector<CharRow>& rows, int64_t* version) {
        const int64_t txn_id = next_id();
        auto dict = FlexiblePartialUpdateRegistry::instance()->retain(txn_id);
        DeferOp release([&]() { FlexiblePartialUpdateRegistry::instance()->release(txn_id); });
        ASSIGN_OR_RETURN(auto delta_writer, DeltaWriterBuilder()
                                                    .set_tablet_manager(_tablet_mgr.get())
                                                    .set_tablet_id(_tablet_metadata->id())
                                                    .set_txn_id(txn_id)
                                                    .set_partition_id(_partition_id)
                                                    .set_mem_tracker(_mem_tracker.get())
                                                    .set_schema_id(_tablet_schema->id())
                                                    .set_slot_descriptors(&_slot_pointers)
                                                    .set_flexible_partial_update(true)
                                                    .set_partial_update_mode(PartialUpdateMode::ROW_MODE)
                                                    .build());
        DeferOp close([&]() { delta_writer->close(); });
        RETURN_IF_ERROR(delta_writer->open());

        auto c0 = Int32Column::create();
        auto c1 = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
        auto c2 = NullableColumn::create(BinaryColumn::create(), NullColumn::create());
        auto cset = Int16Column::create();
        auto op = Int8Column::create();
        // What a row carries in a column it does not declare. Must never be read back.
        const std::string placeholder = padded("unset");
        for (const auto& row : rows) {
            c0->append(row.key);
            const std::string c1_value = row.c1.has_value() ? padded(*row.c1) : placeholder;
            const std::string c2_value = row.c2.has_value() ? padded(*row.c2) : placeholder;
            c1->append_datum(Datum(Slice(c1_value)));
            c2->append_datum(Datum(Slice(c2_value)));
            std::vector<std::string> names = {"c0"};
            if (row.c1.has_value()) {
                names.emplace_back("c1");
            }
            if (row.c2.has_value()) {
                names.emplace_back("c2");
            }
            const ColumnSetId set_id = dict->intern(names);
            CHECK_NE(kInvalidColumnSetId, set_id);
            cset->append(static_cast<int16_t>(set_id));
            op->append(static_cast<int8_t>(TOpType::UPSERT));
        }
        Columns columns;
        columns.emplace_back(std::move(c0));
        columns.emplace_back(std::move(c1));
        columns.emplace_back(std::move(c2));
        columns.emplace_back(std::move(cset));
        columns.emplace_back(std::move(op));
        Chunk chunk(std::move(columns), _slot_cid_map);
        std::vector<uint32_t> indexes(rows.size());
        for (size_t i = 0; i < rows.size(); ++i) indexes[i] = static_cast<uint32_t>(i);
        RETURN_IF_ERROR(delta_writer->write(chunk, indexes.data(), indexes.size()));
        RETURN_IF_ERROR(delta_writer->finish_with_txnlog().status());
        RETURN_IF_ERROR(publish_single_version(_tablet_metadata->id(), *version + 1, txn_id).status());
        ++(*version);
        return Status::OK();
    }

    CharTable read_table(int64_t version, const TabletReaderParams& params, OlapReaderStatistics* stats) {
        ASSIGN_OR_ABORT(auto metadata, _tablet_mgr->get_tablet_metadata(_tablet_metadata->id(), version));
        auto reader = std::make_shared<TabletReader>(_tablet_mgr.get(), metadata, *_schema);
        CHECK_OK(reader->prepare());
        CHECK_OK(reader->open(params));
        auto chunk = ChunkFactory::new_chunk(*_schema, 256);
        CharTable table;
        while (true) {
            chunk->reset();
            auto st = reader->get_next(chunk.get());
            if (st.is_end_of_file()) break;
            CHECK_OK(st);
            for (size_t i = 0; i < chunk->num_rows(); ++i) {
                auto value_of = [&](size_t cid) {
                    const Datum datum = chunk->get_column_by_index(cid)->get(i);
                    return datum.is_null() ? kNull : datum.get_slice().to_string();
                };
                table[chunk->get_column_by_index(0)->get(i).get_int32()] = {value_of(1), value_of(2)};
            }
        }
        *stats = reader->stats();
        return table;
    }

    // The rows of |version| whose CHAR column |cid| equals |value|, through a predicate padded as PredicateParser
    // pads it.
    CharTable read_where(int64_t version, ColumnId cid, const std::string& value, OlapReaderStatistics* stats) {
        std::unique_ptr<ColumnPredicate> pred(new_column_eq_predicate(get_type_info(TYPE_CHAR), cid, Slice(value)));
        pred->padding_zeros(kCharLength);
        PredicateAndNode root;
        root.add_child(PredicateColumnNode(pred.get()));
        TabletReaderParams params;
        params.pred_tree = PredicateTree::create(std::move(root));
        return read_table(version, params, stats);
    }

    inline static const std::string kTestDirectory =
            "test_lake_flexible_partial_update_char_" + std::to_string(getpid());
    static constexpr int kCharLength = 8;

    std::shared_ptr<TabletMetadata> _tablet_metadata;
    std::shared_ptr<TabletSchema> _tablet_schema;
    std::shared_ptr<Schema> _schema;
    int64_t _partition_id = 4462;
    std::vector<SlotDescriptor> _slots;
    std::vector<SlotDescriptor*> _slot_pointers;
    Chunk::SlotHashMap _slot_cid_map;
};

TEST_F(LakeFlexiblePartialUpdateCharTest, indexes_find_every_value_of_a_rewritten_segment) {
    // Use the bitmap index whatever its selectivity: with this few rows it is otherwise skipped for a value that
    // its dictionary holds.
    const int16_t saved_ratio = config::bitmap_max_filter_ratio;
    config::bitmap_max_filter_ratio = 1000;
    DeferOp restore_ratio([&]() { config::bitmap_max_filter_ratio = saved_ratio; });

    int64_t version = 1;
    write_base({{1, "b11", "b12"}, {2, "b21", "b22"}, {3, "b31", "b32"}}, &version);
    ASSERT_OK(flexible_load({{1, "n11", std::nullopt}, {2, std::nullopt, "n22"}, {4, "n41", std::nullopt}}, &version));

    const CharTable expected = {{1, {"n11", "b12"}}, {2, {"b21", "n22"}}, {3, {"b31", "b32"}}, {4, {"n41", "dflt"}}};
    OlapReaderStatistics full_scan_stats;
    EXPECT_EQ(expected, read_table(version, TabletReaderParams(), &full_scan_stats));

    for (const auto& [key, values] : expected) {
        SCOPED_TRACE(fmt::format("key {}", key));
        const CharTable row = {{key, values}};
        OlapReaderStatistics c1_stats;
        EXPECT_EQ(row, read_where(version, /*c1*/ 1, values.first, &c1_stats));
        EXPECT_GT(c1_stats.rows_bitmap_index_filtered, 0);
        OlapReaderStatistics c2_stats;
        EXPECT_EQ(row, read_where(version, /*c2*/ 2, values.second, &c2_stats));
    }

    // The bloom filter rules out a value that no row holds and that lies between the min and max of every segment,
    // so the lookups of c2 above went through it. Several values, because a bloom filter has false positives.
    int64_t rows_bf_filtered = 0;
    for (int i = 0; i < 16; ++i) {
        OlapReaderStatistics absent_stats;
        EXPECT_TRUE(read_where(version, /*c2*/ 2, fmt::format("b2x{}", i), &absent_stats).empty());
        rows_bf_filtered += absent_stats.rows_bf_filtered;
    }
    EXPECT_GT(rows_bf_filtered, 0);
}

// The publish pads the CHAR values of a rewritten segment and leaves its NULL cells empty. The load's segment holds
// only new keys, so the publish reads no base row: a cell a row omits takes c2's default 'dflt', or NULL in c1, which
// has no default, and the values the load wrote come back from its .upt segment unpadded. When the column writers
// get the segment, every non-NULL value is padded and every NULL cell holds no bytes, and the indexes find every
// value.
TEST_F(LakeFlexiblePartialUpdateCharTest, rewrite_pads_only_non_null_values) {
    const int16_t saved_ratio = config::bitmap_max_filter_ratio;
    config::bitmap_max_filter_ratio = 1000;
    DeferOp restore_ratio([&]() { config::bitmap_max_filter_ratio = saved_ratio; });

    int64_t version = 1;
    write_base({{1, "b11", "b12"}, {2, "b21", "b22"}, {3, "b31", "b32"}}, &version);

    size_t rewritten_segments = 0;
    size_t null_cells = 0;
    SyncPoint::GetInstance()->SetCallBack("SegmentRewriter::rewrite_full_row_lake:padded", [&](void* arg) {
        const auto* chunk = static_cast<const Chunk*>(arg);
        ++rewritten_segments;
        for (size_t cid = 1; cid <= 2; ++cid) {
            const auto& column = chunk->get_column_by_index(cid);
            const auto* values = down_cast<const BinaryColumn*>(ColumnHelper::get_data_column(column));
            for (size_t i = 0; i < column->size(); ++i) {
                const bool is_null = column->is_null(i);
                if (is_null) {
                    ++null_cells;
                }
                EXPECT_EQ(is_null ? 0 : static_cast<size_t>(kCharLength), values->get_slice(i).size);
            }
        }
    });
    SyncPoint::GetInstance()->EnableProcessing();
    DeferOp disable_sync_point([]() {
        SyncPoint::GetInstance()->ClearCallBack("SegmentRewriter::rewrite_full_row_lake:padded");
        SyncPoint::GetInstance()->DisableProcessing();
    });

    ASSERT_OK(flexible_load({{4, "n41", std::nullopt},
                             {5, std::nullopt, "n52"},
                             {6, "n61", "n62"},
                             {7, std::nullopt, std::nullopt},
                             {8, "n81", std::nullopt}},
                            &version));
    EXPECT_EQ(1u, rewritten_segments);
    EXPECT_EQ(2u, null_cells);

    const CharTable expected = {{1, {"b11", "b12"}}, {2, {"b21", "b22"}}, {3, {"b31", "b32"}},  {4, {"n41", "dflt"}},
                                {5, {kNull, "n52"}}, {6, {"n61", "n62"}}, {7, {kNull, "dflt"}}, {8, {"n81", "dflt"}}};
    OlapReaderStatistics full_scan_stats;
    EXPECT_EQ(expected, read_table(version, TabletReaderParams(), &full_scan_stats));

    // The rows of |expected| whose column |cid| holds |value|.
    auto rows_with = [&](ColumnId cid, const std::string& value) {
        CharTable rows;
        for (const auto& [key, values] : expected) {
            if ((cid == 1 ? values.first : values.second) == value) {
                rows.emplace(key, values);
            }
        }
        return rows;
    };
    for (const auto& [key, values] : expected) {
        SCOPED_TRACE(fmt::format("key {}", key));
        if (values.first != kNull) {
            OlapReaderStatistics c1_stats;
            EXPECT_EQ(rows_with(1, values.first), read_where(version, /*c1*/ 1, values.first, &c1_stats));
            EXPECT_GT(c1_stats.rows_bitmap_index_filtered, 0);
        }
        OlapReaderStatistics c2_stats;
        EXPECT_EQ(rows_with(2, values.second), read_where(version, /*c2*/ 2, values.second, &c2_stats));
    }
}

} // namespace starrocks::lake
