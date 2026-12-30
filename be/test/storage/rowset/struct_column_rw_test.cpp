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

#include <gtest/gtest.h>

#include "base/testutil/assert.h"
#include "column/array_column.h"
#include "column/binary_column.h"
#include "column/column.h"
#include "column/column_access_path.h"
#include "column/datum_convert.h"
#include "column/fixed_length_column.h"
#include "column/map_column.h"
#include "column/nullable_column.h"
#include "column/struct_column.h"
#include "fs/fs_memory.h"
#include "storage/chunk_helper.h"
#include "storage/rowset/column_iterator.h"
#include "storage/rowset/column_reader.h"
#include "storage/rowset/column_writer.h"
#include "storage/rowset/fill_subfield_iterator.h"
#include "storage/rowset/map_column_iterator.h"
#include "storage/rowset/segment.h"
#include "storage/tablet_schema_helper.h"
#include "testutil/column_test_helper.h"

namespace starrocks {

// NOLINTNEXTLINE
static const std::string TEST_DIR = "/struct_column_rw_test";

class StructColumnRWTest : public testing::Test {
public:
    StructColumnRWTest() = default;

    ~StructColumnRWTest() override = default;

protected:
    void SetUp() override {}

    void TearDown() override {}

    std::shared_ptr<Segment> create_dummy_segment(const std::shared_ptr<FileSystem>& fs, const std::string& fname) {
        return std::make_shared<Segment>(fs, FileInfo{fname}, 1, _dummy_segment_schema, nullptr);
    }

    void test_int_struct() {
        auto fs = std::make_shared<MemoryFileSystem>();
        ASSERT_TRUE(fs->create_dir(TEST_DIR).ok());

        TabletColumn struct_column = create_struct(0, true);
        std::vector<std::string> names{"f1", "f2"};
        TabletColumn f1_tablet_column = create_int_value(1, STORAGE_AGGREGATE_NONE, true);
        struct_column.add_sub_column(f1_tablet_column);
        // add f2
        TabletColumn f2_tablet_column = create_varchar_key(2, true);
        struct_column.add_sub_column(f2_tablet_column);

        auto f1_column = ColumnTestHelper::build_column<int32_t>({1});
        auto f2_column = BinaryColumn::create();
        f2_column->append_string("Column2");

        MutableColumns columns;
        columns.emplace_back(std::move(f1_column));
        columns.emplace_back(std::move(f2_column));

        auto src_column = StructColumn::create(std::move(columns), names);

        TypeInfoPtr type_info = get_type_info(struct_column);
        ColumnMetaPB meta;

        // delete test file.
        const std::string fname = TEST_DIR + "/test_struct_rw_int.data";
        auto segment = create_dummy_segment(fs, fname);
        // write data
        {
            ASSIGN_OR_ABORT(auto wfile, fs->new_writable_file(fname));

            ColumnWriterOptions writer_opts;
            writer_opts.meta = &meta;
            writer_opts.meta->set_column_id(0);
            writer_opts.meta->set_unique_id(0);
            writer_opts.meta->set_type(TYPE_STRUCT);
            writer_opts.meta->set_length(0);
            writer_opts.meta->set_encoding(DEFAULT_ENCODING);
            writer_opts.meta->set_compression(starrocks::LZ4_FRAME);
            writer_opts.meta->set_is_nullable(false);
            writer_opts.need_zone_map = false;

            // init integer sub column
            ColumnMetaPB* f1_meta = writer_opts.meta->add_children_columns();
            f1_meta->set_column_id(0);
            f1_meta->set_unique_id(1);
            f1_meta->set_type(f1_tablet_column.type());
            f1_meta->set_length(f1_tablet_column.length());
            f1_meta->set_encoding(DEFAULT_ENCODING);
            f1_meta->set_compression(LZ4_FRAME);
            f1_meta->set_is_nullable(false);

            ColumnMetaPB* f2_meta = writer_opts.meta->add_children_columns();
            f2_meta->set_column_id(0);
            f2_meta->set_unique_id(2);
            f2_meta->set_type(f2_tablet_column.type());
            f2_meta->set_length(f2_tablet_column.length());
            f2_meta->set_encoding(DEFAULT_ENCODING);
            f2_meta->set_compression(LZ4_FRAME);
            f2_meta->set_is_nullable(false);

            ASSIGN_OR_ABORT(auto writer, ColumnWriter::create(writer_opts, &struct_column, wfile.get()));
            ASSERT_OK(writer->init());

            ASSERT_TRUE(writer->append(*src_column).ok());

            ASSERT_TRUE(writer->finish().ok());
            ASSERT_TRUE(writer->write_data().ok());
            ASSERT_TRUE(writer->write_ordinal_index().ok());

            // close the file
            ASSERT_TRUE(wfile->close().ok());
        }

        LOG(INFO) << "Finish writing";
        // read and check
        ColumnMetaPB meta2 = meta;
        ColumnMetaPB meta3 = meta;
        auto res = ColumnReader::create(&meta, segment.get(), nullptr);
        ASSERT_TRUE(res.ok());
        auto reader = std::move(res).value();

        {
            ASSIGN_OR_ABORT(auto iter, reader->new_iterator());
            ASSIGN_OR_ABORT(auto read_file, fs->new_random_access_file(fname));

            ColumnIteratorOptions iter_opts;
            OlapReaderStatistics stats;
            iter_opts.stats = &stats;
            iter_opts.read_file = read_file.get();
            ASSERT_TRUE(iter->init(iter_opts).ok());

            // sequence read
            auto st = iter->seek_to_first();
            ASSERT_TRUE(st.ok()) << st.to_string();

            auto dst_f1_column = Int32Column::create();
            auto dst_f2_column = BinaryColumn::create();
            MutableColumns dst_columns;
            dst_columns.emplace_back(dst_f1_column);
            dst_columns.emplace_back(dst_f2_column);

            auto dst_column = StructColumn::create(std::move(dst_columns), names);
            size_t rows_read = src_column->size();
            st = iter->next_batch(&rows_read, dst_column.get());
            ASSERT_TRUE(st.ok());
            ASSERT_EQ(src_column->size(), rows_read);

            ASSERT_EQ("{f1:1,f2:'Column2'}", dst_column->debug_item(0));
        }

        {
            TabletColumn new_struct_column = create_struct(0, true);
            std::vector<std::string> names{"f1", "f3"};
            TabletColumn f1_tablet_column = create_int_value(1, STORAGE_AGGREGATE_NONE, true);
            new_struct_column.add_sub_column(f1_tablet_column);
            // add new field column f3
            TabletColumn f3_tablet_column = create_int_value(3, STORAGE_AGGREGATE_NONE, true, "2");
            ASSERT_TRUE(f3_tablet_column.has_default_value());
            new_struct_column.add_sub_column(f3_tablet_column);
            {
                auto f1_meta = meta2.mutable_children_columns(0);
                f1_meta->set_unique_id(0);
                auto res = ColumnReader::create(&meta2, segment.get(), &struct_column);
                ASSERT_FALSE(res.ok());
                f1_meta->set_unique_id(1);
            }
            auto res = ColumnReader::create(&meta2, segment.get(), &struct_column);
            ASSERT_TRUE(res.ok());
            auto struct_reader = std::move(res).value();
            ASSIGN_OR_ABORT(auto iter, struct_reader->new_iterator(nullptr, &new_struct_column));
            ASSIGN_OR_ABORT(auto read_file, fs->new_random_access_file(fname));

            ColumnIteratorOptions iter_opts;
            OlapReaderStatistics stats;
            iter_opts.stats = &stats;
            iter_opts.read_file = read_file.get();
            ASSERT_TRUE(iter->init(iter_opts).ok());

            // sequence read
            auto st = iter->seek_to_first();
            ASSERT_TRUE(st.ok()) << st.to_string();

            auto dst_f1_column = Int32Column::create();
            auto dst_f3_column = Int32Column::create();
            MutableColumns dst_columns;
            dst_columns.emplace_back(std::move(dst_f1_column));
            dst_columns.emplace_back(std::move(dst_f3_column));

            auto dst_column = StructColumn::create(std::move(dst_columns), names);
            size_t rows_read = src_column->size();
            st = iter->next_batch(&rows_read, dst_column.get());
            ASSERT_TRUE(st.ok());
            ASSERT_EQ(src_column->size(), rows_read);

            ASSERT_EQ("{f1:1,f3:2}", dst_column->debug_item(0));
        }

        {
            TabletColumn new_struct_column = create_struct(0, true);
            std::vector<std::string> names{"f1", "f3"};
            TabletColumn f1_tablet_column = create_int_value(1, STORAGE_AGGREGATE_NONE, true, "5");
            f1_tablet_column.set_unique_id(10);
            new_struct_column.add_sub_column(f1_tablet_column);
            // add new field column f3
            TabletColumn f3_tablet_column = create_int_value(3, STORAGE_AGGREGATE_NONE, true, "2");
            ASSERT_TRUE(f3_tablet_column.has_default_value());
            new_struct_column.add_sub_column(f3_tablet_column);
            auto res = ColumnReader::create(&meta3, segment.get(), &struct_column);
            ASSERT_TRUE(res.ok());
            auto struct_reader = std::move(res).value();
            ASSIGN_OR_ABORT(auto iter, struct_reader->new_iterator(nullptr, &new_struct_column));
            ASSIGN_OR_ABORT(auto read_file, fs->new_random_access_file(fname));

            ColumnIteratorOptions iter_opts;
            OlapReaderStatistics stats;
            iter_opts.stats = &stats;
            iter_opts.read_file = read_file.get();
            ASSERT_TRUE(iter->init(iter_opts).ok());

            // sequence read
            auto st = iter->seek_to_first();
            ASSERT_TRUE(st.ok()) << st.to_string();

            auto dst_f1_column = Int32Column::create();
            auto dst_f3_column = Int32Column::create();
            MutableColumns dst_columns;
            dst_columns.emplace_back(std::move(dst_f1_column));
            dst_columns.emplace_back(std::move(dst_f3_column));

            auto dst_column = StructColumn::create(std::move(dst_columns), names);
            size_t rows_read = src_column->size();
            st = iter->next_batch(&rows_read, dst_column.get());
            ASSERT_TRUE(st.ok());
            ASSERT_EQ(src_column->size(), rows_read);

            ASSERT_EQ("{f1:5,f3:2}", dst_column->debug_item(0));
        }

        {
            ASSIGN_OR_ABORT(auto child_path, ColumnAccessPath::create(TAccessPathType::type::FIELD, "f1", 0));
            ASSIGN_OR_ABORT(auto path, ColumnAccessPath::create(TAccessPathType::type::ROOT, "root", 0));
            path->children().emplace_back(std::move(child_path));

            ASSIGN_OR_ABORT(auto iter, reader->new_iterator(path.get()));
            ASSIGN_OR_ABORT(auto read_file, fs->new_random_access_file(fname));

            ColumnIteratorOptions iter_opts;
            OlapReaderStatistics stats;
            iter_opts.stats = &stats;
            iter_opts.read_file = read_file.get();
            ASSERT_TRUE(iter->init(iter_opts).ok());

            // sequence read
            {
                auto st = iter->seek_to_first();
                ASSERT_TRUE(st.ok()) << st.to_string();

                auto dst_f1_column = Int32Column::create();
                MutableColumns dst_columns;
                dst_columns.emplace_back(std::move(dst_f1_column));

                auto dst_column = StructColumn::create(std::move(dst_columns), {"f1"});
                size_t rows_read = src_column->size();
                st = iter->next_batch(&rows_read, dst_column.get());
                ASSERT_TRUE(st.ok());
                ASSERT_EQ(src_column->size(), rows_read);

                ASSERT_EQ("{f1:1}", dst_column->debug_item(0));
            }

            // The predicate-evaluation path: a predicate on a struct subfield reads that column by
            // rowid through a FillSubfieldIterator, and the caller empties the column first, so every
            // rowid has to come back as a row. Routing this through fetch_subfield_by_rowid leaves an
            // already-materialized leaf field untouched -- a scalar iterator inherits a
            // fetch_subfield_by_rowid that does nothing -- and the segment iterator then rejects the
            // short column with "col size not equal to ordinal col size".
            {
                auto st = iter->seek_to_first();
                ASSERT_TRUE(st.ok()) << st.to_string();

                auto dst_f1_column = Int32Column::create();
                MutableColumns dst_columns;
                dst_columns.emplace_back(std::move(dst_f1_column));
                auto dst_column = StructColumn::create(std::move(dst_columns), {"f1"});

                auto rowid_column = FixedLengthColumn<rowid_t>::create();
                rowid_column->append(0);

                FillSubfieldIterator fill_iter(0, path.get(), iter.get());
                st = fill_iter.fetch_values_by_rowid_for_predicate_evaluate(*rowid_column, dst_column.get());
                ASSERT_TRUE(st.ok()) << st.to_string();
                ASSERT_EQ(rowid_column->size(), dst_column->size());
                ASSERT_EQ("{f1:1}", dst_column->debug_item(0));
            }
        }

        // One chunk is read by next_batch() and by rowid in turns: the sampling that orders the predicate columns
        // reads all of them by next_batch(), and only the first one is read that way afterwards. next_batch() leaves
        // a constant placeholder for f2, which the predicate on f1 does not need, and the caller just empties the
        // column before it is read by rowid. That read leaves a placeholder for f2 too, with or without one there
        // before, and f2 is read only when the subfields are filled in at the end.
        {
            ASSIGN_OR_ABORT(auto child_path, ColumnAccessPath::create(TAccessPathType::type::FIELD, "f1", 0));
            ASSIGN_OR_ABORT(auto predicate_path, ColumnAccessPath::create(TAccessPathType::type::ROOT, "root", 0));
            predicate_path->children().emplace_back(std::move(child_path));

            ASSIGN_OR_ABORT(auto iter, reader->new_iterator());
            ASSIGN_OR_ABORT(auto read_file, fs->new_random_access_file(fname));

            ColumnIteratorOptions iter_opts;
            OlapReaderStatistics stats;
            iter_opts.stats = &stats;
            iter_opts.read_file = read_file.get();
            ASSERT_TRUE(iter->init(iter_opts).ok());

            MutableColumns dst_columns;
            dst_columns.emplace_back(Int32Column::create());
            dst_columns.emplace_back(BinaryColumn::create());
            auto dst_column = StructColumn::create(std::move(dst_columns), names);

            auto rowid_column = FixedLengthColumn<rowid_t>::create();
            rowid_column->append(0);

            FillSubfieldIterator fill_iter(0, predicate_path.get(), iter.get());
            for (bool sample_first : {false, true, true, false}) {
                if (sample_first) {
                    ASSERT_OK(fill_iter.seek_to_first());
                    size_t rows_read = src_column->size();
                    ASSERT_OK(fill_iter.next_batch(&rows_read, dst_column.get()));
                    ASSERT_TRUE(dst_column->get_column_by_idx(1)->is_constant());
                    dst_column->resize(0);
                }

                ASSERT_OK(fill_iter.fetch_values_by_rowid_for_predicate_evaluate(*rowid_column, dst_column.get()));
                ASSERT_EQ(1, dst_column->size());
                ASSERT_EQ(1, dst_column->get_column_by_idx(0)->size());
                ASSERT_TRUE(dst_column->get_column_by_idx(1)->is_constant());
                ASSERT_EQ(1, dst_column->get_column_by_idx(1)->size());

                ASSERT_OK(fill_iter.fetch_values_by_rowid(rowid_column->immutable_data().data(), rowid_column->size(),
                                                          dst_column.get()));
                ASSERT_FALSE(dst_column->get_column_by_idx(1)->is_constant());
                ASSERT_EQ(1, dst_column->size());
                ASSERT_EQ("{f1:1,f2:'Column2'}", dst_column->debug_item(0));
                dst_column->resize(0);
            }
        }

        // read and check
        {
            ASSIGN_OR_ABORT(auto child_path, ColumnAccessPath::create(TAccessPathType::type::FIELD, "f2", 1));
            ASSIGN_OR_ABORT(auto path, ColumnAccessPath::create(TAccessPathType::type::ROOT, "root", 0));
            path->children().emplace_back(std::move(child_path));

            ASSIGN_OR_ABORT(auto iter, reader->new_iterator(path.get()));
            ASSIGN_OR_ABORT(auto read_file, fs->new_random_access_file(fname));

            ColumnIteratorOptions iter_opts;
            OlapReaderStatistics stats;
            iter_opts.stats = &stats;
            iter_opts.read_file = read_file.get();
            ASSERT_TRUE(iter->init(iter_opts).ok());

            // sequence read
            {
                auto st = iter->seek_to_first();
                ASSERT_TRUE(st.ok()) << st.to_string();

                auto dst_f2_column = BinaryColumn::create();
                MutableColumns dst_columns;
                dst_columns.emplace_back(std::move(dst_f2_column));

                auto dst_column = StructColumn::create(std::move(dst_columns), {"f2"});
                size_t rows_read = src_column->size();
                st = iter->next_batch(&rows_read, dst_column.get());
                ASSERT_TRUE(st.ok());
                ASSERT_EQ(src_column->size(), rows_read);

                ASSERT_EQ("{f2:'Column2'}", dst_column->debug_item(0));
            }
        }

        {
            ASSIGN_OR_ABORT(auto child_path, ColumnAccessPath::create(TAccessPathType::type::FIELD, "f2", 1));
            ASSIGN_OR_ABORT(auto path, ColumnAccessPath::create(TAccessPathType::type::ROOT, "root", 0));
            path->children().emplace_back(std::move(child_path));

            ASSIGN_OR_ABORT(auto iter, reader->new_iterator(path.get()));
            ASSIGN_OR_ABORT(auto read_file, fs->new_random_access_file(fname));

            ColumnIteratorOptions iter_opts;
            OlapReaderStatistics stats;
            iter_opts.stats = &stats;
            iter_opts.read_file = read_file.get();
            ASSERT_TRUE(iter->init(iter_opts).ok());

            auto dst_f1_column = Int32Column::create();
            auto dst_f2_column = BinaryColumn::create();
            MutableColumns dst_columns;
            dst_columns.emplace_back(std::move(dst_f1_column));
            dst_columns.emplace_back(std::move(dst_f2_column));
            auto dst_column = StructColumn::create(std::move(dst_columns), names);
            SparseRange<> range;
            range.add(Range<>(0, src_column->size()));
            auto status_or = iter->get_io_range_vec(range, dst_column->as_mutable_raw_ptr());
            ASSERT_TRUE(status_or.ok());
            ASSERT_EQ((*status_or).size(), 1);
        }
    }

private:
    std::shared_ptr<TabletSchema> _dummy_segment_schema;
};

// test map<int, int>, and nullable
TEST_F(StructColumnRWTest, test_struct_int) {
    test_int_struct();
}

} // namespace starrocks
