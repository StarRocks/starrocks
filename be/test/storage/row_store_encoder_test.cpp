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

#include "storage/row_store_encoder.h"

#include <gtest/gtest.h>

#include "base/testutil/assert.h"
#include "column/chunk.h"
#include "column/column_helper.h"
#include "column/datum.h"
#include "column/schema.h"
#include "fs/fs_util.h"
#include "gutil/stringprintf.h"
#include "storage/chunk_helper.h"
#include "storage/row_store_encoder_factory.h"

using namespace std;

namespace starrocks {

static unique_ptr<Schema> create_schema(const vector<pair<LogicalType, bool>>& types) {
    Fields fields;
    for (int i = 0; i < types.size(); i++) {
        string name = StringPrintf("col%d", i);
        auto fd = new Field(i, name, types[i].first, false);
        fd->set_is_key(types[i].second);
        fd->set_aggregate_method(STORAGE_AGGREGATE_NONE);
        fields.emplace_back(fd);
    }
    return std::make_unique<Schema>(std::move(fields), PRIMARY_KEYS, std::vector<ColumnId>{});
}

void common_encode_decode(RowStoreEncoderPtr& row_encoder, std::unique_ptr<Schema>& schema,
                          std::unique_ptr<Schema>& schema_with_row, ChunkUniquePtr& pchunk, const int n) {
    //encode
    auto full_row_col = BinaryColumn::create();
    row_encoder->encode_chunk_to_full_row_column(*schema, *pchunk, full_row_col.get());
    ASSERT_EQ(full_row_col->size(), pchunk->num_rows());

    //decode
    auto read_value_schema = create_schema({{TYPE_VARCHAR, false},
                                            {TYPE_INT, false},
                                            {TYPE_BOOLEAN, false},
                                            {TYPE_HLL, false},
                                            {TYPE_PERCENTILE, false},
                                            {TYPE_OBJECT, false}});
    std::vector<ColumnId> value_column_ids{1, 2, 3, 4, 5, 6};
    MutableColumns read_value_columns(value_column_ids.size());
    read_value_columns.reserve(value_column_ids.size());
    for (uint32_t i = 0; i < value_column_ids.size(); ++i) {
        auto column = ChunkHelper::column_from_field(*read_value_schema->field(i).get());
        read_value_columns[i] = column->clone_empty();
    }
    row_encoder->decode_columns_from_full_row_column(*schema_with_row, *full_row_col, value_column_ids,
                                                     &read_value_columns);

    for (int i = 0; i < n; i++) {
        ASSERT_EQ((*(read_value_columns[0])).get(i).get_slice().to_string(), StringPrintf("slice000%d", i * 17));
        ASSERT_EQ((*(read_value_columns[1])).get(i).get_int32(), i * 2343);
        ASSERT_EQ((*(read_value_columns[2])).get(i).get_uint8(), i % 2);
    }
}

TEST(RowStoreEncoderTest, testBitmap) {
    RowStoreEncoderSimple* row_encoder =
            (RowStoreEncoderSimple*)RowStoreEncoderFactory::instance()->get_or_create_encoder(SIMPLE).get();
    BitmapValue null_bitmap;
    for (int i = 0; i < 100; i++) {
        null_bitmap.add(i % 3);
    }

    // encode bitmap
    std::string dstr;
    row_encoder->encode_null_bitmap(null_bitmap, &dstr);

    // decode bitmap
    Slice s(dstr);
    BitmapValue decode_null_bitmap;
    row_encoder->decode_null_bitmap(&s, decode_null_bitmap);
    ASSERT_EQ(null_bitmap.to_string(), decode_null_bitmap.to_string());
    // for debug
    std::cout << "encode bitmap = " << null_bitmap.to_string() << ", decode bitmap = " << decode_null_bitmap.to_string()
              << std::endl;
}

TEST(RowStoreEncoderTest, testEncodeFullRowColumn) {
    // init schema
    auto schema = create_schema({{TYPE_INT, true},
                                 {TYPE_VARCHAR, false},
                                 {TYPE_INT, false},
                                 {TYPE_BOOLEAN, false},
                                 {TYPE_HLL, false},
                                 {TYPE_PERCENTILE, false},
                                 {TYPE_OBJECT, false}});
    auto schema_with_row = create_schema({{TYPE_INT, true},
                                          {TYPE_VARCHAR, false},
                                          {TYPE_INT, false},
                                          {TYPE_BOOLEAN, false},
                                          {TYPE_HLL, false},
                                          {TYPE_PERCENTILE, false},
                                          {TYPE_OBJECT, false},
                                          {TYPE_VARCHAR, false}});
    // fill chunk
    const int n = 2;
    auto pchunk = ChunkHelper::new_chunk(*schema, n);
    auto obj_column = down_cast<ObjectColumn<BitmapValue>*>(pchunk->columns()[6]->as_mutable_ptr().get());
    size_t ss = 0;
    for (int i = 0; i < n; i++) {
        Datum tmp;
        string tmpstr = StringPrintf("slice000%d", i * 17);
        tmp.set_int32(i * 2343);
        pchunk->columns()[0]->as_mutable_ptr()->append_datum(tmp);
        tmp.set_slice(tmpstr);
        pchunk->columns()[1]->as_mutable_ptr()->append_datum(tmp);
        tmp.set_int32(i * 2343);
        pchunk->columns()[2]->as_mutable_ptr()->append_datum(tmp);
        tmp.set_uint8(i % 2);
        pchunk->columns()[3]->as_mutable_ptr()->append_datum(tmp);
        down_cast<ObjectColumn<HyperLogLog>*>(pchunk->columns()[4]->as_mutable_ptr().get())->append(HyperLogLog(1));
        down_cast<ObjectColumn<PercentileValue>*>(pchunk->columns()[5]->as_mutable_ptr().get())
                ->append(PercentileValue());
        down_cast<ObjectColumn<BitmapValue>*>(pchunk->columns()[6]->as_mutable_ptr().get())->append(BitmapValue());
        ss += obj_column->byte_size(i);
    }
    EXPECT_EQ(ss, obj_column->byte_size(0, n));
    uint8_t obj_buffer[1024];
    Buffer<uint32_t> slice_sizes(n);
    obj_column->serialize_batch(obj_buffer, slice_sizes, n, 128);
    size_t ss2 = 0;
    for (int i = 0; i < n; i++) {
        ss2 += slice_sizes[i];
    }
    EXPECT_EQ(ss, ss2);

    // simple encoder
    auto simple_row_encoder = RowStoreEncoderFactory::instance()->get_or_create_encoder(SIMPLE);
    common_encode_decode(simple_row_encoder, schema, schema_with_row, pchunk, n);
    std::cout << "---------- simple encode end --------" << std::endl;
}
<<<<<<< HEAD
=======

// A CHAR value may come to the encoder without its zero padding, and an older version wrote no zero byte after a value
// that is as wide as the column: it must be read back without a byte of the next cell.
TEST(RowStoreEncoderTest, testCharColumn) {
    auto make_schema = [](LogicalType string_type) {
        Fields fields;
        auto add_field = [&](LogicalType type, bool is_key, bool nullable) {
            const int id = static_cast<int>(fields.size());
            auto field = std::make_shared<Field>(id, StringPrintf("col%d", id), type, nullable);
            field->set_is_key(is_key);
            field->set_aggregate_method(STORAGE_AGGREGATE_NONE);
            fields.emplace_back(std::move(field));
        };
        add_field(TYPE_INT, true, false);
        add_field(string_type, false, true);
        add_field(TYPE_INT, false, false);
        add_field(string_type, false, false);
        add_field(TYPE_INT, false, false);
        return Schema(std::move(fields), PRIMARY_KEYS, std::vector<ColumnId>{});
    };
    const Schema schema = make_schema(TYPE_CHAR);

    // The value in the row, and the value that is read back. The last row is NULL in the nullable column.
    const std::vector<std::pair<std::string, std::string>> values{
            {std::string("paid\0\0\0\0", 8), "paid"}, {"paid", "paid"}, {"fullsize", "fullsize"}, {"", ""}, {"a", "a"}};
    auto chunk = ChunkFactory::new_chunk(schema, values.size());
    for (size_t i = 0; i < values.size(); i++) {
        const Datum value{Slice(values[i].first)};
        chunk->get_column_by_index(0)->as_mutable_ptr()->append_datum(Datum(static_cast<int32_t>(i)));
        chunk->get_column_by_index(1)->as_mutable_ptr()->append_datum(i + 1 < values.size() ? value : Datum());
        chunk->get_column_by_index(2)->as_mutable_ptr()->append_datum(Datum(int32_t{'A'}));
        chunk->get_column_by_index(3)->as_mutable_ptr()->append_datum(value);
        chunk->get_column_by_index(4)->as_mutable_ptr()->append_datum(Datum(int32_t{1000}));
    }
    auto encoder = RowStoreEncoderFactory::instance()->get_or_create_encoder(SIMPLE);

    auto int_cell = [](int32_t value) { return std::string(reinterpret_cast<const char*>(&value), sizeof(value)); };
    auto char_cell = [&](const std::string& value, bool nullable) {
        return std::string(nullable ? 1 : 0, '\0') + int_cell(static_cast<int32_t>(value.size())) + value +
               std::string(2, '\0');
    };

    // The cell of a VARCHAR value has no zero byte after it, as the one that an older version wrote for CHAR.
    for (LogicalType written_type : {TYPE_CHAR, TYPE_VARCHAR}) {
        SCOPED_TRACE(written_type);
        auto full_row = BinaryColumn::create();
        ASSERT_OK(encoder->encode_chunk_to_full_row_column(make_schema(written_type), *chunk, full_row.get()));

        const std::vector<uint32_t> column_ids{1, 2, 3, 4};
        MutableColumns columns;
        for (uint32_t id : column_ids) {
            columns.emplace_back(ChunkFactory::column_from_field(*schema.field(id)));
        }
        ASSERT_OK(encoder->decode_columns_from_full_row_column(schema, *full_row, column_ids, &columns));
        for (size_t i = 0; i < values.size(); i++) {
            SCOPED_TRACE(i);
            if (i + 1 < values.size()) {
                EXPECT_EQ(values[i].second, columns[0]->get(i).get_slice().to_string());
            } else {
                EXPECT_TRUE(columns[0]->is_null(i));
            }
            EXPECT_EQ('A', columns[1]->get(i).get_int32());
            // The cell of a NOT NULL column has no null flag.
            EXPECT_EQ(values[i].second, columns[2]->get(i).get_slice().to_string());
            EXPECT_EQ(1000, columns[3]->get(i).get_int32());

            if (written_type == TYPE_CHAR) {
                // The cells are the end of the row. An older BE reads a value from the sixth byte of its cell up to the
                // next zero byte, wherever that is: after a downgrade it needs the two that end each CHAR cell.
                const std::string& value = values[i].first;
                const std::string cells = (i + 1 < values.size() ? char_cell(value, true) : "") + int_cell('A') +
                                          char_cell(value, false) + int_cell(1000);
                EXPECT_TRUE(full_row->get_slice(i).to_string().ends_with(cells));
            }
        }
    }
}
>>>>>>> f6fbdc4 ([BugFix] Read a CHAR column default without its zero padding (#89369))
} // namespace starrocks
