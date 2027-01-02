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

#include "formats/csv/csv_reader.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <memory>
#include <random>

#include "base/testutil/sync_point.h"
#include "base/utility/defer_op.h"
#include "common/config_scan_io_fwd.h"
#include "types/type_descriptor.h"

namespace starrocks::csv {

// Mock CSVReader for testing - implements the pure virtual function
class MockCSVReader : public starrocks::CSVReader {
public:
    explicit MockCSVReader(const starrocks::CSVParseOptions& parse_options) : CSVReader(parse_options) {}

protected:
    starrocks::Status _fill_buffer() override {
        // Mock implementation - not needed for split_record tests
        return starrocks::Status::OK();
    }

    char* _find_line_delimiter(starrocks::CSVBuffer& buffer, size_t pos) override {
        // Mock implementation - not needed for split_record tests
        return nullptr;
    }
};

// In-memory CSVReader used to drive the more_rows() state machine from a
// fixed string buffer. Mirrors the behavior of
// CSVScanner::ScannerCSVReader::_fill_buffer for the state-machine parser.
class StringCSVReader : public starrocks::CSVReader {
public:
    StringCSVReader(const starrocks::CSVParseOptions& parse_options, std::string data, size_t max_chunk = SIZE_MAX,
                    size_t buffer_size = 128 * 1024)
            : CSVReader(parse_options, buffer_size), _data(std::move(data)), _max_chunk(max_chunk) {}

    // Every read that delivers data first times out once, like a non-blocking stream load pipe whose next piece
    // has not arrived yet.
    void time_out_before_each_chunk() { _time_out_before_each_chunk = true; }
    size_t num_timeouts() const { return _num_timeouts; }

    // Collects each row's fields as copied strings so tests don't have to
    // worry about the underlying buffer being reused.
    starrocks::Status read_all_rows(std::vector<std::vector<std::string>>* rows) {
        // Each call gets at least one more piece of the data, or a row, or a timeout followed by a piece.
        const size_t max_calls = 4 * (_data.size() + 1) + 16;
        for (size_t calls = 0;; ++calls) {
            if (calls > max_calls) {
                return starrocks::Status::InternalError("no progress");
            }
            starrocks::CSVRow row;
            auto st = next_record(row);
            if (st.is_end_of_file()) {
                return starrocks::Status::OK();
            }
            if (st.is_time_out()) {
                // Read again, as the scanner does on its next call.
                continue;
            }
            if (!st.ok()) {
                return st;
            }
            std::vector<std::string> fields;
            fields.reserve(row.columns.size());
            for (const auto& column : row.columns) {
                const char* base = column.is_escaped_column ? escapeDataPtr() : buffBasePtr();
                fields.emplace_back(base + column.start_pos, column.length);
            }
            rows->push_back(std::move(fields));
        }
    }

protected:
    starrocks::Status _fill_buffer() override {
        DCHECK(_buff.free_space() > 0);
        if (_time_out_before_each_chunk && _pos < _data.size()) {
            _timed_out = !_timed_out;
            if (_timed_out) {
                ++_num_timeouts;
                return starrocks::Status::TimedOut("no data yet");
            }
        }
        size_t free_space = _buff.free_space();
        size_t remaining = _data.size() - _pos;
        size_t to_copy = std::min({free_space, remaining, _max_chunk});
        if (to_copy > 0) {
            memcpy(_buff.limit(), _data.data() + _pos, to_copy);
            _buff.add_limit(to_copy);
            _pos += to_copy;
            return starrocks::Status::OK();
        }
        auto n = _buff.available();
        if (n < _parse_options.row_delimiter.size() ||
            _buff.find(_parse_options.row_delimiter, n - _parse_options.row_delimiter.size()) == nullptr) {
            if (_buff.free_space() < _parse_options.row_delimiter.size()) {
                return starrocks::Status::InternalError("row delimiter does not fit");
            }
            for (char ch : _parse_options.row_delimiter) {
                _buff.append(ch);
            }
        }
        if (n == 0) {
            _buff.skip(_parse_options.row_delimiter.size());
            return starrocks::Status::EndOfFile("string-csv-reader");
        }
        return starrocks::Status::OK();
    }

    char* _find_line_delimiter(starrocks::CSVBuffer& buffer, size_t pos) override {
        return buffer.find(_parse_options.row_delimiter, pos);
    }

private:
    std::string _data;
    size_t _pos = 0;
    size_t _max_chunk;
    bool _time_out_before_each_chunk = false;
    bool _timed_out = false;
    size_t _num_timeouts = 0;
};

// Reads `data` in pieces of every size from 1 byte up, each piece behind a timed-out read, and checks that the rows
// are the same as when it is read at once.
static void expect_same_rows_across_timed_out_reads(const starrocks::CSVParseOptions& options,
                                                    const std::string& data) {
    StringCSVReader at_once(options, data);
    std::vector<std::vector<std::string>> expected;
    auto st = at_once.read_all_rows(&expected);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_FALSE(expected.empty());

    for (size_t piece = 1; piece <= data.size(); ++piece) {
        SCOPED_TRACE("piece size " + std::to_string(piece));
        StringCSVReader reader(options, data, piece);
        reader.time_out_before_each_chunk();
        std::vector<std::vector<std::string>> rows;
        st = reader.read_all_rows(&rows);
        ASSERT_TRUE(st.ok()) << st.to_string();
        EXPECT_GT(reader.num_timeouts(), 0u);
        EXPECT_EQ(expected, rows);
    }
}

class CSVReaderTest : public ::testing::Test {
public:
    CSVReaderTest() = default;

protected:
    void SetUp() override {
        _parse_options.column_delimiter = ",";
        _parse_options.row_delimiter = "\n";
        _parse_options.trim_space = false;
    }

    starrocks::CSVParseOptions _parse_options;
};

// NOLINTNEXTLINE
TEST_F(CSVReaderTest, test_split_record_single_delimiter) {
    MockCSVReader reader(_parse_options);

    // Test basic splitting
    starrocks::CSVReader::Record record1{"a,b,c", 5};
    starrocks::CSVReader::Fields fields1;
    reader.split_record(record1, &fields1);

    EXPECT_EQ(3, fields1.size());
    EXPECT_EQ("a", fields1[0].to_string());
    EXPECT_EQ("b", fields1[1].to_string());
    EXPECT_EQ("c", fields1[2].to_string());
}

// NOLINTNEXTLINE
TEST_F(CSVReaderTest, test_split_record_empty_fields) {
    MockCSVReader reader(_parse_options);

    // Test empty fields
    starrocks::CSVReader::Record record1{",,", 2};
    starrocks::CSVReader::Fields fields1;
    reader.split_record(record1, &fields1);

    EXPECT_EQ(3, fields1.size());
    EXPECT_EQ("", fields1[0].to_string());
    EXPECT_EQ("", fields1[1].to_string());
    EXPECT_EQ("", fields1[2].to_string());
}

// NOLINTNEXTLINE
TEST_F(CSVReaderTest, test_split_record_ends_with_delimiter) {
    MockCSVReader reader(_parse_options);

    // Test string ending with delimiter
    starrocks::CSVReader::Record record1{"a,b,", 4};
    starrocks::CSVReader::Fields fields1;
    reader.split_record(record1, &fields1);

    EXPECT_EQ(3, fields1.size());
    EXPECT_EQ("a", fields1[0].to_string());
    EXPECT_EQ("b", fields1[1].to_string());
    EXPECT_EQ("", fields1[2].to_string());
}

// NOLINTNEXTLINE
TEST_F(CSVReaderTest, test_split_record_starts_with_delimiter) {
    MockCSVReader reader(_parse_options);

    // Test string starting with delimiter
    starrocks::CSVReader::Record record1{",a,b", 4};
    starrocks::CSVReader::Fields fields1;
    reader.split_record(record1, &fields1);

    EXPECT_EQ(3, fields1.size());
    EXPECT_EQ("", fields1[0].to_string());
    EXPECT_EQ("a", fields1[1].to_string());
    EXPECT_EQ("b", fields1[2].to_string());
}

// NOLINTNEXTLINE
TEST_F(CSVReaderTest, test_split_record_single_field) {
    MockCSVReader reader(_parse_options);

    // Test single field (no delimiters)
    starrocks::CSVReader::Record record1{"single_field", 12};
    starrocks::CSVReader::Fields fields1;
    reader.split_record(record1, &fields1);

    EXPECT_EQ(1, fields1.size());
    EXPECT_EQ("single_field", fields1[0].to_string());
}

// NOLINTNEXTLINE
TEST_F(CSVReaderTest, test_split_record_empty_string) {
    MockCSVReader reader(_parse_options);

    // Test empty string
    starrocks::CSVReader::Record record1{"", 0};
    starrocks::CSVReader::Fields fields1;
    reader.split_record(record1, &fields1);

    EXPECT_EQ(1, fields1.size());
    EXPECT_EQ("", fields1[0].to_string());
}

// NOLINTNEXTLINE
TEST_F(CSVReaderTest, test_split_record_multi_character_delimiter) {
    starrocks::CSVParseOptions options;
    options.column_delimiter = "||";
    options.row_delimiter = "\n";
    options.trim_space = false;

    MockCSVReader reader(options);

    // Test multi-character delimiter
    starrocks::CSVReader::Record record1{"a||b||c", 7};
    starrocks::CSVReader::Fields fields1;
    reader.split_record(record1, &fields1);

    EXPECT_EQ(3, fields1.size());
    EXPECT_EQ("a", fields1[0].to_string());
    EXPECT_EQ("b", fields1[1].to_string());
    EXPECT_EQ("c", fields1[2].to_string());
}

// The multi-character delimiter path splits records in its own loop, so trim_space has to be
// covered there as well and not only for a single-character delimiter.
// NOLINTNEXTLINE
TEST_F(CSVReaderTest, test_split_record_multi_char_delimiter_with_trim_space) {
    starrocks::CSVParseOptions options;
    options.column_delimiter = "||";
    options.row_delimiter = "\n";
    options.trim_space = true;

    MockCSVReader reader(options);

    starrocks::CSVReader::Record record1{" a || b || c ", 13};
    starrocks::CSVReader::Fields fields1;
    reader.split_record(record1, &fields1);

    EXPECT_EQ(3, fields1.size());
    EXPECT_EQ("a", fields1[0].to_string());
    EXPECT_EQ("b", fields1[1].to_string());
    EXPECT_EQ("c", fields1[2].to_string());

    // Empty leading and trailing fields, which reach trim with a zero length. This is the
    // multi-character counterpart of test_split_record_trim_space_empty_field.
    starrocks::CSVReader::Record record2{"||x||", 5};
    starrocks::CSVReader::Fields fields2;
    reader.split_record(record2, &fields2);

    EXPECT_EQ(3, fields2.size());
    EXPECT_EQ("", fields2[0].to_string());
    EXPECT_EQ("x", fields2[1].to_string());
    EXPECT_EQ("", fields2[2].to_string());

    // Fields that hold nothing but spaces must be trimmed down to empty ones.
    starrocks::CSVReader::Record record3{" || x || ", 9};
    starrocks::CSVReader::Fields fields3;
    reader.split_record(record3, &fields3);

    EXPECT_EQ(3, fields3.size());
    EXPECT_EQ("", fields3[0].to_string());
    EXPECT_EQ("x", fields3[1].to_string());
    EXPECT_EQ("", fields3[2].to_string());
}

// NOLINTNEXTLINE
TEST_F(CSVReaderTest, test_split_record_with_trim_space) {
    starrocks::CSVParseOptions options;
    options.column_delimiter = ",";
    options.row_delimiter = "\n";
    options.trim_space = true;

    MockCSVReader reader(options);

    // Test with trim_space enabled
    starrocks::CSVReader::Record record1{" a , b , c ", 11};
    starrocks::CSVReader::Fields fields1;
    reader.split_record(record1, &fields1);

    EXPECT_EQ(3, fields1.size());
    EXPECT_EQ("a", fields1[0].to_string());
    EXPECT_EQ("b", fields1[1].to_string());
    EXPECT_EQ("c", fields1[2].to_string());
}

// NOLINTNEXTLINE
TEST_F(CSVReaderTest, test_split_record_large_data) {
    MockCSVReader reader(_parse_options);

    // Test with larger data to verify performance optimization
    std::string large_data;
    for (int i = 0; i < 1000; ++i) {
        if (i > 0) large_data += ",";
        large_data += "field" + std::to_string(i);
    }

    starrocks::CSVReader::Record record1{large_data.c_str(), large_data.size()};
    starrocks::CSVReader::Fields fields1;
    reader.split_record(record1, &fields1);

    EXPECT_EQ(1000, fields1.size());
    EXPECT_EQ("field0", fields1[0].to_string());
    EXPECT_EQ("field999", fields1[999].to_string());
}

// Regression test for issue #51725: when the input uses Windows-style CRLF
// line endings and the last column of each row is enclosed, the closing
// enclose byte and the preceding '\r' must both be stripped from the
// emitted value. The previous code dropped only the closing enclose, so
// the emitted value ended with "'\r".
TEST_F(CSVReaderTest, test_more_rows_enclose_crlf_last_field) {
    starrocks::CSVParseOptions options("\n", ",", 0, false, 0, '\'');
    std::string data = "a,'{\"x\":1}'\r\nb,'{\"y\":2}'\r\n";
    StringCSVReader reader(options, data);

    std::vector<std::vector<std::string>> rows;
    ASSERT_TRUE(reader.read_all_rows(&rows).ok());
    ASSERT_EQ(2u, rows.size());
    ASSERT_EQ(2u, rows[0].size());
    EXPECT_EQ("a", rows[0][0]);
    EXPECT_EQ("{\"x\":1}", rows[0][1]);
    ASSERT_EQ(2u, rows[1].size());
    EXPECT_EQ("b", rows[1][0]);
    EXPECT_EQ("{\"y\":2}", rows[1][1]);
}

// The CRLF fix targets the row-terminator transition out of ENCLOSE. An
// enclosed non-final column is followed directly by a column delimiter
// (not '\r'), so its behavior must remain unchanged.
TEST_F(CSVReaderTest, test_more_rows_enclose_crlf_non_final_field) {
    starrocks::CSVParseOptions options("\n", ",", 0, false, 0, '\'');
    std::string data = "'v1','v2','v3'\r\n";
    StringCSVReader reader(options, data);

    std::vector<std::vector<std::string>> rows;
    ASSERT_TRUE(reader.read_all_rows(&rows).ok());
    ASSERT_EQ(1u, rows.size());
    ASSERT_EQ(3u, rows[0].size());
    EXPECT_EQ("v1", rows[0][0]);
    EXPECT_EQ("v2", rows[0][1]);
    EXPECT_EQ("v3", rows[0][2]);
}

// Regression guard: LF line endings with enclose must still parse
// correctly (the pre-existing, working case).
TEST_F(CSVReaderTest, test_more_rows_enclose_lf_last_field) {
    starrocks::CSVParseOptions options("\n", ",", 0, false, 0, '\'');
    std::string data = "a,'{\"x\":1}'\nb,'{\"y\":2}'\n";
    StringCSVReader reader(options, data);

    std::vector<std::vector<std::string>> rows;
    ASSERT_TRUE(reader.read_all_rows(&rows).ok());
    ASSERT_EQ(2u, rows.size());
    EXPECT_EQ("a", rows[0][0]);
    EXPECT_EQ("{\"x\":1}", rows[0][1]);
    EXPECT_EQ("b", rows[1][0]);
    EXPECT_EQ("{\"y\":2}", rows[1][1]);
}

// Regression guard: without an enclose char the state-machine parser is
// not used, but the legacy next_record path is. This test documents the
// current behavior (trailing '\r' stays in the last column) so future
// changes to that code path trip this assertion deliberately.
TEST_F(CSVReaderTest, test_more_rows_no_enclose_crlf_preserved) {
    starrocks::CSVParseOptions options("\n", ",", 0, false, 0, 0);
    std::string data = "a,b\r\nc,d\r\n";
    StringCSVReader reader(options, data);

    starrocks::CSVReader::Record record;
    ASSERT_TRUE(reader.next_record(&record).ok());
    starrocks::CSVReader::Fields fields;
    reader.split_record(record, &fields);
    ASSERT_EQ(2u, fields.size());
    EXPECT_EQ("a", fields[0].to_string());
    // The legacy fast path leaves '\r' attached to the last column; this
    // is a separate, pre-existing behavior that the enclose CRLF fix does
    // not touch.
    EXPECT_EQ("b\r", fields[1].to_string());
}

// Regression guard: the double-enclose escape form ('') inside a quoted
// value must still work after the CRLF fix.
TEST_F(CSVReaderTest, test_more_rows_enclose_crlf_with_escaped_enclose) {
    starrocks::CSVParseOptions options("\n", ",", 0, false, 0, '\'');
    std::string data = "a,'it''s fine'\r\n";
    StringCSVReader reader(options, data);

    std::vector<std::vector<std::string>> rows;
    ASSERT_TRUE(reader.read_all_rows(&rows).ok());
    ASSERT_EQ(1u, rows.size());
    ASSERT_EQ(2u, rows[0].size());
    EXPECT_EQ("a", rows[0][0]);
    EXPECT_EQ("it's fine", rows[0][1]);
}

// Exercises the readMore() path inside the CRLF fix: feeding data one
// byte at a time forces the buffer to hold only '\r' when the closing
// enclose is consumed, so _buff.available() < 2 triggers readMore to
// pull in the '\n'. Covers the buffer-boundary scenario flagged in
// code review.
TEST_F(CSVReaderTest, test_more_rows_enclose_crlf_buffer_boundary) {
    starrocks::CSVParseOptions options("\n", ",", 0, false, 0, '\'');
    std::string data = "a,'{\"x\":1}'\r\nb,'{\"y\":2}'\r\n";
    StringCSVReader reader(options, data, 1);

    std::vector<std::vector<std::string>> rows;
    ASSERT_TRUE(reader.read_all_rows(&rows).ok());
    ASSERT_EQ(2u, rows.size());
    ASSERT_EQ(2u, rows[0].size());
    EXPECT_EQ("a", rows[0][0]);
    EXPECT_EQ("{\"x\":1}", rows[0][1]);
    ASSERT_EQ(2u, rows[1].size());
    EXPECT_EQ("b", rows[1][0]);
    EXPECT_EQ("{\"y\":2}", rows[1][1]);
}

// Regression test for the empty-field trim crash: an EMPTY field parsed with
// trim_space enabled must not crash. split_record() calls trim(value, 0) for
// an empty field, and the previous trim() computed `end = len - 1`, which
// underflows to SIZE_MAX when len == 0 -- value[SIZE_MAX] is then read out of
// bounds and the BE crashes. Under ASAN the unfixed code aborts here; the
// fixed trim() returns an empty slice.
TEST_F(CSVReaderTest, test_split_record_trim_space_empty_field) {
    starrocks::CSVParseOptions options;
    options.column_delimiter = ",";
    options.row_delimiter = "\n";
    options.trim_space = true;

    MockCSVReader reader(options);

    // Leading empty field, a value, and a trailing empty field.
    starrocks::CSVReader::Record record1{",x,", 3};
    starrocks::CSVReader::Fields fields1;
    reader.split_record(record1, &fields1);

    EXPECT_EQ(3, fields1.size());
    EXPECT_EQ("", fields1[0].to_string());
    EXPECT_EQ("x", fields1[1].to_string());
    EXPECT_EQ("", fields1[2].to_string());

    // All-empty record: every field goes through trim(_, 0).
    starrocks::CSVReader::Record record2{",,", 2};
    starrocks::CSVReader::Fields fields2;
    reader.split_record(record2, &fields2);
    EXPECT_EQ(3, fields2.size());
    EXPECT_EQ("", fields2[0].to_string());
    EXPECT_EQ("", fields2[1].to_string());
    EXPECT_EQ("", fields2[2].to_string());

    // All-spaces field must trim to empty (exercises the end == begin path).
    starrocks::CSVReader::Record record3{"   ", 3};
    starrocks::CSVReader::Fields fields3;
    reader.split_record(record3, &fields3);
    EXPECT_EQ(1, fields3.size());
    EXPECT_EQ("", fields3[0].to_string());
}

// Regression test for the multi-char column-delimiter buffer-expansion use-after-free:
// is_column_delimiter() caches base_ptr = _buff.base_ptr(), then mid-match calls readMore(),
// which can expand the buffer via _storage.resize() (reallocation frees the old storage). The
// subsequent read *(base_ptr + p) then dereferences the freed old buffer. Feed a field that fills
// the buffer so a two-char column delimiter straddles the boundary, forcing expansion during the
// match. (is_row_delimiter has the same pattern and the same fix.)
TEST_F(CSVReaderTest, test_multichar_delimiter_expand_boundary_uaf) {
    starrocks::CSVParseOptions options("\n", "||", 0, false, 0, 0);
    const size_t buf = 16;
    std::string data(buf - 1, 'a'); // first '|' lands at the last buffer byte -> 2nd '|' forces expand
    data += "||b\n";
    StringCSVReader reader(options, data, SIZE_MAX, buf);

    std::vector<std::vector<std::string>> rows;
    auto st = reader.read_all_rows(&rows);
    ASSERT_TRUE(st.ok()) << st.to_string();
    ASSERT_EQ(1u, rows.size());
    ASSERT_EQ(2u, rows[0].size());
    EXPECT_EQ(std::string(buf - 1, 'a'), rows[0][0]);
    EXPECT_EQ("b", rows[0][1]);
}

// A non-blocking stream load pipe (a channel or merge-commit stream load) times out a read while the next piece of
// the data has not arrived. more_rows() must keep the row it was parsing and parse it again on the next call,
// wherever the read was cut: inside an enclosed field, after an escape, between two enclose characters.
TEST_F(CSVReaderTest, test_more_rows_keeps_row_cut_by_timed_out_read) {
    starrocks::CSVParseOptions options("\n", ",", 0, false, '\\', '"');
    const std::string data = "1,\"a,b\",c\n2,\"x\ny\",z\n3,p\\,q,r\n4,\"say \"\"hi\"\"\",s\n";

    StringCSVReader at_once(options, data);
    std::vector<std::vector<std::string>> rows;
    ASSERT_TRUE(at_once.read_all_rows(&rows).ok());
    ASSERT_EQ(4u, rows.size());
    EXPECT_EQ((std::vector<std::string>{"1", "a,b", "c"}), rows[0]);
    EXPECT_EQ((std::vector<std::string>{"2", "x\ny", "z"}), rows[1]);

    expect_same_rows_across_timed_out_reads(options, data);
}

// The same with multi-char delimiters, where a read can also be cut inside a delimiter: its bytes must not be taken
// for data.
TEST_F(CSVReaderTest, test_more_rows_keeps_multichar_delimiter_cut_by_timed_out_read) {
    starrocks::CSVParseOptions options("$$$", "@@", 0, false, 0, '"');
    // The last row has no row delimiter, which the reader adds at the end of the data.
    const std::string data = "1@@\"a$$$b\"@@c$$$2@@x@@y$$$3@@\"z\"@@w";

    StringCSVReader at_once(options, data);
    std::vector<std::vector<std::string>> rows;
    ASSERT_TRUE(at_once.read_all_rows(&rows).ok());
    ASSERT_EQ(3u, rows.size());
    EXPECT_EQ((std::vector<std::string>{"1", "a$$$b", "c"}), rows[0]);
    EXPECT_EQ((std::vector<std::string>{"2", "x", "y"}), rows[1]);
    EXPECT_EQ((std::vector<std::string>{"3", "z", "w"}), rows[2]);

    expect_same_rows_across_timed_out_reads(options, data);
}

// At the end of the data, a multi-char row delimiter must still end the row (it was taken for data: "\r\n" stayed in
// the last field, and "$$$" made the reader append delimiters until the buffer was full), and a column delimiter that
// ends the data starts an empty last column (that column used to cover the column before it). Each case is read in
// pieces of every size, from 1 byte (which cuts every delimiter) up to all of the data at once, and then in pieces
// behind timed-out reads.
TEST_F(CSVReaderTest, test_more_rows_delimiters_at_end_of_data) {
    struct Case {
        starrocks::CSVParseOptions options;
        std::string data;
        std::vector<std::vector<std::string>> rows;
    };
    const std::vector<Case> cases = {
            {starrocks::CSVParseOptions("\r\n", "|", 0, false, 0, '"'), "a|\"b\"\r\nc|d\r\n", {{"a", "b"}, {"c", "d"}}},
            {starrocks::CSVParseOptions("$$$", "|", 0, false, 0, '"'), "a|\"b\"$$$c|d$$$", {{"a", "b"}, {"c", "d"}}},
            {starrocks::CSVParseOptions("\n", "@@", 0, false, 0, '"'), "a@@\"b\"@@", {{"a", "b", ""}}},
            {starrocks::CSVParseOptions("\n", ",", 0, false, 0, '"'), "a,b,", {{"a", "b", ""}}},
            {starrocks::CSVParseOptions("\n", ",", 0, false, 0, '"'), "a,\"x\"\"y\",", {{"a", "x\"y", ""}}},
            {starrocks::CSVParseOptions("\n", ",", 0, false, '\\', 0), "a,b\\,c,", {{"a", "b,c", ""}}},
            {starrocks::CSVParseOptions("\n", ",", 0, true, 0, '"'), "a,\"b\",  ", {{"a", "b", ""}}},
    };
    for (const auto& c : cases) {
        for (size_t piece = 1; piece <= c.data.size(); ++piece) {
            SCOPED_TRACE(c.data + " in pieces of " + std::to_string(piece));
            StringCSVReader reader(c.options, c.data, piece);
            std::vector<std::vector<std::string>> rows;
            auto st = reader.read_all_rows(&rows);
            EXPECT_TRUE(st.ok()) << st.to_string();
            if (!st.ok()) {
                continue;
            }
            EXPECT_EQ(c.rows, rows);
        }
        SCOPED_TRACE(c.data + " behind timed-out reads");
        expect_same_rows_across_timed_out_reads(c.options, c.data);
    }
}

// Creates a reader with config::enable_simd_csv set to |simd| and restores the config afterwards:
// a reader keeps the value it saw when it was created.
template <typename ReaderT, typename... Args>
static std::unique_ptr<ReaderT> make_reader(bool simd, Args&&... args) {
    const bool saved = starrocks::config::enable_simd_csv;
    starrocks::config::enable_simd_csv = simd;
    auto reader = std::make_unique<ReaderT>(std::forward<Args>(args)...);
    starrocks::config::enable_simd_csv = saved;
    // Otherwise a comparison of the two kinds of reader would compare one path with itself.
    EXPECT_EQ(simd, reader->simd_csv_enabled());
    return reader;
}

// config::enable_simd_csv must decide which code runs: the comparisons of the two kinds of reader
// below would pass just as well if both took the same path.
TEST_F(CSVReaderTest, test_simd_csv_config_selects_path) {
    size_t split_simd = 0;
    size_t skip_simd = 0;
    size_t plain_blocks = 0;
    size_t dense_windows = 0;
    auto* sync_point = starrocks::SyncPoint::GetInstance();
    sync_point->SetCallBack("CSVReader::split_record:simd", [&](void*) { ++split_simd; });
    sync_point->SetCallBack("CSVReader::_plain_run_length_slow", [&](void*) { ++skip_simd; });
    sync_point->SetCallBack("CSVReader::_plain_run_length_slow:plain_block", [&](void*) { ++plain_blocks; });
    sync_point->SetCallBack("CSVReader::_plain_run_length_slow:dense", [&](void*) { ++dense_windows; });
    sync_point->EnableProcessing();
    // The callbacks refer to the locals above: remove them however the test ends.
    starrocks::DeferOp clear_sync_points([&] {
        sync_point->ClearCallBack("CSVReader::split_record:simd");
        sync_point->ClearCallBack("CSVReader::_plain_run_length_slow");
        sync_point->ClearCallBack("CSVReader::_plain_run_length_slow:plain_block");
        sync_point->ClearCallBack("CSVReader::_plain_run_length_slow:dense");
        sync_point->DisableProcessing();
    });

    const std::string line = "aaaa,bbbb,cccc";
    const std::string long_columns = std::string(200, 'x') + ",\"" + std::string(200, 'y') + "\"\n";
    // Columns of 5 bytes: there is something to skip, but every 64-byte block has a delimiter.
    std::string short_columns;
    for (int i = 0; i < 100; ++i) {
        short_columns += i % 10 == 9 ? "abcde\n" : "abcde,";
    }
    starrocks::CSVParseOptions enclose_options("\n", ",", 0, false, '\\', '"');
    for (bool simd : {false, true}) {
        split_simd = 0;
        starrocks::CSVReader::Fields fields;
        make_reader<MockCSVReader>(simd, _parse_options)->split_record({line.data(), line.size()}, &fields);
        EXPECT_EQ(3u, fields.size());
        EXPECT_EQ(simd ? 1u : 0u, split_simd);

        skip_simd = 0;
        plain_blocks = 0;
        dense_windows = 0;
        std::vector<std::vector<std::string>> rows;
        ASSERT_TRUE(make_reader<StringCSVReader>(simd, enclose_options, long_columns)->read_all_rows(&rows).ok());
        ASSERT_EQ(1u, rows.size());
        EXPECT_EQ((std::vector<std::string>{std::string(200, 'x'), std::string(200, 'y')}), rows[0]);
        if (simd) {
            // Both the unenclosed and the enclosed column are skipped over, and in each of them at
            // least one whole block is found plain by the cheap test alone.
            EXPECT_GE(skip_simd, 2u);
            EXPECT_GE(plain_blocks, 2u);
        } else {
            EXPECT_EQ(0u, skip_simd);
            EXPECT_EQ(0u, plain_blocks);
        }

        skip_simd = 0;
        plain_blocks = 0;
        rows.clear();
        ASSERT_TRUE(make_reader<StringCSVReader>(simd, enclose_options, short_columns)->read_all_rows(&rows).ok());
        ASSERT_EQ(10u, rows.size());
        EXPECT_EQ(simd, skip_simd > 0);
        // No block is free of delimiters here, so the cheap test must not be made at all.
        EXPECT_EQ(0u, plain_blocks);
        // And one delimiter every 6 bytes is not dense: every block gets its window.
        EXPECT_EQ(0u, dense_windows);

        // Columns of 1 and 4 bytes mixed, outside and inside enclose characters, for more than
        // the span a dense window stands for: the windows are dense with special bytes, so only
        // one in several is computed, and a long column after them goes back to windows.
        for (bool enclosed : {false, true}) {
            std::string mixed;
            std::vector<std::string> expected_row;
            for (int i = 0; i < 200; ++i) {
                const std::string value = i % 4 == 0 ? "abcd" : "e";
                expected_row.push_back(value);
                mixed += enclosed ? "\"" + value + "\"," : value + ",";
            }
            expected_row.emplace_back(300, 'z');
            mixed += enclosed ? "\"" + expected_row.back() + "\"\n" : expected_row.back() + "\n";
            skip_simd = 0;
            dense_windows = 0;
            plain_blocks = 0;
            rows.clear();
            ASSERT_TRUE(make_reader<StringCSVReader>(simd, enclose_options, mixed)->read_all_rows(&rows).ok());
            ASSERT_EQ(1u, rows.size());
            EXPECT_EQ(expected_row, rows[0]) << enclosed;
            // Dense more than once: past the span of the first dense window the density is
            // measured again.
            EXPECT_EQ(simd, dense_windows >= 2) << enclosed << " " << dense_windows;
            EXPECT_EQ(simd, plain_blocks > 0) << enclosed;
            // The short columns take up 9 blocks and more. Were a window computed for each of
            // them, the count would be at least that.
            EXPECT_LE(skip_simd, 6u) << enclosed;
        }
    }
}

// With SIMD, split_record() looks at 64 bytes at a time and builds the positions of the
// delimiters only for blocks that have one. Put delimiters on both sides of the block boundary,
// at the very end of the record, and nowhere at all. The path without SIMD must give the same
// fields.
TEST_F(CSVReaderTest, test_split_record_across_simd_blocks) {
    // The SIMD paths are what a reader takes by default.
    EXPECT_TRUE(MockCSVReader(_parse_options).simd_csv_enabled());
    for (bool simd : {true, false}) {
        // A new reader for each record: what a reader does with a record depends on the one
        // before it, see test_split_record_long_fields.
        const auto reader = [&] { return make_reader<MockCSVReader>(simd, _parse_options); };
        {
            std::string data = std::string(63, 'a') + "," + std::string(64, 'b') + ",," + std::string(130, 'c') + ",";
            starrocks::CSVReader::Record record{data.data(), data.size()};
            starrocks::CSVReader::Fields fields;
            reader()->split_record(record, &fields);
            ASSERT_EQ(5u, fields.size()) << simd;
            EXPECT_EQ(std::string(63, 'a'), fields[0].to_string());
            EXPECT_EQ(std::string(64, 'b'), fields[1].to_string());
            EXPECT_EQ("", fields[2].to_string());
            EXPECT_EQ(std::string(130, 'c'), fields[3].to_string());
            EXPECT_EQ("", fields[4].to_string());
        }
        {
            starrocks::CSVParseOptions options = _parse_options;
            options.trim_space = true;
            auto trimming = make_reader<MockCSVReader>(simd, options);
            std::string data = "  a b ,," + std::string(70, ' ') + "c" + std::string(70, ' ') + ",   ";
            starrocks::CSVReader::Record record{data.data(), data.size()};
            starrocks::CSVReader::Fields fields;
            trimming->split_record(record, &fields);
            ASSERT_EQ(4u, fields.size()) << simd;
            EXPECT_EQ("a b", fields[0].to_string());
            EXPECT_EQ("", fields[1].to_string());
            EXPECT_EQ("c", fields[2].to_string());
            EXPECT_EQ("", fields[3].to_string());
        }
        {
            // Short fields, long fields that span blocks without a delimiter, then short fields
            // again, the first of them right after a long one and the last ones at the end of the
            // record.
            // The 70-byte fields end a few bytes into the block after the one they fill. The
            // fields of 600 bytes and more span many blocks without a delimiter: the fields right
            // after such a field, an empty one too, must not be lost, nor a long last field.
            std::vector<std::string> expected = {"a",
                                                 "bb",
                                                 std::string(200, 'c'),
                                                 std::string(65, 'd'),
                                                 "e",
                                                 "f",
                                                 "",
                                                 std::string(300, 'g'),
                                                 "",
                                                 "h",
                                                 std::string(70, 'i'),
                                                 std::string(70, 'j'),
                                                 "k",
                                                 std::string(600, 'l'),
                                                 "",
                                                 "m",
                                                 std::string(1100, 'n'),
                                                 "o",
                                                 std::string(640, 'p'),
                                                 std::string(700, 'q')};
            std::string data;
            for (const auto& field : expected) {
                data += field + ",";
            }
            data.pop_back();
            starrocks::CSVReader::Record record{data.data(), data.size()};
            starrocks::CSVReader::Fields fields;
            reader()->split_record(record, &fields);
            ASSERT_EQ(expected.size(), fields.size()) << simd;
            for (size_t i = 0; i < expected.size(); ++i) {
                EXPECT_EQ(expected[i], fields[i].to_string()) << simd << " field " << i;
            }
        }
        {
            // 100 bytes: the last block is bytes 36..99 and overlaps the first one. The delimiter
            // at 63 was handled with the first block and must not be reported again; the ones at
            // 64 and 99 belong to the bytes that were left.
            std::string data(100, 'x');
            for (size_t i : {0, 63, 64, 99}) {
                data[i] = ',';
            }
            starrocks::CSVReader::Record record{data.data(), data.size()};
            starrocks::CSVReader::Fields fields;
            reader()->split_record(record, &fields);
            ASSERT_EQ(5u, fields.size()) << simd;
            EXPECT_EQ(0u, fields[0].size);
            EXPECT_EQ(std::string(62, 'x'), fields[1].to_string());
            EXPECT_EQ(0u, fields[2].size);
            EXPECT_EQ(std::string(34, 'x'), fields[3].to_string());
            EXPECT_EQ(0u, fields[4].size);
        }
        // No delimiter at all, in records of a few blocks, of exactly 8, and of more.
        for (size_t size : {size_t{200}, size_t{512}, size_t{513}, size_t{2000}}) {
            std::string data(size, 'x');
            starrocks::CSVReader::Record record{data.data(), data.size()};
            starrocks::CSVReader::Fields fields;
            reader()->split_record(record, &fields);
            ASSERT_EQ(1u, fields.size()) << simd;
            EXPECT_EQ(data, fields[0].to_string());
        }
        {
            std::string data(129, ',');
            starrocks::CSVReader::Record record{data.data(), data.size()};
            starrocks::CSVReader::Fields fields;
            reader()->split_record(record, &fields);
            ASSERT_EQ(130u, fields.size()) << simd;
            for (const auto& field : fields) {
                EXPECT_EQ(0u, field.size);
            }
        }
    }
}

// A record that has 256 bytes or more for each field the previous record had is split with
// memchr, not with the block loop: memchr is the faster of the two for long fields. Which of the
// two ran is counted here; the fields must be right either way.
TEST_F(CSVReaderTest, test_split_record_long_fields) {
    int block_loop = 0;
    auto* sync_point = starrocks::SyncPoint::GetInstance();
    sync_point->SetCallBack("CSVReader::split_record:simd", [&](void*) { ++block_loop; });
    sync_point->EnableProcessing();
    starrocks::DeferOp cleanup([&] {
        sync_point->ClearCallBack("CSVReader::split_record:simd");
        sync_point->DisableProcessing();
    });
    auto reader = make_reader<MockCSVReader>(true, _parse_options);
    // Returns whether the block loop split the record.
    const auto split = [&](const std::vector<std::string>& expected) {
        std::string data;
        for (const auto& field : expected) {
            data += field + ",";
        }
        data.pop_back();
        const int before = block_loop;
        starrocks::CSVReader::Fields fields;
        reader->split_record({data.data(), data.size()}, &fields);
        EXPECT_EQ(expected.size(), fields.size());
        for (size_t i = 0; i < expected.size() && i < fields.size(); ++i) {
            EXPECT_EQ(expected[i], fields[i].to_string()) << "field " << i;
        }
        return block_loop > before;
    };
    const std::vector<std::string> two_long = {std::string(2000, 'a'), std::string(1500, 'b')};
    const std::vector<std::string> short_fields = {"1", "22", "333", "", "55555", "6"};
    // Nothing is known about the first record of a reader: the block loop.
    EXPECT_TRUE(split(two_long));
    // The previous record had two fields: 3501 bytes are more than 256 for each of two fields.
    EXPECT_FALSE(split(two_long));
    EXPECT_FALSE(split(two_long));
    // A short record after long ones goes back to the block loop at once.
    EXPECT_TRUE(split(short_fields));
    EXPECT_TRUE(split(short_fields));
    // Six fields before: a record counts as one of long fields from 6 * 256 = 1536 bytes.
    // 6 fields of 255 bytes and 5 delimiters are 1535 bytes.
    EXPECT_TRUE(split(std::vector<std::string>(6, std::string(255, 'c'))));
    // 5 fields of 255 bytes, one of 256 and 5 delimiters are 1536 bytes.
    std::vector<std::string> at_limit(6, std::string(255, 'd'));
    at_limit[5] += 'd';
    EXPECT_FALSE(split(at_limit));
    // One long field among short ones, 1016 bytes in 9 fields: below 1536, and below the
    // 9 * 256 the same record asks for the next time.
    const std::vector<std::string> mixed = {"1", "2", "3", "4", std::string(1000, 'e'), "5", "6", "7", "8"};
    EXPECT_TRUE(split(mixed));
    EXPECT_TRUE(split(mixed));
    // A record without a delimiter is one field: long from 256 bytes.
    EXPECT_TRUE(split({std::string(255, 'f')}));
    EXPECT_FALSE(split({std::string(256, 'f')}));
    // Without the config nothing takes the block loop.
    auto no_simd = make_reader<MockCSVReader>(false, _parse_options);
    starrocks::CSVReader::Fields fields;
    const int before = block_loop;
    no_simd->split_record({"a,b", 3}, &fields);
    no_simd->split_record({"a,b", 3}, &fields);
    EXPECT_EQ(before, block_loop);
    EXPECT_EQ(4u, fields.size());
}

// Random records, from delimiters only to fields of several blocks, split with and without SIMD.
// The fields must be the same slices of the record, not only equal text.
TEST_F(CSVReaderTest, test_split_record_simd_matches_memchr) {
    std::mt19937_64 rng(20261201);
    size_t total_fields = 0;
    for (int iter = 0; iter < 1500; ++iter) {
        // The last 500 inputs have bytes of 0x80 and above, as UTF-8 text has, in the fields and
        // as the delimiter. The vector compares must treat them as the plain compare does.
        const bool high_bytes = iter >= 1000;
        starrocks::CSVParseOptions options = _parse_options;
        options.column_delimiter = rng() % 2 == 0 ? (high_bytes ? "\xe4" : ",") : (high_bytes ? "\xff" : "\t");
        options.trim_space = rng() % 3 == 0;
        const char delimiter = options.column_delimiter[0];
        const size_t delimiter_one_in = 1 + rng() % 300;
        // An exact-size allocation lets ASAN catch a read past the record.
        const size_t size = rng() % (iter % 4 == 0 ? 3000 : 700);
        std::unique_ptr<char[]> data(new char[size]);
        for (size_t i = 0; i < size; ++i) {
            const auto r = rng();
            data[i] = r % delimiter_one_in == 0 ? delimiter : (r % 7 == 1 ? ' ' : static_cast<char>('a' + r % 26));
            if (high_bytes && data[i] != delimiter && r % 5 == 2) {
                data[i] = static_cast<char>(0x80 + (r >> 8) % 128);
            }
        }
        starrocks::CSVReader::Record record{data.get(), size};
        starrocks::CSVReader::Fields with_simd;
        starrocks::CSVReader::Fields without_simd;
        make_reader<MockCSVReader>(true, options)->split_record(record, &with_simd);
        make_reader<MockCSVReader>(false, options)->split_record(record, &without_simd);
        ASSERT_EQ(without_simd.size(), with_simd.size()) << "iteration " << iter;
        for (size_t i = 0; i < with_simd.size(); ++i) {
            ASSERT_EQ(without_simd[i].size, with_simd[i].size) << "iteration " << iter << " field " << i;
            if (size > 0 && with_simd[i].size > 0) {
                ASSERT_EQ(without_simd[i].data, with_simd[i].data) << "iteration " << iter << " field " << i;
            }
        }
        total_fields += with_simd.size();
    }
    EXPECT_GT(total_fields, 1000u);
}

// more_rows() skips the plain bytes of a column with a SIMD scan. Columns longer than one
// 64-byte block, with the bytes that end a column placed right at block boundaries. This checks
// the values for such input; that the scan changes nothing is the comparison test below.
TEST_F(CSVReaderTest, test_more_rows_long_columns) {
    starrocks::CSVParseOptions options("\n", ",", 0, false, '\\', '"');
    const std::string plain(150, 'p');
    // Delimiters and a doubled enclose inside an enclosed column are content.
    const std::string enclosed = std::string(63, 'e') + ",\n" + std::string(70, 'f') + "\"\"" + std::string(64, 'g');
    const std::string enclosed_value =
            std::string(63, 'e') + ",\n" + std::string(70, 'f') + "\"" + std::string(64, 'g');
    // An escaped column delimiter in an unenclosed column is content too.
    const std::string escaped = std::string(64, 'h') + "\\," + std::string(64, 'i');
    const std::string escaped_value = std::string(64, 'h') + "," + std::string(64, 'i');
    const std::string data = plain + ",\"" + enclosed + "\"," + escaped + "\n" + "1,2,3\n";

    // Whole input in one buffer, then small chunks so that columns straddle refills.
    for (size_t chunk : {SIZE_MAX, size_t{1}, size_t{7}, size_t{64}, size_t{65}}) {
        StringCSVReader reader(options, data, chunk, 32);
        std::vector<std::vector<std::string>> rows;
        auto st = reader.read_all_rows(&rows);
        ASSERT_TRUE(st.ok()) << st.to_string();
        ASSERT_EQ(2u, rows.size()) << chunk;
        ASSERT_EQ(3u, rows[0].size()) << chunk;
        EXPECT_EQ(plain, rows[0][0]) << chunk;
        EXPECT_EQ(enclosed_value, rows[0][1]) << chunk;
        EXPECT_EQ(escaped_value, rows[0][2]) << chunk;
        EXPECT_EQ((std::vector<std::string>{"1", "2", "3"}), rows[1]) << chunk;
    }
}

// The SIMD skip must never change what more_rows() produces, including for malformed input: an
// enclose character in the middle of a column, an unterminated enclosed column, an escape before
// an ordinary character, a delimiter that is also the enclose or escape character. Parse random
// input with config::enable_simd_csv on and off and compare everything a caller can see: the
// columns, where each row starts and ends in the buffer, the timeouts and the final status.
TEST_F(CSVReaderTest, test_more_rows_simd_csv_matches_bytewise) {
    struct ParsedColumn {
        size_t start_pos;
        size_t length;
        bool is_escaped_column;
        std::string bytes;
        bool operator==(const ParsedColumn&) const = default;
    };
    struct ParsedRow {
        size_t parsed_start;
        size_t parsed_end;
        std::vector<ParsedColumn> columns;
        bool operator==(const ParsedRow&) const = default;
    };
    struct Parsed {
        std::vector<ParsedRow> rows;
        // How many rows had been returned at each timed-out read.
        std::vector<size_t> timeouts_at_row;
        std::string final_status;
        bool operator==(const Parsed&) const = default;
    };
    class Reader : public StringCSVReader {
    public:
        using StringCSVReader::StringCSVReader;
        Parsed parse(size_t max_calls) {
            Parsed parsed;
            for (size_t calls = 0;; ++calls) {
                if (calls > max_calls) {
                    parsed.final_status = "no progress";
                    return parsed;
                }
                starrocks::CSVRow row;
                auto st = next_record(row);
                if (st.is_time_out()) {
                    parsed.timeouts_at_row.push_back(parsed.rows.size());
                    continue;
                }
                if (!st.ok()) {
                    parsed.final_status = st.code_as_string();
                    return parsed;
                }
                auto& parsed_row = parsed.rows.emplace_back();
                parsed_row.parsed_start = row.parsed_start;
                parsed_row.parsed_end = row.parsed_end;
                for (const auto& column : row.columns) {
                    const char* base = column.is_escaped_column ? escapeDataPtr() : buffBasePtr();
                    const size_t capacity = column.is_escaped_column ? _escape_data.size() : buff_capacity();
                    auto& parsed_column = parsed_row.columns.emplace_back();
                    parsed_column.start_pos = column.start_pos;
                    parsed_column.length = column.length;
                    parsed_column.is_escaped_column = column.is_escaped_column;
                    // Some malformed rows make the parser report a length that does not fit its
                    // storage; compare the numbers alone for those.
                    if (column.start_pos <= capacity && column.length <= capacity - column.start_pos) {
                        parsed_column.bytes.assign(base + column.start_pos, column.length);
                    }
                }
            }
        }
    };

    const std::string row_delimiters[] = {"\n", "\r\n", "||", "\\"};
    // Also a delimiter equal to the enclose or the escape character, and a space, which trim_space
    // treats specially.
    const std::string column_delimiters[] = {",", "|", "\t", "ab", "\"", "\\", " "};
    const char special[] = {',', '"', '\n', '\\', '\r', ' ', 'a', 'b', '|', '\t', '\0'};
    // For the inputs with bytes of 0x80 and above: delimiters of UTF-8 characters (a fullwidth
    // comma, an ideograph), single such bytes, and a row and a column delimiter that begin with
    // the same byte. The special bytes are the bytes of these delimiters, so that the input has
    // their first bytes without the rest too.
    const std::string high_row_delimiters[] = {"\n", "\r\n", "\xff", "\xe4\xb8\x80"};
    const std::string high_column_delimiters[] = {",", "\xef\xbc\x8c", "\xe4", "\x80\x81", "\xe4\xb8\xad"};
    const char high_special[] = {',',    '"',    '\n',   '\\',   '\r',   ' ',    '\xef', '\xbc',
                                 '\x8c', '\xe4', '\xb8', '\x80', '\x81', '\xad', '\xff', '\0'};
    std::mt19937_64 rng(20261119);
    size_t total_rows = 0;
    size_t total_timeouts = 0;
    size_t limited_runs = 0;
    // Rows after the first one of an input whose row delimiter has several bytes, and columns
    // after the first one of a row whose column delimiter has several bytes: each of them takes a
    // delimiter that was found.
    size_t multibyte_rows = 0;
    size_t multibyte_columns = 0;
    // Whole plain 64-byte blocks skipped while reading the long inputs.
    size_t long_plain_blocks = 0;
    bool count_plain_blocks = false;
    auto* sync_point = starrocks::SyncPoint::GetInstance();
    sync_point->SetCallBack("CSVReader::_plain_run_length_slow:plain_block",
                            [&](void*) { long_plain_blocks += count_plain_blocks; });
    sync_point->EnableProcessing();
    starrocks::DeferOp clear_sync_points([&] {
        sync_point->ClearCallBack("CSVReader::_plain_run_length_slow:plain_block");
        sync_point->DisableProcessing();
    });
    for (int iter = 0; iter < 6000; ++iter) {
        // The last 2000 inputs have bytes of 0x80 and above, and every fourth of them is long
        // with few special bytes, so that columns span many 64-byte blocks.
        const bool high_bytes = iter >= 4000;
        const bool long_columns = high_bytes && iter % 4 == 0;
        starrocks::CSVParseOptions options;
        if (high_bytes) {
            options.row_delimiter = high_row_delimiters[rng() % std::size(high_row_delimiters)];
            options.column_delimiter = high_column_delimiters[rng() % std::size(high_column_delimiters)];
        } else {
            options.row_delimiter = row_delimiters[rng() % std::size(row_delimiters)];
            options.column_delimiter = column_delimiters[rng() % std::size(column_delimiters)];
        }
        options.trim_space = rng() % 3 == 0;
        const int enclose_escape = rng() % 3;
        options.enclose = enclose_escape != 1 ? '"' : 0;
        options.escape = enclose_escape != 0 ? '\\' : 0;

        // From input made of special bytes only to long runs of plain bytes.
        const size_t special_one_in = 1 + rng() % (long_columns ? 400 : 24);
        std::string data(rng() % (long_columns ? 3000 : 600), 'x');
        if (high_bytes) {
            for (size_t i = 0; i < data.size(); ++i) {
                if (rng() % special_one_in != 0) {
                    data[i] = rng() % 3 == 0 ? static_cast<char>(0x80 + rng() % 128)
                                             : static_cast<char>('d' + rng() % 20);
                } else if (rng() % 3 != 0) {
                    data[i] = high_special[rng() % sizeof(high_special)];
                } else {
                    // A whole delimiter: one of three bytes rarely comes up by chance.
                    const std::string& delimiter = rng() % 2 == 0 ? options.column_delimiter : options.row_delimiter;
                    data.replace(i, std::min(delimiter.size(), data.size() - i), delimiter, 0, data.size() - i);
                    i += std::min(delimiter.size(), data.size() - i) - 1;
                }
            }
        } else {
            for (auto& ch : data) {
                ch = rng() % special_one_in == 0 ? special[rng() % sizeof(special)]
                                                 : static_cast<char>('d' + rng() % 20);
            }
        }
        const size_t max_chunk = 1 + rng() % 200;
        const size_t buffer_size = 16 + rng() % 300;
        // A timed-out read makes more_rows() return in the middle of a row and parse it again.
        const bool timeouts = rng() % 4 == 0;
        // more_rows() stops once it has parsed more than this many bytes; 0 is no limit.
        const size_t limit = rng() % 4 == 0 ? 1 + rng() % (data.size() + 1) : 0;
        const size_t max_calls = 8 * (data.size() + 1) + 16;

        Parsed parsed[2];
        count_plain_blocks = long_columns;
        for (bool simd : {false, true}) {
            auto reader = make_reader<Reader>(simd, options, data, max_chunk, buffer_size);
            if (timeouts) {
                reader->time_out_before_each_chunk();
            }
            reader->set_limit(limit);
            parsed[simd] = reader->parse(max_calls);
        }
        ASSERT_TRUE(parsed[0] == parsed[1]) << "iteration " << iter;
        ASSERT_NE("no progress", parsed[0].final_status) << "iteration " << iter;
        total_rows += parsed[0].rows.size();
        total_timeouts += parsed[0].timeouts_at_row.size();
        limited_runs += limit > 0;
        if (high_bytes && options.row_delimiter.size() > 1 && !parsed[0].rows.empty()) {
            multibyte_rows += parsed[0].rows.size() - 1;
        }
        if (high_bytes && options.column_delimiter.size() > 1) {
            for (const auto& row : parsed[0].rows) {
                multibyte_columns += row.columns.size() - 1;
            }
        }
    }
    // The inputs must actually have produced rows, timeouts and limited runs for the comparison
    // to mean anything.
    EXPECT_GT(total_rows, 4000u);
    EXPECT_GT(total_timeouts, 1000u);
    EXPECT_GT(limited_runs, 500u);
    // And the delimiters of several bytes must have been found, and the long inputs must have had
    // whole plain blocks to skip.
    EXPECT_GT(multibyte_rows, 1000u);
    EXPECT_GT(multibyte_columns, 1000u);
    EXPECT_GT(long_plain_blocks, 1000u);
}

namespace {

class ChunkedV1CSVReader : public starrocks::CSVReader {
public:
    ChunkedV1CSVReader(const starrocks::CSVParseOptions& parse_options, std::string data, size_t max_chunk,
                       size_t buffer_size = 128 * 1024)
            : CSVReader(parse_options, buffer_size), _data(std::move(data)), _max_chunk(max_chunk) {}

    const std::vector<size_t>& find_positions() const { return _find_positions; }

protected:
    starrocks::Status _fill_buffer() override {
        DCHECK(_buff.free_space() > 0);
        size_t free_space = _buff.free_space();
        size_t remaining = _data.size() - _pos;
        size_t to_copy = std::min({free_space, remaining, _max_chunk});
        if (to_copy > 0) {
            memcpy(_buff.limit(), _data.data() + _pos, to_copy);
            _buff.add_limit(to_copy);
            _pos += to_copy;
            return starrocks::Status::OK();
        }
        auto n = _buff.available();
        if (n < _row_delimiter_length ||
            _buff.find(_parse_options.row_delimiter, n - _row_delimiter_length) == nullptr) {
            if (_buff.free_space() < _row_delimiter_length) {
                return starrocks::Status::InternalError("row delimiter does not fit");
            }
            for (char ch : _parse_options.row_delimiter) {
                _buff.append(ch);
            }
        }
        if (n == 0) {
            _buff.skip(_row_delimiter_length);
            return starrocks::Status::EndOfFile("chunked-v1-reader");
        }
        return starrocks::Status::OK();
    }

    char* _find_line_delimiter(starrocks::CSVBuffer& buffer, size_t pos) override {
        _find_positions.push_back(pos);
        return _find_row_delimiter(buffer, pos);
    }

private:
    std::string _data;
    size_t _pos = 0;
    size_t _max_chunk;
    std::vector<size_t> _find_positions;
};

} // namespace

TEST_F(CSVReaderTest, SplitRecordPrettyJsonMultiByte) {
    starrocks::CSVParseOptions options("|^delim+|", "|^col+|");
    MockCSVReader reader(options);

    const std::string json1 = "{\n  \"id\": 1,\n  \"decoy\": \"|^col+x|^c|\"\n}";
    const std::string json2 = "{\n  \"nested\": {\n    \"note\": \"|^delim+partial\"\n  }\n}";
    const std::string line = "42|^col+|" + json1 + "|^col+|event_ok|^col+|" + json2 + "|^col+|99.95";

    starrocks::CSVReader::Fields fields;
    reader.split_record(starrocks::Slice(line), &fields);

    ASSERT_EQ(5u, fields.size());
    EXPECT_EQ("42", fields[0].to_string());
    EXPECT_EQ(json1, fields[1].to_string());
    EXPECT_EQ("event_ok", fields[2].to_string());
    EXPECT_EQ(json2, fields[3].to_string());
    EXPECT_EQ("99.95", fields[4].to_string());
}

TEST_F(CSVReaderTest, SplitRecordEmptyAndTrimSpaceMultiByte) {
    {
        starrocks::CSVParseOptions options("|^delim+|", "|^col+|", 0, false);
        MockCSVReader reader(options);

        starrocks::CSVReader::Fields fields;
        reader.split_record(starrocks::Slice(""), &fields);
        ASSERT_EQ(1u, fields.size());
        EXPECT_EQ("", fields[0].to_string());

        fields.clear();
        const std::string s = "|^col+||^col+|mid|^col+|";
        reader.split_record(starrocks::Slice(s), &fields);
        ASSERT_EQ(4u, fields.size());
        EXPECT_EQ("", fields[0].to_string());
        EXPECT_EQ("", fields[1].to_string());
        EXPECT_EQ("mid", fields[2].to_string());
        EXPECT_EQ("", fields[3].to_string());
    }
    {
        starrocks::CSVParseOptions options("|^delim+|", "|^col+|", 0, true);
        MockCSVReader reader(options);

        starrocks::CSVReader::Fields fields;
        const std::string s = "  |^col+|  hello\nworld  |^col+|   |^col+| tail ";
        reader.split_record(starrocks::Slice(s), &fields);
        ASSERT_EQ(4u, fields.size());
        EXPECT_EQ("", fields[0].to_string());
        EXPECT_EQ("hello\nworld", fields[1].to_string());
        EXPECT_EQ("", fields[2].to_string());
        EXPECT_EQ("tail", fields[3].to_string());
    }
}

TEST_F(CSVReaderTest, SplitRecordVariousMultiByteLengths) {
    const std::vector<std::string> delims = {
            "::", "|||", "|^col+|", "|^delim+|", "0123456789ABCDEF!", "0123456789abcdef0123456789abcdefX",
    };
    for (const auto& delim : delims) {
        SCOPED_TRACE("delim_len=" + std::to_string(delim.size()));
        starrocks::CSVParseOptions options("\n", delim);
        MockCSVReader reader(options);

        const std::string f0(40, 'a');
        const std::string f1(17, 'b');
        const std::string f2;
        const std::string f3(75, 'c');
        const std::string line = f0 + delim + f1 + delim + f2 + delim + f3;

        starrocks::CSVReader::Fields fields;
        reader.split_record(starrocks::Slice(line), &fields);
        ASSERT_EQ(4u, fields.size());
        EXPECT_EQ(f0, fields[0].to_string());
        EXPECT_EQ(f1, fields[1].to_string());
        EXPECT_EQ(f2, fields[2].to_string());
        EXPECT_EQ(f3, fields[3].to_string());
    }
}

TEST_F(CSVReaderTest, NextRecordChunkedRefillEveryOffset) {
    // Includes 9B custom, 3B repeated, 2B CRLF, 2B repeated, and 3B/4B high-bit UTF-8 delimiters.
    for (const std::string row_delim : {"|^delim+|", "$$$", "\r\n", "||", "\xE2\x80\xA8", "\xC2\xA7\xC2\xA7"}) {
        const std::string col_delim = "|^col+|";
        const std::string r1 = std::string(48, 'A') + col_delim + "{\n  \"k\": \"v1\"\n}";
        const std::string r2 = std::string(64, 'B') + col_delim + "{\n  \"k\": \"v2\"\n}";
        const std::string data = r1 + row_delim + r2 + row_delim;

        // Place the first chunk boundary at every interior byte offset of row_delim
        for (size_t cut = 1; cut < row_delim.size(); ++cut) {
            const size_t chunk_size = r1.size() + cut;
            SCOPED_TRACE("row_delim=" + row_delim + " cut=" + std::to_string(cut));
            starrocks::CSVParseOptions options(row_delim, col_delim);
            ChunkedV1CSVReader reader(options, data, chunk_size);

            starrocks::CSVReader::Record rec;
            ASSERT_TRUE(reader.next_record(&rec).ok());
            EXPECT_EQ(r1, rec.to_string());

            ASSERT_TRUE(reader.next_record(&rec).ok());
            EXPECT_EQ(r2, rec.to_string());

            EXPECT_TRUE(reader.next_record(&rec).is_end_of_file());

            // On the refill after reading chunk_size bytes (where chunk_size >= row_delim.size()),
            // next_record must back up to chunk_size - (row_delim.size() - 1), NOT reset to 0.
            const size_t expected_backup_pos = chunk_size - (row_delim.size() - 1);
            bool saw_backup_pos = false;
            for (size_t p : reader.find_positions()) {
                if (p == expected_backup_pos) {
                    saw_backup_pos = true;
                }
            }
            EXPECT_TRUE(saw_backup_pos) << "expected backup pos " << expected_backup_pos;
        }
    }
}

TEST_F(CSVReaderTest, NextRecordLargeRecordBufferExpansion) {
    const std::string row_delim = "|^delim+|";
    const std::string col_delim = "|^col+|";
    // Larger than kMinBufferSize (128 KB in BE_TEST) to force _expand_buffer() across refills.
    const std::string big_json = "{\n  \"blob\": \"" + std::string(160 * 1024, 'J') + "\"\n}";
    const std::string r1 = "1" + col_delim + big_json;
    const std::string r2 = "2" + col_delim + "{\"small\":true}";
    const std::string data = r1 + row_delim + r2 + row_delim;

    starrocks::CSVParseOptions options(row_delim, col_delim);
    ChunkedV1CSVReader reader(options, data, 32 * 1024, 128 * 1024);

    starrocks::CSVReader::Record rec;
    ASSERT_TRUE(reader.next_record(&rec).ok());
    EXPECT_EQ(r1, rec.to_string());

    starrocks::CSVReader::Fields fields;
    reader.split_record(rec, &fields);
    ASSERT_EQ(2u, fields.size());
    EXPECT_EQ("1", fields[0].to_string());
    EXPECT_EQ(big_json, fields[1].to_string());

    ASSERT_TRUE(reader.next_record(&rec).ok());
    EXPECT_EQ(r2, rec.to_string());
    EXPECT_TRUE(reader.next_record(&rec).is_end_of_file());
}

TEST_F(CSVReaderTest, NextRecordSingleByteRowDelimiterFastPath) {
    const std::string data = "a,b,c\nd,e,f\ng,h,i";
    starrocks::CSVParseOptions options("\n", ",");
    ChunkedV1CSVReader reader(options, data, 5);

    std::vector<std::string> rows;
    starrocks::CSVReader::Record rec;
    while (true) {
        auto st = reader.next_record(&rec);
        if (st.is_end_of_file()) {
            break;
        }
        ASSERT_TRUE(st.ok()) << st.to_string();
        rows.push_back(rec.to_string());
    }
    EXPECT_EQ((std::vector<std::string>{"a,b,c", "d,e,f", "g,h,i"}), rows);
}

} // namespace starrocks::csv
