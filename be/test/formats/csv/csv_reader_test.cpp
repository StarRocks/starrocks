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

#include "formats/csv/csv_delimiter_searcher.h"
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

TEST(CSVDelimiterSearcherTest, EmptyAndSingleByte) {
    const std::string hay = "hello,world";
    {
        starrocks::CSVDelimiterSearcher empty_searcher("");
        EXPECT_EQ(0u, empty_searcher.size());
        EXPECT_EQ(hay.data(), empty_searcher.find(hay.data(), hay.size()));
        EXPECT_EQ(hay.data(), empty_searcher.find(hay.data(), 0));
    }
    {
        starrocks::CSVDelimiterSearcher single_searcher(",");
        EXPECT_EQ(1u, single_searcher.size());
        EXPECT_EQ(hay.data() + 5, single_searcher.find(hay.data(), hay.size()));
        EXPECT_EQ(nullptr, single_searcher.find(hay.data(), 5));
        EXPECT_EQ(nullptr, single_searcher.find(hay.data(), 0));
    }
    {
        starrocks::CSVDelimiterSearcher longer("this_needle_is_longer_than_haystack");
        EXPECT_EQ(nullptr, longer.find(hay.data(), hay.size()));
        EXPECT_EQ(nullptr, longer.find(nullptr, 0));

        // Verify reset() reuse across different needle lengths (including default-constructed view)
        longer.reset(std::string_view{});
        EXPECT_EQ(0u, longer.size());
        EXPECT_EQ(nullptr, longer.find(nullptr, 0));
        longer.reset(",");
        EXPECT_EQ(1u, longer.size());
        EXPECT_EQ(hay.data() + 5, longer.find(hay.data(), hay.size()));
        longer.reset("world");
        EXPECT_EQ(5u, longer.size());
        EXPECT_EQ(hay.data() + 6, longer.find(hay.data(), hay.size()));
    }
}

TEST(CSVDelimiterSearcherTest, NeedleLengths2To64) {
    const std::vector<std::string> needles = {
            "::",
            "|||",
            "|^col+|",
            "|^delim+|",
            "0123456789ABCDEF!",
            "0123456789abcdef0123456789abcdefX",
            std::string(31, 'a') + "Z" + std::string(32, 'b'),
    };
    for (const auto& needle : needles) {
        SCOPED_TRACE("needle_len=" + std::to_string(needle.size()));
        starrocks::CSVDelimiterSearcher searcher(needle);
        EXPECT_EQ(needle.size(), searcher.size());

        // Short haystack (scalar tail only) and long haystack (exercises 32B/16B SIMD loops)
        for (size_t prefix_len : {0u, 1u, 7u, 15u, 16u, 31u, 32u, 63u, 64u, 137u}) {
            std::string hay(prefix_len, 'x');
            hay.append(needle);
            hay.append("trailing_payload_data_1234567890");
            const char* found = searcher.find(hay.data(), hay.size());
            ASSERT_NE(nullptr, found);
            EXPECT_EQ(prefix_len, static_cast<size_t>(found - hay.data()));

            // Verify no match when needle is absent
            std::string no_match(prefix_len + needle.size() + 33, 'q');
            EXPECT_EQ(nullptr, searcher.find(no_match.data(), no_match.size()));
        }
    }
}

TEST(CSVDelimiterSearcherTest, BoundaryAndAlignment) {
    const std::vector<std::string> needles = {"|^col+|", "|^delim+|", "::", "0123456789ABCDEF!"};
    for (const auto& needle : needles) {
        starrocks::CSVDelimiterSearcher searcher(needle);
        // Include offsets 0..64 (explicitly covering 15/16, 31/32, and 63/64 boundaries)
        // using exact-size heap allocations (no trailing NUL or spare capacity) so ASAN
        // catches any 1-byte over-read past haystack_len.
        for (size_t offset = 0; offset <= 64; ++offset) {
            const size_t total = offset + needle.size();
            auto exact_buf = std::make_unique<char[]>(total);
            std::memset(exact_buf.get(), 'a', offset);
            std::memcpy(exact_buf.get() + offset, needle.data(), needle.size());

            const char* found = searcher.find(exact_buf.get(), total);
            ASSERT_NE(nullptr, found) << "offset=" << offset << " needle=" << needle;
            EXPECT_EQ(offset, static_cast<size_t>(found - exact_buf.get()));

            // Exact-size allocation truncated by 1 byte must return nullptr and never over-read.
            if (total > 1) {
                auto trunc_buf = std::make_unique<char[]>(total - 1);
                std::memcpy(trunc_buf.get(), exact_buf.get(), total - 1);
                EXPECT_EQ(nullptr, searcher.find(trunc_buf.get(), total - 1))
                        << "offset=" << offset << " needle=" << needle;
            }
        }
    }
}

TEST(CSVDelimiterSearcherTest, SharedPrefixAndDecoys) {
    starrocks::CSVDelimiterSearcher col_searcher("|^col+|");
    starrocks::CSVDelimiterSearcher row_searcher("|^delim+|");

    const std::string payload =
            "{\n  \"decoy1\": \"|^c\",\n  \"decoy2\": \"|^col+\",\n  \"decoy3\": \"|^delim+\",\n"
            "  \"decoy4\": \"|x|^col+x|\"\n}|^col+|next_field|^delim+|after_row";

    const char* col_pos = col_searcher.find(payload.data(), payload.size());
    ASSERT_NE(nullptr, col_pos);
    EXPECT_EQ(payload.find("|^col+|"), static_cast<size_t>(col_pos - payload.data()));

    const char* row_pos = row_searcher.find(payload.data(), payload.size());
    ASSERT_NE(nullptr, row_pos);
    EXPECT_EQ(payload.find("|^delim+|"), static_cast<size_t>(row_pos - payload.data()));

    // Row searcher must not match col delimiter, and col searcher must not match row delimiter
    const std::string only_col = "abc|^col+|def|^col+|ghi";
    EXPECT_EQ(nullptr, row_searcher.find(only_col.data(), only_col.size()));
    const std::string only_row = "abc|^delim+|def|^delim+|ghi";
    EXPECT_EQ(nullptr, col_searcher.find(only_row.data(), only_row.size()));

    // 3-anchor decoys: match first ('|'), mid ('o' at +3 / 'l' at +4), AND last ('|'),
    // forcing _verify_candidate() rejection and bitmask continuation before the real match.
    for (size_t pad : {0u, 15u, 16u, 31u, 32u, 63u, 64u}) {
        std::string col_decoy_hay(pad, 'x');
        col_decoy_hay += "|XXoXX|_|^XoX+|_|XXoXX|__|^col+|tail";
        const char* c_hit = col_searcher.find(col_decoy_hay.data(), col_decoy_hay.size());
        ASSERT_NE(nullptr, c_hit) << "pad=" << pad;
        EXPECT_EQ(col_decoy_hay.find("|^col+|"), static_cast<size_t>(c_hit - col_decoy_hay.data()));

        std::string row_decoy_hay(pad, 'y');
        row_decoy_hay += "|XXXlXXX|_|^XXlXX+|_|XXXlXXX|__|^delim+|tail";
        const char* r_hit = row_searcher.find(row_decoy_hay.data(), row_decoy_hay.size());
        ASSERT_NE(nullptr, r_hit) << "pad=" << pad;
        EXPECT_EQ(row_decoy_hay.find("|^delim+|"), static_cast<size_t>(r_hit - row_decoy_hay.data()));
    }
}

TEST(CSVDelimiterSearcherTest, InteriorByteMismatchAllTiers) {
    // Exhaustively test every interior byte position across all _verify_candidate() tiers:
    //   n = len - 2 < 4  (_load_u16):        len in {4, 5}
    //   n = len - 2 < 8  (_load_u32):        len in {6, 7, 8, 9}
    //   n = len - 2 >= 8 (_load_u64 + tail): len in {10, 11, 16, 17, 18, 33, 64}
    const std::vector<size_t> lengths = {4, 5, 6, 7, 8, 9, 10, 11, 16, 17, 18, 33, 64};
    // Cover scalar-only exact buffer, scalar-with-offset, 16B SIMD, 32B SIMD (lane 0 and non-zero lane),
    // and SIMD-followed-by-scalar-tail positions.
    const std::vector<std::pair<size_t, size_t>> layouts = {
            {0u, 0u}, {5u, 0u}, {0u, 16u}, {0u, 40u}, {17u, 40u}, {33u, 0u},
    };

    for (size_t len : lengths) {
        std::string needle(len, 'a');
        needle[0] = '|';
        needle[len - 1] = '|';
        for (size_t k = 1; k + 1 < len; ++k) {
            needle[k] = static_cast<char>('a' + (k % 26));
        }

        // Because every interior byte differs from '|', reset() selects _mid_pos == len / 2.
        const size_t mid_pos = len / 2;
        starrocks::CSVDelimiterSearcher searcher(needle);

        for (size_t i = 1; i + 1 < len; ++i) {
            if (i == mid_pos) {
                continue;
            }
            std::string decoy = needle;
            decoy[i] = '~';

            for (const auto& [pad, suffix] : layouts) {
                const size_t total = pad + len + suffix;
                auto buf = std::make_unique<char[]>(total);
                std::memset(buf.get(), '_', total);
                std::memcpy(buf.get() + pad, decoy.data(), len);
                EXPECT_EQ(nullptr, searcher.find(buf.get(), total))
                        << "len=" << len << " flip_pos=" << i << " pad=" << pad << " suffix=" << suffix;
            }

            // Also verify that after rejecting the 3-anchor decoy, find() locates a trailing true match.
            for (size_t pad : {0u, 17u}) {
                std::string hay(pad, '_');
                hay.append(decoy);
                hay.push_back('_');
                const size_t expected = hay.size();
                hay.append(needle);
                hay.append(40, '_');
                const char* found = searcher.find(hay.data(), hay.size());
                ASSERT_NE(nullptr, found) << "len=" << len << " flip_pos=" << i << " pad=" << pad;
                EXPECT_EQ(expected, static_cast<size_t>(found - hay.data()))
                        << "len=" << len << " flip_pos=" << i << " pad=" << pad;
            }
        }
    }
}

TEST(CSVDelimiterSearcherTest, RepeatedAndOverlappingNeedles) {
    const std::vector<std::pair<std::string, std::string>> cases = {
            {"$$$", "a$b$$c$$$$d"},
            {"aaaa", "baabaaabaaaaac"},
            {"ababa", "ababcabababa"},
            {"|^|^|", "|^|x|^|^x|^|^|^|"},
    };
    for (const auto& [needle, hay] : cases) {
        starrocks::CSVDelimiterSearcher searcher(needle);
        const size_t expected = hay.find(needle);
        ASSERT_NE(std::string::npos, expected);
        // Test both short (scalar) and padded (SIMD) haystacks
        for (size_t pad : {0u, 17u, 64u}) {
            std::string padded(pad, 'z');
            padded.append(hay);
            const char* found = searcher.find(padded.data(), padded.size());
            ASSERT_NE(nullptr, found);
            EXPECT_EQ(pad + expected, static_cast<size_t>(found - padded.data()));
        }
    }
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
