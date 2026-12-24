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

#pragma once

#include <queue>
#include <unordered_set>

#include "base/simd/multi_byte_search.h"
#include "formats/csv/converter.h"
#include "gutil/port.h"

namespace starrocks {
class CSVBuffer {
public:
    // Does NOT take the ownership of |buff|.
    CSVBuffer(char* buff, size_t cap) : _begin(buff), _end(buff + cap) {}

    void append(char c) {
        *(_begin + _limit_offset) = c;
        _limit_offset++;
    }

    // Returns the number of bytes between the current position and the limit.
    size_t available() const { return _limit_offset - _position_offset; }

    // Returns the number of elements between the the limit and the end.
    size_t free_space() const { return _end - _begin - _limit_offset; }

    // Returns this buffer's capacity.
    size_t capacity() const { return _end - _begin; }

    size_t have_read() const { return _position_offset; }

    char* position() { return _begin + _position_offset; }

    // Returns this buffer's read position offset.
    size_t position_offset() { return _position_offset; }

    void set_position_offset(size_t position_offset) { _position_offset = position_offset; }

    // Returns this buffer's write position.
    char* limit() { return _begin + _limit_offset; }

    // Returns this buffer's write position offset.
    size_t limit_offset() { return _limit_offset; }

    void set_limit_offset(size_t limit_offset) { _limit_offset = limit_offset; }

    void add_limit(size_t n) { _limit_offset += n; }

    // Finds the first character equal to the given character |c|. Search begins at |pos|.
    // Return: address of the first character of the found character or NULL if no such
    // character is found.
    char* find(char c, size_t pos = 0) { return (char*)memchr(position() + pos, c, available() - pos); }

    char* find(const std::string& str, size_t pos = 0) {
        return (char*)memmem(position() + pos, available() - pos, str.c_str(), str.size());
    }

    void skip(size_t n) { _position_offset += n; }

    char get_char(size_t p) { return _begin[p]; }

    char* base_ptr() { return _begin; }

    // Compacts this buffer.
    // The bytes between the buffer's current position and its limit, if any,
    // are copied to the beginning of the buffer.
    void compact() {
        memmove(_begin, _begin + _position_offset, available());
        _limit_offset -= _position_offset;
        _position_offset = 0;
    }

private:
    char* _begin;
    size_t _position_offset{0};
    size_t _limit_offset{0};
    char* _end;
};

enum ParseState {
    START = 0,
    ORDINARY = 1,
    COLUMN_DELIMITER = 2,
    NEWROW = 3,
    ESCAPE = 4,
    ENCLOSE = 5,
    ENCLOSE_ESCAPE = 6
};

struct CSVColumn {
    size_t start_pos;
    size_t length;
    bool is_escaped_column;
    CSVColumn(size_t pos, size_t len, bool isEscape) : start_pos(pos), length(len), is_escaped_column(isEscape) {}
};

struct CSVRow {
    std::vector<CSVColumn> columns;
    size_t parsed_start;
    size_t parsed_end;

    std::string debug_string(const char* buffBasePtr, const char* escapeDataPtr) {
        std::stringstream ss;
        for (int i = 0; i < columns.size(); i++) {
            auto& column = columns[i];
            const char* basePtr = column.is_escaped_column ? escapeDataPtr : buffBasePtr;
            if (i != columns.size() - 1) {
                ss << std::string(basePtr + column.start_pos, column.length) << "|";
            } else {
                ss << std::string(basePtr + column.start_pos, column.length) << std::endl;
            }
        }
        return ss.str();
    }
};

struct CSVParseOptions {
    std::string row_delimiter;
    std::string column_delimiter;
    int64_t skip_header;
    bool trim_space;
    char escape;
    char enclose;
    CSVParseOptions(const std::string& row_delimiter_, const std::string& column_delimiter_, int64_t skip_header_ = 0,
                    bool trim_space_ = false, char escape_ = 0, char enclose_ = 0) {
        row_delimiter = row_delimiter_;
        column_delimiter = column_delimiter_;
        skip_header = skip_header_;
        trim_space = trim_space_;
        escape = escape_;
        enclose = enclose_;
    }
    CSVParseOptions() {
        row_delimiter = '\n';
        column_delimiter = ',';
        skip_header = false;
        trim_space = false;
        escape = 0;
        enclose = 0;
    }
};

class CSVReader {
#ifndef BE_TEST
    constexpr static size_t kMinBufferSize = 8 * 1024 * 1024L;
    constexpr static size_t kMaxBufferSize = 512 * 1024 * 1024L;
#else
    constexpr static size_t kMinBufferSize = 128 * 1024L;
    constexpr static size_t kMaxBufferSize = 512 * 1024L;
#endif

public:
    using Record = Slice;
    using Field = Slice;
    using Fields = std::vector<Field>;

    CSVReader(const CSVParseOptions& parse_options, const size_t bufferSize = kMinBufferSize);

    virtual ~CSVReader() = default;

    Status next_record(Record* record);

    Status next_record(CSVRow& row);

    Status more_rows();

    void set_limit(size_t limit) { _limit = limit; }

    // Whether this reader takes the SIMD paths. See _simd_csv_enabled.
    bool simd_csv_enabled() const { return _simd_csv_enabled; }

    void split_record(const Record& record, Fields* fields) const;

    bool is_row_delimiter(bool expandBuffer);

    bool is_column_delimiter(bool expandBuffer);

    Status readMore(bool expandBuffer);

    Status buffInit();

    char* buffBasePtr();

    char* escapeDataPtr();

    // For benchmark, we need to separate io from parsing.
    Status init_buff() { return _fill_buffer(); }

    size_t buff_capacity() const;

protected:
    CSVParseOptions _parse_options;
    size_t _row_delimiter_length;
    size_t _column_delimiter_length;
    SIMD::MultiByteSearcher _row_delimiter_searcher;
    SIMD::MultiByteSearcher _column_delimiter_searcher;
    raw::RawVector<char> _storage;
    CSVBuffer _buff;
    raw::RawVector<char> _escape_data;
    virtual Status _fill_buffer() { return Status::InternalError("unsupported csv reader!"); }
    virtual char* _find_line_delimiter(CSVBuffer& buffer, size_t pos) = 0;

    // Fast row-delimiter lookup using memchr for 1-byte delimiters and the precomputed
    // SIMD MultiByteSearcher for multi-byte delimiters.
    char* _find_row_delimiter(CSVBuffer& buffer, size_t pos) const {
        if (LIKELY(_row_delimiter_length == 1)) {
            return buffer.find(_parse_options.row_delimiter[0], pos);
        }
        const char* match = _row_delimiter_searcher.find(buffer.position() + pos, buffer.available() - pos);
        return const_cast<char*>(match);
    }
    std::queue<CSVRow> _csv_buff;
    std::unordered_set<size_t> _escape_pos;
    std::vector<CSVColumn> _columns;

private:
    // more_rows() with (kSimd) or without the SIMD skips compiled in. Each copy starts on a cache
    // line: where the loops of the state machine fall within a cache line then depends on this
    // function alone, not on how much code the linker happens to put before it. Without this the
    // same instructions ran up to 1.6% slower or faster from one build to the next.
    template <bool kSimd>
    CACHELINE_ALIGNED Status _more_rows();

    Status _expand_buffer();
    Status _expand_buffer_loosely();

    // Returns a number of bytes, starting at the current read position, that more_rows() can skip
    // without looking at them one by one: none of them can trigger a state transition. Inside an
    // enclosed column only the enclose and escape characters can; elsewhere the first byte of the
    // row and column delimiters can too. The result is a lower bound of the run of such bytes, not
    // always all of it: 0 is always a correct answer, the caller then takes the bytes one at a
    // time. Never looks past the buffer limit and never reads more data.
    size_t _plain_run_length(bool in_enclose) {
        const size_t pos = _buff.position_offset();
        const size_t limit = _buff.limit_offset();
        // In short columns the next byte, or the one after it, is special already. A few compares
        // settle that for less than a look at the window costs.
        const auto is_special = [&](char c) {
            return c == _parse_options.enclose || c == _parse_options.escape ||
                   (!in_enclose && (c == _parse_options.column_delimiter[0] || c == _parse_options.row_delimiter[0]));
        };
        if (pos < limit && is_special(_buff.get_char(pos))) {
            return 0;
        }
        if (pos + 1 < limit && is_special(_buff.get_char(pos + 1))) {
            return 1;
        }
        // The next special byte is usually within the window already computed.
        const bool scalar_mode = pos < _scalar_until;
        if (pos >= _special_win_begin && pos < _special_win_end) {
            const uint64_t special = (in_enclose ? _special_quote_mask : (_special_quote_mask | _special_delim_mask)) >>
                                     (pos - _special_win_begin);
            if (special != 0) {
                return __builtin_ctzll(special);
            }
            if (scalar_mode) {
                // The rest of the window is plain; stop there instead of computing the next one.
                return _special_win_end - pos;
            }
        }
        // Where special bytes are dense, computing a window for every 64 bytes costs more than
        // the skips save. The two bytes just looked at are plain: skip those and leave the rest
        // to the next call. When the next call is three bytes on (the two skipped here and one
        // the caller took as an ordinary byte) and ends up here again, the run of plain bytes is
        // going on: after a few such calls in succession the column is long enough for windows
        // to pay off again.
        if (scalar_mode && pos + 1 < limit) {
            _scalar_chain = pos == _scalar_chain_pos ? _scalar_chain + 1 : 1;
            _scalar_chain_pos = pos + 3;
            if (_scalar_chain < kScalarChainLimit) {
                return 2;
            }
            _scalar_until = 0;
        }
        return _plain_run_length_slow(in_enclose);
    }
    // The general case of _plain_run_length(): computes windows until one has a special byte.
    // Kept out of line: inlined into more_rows() at each place that skips, it would bloat the
    // state machine.
    ATTRIBUTE_NOINLINE size_t _plain_run_length_slow(bool in_enclose);
    // The window reset and buffInit() for the copy of more_rows() with SIMD.
    ATTRIBUTE_NOINLINE Status _buff_init_simd();

    // Also forgets what was derived from the window: _scalar_until and the chain of calls.
    void _invalidate_special_window() {
        _special_win_begin = _special_win_end = _scalar_until = 0;
        _scalar_chain = 0;
    }

    size_t _parsed_bytes = 0;
    size_t _limit = 0;
    // Set by the first read of a more_rows() call that times out (a stream load pipe that has no data yet).
    Status _read_timeout;

    // config::enable_simd_csv as it was when this reader was created. When false, more_rows() looks
    // at one byte at a time and split_record() finds one delimiter at a time with memchr. The
    // parsed rows are the same either way. split_record() with a column delimiter of several
    // characters does not depend on it, and with long fields it uses memchr whatever the value,
    // see kLongFieldBytes.
    const bool _simd_csv_enabled;
    // How many fields split_record() found in the record before this one, 0 before the first.
    // Only a hint for which way to split the next record; the fields found do not depend on it.
    mutable size_t _last_record_fields = 0;
    // split_record() takes a record for one of long fields, and splits it with memchr, when it
    // has at least this many bytes for each field the previous record had. Far below the length
    // at which memchr becomes the faster way, about 1000 bytes: nothing is lost by using memchr
    // for a record, that is what split_record() did before it had another way.
    static constexpr size_t kLongFieldBytes = 256;
    // Used by more_rows() only. Positions of the bytes that may trigger a state transition within
    // _buff[_special_win_begin, _special_win_end), one bit per byte; begin == end means no window.
    // The masks are valid only while those bytes stay where they are and the parse options do not
    // change. more_rows() drops the window on entry (_buff_init_simd), where it compacts the buffer, and
    // again on every refill (readMore). Code that runs between two more_rows() calls may move the
    // bytes or the read position (next_record(Record*), a subclass resetting the buffer) without
    // dropping the window: the drop on entry is what makes that safe, so it must stay.
    size_t _special_win_begin = 0;
    size_t _special_win_end = 0;
    uint64_t _special_quote_mask = 0; // enclose or escape character
    uint64_t _special_delim_mask = 0; // first byte of the row or column delimiter
    // Set when a window turns out dense with special bytes, as it is where columns of different
    // small widths are mixed: below this buffer offset _plain_run_length() answers from the two
    // bytes it looks at instead of asking for another window. Past it the next window measures
    // the density again; a long column ends it earlier, see _scalar_chain.
    size_t _scalar_until = 0;
    // How many consecutive calls got as far as answering 2 under _scalar_until, and the position
    // the next call must have to count as consecutive.
    size_t _scalar_chain_pos = 0;
    uint32_t _scalar_chain = 0;
    // A full window with at least this many special bytes counts as dense. Inside enclosed
    // columns only the enclose and escape characters are counted, and enclose characters come two
    // per column, so the same number of them means longer runs between them.
    static constexpr int kDenseWindowSpecials = 16;
    static constexpr int kDenseWindowQuotes = 22;
    // How far past a dense window _scalar_until is put.
    static constexpr size_t kScalarSpan = 256;
    // The consecutive call, counted by _scalar_chain, that goes back to windows instead of
    // answering 2.
    static constexpr uint32_t kScalarChainLimit = 3;
};

} // namespace starrocks
