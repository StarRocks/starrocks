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

#include <algorithm>
#include <unordered_set>

#include "base/simd/byte_match_mask.h"
#include "base/string/trim.h"
#include "base/testutil/sync_point.h"
#include "common/config_scan_io_fwd.h"
#include "runtime/current_thread.h"

namespace starrocks {

using Field = Slice;

CSVReader::CSVReader(const CSVParseOptions& parse_options, const size_t bufferSize)
        : _parse_options(parse_options),
          _storage(bufferSize),
          _buff(_storage.data(), _storage.size()),
          _simd_csv_enabled(config::enable_simd_csv) {
    _row_delimiter_length = parse_options.row_delimiter.size();
    _column_delimiter_length = parse_options.column_delimiter.size();
}

inline bool CSVReader::is_column_delimiter(bool expandBuffer) {
    if (LIKELY(_column_delimiter_length == 1)) {
        if (*(_buff.position()) == _parse_options.column_delimiter[0]) {
            _buff.skip(1);
            return true;
        }
    } else {
        int i = 0;
        const char* base_ptr = _buff.base_ptr();
        size_t p = _buff.position_offset();
        while (i < _column_delimiter_length && p < _buff.limit_offset() &&
               *(base_ptr + p) == _parse_options.column_delimiter[i]) {
            i++;
            p++;
            // Read more only while the delimiter is incomplete. A delimiter that ends the data has nothing after it,
            // and a read at the end of the data adds nothing, which would reject the match.
            if (UNLIKELY(i < _column_delimiter_length && _buff.limit_offset() - p < 1)) {
                Status s = readMore(expandBuffer);
                if (!s.ok()) {
                    return false;
                }
                if (_buff.limit_offset() - p < 1) {
                    return false;
                }
                // readMore() may have expanded (reallocated) the buffer via _storage.resize(),
                // freeing the storage base_ptr was taken from. Refresh it before the next read.
                base_ptr = _buff.base_ptr();
            }
        }
        if (i == _column_delimiter_length) {
            _buff.skip(_column_delimiter_length);
            return true;
        }
    }
    return false;
}

inline bool CSVReader::is_row_delimiter(bool expandBuffer) {
    if (LIKELY(_row_delimiter_length == 1)) {
        if (*(_buff.position()) == _parse_options.row_delimiter[0]) {
            _buff.skip(1);
            return true;
        }
    } else {
        int i = 0;
        const char* base_ptr = _buff.base_ptr();
        size_t p = _buff.position_offset();
        while (i < _row_delimiter_length && p < _buff.limit_offset() &&
               *(base_ptr + p) == _parse_options.row_delimiter[i]) {
            i++;
            p++;
            // Read more only while the delimiter is incomplete (see is_column_delimiter()).
            if (UNLIKELY(i < _row_delimiter_length && _buff.limit_offset() - p < 1)) {
                Status s = readMore(expandBuffer);
                if (!s.ok()) {
                    return false;
                }
                if (_buff.limit_offset() - p < 1) {
                    return false;
                }
                // readMore() may have expanded (reallocated) the buffer via _storage.resize(),
                // freeing the storage base_ptr was taken from. Refresh it before the next read.
                base_ptr = _buff.base_ptr();
            }
        }
        if (i == _row_delimiter_length) {
            _buff.skip(_row_delimiter_length);
            return true;
        }
    }
    return false;
}

char* CSVReader::buffBasePtr() {
    return _buff.base_ptr();
}

char* CSVReader::escapeDataPtr() {
    return _escape_data.data();
}

Status CSVReader::buffInit() {
#ifndef CSVBENCHMARK
    _buff.compact();
    if (_buff.free_space() > 0) {
        return _fill_buffer();
    }
#endif
    return Status::OK();
}

Status CSVReader::_buff_init_simd() {
    // buffInit() compacts the buffer, which moves the bytes the window describes.
    _invalidate_special_window();
    return buffInit();
}

Status CSVReader::readMore(bool expandBuffer) {
    // A window never reaches past the limit it was computed at, and a refill here keeps the bytes
    // before that limit at their offsets, so the window would stay correct. It is dropped anyway,
    // so that nothing depends on every _fill_buffer() override keeping the bytes in place.
    _invalidate_special_window();
    // Once a read of this more_rows() call has timed out, the row being parsed cannot be completed in this call.
    // Every later read fails at once too, also one inside is_row_delimiter() or is_column_delimiter(), which only
    // returns false: the parser then reaches NEWROW without taking bytes of a delimiter for data, and parses the
    // row again on the next call.
    if (UNLIKELY(!_read_timeout.ok())) {
        return _read_timeout;
    }
    Status st;
    if (_buff.free_space() > 0) {
        st = _fill_buffer();
    } else if (expandBuffer) {
        RETURN_IF_ERROR(_expand_buffer_loosely());
        st = _fill_buffer();
    } else {
        return Status::OK();
    }
    if (UNLIKELY(st.is_time_out())) {
        _read_timeout = st;
    }
    return st;
}

size_t CSVReader::_plain_run_length_slow(bool in_enclose) {
    TEST_SYNC_POINT_CALLBACK("CSVReader::_plain_run_length_slow", nullptr);
    const size_t pos = _buff.position_offset();
    const size_t limit = _buff.limit_offset();
    DCHECK_LE(pos, limit);
    size_t p = pos;
    while (p < limit) {
        if (p < _special_win_begin || p >= _special_win_end) {
            const size_t len = std::min(limit - p, SIMD::kByteMatchMaskWidth);
            const char* data = _buff.base_ptr() + p;
            // In a long column most blocks have no special byte at all, and testing for that is
            // cheaper than building the two masks. Where the columns are short nearly every block
            // has one and the test would only add to the cost, so it is made only right after a
            // block that had none.
            const bool after_plain_block = _special_win_end == p && _special_win_begin != _special_win_end &&
                                           (_special_quote_mask | _special_delim_mask) == 0;
            if (after_plain_block && len == SIMD::kByteMatchMaskWidth &&
                !SIMD::byte_eq_any4_in_block(data, _parse_options.enclose, _parse_options.escape,
                                             _parse_options.row_delimiter[0], _parse_options.column_delimiter[0])) {
                TEST_SYNC_POINT_CALLBACK("CSVReader::_plain_run_length_slow:plain_block", nullptr);
                _special_quote_mask = 0;
                _special_delim_mask = 0;
            } else {
                SIMD::byte_eq_any2_mask_pair(data, len, _parse_options.enclose, _parse_options.escape,
                                             _parse_options.row_delimiter[0], _parse_options.column_delimiter[0],
                                             &_special_quote_mask, &_special_delim_mask);
            }
            _special_win_begin = p;
            _special_win_end = p + len;
        }
        uint64_t special = in_enclose ? _special_quote_mask : (_special_quote_mask | _special_delim_mask);
        if (_special_win_begin == p && _special_win_end - p == SIMD::kByteMatchMaskWidth &&
            __builtin_popcountll(special) >= (in_enclose ? kDenseWindowQuotes : kDenseWindowSpecials)) {
            TEST_SYNC_POINT_CALLBACK("CSVReader::_plain_run_length_slow:dense", nullptr);
            _scalar_until = _special_win_end + kScalarSpan;
        }
        special >>= (p - _special_win_begin);
        if (special != 0) {
            return p + __builtin_ctzll(special) - pos;
        }
        p = _special_win_end;
    }
    return limit - pos;
}

#define DOUBLE_CHECK_AVAILABLE()                \
    if (_buff.available() < 1 && !notGetLine) { \
        curState = NEWROW;                      \
        reachBuffEnd = true;                    \
        goto newrow_label;                      \
    }

#define READ_MORE()                        \
    if (UNLIKELY(_buff.available() < 1)) { \
        status = readMore(notGetLine);     \
        if (!status.ok()) {                \
            curState = NEWROW;             \
            goto newrow_label;             \
        }                                  \
        DOUBLE_CHECK_AVAILABLE()           \
    }

#define READ_MORE_ENCLOSE()                \
    if (UNLIKELY(_buff.available() < 1)) { \
        status = readMore(notGetLine);     \
        if (!status.ok()) {                \
            is_enclose_column = true;      \
            curState = NEWROW;             \
            goto newrow_label;             \
        }                                  \
        DOUBLE_CHECK_AVAILABLE()           \
    }

// What follows an ordinary byte outside enclosed columns when the SIMD paths are on. Short columns
// often end right there: a row or column delimiter of one character is taken on the spot, exactly
// as the checks at the top of the ORDINARY case would take it on the next iteration, which saves
// that iteration. Delimiters of several characters are left to those checks, which may have to
// read more data. Otherwise the plain bytes that _plain_run_length() vouches for are skipped:
// each of them would take the "ordinary byte" branch of the ORDINARY case, which does nothing
// but step over it. A delimiter that is taken goes straight to the code of its state, which the
// top of the loop would have dispatched to without reading more data; otherwise the macro leaves
// the switch with `break`. Use it only directly in a case of the switch in _more_rows(), never
// inside a loop there. `if constexpr`, here and at the other SIMD skips, keeps all of it out of
// the copy without SIMD: a plain `if` on a constant is removed too, but only after it has changed
// how the compiler lays out the rest of the function.
#define AFTER_ORDINARY_BYTE()                                                                  \
    if constexpr (kSimd) {                                                                     \
        if (_buff.available() >= 1) {                                                          \
            const char next = *(_buff.position());                                             \
            if (_row_delimiter_length == 1 && next == _parse_options.row_delimiter[0]) {       \
                _buff.skip(1);                                                                 \
                curState = NEWROW;                                                             \
                goto newrow_label;                                                             \
            }                                                                                  \
            if (_column_delimiter_length == 1 && next == _parse_options.column_delimiter[0] && \
                next != _parse_options.row_delimiter[0]) {                                     \
                _buff.skip(1);                                                                 \
                curState = COLUMN_DELIMITER;                                                   \
                goto column_delimiter_label;                                                   \
            }                                                                                  \
        }                                                                                      \
        _buff.skip(_plain_run_length(false));                                                  \
    }

template <bool kSimd>
Status CSVReader::_more_rows() {
    if (UNLIKELY(_reached_limit())) {
        return Status::EndOfFile("Reached limit");
    }
    _read_timeout = Status::OK();
    Status status = Status::OK();
    // Each copy keeps the code it was measured with: the one without SIMD has buffInit() inlined
    // as it always was, the one with SIMD calls it out of line together with the window reset.
    // Inlining it there as well changes how the whole state machine is laid out.
    if constexpr (kSimd) {
        status = _buff_init_simd();
    } else {
        status = buffInit();
    }
    if (!status.ok()) {
        return status;
    }
    _escape_data.clear();
    _escape_pos.clear();
    ParseState curState = START;
    ParseState preState = curState;
    // parsed_start and parsed_end record a row at the start and end of the buff.
    size_t parsed_start = _buff.position_offset();
    size_t parsed_end = 0;
    // If column_start is initialized to the maximum value, the START state is not entered.
    size_t column_start = std::string::npos;
    size_t column_end = 0;
    size_t white_space_start = std::string::npos;
    size_t column_length = 0;
    bool is_enclose_column = false;
    bool is_escape_column = false;
    bool notGetLine = true;
    bool reachBuffEnd = false;
    // Tracks a stray '\r' that was consumed inside ENCLOSE state because
    // the row delimiter is "\n" and the bytes after the closing enclose
    // form a "\r\n" sequence. The length accounting in NEWROW must debit
    // one additional byte when this is set. See issue #51725.
    bool enclose_trailing_cr_consumed = false;
    _columns.clear();
    while (true) {
        // At the end of a row, or the end of a column, no new data is read.
        if (LIKELY(curState != NEWROW && curState != COLUMN_DELIMITER)) {
            READ_MORE()
        }
        // Advance to the next state each time based on the current state + the current character stream.
        switch (curState) {
        start_label:
        case START:
            // Trim space is enabled and the leading space is skipped in the START state
            if (UNLIKELY(_parse_options.trim_space)) {
                while (*(_buff.position()) == ' ') {
                    _buff.skip(1);
                    // The data can end here: the column is empty then, not the spaces before it.
                    column_start = _buff.position_offset();
                    READ_MORE()
                }
            }
            column_start = _buff.position_offset();

            // newrow
            if (UNLIKELY(is_row_delimiter(notGetLine))) {
                curState = NEWROW;
                break;
            }

            // delimiter
            if (UNLIKELY(is_column_delimiter(notGetLine))) {
                curState = COLUMN_DELIMITER;
                break;
            }

            // escape
            if (UNLIKELY(*(_buff.position()) == _parse_options.escape)) {
                // trick here.
                preState = ORDINARY;
                curState = ESCAPE;
                _escape_pos.insert(_buff.position_offset());
                _buff.skip(1);
                break;
            }

            // enclose
            if (UNLIKELY(*(_buff.position()) == _parse_options.enclose)) {
                _buff.skip(1);
                READ_MORE()
                column_start = _buff.position_offset();
                curState = ENCLOSE;
                is_enclose_column = true;
                // The ENCLOSE case steps over every byte that is neither the enclose nor the
                // escape character and does nothing else with it.
                if constexpr (kSimd) {
                    _buff.skip(_plain_run_length(true));
                }
                break;
            }
            curState = ORDINARY;
            _buff.skip(1);
            // The next iteration is the ORDINARY case, which does for the next byte just what it
            // does after an ordinary byte of its own, provided its trim_space check has nothing
            // to do. That check acts when preState is ENCLOSE. As the states are wired today
            // preState is never ENCLOSE here with trim_space on (the ORDINARY case resets it
            // when an enclosed column ends), so the condition only keeps this shortcut from
            // depending on that.
            if constexpr (kSimd) {
                if (!(UNLIKELY(_parse_options.trim_space) && preState == ENCLOSE)) {
                    AFTER_ORDINARY_BYTE()
                }
            }
            break;

        // ENCLOSE state can only be entered with a START state.
        // How does the START state transition to the ENCLOSE state：
        // 1. trimspace is not enabled
        //    a. "some
        //    b. ""aaa, enclose is just used as an escape and you can't go into ENCLOSE state.
        //    c. "", empty columns must be read next to column delimiters or newrows.
        // 2. trimspace is enabled
        //    Remove the leading space before judging.
        case ENCLOSE:
            // enclose character again, There are two possibilities:
            // 1. ENCLOSE state is over
            // 2. enclose to escape
            if (*(_buff.position()) == _parse_options.enclose) {
                _buff.skip(1);
                READ_MORE_ENCLOSE()
                if (*(_buff.position()) == _parse_options.enclose) {
                    preState = curState;
                    curState = ENCLOSE_ESCAPE;
                    _escape_pos.insert(_buff.position_offset() - 1);
                } else {
                    // CRLF compatibility (issue #51725): when the row
                    // delimiter is "\n" and the next two bytes are
                    // "\r\n", consume the stray '\r' here so ORDINARY
                    // does not retain it as column content.
                    if (_row_delimiter_length == 1 && _parse_options.row_delimiter[0] == '\n' &&
                        *(_buff.position()) == '\r') {
                        if (_buff.available() < 2) {
                            status = readMore(notGetLine);
                            if (!status.ok()) { // LCOV_EXCL_START
                                is_enclose_column = true;
                                curState = NEWROW;
                                goto newrow_label; // LCOV_EXCL_STOP
                            }
                        }
                        if (_buff.available() >= 2 && *(_buff.position() + 1) == '\n') {
                            _buff.skip(1);
                            enclose_trailing_cr_consumed = true;
                        }
                    }
                    preState = curState;
                    curState = ORDINARY;
                }
                break;
            }
            // escape
            if (*(_buff.position()) == _parse_options.escape) {
                preState = curState;
                curState = ESCAPE;
                _escape_pos.insert(_buff.position_offset());
                _buff.skip(1);
                break;
            }
            // other character
            _buff.skip(1);
            // Every following byte that is neither the enclose nor the escape character would
            // take this same branch: skip those that _plain_run_length() vouches for.
            if constexpr (kSimd) {
                _buff.skip(_plain_run_length(true));
            }
            break;

        case ENCLOSE_ESCAPE:
            curState = preState;
            _buff.skip(1);
            break;

        case ESCAPE:
            // escape enclose
            if (*(_buff.position()) == _parse_options.enclose) {
                curState = preState;
                _buff.skip(1);
                break;
            }
            // escape escape
            if (*(_buff.position()) == _parse_options.escape) {
                curState = preState;
                _buff.skip(1);
                break;
            }
            // escape row COLUMN_DELIMITER
            if (is_row_delimiter(notGetLine)) {
                curState = preState;
                break;
            }
            // escape column separator
            if (is_column_delimiter(notGetLine)) {
                curState = preState;
                break;
            }
            // Any other escaped character is taken literally as well, and like the cases above it
            // does not change which field we are in. This used to fall through to ORDINARY, which
            // discarded the ENCLOSE recorded in preState, so an escape anywhere inside an enclosed
            // field left the field and every delimiter after it was read as structure. See #43613.
            curState = preState;
            _buff.skip(1);
            break;

        case ORDINARY:
            if (UNLIKELY(_parse_options.trim_space && preState == ENCLOSE)) {
                if (*(_buff.position()) == ' ') {
                    white_space_start = _buff.position_offset();
                }
                preState = ORDINARY;
            }

            // newrow
            if (UNLIKELY(is_row_delimiter(notGetLine))) {
                curState = NEWROW;
                break;
            }

            // delimiter
            if (UNLIKELY(is_column_delimiter(notGetLine))) {
                curState = COLUMN_DELIMITER;
                break;
            }

            // escape
            if (UNLIKELY(*(_buff.position()) == _parse_options.escape)) {
                preState = curState;
                curState = ESCAPE;
                _escape_pos.insert(_buff.position_offset());
                _buff.skip(1);
                break;
            }

            // enclose
            if (UNLIKELY(*(_buff.position()) == _parse_options.enclose)) {
                preState = curState;
                _escape_pos.insert(_buff.position_offset());
                _buff.skip(1);
                READ_MORE()
                // A doubled enclose character stands for a literal one, and ENCLOSE_ESCAPE consumes
                // the second of the pair. A lone one is dropped, but must not consume the character
                // after it: doing so swallowed column and row delimiters, merging columns and
                // running records together.
                curState = (*(_buff.position()) == _parse_options.enclose) ? ENCLOSE_ESCAPE : ORDINARY;
                break;
            }

            _buff.skip(1);
            curState = ORDINARY;
            // The trim_space check at the top of this case no longer applies to the bytes that
            // follow: it has reset preState.
            AFTER_ORDINARY_BYTE()
            break;

        column_delimiter_label:
        case COLUMN_DELIMITER:
            if (UNLIKELY(_parse_options.trim_space && white_space_start != std::string::npos)) {
                column_end = white_space_start;
            } else {
                column_end = _buff.position_offset();
            }
            // The column has an escape and needs to be stripped of the escape character and copied to a separate storage space.
            if (UNLIKELY(_escape_pos.size() > 0)) {
                is_escape_column = true;
                size_t new_column_start = _escape_data.size();
                for (size_t i = column_start; i < column_end; i++) {
                    if (_escape_pos.count(i)) {
                        continue;
                    }
                    _escape_data.push_back(_buff.get_char(i));
                }
                _escape_pos.clear();
                column_start = new_column_start;
                column_end = _escape_data.size();
            }

            if (UNLIKELY(is_enclose_column)) {
                if (UNLIKELY(_parse_options.trim_space && white_space_start != std::string::npos)) {
                    column_length = column_end - column_start - 1;
                } else {
                    // Remove the last enclose character.
                    column_length = column_end - _column_delimiter_length - column_start - 1;
                }
            } else {
                column_length = column_end - _column_delimiter_length - column_start;
            }
            // push column
            _columns.emplace_back(column_start, column_length, is_escape_column);
            // The next column starts here. If the data ends before START runs, NEWROW pushes it as an empty column;
            // column_start must not point at the column just pushed.
            column_start = _buff.position_offset();
            is_escape_column = false;
            curState = START;
            is_enclose_column = false;
            white_space_start = std::string::npos;
            if constexpr (kSimd) {
                // What the top of the loop does for START, without the dispatch through the switch: in
                // short columns that jump is taken once a column and its target is hard to predict.
                READ_MORE()
                goto start_label;
            }
            break;

        newrow_label:
        case NEWROW:
            if (reachBuffEnd || UNLIKELY(status.is_time_out())) {
                // The row is not complete: move the read pointer back to its start and parse it again next time. A
                // timed-out read (a stream load pipe that has no data yet) returns its status so that the scanner
                // yields; the bytes of the row stay in the buffer for the next call.
                _buff.set_position_offset(parsed_start);
                return status;
            }
            _parsed_bytes += _buff.position_offset() - parsed_start;
            parsed_end = _buff.position_offset();
            // push row
            if (LIKELY(status.ok() || status.is_end_of_file())) {
                // For empty row, skip it. And restart state machine.
                if (UNLIKELY(_columns.size() == 0 &&
                             _buff.position_offset() - _row_delimiter_length - column_start == 0)) {
                    curState = START;
                    is_enclose_column = false;
                    is_escape_column = false;
                    enclose_trailing_cr_consumed = false;
                    if (status.is_end_of_file()) {
                        return status;
                    }
                    parsed_start = _buff.position_offset();
                    column_start = _buff.position_offset();
                    // A blank row counts towards the range's share like any other, so the limit has
                    // to be honoured here too. Skipping the check lets a range whose limit falls on
                    // a blank row carry on into the record after it, which the next range also
                    // reads, and the row is loaded twice.
                    if (UNLIKELY(_reached_limit())) {
                        return Status::EndOfFile("Reached limit");
                    }
                    break;
                }
                if (column_start != std::string::npos) {
                    if (UNLIKELY(_parse_options.trim_space && white_space_start != std::string::npos)) {
                        column_end = white_space_start;
                    } else {
                        column_end = _buff.position_offset();
                    }
                    if (UNLIKELY(_escape_pos.size() > 0)) {
                        is_escape_column = true;
                        size_t new_column_start = _escape_data.size();
                        for (size_t i = column_start; i < column_end; i++) {
                            if (_escape_pos.count(i)) {
                                continue;
                            }
                            _escape_data.push_back(_buff.get_char(i));
                        }
                        _escape_pos.clear();
                        column_start = new_column_start;
                        column_end = _escape_data.size();
                    }

                    if (UNLIKELY(is_enclose_column)) {
                        // Remove the last enclose character, and the stray
                        // '\r' that ENCLOSE consumed for CRLF inputs (issue
                        // #51725).
                        size_t extra = enclose_trailing_cr_consumed ? 1 : 0;
                        if (UNLIKELY(_parse_options.trim_space && white_space_start != std::string::npos)) {
                            column_length = column_end - column_start - 1 - extra;
                        } else {
                            column_length = column_end - _row_delimiter_length - column_start - 1 - extra;
                        }
                    } else {
                        column_length = column_end - _row_delimiter_length - column_start;
                    }
                    _columns.emplace_back(column_start, column_length, is_escape_column);
                    notGetLine = false;
                    column_start = std::string::npos;
                    CSVRow newRow;
                    newRow.columns = _columns;
                    newRow.parsed_start = parsed_start;
                    newRow.parsed_end = parsed_end;
                    _csv_buff.push(newRow);
                }
            }
            if (UNLIKELY(!status.ok())) {
                return status;
            }
            _columns.clear();
            curState = START;
            is_escape_column = false;
            is_enclose_column = false;
            enclose_trailing_cr_consumed = false;
            white_space_start = std::string::npos;
            parsed_start = _buff.position_offset();
            if (UNLIKELY(_reached_limit())) {
                return Status::EndOfFile("Reached limit");
            }
            break;

        default:
            return Status::NotSupported("Not supported state when csv parsing");
        }
    }
}

Status CSVReader::more_rows() {
    // The state machine is compiled twice. The loop that takes one byte at a time is sensitive to
    // the code around it: with the SIMD paths compiled into the same function it ran several
    // percent slower even when they were switched off. The copy without them compiles to the same
    // instructions as the loop did before the SIMD paths existed.
    return _simd_csv_enabled ? _more_rows<true>() : _more_rows<false>();
}

Status CSVReader::next_record(CSVRow& row) {
    row.columns.clear();
    if (_csv_buff.empty()) {
        Status status = more_rows();
        if (!status.ok() && !status.is_end_of_file()) {
            return status;
        }
    }
    if (UNLIKELY(_csv_buff.empty())) {
        return Status::EndOfFile("Reached limit");
    }
    const CSVRow newRow = _csv_buff.front();
    _csv_buff.pop();
    row.columns = newRow.columns;
    row.parsed_start = newRow.parsed_start;
    row.parsed_end = newRow.parsed_end;

    return Status::OK();
}

Status CSVReader::next_record(Record* record) {
    if (_reached_limit()) {
        return Status::EndOfFile("Reached limit");
    }
    char* d;
    size_t pos = 0;
    while ((d = _find_line_delimiter(_buff, pos)) == nullptr) {
        pos = _buff.available();
        _buff.compact();
        if (_buff.free_space() == 0) {
            RETURN_IF_ERROR(_expand_buffer());
        }
        // fill_buffer does a memory copy: it reads the data from the file and writes it to _buff
        RETURN_IF_ERROR(_fill_buffer());
        // When _row_delimiter_length larger than 1, for example $$$
        // we may read $$ first and _buff.find will return nullptr, after
        // filling buffer we read $, however we will find from $ and skip $$
        // so we may get wrong result here. we can always set pos = 0, but
        // for single char _row_delimiter we keep the same logic as before.
        pos = _row_delimiter_length > 1 ? 0 : pos;
    }
    size_t l = d - _buff.position();
    *record = Record(_buff.position(), l);
    _buff.skip(l + _row_delimiter_length);
    //               ^^ skip record delimiter.
    _parsed_bytes += l + _row_delimiter_length;
    return Status::OK();
}

Status CSVReader::_expand_buffer() {
    if (UNLIKELY(_storage.size() >= kMaxBufferSize)) {
        return Status::InternalError("CSV line length exceed limit " + std::to_string(kMaxBufferSize));
    }
    size_t new_capacity = std::min(_storage.size() * 2, kMaxBufferSize);
    DCHECK_EQ(_storage.data(), _buff.position()) << "should compact buffer before expand";
    // The buffer doubles up to kMaxBufferSize, so a single record without a row delimiter can make
    // this ask for gigabytes at once.
    TRY_CATCH_BAD_ALLOC(_storage.resize(new_capacity));
    CSVBuffer new_buff(_storage.data(), _storage.size());
    new_buff.add_limit(_buff.available());
    DCHECK_EQ(_storage.data(), new_buff.position());
    DCHECK_EQ(_buff.available(), new_buff.available());
    _buff = new_buff;
    return Status::OK();
}

// _expand_buffer must ensure that there is no data in the buffer. However, after we introduced the state machine parser,
// this constraint became too strong and we introduced a more relaxed buffer expansion function.
Status CSVReader::_expand_buffer_loosely() {
    if (UNLIKELY(_storage.size() >= kMaxBufferSize)) {
        return Status::InternalError("CSV line length exceed limit " + std::to_string(kMaxBufferSize));
    }
    size_t new_capacity = std::min(_storage.size() * 2, kMaxBufferSize);
    TRY_CATCH_BAD_ALLOC(_storage.resize(new_capacity));
    CSVBuffer new_buff(_storage.data(), _storage.size());
    new_buff.set_position_offset(_buff.position_offset());
    new_buff.set_limit_offset(_buff.limit_offset());
    _buff = new_buff;
    return Status::OK();
}

void CSVReader::split_record(const Record& record, Fields* columns) const {
    DCHECK(_column_delimiter_length > 0);

    const char* value = record.data;
    const char* ptr = record.data;
    const size_t size = record.size;

    if (_column_delimiter_length == 1) {
        const char delimiter = _parse_options.column_delimiter[0];
        const char* end = record.data + size;
        const size_t fields_before = columns->size();

        // Handle empty string case
        if (size == 0) {
            columns->emplace_back("", 0);
            return;
        }

        auto add_field = [&](const char* field_begin, const char* field_end) {
            if (_parse_options.trim_space) {
                std::string_view field = trim_spaces({field_begin, static_cast<size_t>(field_end - field_begin)});
                columns->emplace_back(field.data(), field.size());
            } else {
                columns->emplace_back(field_begin, field_end - field_begin);
            }
        };

        // Looking at 64-byte blocks saves the cost of one memchr call per field, but memchr gets
        // through bytes that have no delimiter faster than the block loop does. With fields of a
        // few hundred bytes and more the calls are few and the bytes many, and memchr is the
        // faster of the two. The fields of this record are taken to be as many as those of the
        // previous one, which gives their average length before the record is looked at.
        const bool long_fields = _last_record_fields != 0 && size >= _last_record_fields * kLongFieldBytes;
        if (_simd_csv_enabled && !long_fields) {
            TEST_SYNC_POINT_CALLBACK("CSVReader::split_record:simd", nullptr);
            // Look at the record 64 bytes at a time. A block without the delimiter costs one cheap
            // test; for a block with delimiters, one bit mask gives the positions of all of them.
            // No memchr call per field.
            auto add_fields = [&](const char* block, uint64_t delimiters) {
                while (delimiters != 0) {
                    const char* next_delimiter = block + __builtin_ctzll(delimiters);
                    delimiters &= delimiters - 1;
                    add_field(value, next_delimiter);
                    value = next_delimiter + 1;
                }
            };
            const char* scan = record.data;
            if (size >= SIMD::kByteMatchMaskWidth) {
                for (; static_cast<size_t>(end - scan) >= SIMD::kByteMatchMaskWidth;
                     scan += SIMD::kByteMatchMaskWidth) {
                    if (SIMD::byte_eq_any_in_block(scan, delimiter)) {
                        add_fields(scan, SIMD::byte_eq_mask(scan, SIMD::kByteMatchMaskWidth, delimiter));
                    }
                }
                if (scan < end) {
                    // Fewer bytes than a block are left, and a partial block is costlier to
                    // compare than a whole one. Take the whole block that ends with the record
                    // instead. The first bytes of that block were handled above: clear their bits.
                    const char* last_block = end - SIMD::kByteMatchMaskWidth;
                    if (SIMD::byte_eq_any_in_block(last_block, delimiter)) {
                        const size_t handled = scan - last_block;
                        add_fields(last_block, SIMD::byte_eq_mask(last_block, SIMD::kByteMatchMaskWidth, delimiter) >>
                                                       handled << handled);
                    }
                }
            } else {
                add_fields(scan, SIMD::byte_eq_mask(scan, size, delimiter));
            }
        } else {
            while (ptr < end) {
                const char* next_delimiter = static_cast<const char*>(memchr(ptr, delimiter, end - ptr));
                if (next_delimiter == nullptr) {
                    break;
                }
                add_field(value, next_delimiter);
                value = next_delimiter + 1;
                ptr = next_delimiter + 1;
            }
        }
        // The part after the last delimiter, which is empty when the record ends with one.
        add_field(value, end);
        _last_record_fields = columns->size() - fields_before;
    } else {
        const auto* const base = ptr;

        do {
            ptr = static_cast<char*>(memmem(value, size - (value - base), _parse_options.column_delimiter.data(),
                                            _column_delimiter_length));
            if (ptr != nullptr) {
                if (_parse_options.trim_space) {
                    std::string_view field = trim_spaces({value, static_cast<size_t>(ptr - value)});
                    columns->emplace_back(field.data(), field.size());
                } else {
                    columns->emplace_back(value, ptr - value);
                }
                value = ptr + _column_delimiter_length;
            }
        } while (ptr != nullptr);

        ptr = record.data + size;

        // Add the last field for multi-character delimiter case
        if (_parse_options.trim_space) {
            std::string_view field = trim_spaces({value, static_cast<size_t>(ptr - value)});
            columns->emplace_back(field.data(), field.size());
        } else {
            columns->emplace_back(value, ptr - value);
        }
    }
}

size_t CSVReader::buff_capacity() const {
    return _buff.capacity();
}

} // namespace starrocks
