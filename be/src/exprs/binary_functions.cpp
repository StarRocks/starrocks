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

#include "exprs/binary_functions.h"

#include "column/binary_column.h"
#include "column/column_builder.h"
#include "column/column_helper.h"
#include "column/column_viewer.h"
#include "column/nullable_column.h"
#include "common/storage_define.h"
#include "exprs/encryption_functions.h"
#include "exprs/function_helper.h"
#include "exprs/string_functions.h"

namespace starrocks {

// to_binary
StatusOr<ColumnPtr> BinaryFunctions::to_binary(FunctionContext* context, const Columns& columns) {
    auto state = reinterpret_cast<BinaryFormatState*>(context->get_function_state(FunctionContext::FRAGMENT_LOCAL));
    auto to_binary_type = state->to_binary_type;
    switch (to_binary_type) {
    case BinaryFormatType::UTF8: {
        auto& src_column = columns[0];
        return std::move(*src_column).mutate();
    }
    case BinaryFormatType::ENCODE64:
        return EncryptionFunctions::from_base64(context, columns);
    default:
        return StringFunctions::unhex(context, columns);
    }
    return Status::OK();
}

// to_binary_prepare
Status BinaryFunctions::to_binary_prepare(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    // BinaryFormatState is an immutable format choice derived from a constant arg; it is
    // read-only at eval time, so build it once in FRAGMENT_LOCAL and share it across threads
    // instead of keeping a per-thread copy.
    if (scope != FunctionContext::FRAGMENT_LOCAL) {
        return Status::OK();
    }
    auto* state = new BinaryFormatState();
    context->set_function_state(scope, state);

    if (!context->is_notnull_constant_column(1)) {
        return Status::OK();
    }

    auto column = context->get_constant_column(1);
    auto to_binary_type = ColumnHelper::get_const_value<TYPE_VARCHAR>(column);
    std::string to_binary_type_str = to_binary_type.to_string();
    state->to_binary_type = BinaryFormatState::to_binary_format(to_binary_type_str);

    return Status::OK();
}

Status BinaryFunctions::to_binary_close(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    if (scope == FunctionContext::FRAGMENT_LOCAL) {
        auto* state =
                reinterpret_cast<BinaryFormatState*>(context->get_function_state(FunctionContext::FRAGMENT_LOCAL));
        delete state;
    }
    return Status::OK();
}

// to_binary
StatusOr<ColumnPtr> BinaryFunctions::from_binary(FunctionContext* context, const Columns& columns) {
    auto state = reinterpret_cast<BinaryFormatState*>(context->get_function_state(FunctionContext::FRAGMENT_LOCAL));
    auto to_binary_type = state->to_binary_type;
    switch (to_binary_type) {
    case BinaryFormatType::UTF8: {
        auto& src_column = columns[0];
        return std::move(*src_column).mutate();
    }
    case BinaryFormatType::ENCODE64:
        return EncryptionFunctions::to_base64(context, columns);
    default:
        return StringFunctions::hex_string(context, columns);
    }
    return Status::OK();
}

// to_binary_prepare
Status BinaryFunctions::from_binary_prepare(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    // See to_binary_prepare: read-only format choice, shared FRAGMENT_LOCAL rather than per-thread.
    if (scope != FunctionContext::FRAGMENT_LOCAL) {
        return Status::OK();
    }
    auto* state = new BinaryFormatState();
    context->set_function_state(scope, state);

    if (!context->is_notnull_constant_column(1)) {
        return Status::OK();
    }

    auto column = context->get_constant_column(1);
    auto to_binary_type = ColumnHelper::get_const_value<TYPE_VARCHAR>(column);
    std::string to_binary_type_str = to_binary_type.to_string();
    state->to_binary_type = BinaryFormatState::to_binary_format(to_binary_type_str);

    return Status::OK();
}

Status BinaryFunctions::from_binary_close(FunctionContext* context, FunctionContext::FunctionStateScope scope) {
    if (scope == FunctionContext::FRAGMENT_LOCAL) {
        auto* state =
                reinterpret_cast<BinaryFormatState*>(context->get_function_state(FunctionContext::FRAGMENT_LOCAL));
        delete state;
    }
    return Status::OK();
}

namespace {

struct Utf8Unit {
    size_t length;
    bool valid;
};

// Consume the entire malformed sequence, including an overlong/surrogate/obsolete
// 5- or 6-byte encoding. A non-continuation byte starts the next unit. This matches
// Trino's SliceUtf8 replacement boundaries, rather than replacing each bad byte.
Utf8Unit next_utf8_unit(const char* data, size_t remaining) {
    const auto first = static_cast<uint8_t>(data[0]);
    if (first < 0x80) {
        return {1, true};
    }
    if (first < 0xc0 || first >= 0xfe) {
        return {1, false};
    }
    const size_t width = first < 0xe0 ? 2 : first < 0xf0 ? 3 : first < 0xf8 ? 4 : first < 0xfc ? 5 : 6;
    size_t consumed = 1;
    while (consumed < width && consumed < remaining && (static_cast<uint8_t>(data[consumed]) & 0xc0) == 0x80) {
        ++consumed;
    }
    if (consumed != width || width > 4) {
        return {consumed, false};
    }
    uint32_t codepoint = first & (0x7f >> width);
    for (size_t i = 1; i < width; ++i) {
        codepoint = (codepoint << 6) | (static_cast<uint8_t>(data[i]) & 0x3f);
    }
    const uint32_t minimum = width == 2 ? 0x80 : width == 3 ? 0x800 : 0x10000;
    return {width, codepoint >= minimum && codepoint <= 0x10ffff && !(codepoint >= 0xd800 && codepoint <= 0xdfff)};
}

std::string encode_utf8_codepoint(uint32_t cp) {
    std::string result;
    if (cp < 0x80) {
        result += static_cast<char>(cp);
    } else if (cp < 0x800) {
        result += static_cast<char>(0xc0 | (cp >> 6));
        result += static_cast<char>(0x80 | (cp & 0x3f));
    } else if (cp < 0x10000) {
        result += static_cast<char>(0xe0 | (cp >> 12));
        result += static_cast<char>(0x80 | ((cp >> 6) & 0x3f));
        result += static_cast<char>(0x80 | (cp & 0x3f));
    } else {
        result += static_cast<char>(0xf0 | (cp >> 18));
        result += static_cast<char>(0x80 | ((cp >> 12) & 0x3f));
        result += static_cast<char>(0x80 | ((cp >> 6) & 0x3f));
        result += static_cast<char>(0x80 | (cp & 0x3f));
    }
    return result;
}

template <LogicalType ReplacementType>
StatusOr<ColumnPtr> from_utf8_with_replacement(const Columns& columns) {
    RETURN_IF_COLUMNS_ONLY_NULL(columns);
    ColumnViewer<TYPE_VARBINARY> input(columns[0]);
    ColumnViewer<ReplacementType> replacements(columns[1]);
    const size_t size = columns[0]->size();
    const size_t max_length = get_olap_string_max_length();
    ColumnBuilder<TYPE_VARCHAR> result(size);
    std::string output;
    for (size_t row = 0; row < size; ++row) {
        // Validate only rows evaluated by the function. In particular, a NULL input
        // must not fail because its replacement happens to be invalid.
        if (input.is_null(row) || replacements.is_null(row)) {
            result.append_null();
            continue;
        }
        std::string encoded;
        Slice replacement;
        if constexpr (ReplacementType == TYPE_BIGINT) {
            const int64_t cp = replacements.value(row);
            if (cp < 0 || cp > 0x10ffff || (cp >= 0xd800 && cp <= 0xdfff)) {
                return Status::InvalidArgument(
                        "from_utf8 replacement must be a Unicode scalar value (0..0x10FFFF, excluding surrogates)");
            }
            encoded = encode_utf8_codepoint(static_cast<uint32_t>(cp));
            replacement = Slice(encoded);
        } else {
            replacement = replacements.value(row);
            if (replacement.size != 0) {
                const auto unit = next_utf8_unit(replacement.data, replacement.size);
                if (!unit.valid || unit.length != replacement.size) {
                    return Status::InvalidArgument("from_utf8 replacement must be empty or a single Unicode character");
                }
            }
        }
        const Slice value = input.value(row);
        output.clear();
        for (size_t offset = 0; offset < value.size;) {
            const auto unit = next_utf8_unit(value.data + offset, value.size - offset);
            const Slice part = unit.valid ? Slice(value.data + offset, unit.length) : replacement;
            if (part.size > max_length - output.size()) {
                return Status::InvalidArgument("from_utf8 result exceeds maximum string length");
            }
            if (part.size != 0) {
                output.append(part.data, part.size);
            }
            offset += unit.length;
        }
        result.append(Slice(output));
    }
    return result.build(ColumnHelper::is_all_const(columns));
}

} // namespace

StatusOr<ColumnPtr> BinaryFunctions::from_utf8_codepoint(FunctionContext* context, const Columns& columns) {
    return from_utf8_with_replacement<TYPE_BIGINT>(columns);
}

StatusOr<ColumnPtr> BinaryFunctions::from_utf8_string(FunctionContext* context, const Columns& columns) {
    return from_utf8_with_replacement<TYPE_VARCHAR>(columns);
}

StatusOr<ColumnPtr> BinaryFunctions::iceberg_truncate_binary(FunctionContext* context, const Columns& columns) {
    RETURN_IF_COLUMNS_ONLY_NULL(columns);

    const int size = columns[0]->size();
    ColumnViewer<TYPE_VARBINARY> viewer(columns[0]);
    int32_t width = ColumnViewer<TYPE_INT>(columns[1]).value(0);

    ColumnBuilder<TYPE_BINARY> result(size);
    for (int i = 0; i < size; i++) {
        if (viewer.is_null(i)) {
            result.append_null();
        } else {
            Slice src_value = viewer.value(i);
            result.append(Slice(src_value.get_data(), std::min(width, static_cast<int32_t>(src_value.get_size()))));
        }
    }
    return result.build(ColumnHelper::is_all_const(columns));
}

} // namespace starrocks

#include "gen_cpp/opcode/BinaryFunctions.inc"
