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

#include "base/statusor.h"
#include "base/string/slice.h"
#include "types/json_value.h"
#include "velocypack/vpack.h"

namespace starrocks {

// Parses JSON text into JsonValues one after another, reusing one velocypack builder and parser, so a value
// costs only its copy into the JsonValue instead of a new builder, parser and buffers. Keep one per batch of
// rows: it is not thread-safe, and it holds on to the buffer of the largest value it has parsed.
class JsonParser {
public:
    JsonParser();

    JsonParser(const JsonParser&) = delete;
    JsonParser& operator=(const JsonParser&) = delete;

    // Same result as JsonValue::parse_json_or_string.
    StatusOr<JsonValue> parse_json_or_string(const Slice& src);

private:
    vpack::Options _options;
    vpack::Builder _builder;
    vpack::Parser _parser;
};

} // namespace starrocks
