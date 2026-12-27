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

#include <memory>
#include <string>
#include <vector>

#include "base/string/slice.h"
#include "common/status.h"
#include "storage/index/inverted/inverted_index_common.h"

namespace starrocks {

// Splits a text into terms exactly as the builtin GIN index writer does, per the index's parser
// (none / english / standard / chinese). Shared by the index reader, which tokenizes MATCH_ANY / MATCH_ALL
// queries with it, and by MATCH evaluated row by row, which tokenizes each value with it, so both resolve
// identical terms. Keeps its analyzer across calls. Not thread-safe.
//
// Declared in this lightweight header (no CLucene), so callers that only tokenize do not pull in CLucene.
class BuiltinGinTokenizer {
public:
    BuiltinGinTokenizer(InvertedIndexParserType parser_type, bool lower_case);
    ~BuiltinGinTokenizer();

    BuiltinGinTokenizer(const BuiltinGinTokenizer&) = delete;
    BuiltinGinTokenizer& operator=(const BuiltinGinTokenizer&) = delete;

    // Replaces *tokens with the terms of `text`; an empty text has no term.
    Status tokenize(const Slice& text, std::vector<std::string>* tokens);

    // Whether tokenize(text) can produce `term`, checked without tokenizing the text: false only when it cannot.
    // Cheap enough to skip tokenizing the many values a selective MATCH rejects.
    bool may_produce(const Slice& text, const Slice& term);

private:
    struct Impl;
    std::unique_ptr<Impl> _impl;
};

} // namespace starrocks
