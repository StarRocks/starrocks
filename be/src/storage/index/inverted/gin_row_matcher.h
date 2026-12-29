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

#include <map>
#include <memory>
#include <string>

#include "base/string/slice.h"
#include "common/statusor.h"
#include "gen_cpp/Opcodes_types.h"

namespace starrocks {

// Answers `value MATCH|MATCH_ANY|MATCH_ALL|MATCH_PHRASE query` for one value the way the column's GIN index
// answers it: the value is split into terms as the index writer splits it, and the query is applied to those
// terms as the index reader applies it (term equality, '%' wildcard, any / all query tokens). A phrase, which no
// index can answer for want of term positions, is the query tokens as consecutive terms of the value. Lets a
// MATCH that the scan cannot answer from the index, e.g. one evaluated above a join or in a projection, still
// return the rows the index would have returned.
//
// Not thread-safe: it keeps tokenizer state between calls. Create one per evaluation.
class GinRowMatcher {
public:
    virtual ~GinRowMatcher() = default;

    // gin_properties are the GIN index properties (imp_lib, parser, lower_case, ...); keys are
    // case-insensitive. Returns NotSupported for an index this matcher cannot reproduce.
    static StatusOr<std::unique_ptr<GinRowMatcher>> create(const std::map<std::string, std::string>& gin_properties,
                                                           TExprOpcode::type op, const Slice& query);

    // Whether the non-NULL `value` matches the query.
    virtual StatusOr<bool> matches(const Slice& value) = 0;
};

} // namespace starrocks
