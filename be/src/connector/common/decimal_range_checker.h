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
#include <vector>

#include "common/status.h"
#include "formats/column_evaluator.h"
#include "gen_cpp/Types_types.h"
#include "types/type_descriptor.h"

namespace starrocks {

class Chunk;

namespace connector {

// Fails the write of a DECIMAL value, also one in an ARRAY, MAP or STRUCT, with more digits than its column declares.
// The file writers do not check it. The FE sends the declared types: it adds no cast between DECIMALs that differ only
// in precision, so the type of an output expression may be wider than the column.
class DecimalRangeChecker {
public:
    // One checker for each column with an entry in `decimal_column_types`
    static std::vector<DecimalRangeChecker> create(const std::vector<std::string>& column_names,
                                                   const std::vector<std::unique_ptr<ColumnEvaluator>>& evaluators,
                                                   const std::map<std::string, TTypeDesc>& decimal_column_types);

    DecimalRangeChecker(std::string column_name, TypeDescriptor type, std::unique_ptr<ColumnEvaluator> evaluator)
            : _column_name(std::move(column_name)), _type(std::move(type)), _evaluator(std::move(evaluator)) {}

    Status init() { return _evaluator->init(); }

    Status check(Chunk* chunk) const;

private:
    std::string _column_name;
    TypeDescriptor _type;
    std::unique_ptr<ColumnEvaluator> _evaluator;
};

} // namespace connector
} // namespace starrocks
