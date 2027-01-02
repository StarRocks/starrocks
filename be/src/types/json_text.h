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

#include <string>

#include "velocypack/Slice.h"

namespace starrocks {

// Appends the JSON text of a velocypack value to out, byte for byte as vpack::Dumper writes it with
// Options::Defaults plus singleLinePrettyPrint ({"a": [1, 2]}). Like the Dumper, throws vpack::Exception
// for a value JSON has no text for (NaN, binary, dates, broken UTF-8 at the end of a string...); out then
// holds a partial text.
void append_vpack_json_text(const arangodb::velocypack::Slice& slice, std::string* out);

} // namespace starrocks
