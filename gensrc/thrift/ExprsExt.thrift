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

namespace cpp starrocks
namespace java com.starrocks.thrift

// Extension point for TExprNodeType: the type of an EXT_EXPR node. DO NOT
// MODIFY: do not add members here, and do not rename, renumber or remove it.
// The values inside are allocated separately, so anything added here collides
// with them. New expression types belong on TExprNodeType itself.
enum TExprEnumExt {
  INVALID = 0,
}

// Extension point for TExprNode. DO NOT MODIFY: do not add fields here, and do
// not rename, renumber or remove it. The field numbers inside are allocated
// separately, so anything added here collides with them, and renaming or
// removing it breaks whatever fills it in. New TExprNode fields belong on
// TExprNode itself, whose remaining numbers are free.
struct TExprNodeExt {
}
