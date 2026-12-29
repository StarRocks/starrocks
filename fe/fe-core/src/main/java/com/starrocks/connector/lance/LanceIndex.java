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

package com.starrocks.connector.lance;

import java.util.List;

/** One logical index and its estimated coverage at a pinned dataset version. */
public record LanceIndex(String name, String type, List<String> columns, String metric, List<Segment> segments,
                         long coveredRows) {
    public LanceIndex {
        columns = List.copyOf(columns);
        segments = List.copyOf(segments);
    }

    public record Segment(String uuid, List<Long> fragmentIds) {
        public Segment {
            fragmentIds = List.copyOf(fragmentIds);
        }
    }
}
