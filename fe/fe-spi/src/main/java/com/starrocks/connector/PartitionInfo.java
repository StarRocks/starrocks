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

package com.starrocks.connector;

import java.util.concurrent.TimeUnit;

public interface PartitionInfo {
    long getModifiedTime();

    // Version is the change token used by MV refresh detection. Most connectors can reuse modifiedTime, but
    // connectors with non-monotonic timestamps may override this with a more stable identifier.
    default long getVersion() {
        return getModifiedTime();
    }

    // Modified time statistics use to decide whether the partition changed since it was analyzed: the table's last
    // update time and the partitions updated since an analyze. Same unit as getModifiedTime(). Most connectors reuse
    // modifiedTime; a connector whose modified time can be missing may fall back to another time here without
    // changing MV refresh or metadata cache invalidation, which read getModifiedTime()/getVersion().
    default long getStatisticsModifiedTime() {
        return getModifiedTime();
    }

    default TimeUnit getModifiedTimeUnit() {
        return TimeUnit.SECONDS;
    }
}
