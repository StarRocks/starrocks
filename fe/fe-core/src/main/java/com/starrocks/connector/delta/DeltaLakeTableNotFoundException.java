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

package com.starrocks.connector.delta;

import com.starrocks.connector.exception.StarRocksConnectorException;

/**
 * Thrown when a Delta Lake table does not exist in its metastore, so that callers such as
 * {@link CachingDeltaLakeMetastore#refreshTable} can drop stale cache entries.
 */
public class DeltaLakeTableNotFoundException extends StarRocksConnectorException {
    public DeltaLakeTableNotFoundException(String dbName, String tableName) {
        super("Table %s.%s does not exist", dbName, tableName);
    }
}
