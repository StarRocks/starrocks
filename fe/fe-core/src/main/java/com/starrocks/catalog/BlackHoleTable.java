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

package com.starrocks.catalog;

import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;

public class BlackHoleTable extends Table {
    public static final Set<TableWriteTrait> WRITE_TRAITS = Collections.unmodifiableSet(EnumSet.of(
            TableWriteTrait.PIPELINE_SINK, TableWriteTrait.NO_LOAD_TRANSACTION));

    public BlackHoleTable(List<Column> columns) {
        super(TableType.BLACKHOLE);
        super.setNewFullSchema(columns);
    }

    /**
     * Not a lock target: every INSERT INTO BLACKHOLE() builds its own instance, which is never published in a
     * database, so there is nothing for the meta lock to protect -- and no reason for it to keep the other
     * tables of the statement under the lock for the whole planning phase.
     */
    @Override
    public boolean isMetaLockTarget() {
        return false;
    }

    @Override
    public Set<TableWriteTrait> getWriteTraits() {
        return WRITE_TRAITS;
    }
}
