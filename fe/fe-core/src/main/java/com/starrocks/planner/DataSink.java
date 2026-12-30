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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/planner/DataSink.java

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.planner;

<<<<<<< HEAD
import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.IcebergTable;
=======
import com.starrocks.catalog.Column;
>>>>>>> 0efefc9 ([BugFix] Check the declared precision of DECIMAL columns when writing Iceberg and Hive tables (#88763))
import com.starrocks.catalog.MysqlTable;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableFunctionTable;
import com.starrocks.common.AnalysisException;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.thrift.TDataSink;
import com.starrocks.thrift.TExplainLevel;
import com.starrocks.thrift.TTypeDesc;
import com.starrocks.type.TypeSerializer;

import java.util.Map;
import java.util.stream.Collectors;

/**
 * A DataSink describes the destination of a plan fragment's output rows.
 * The destination could be another plan fragment on a remote machine,
 * or a table into which the rows are to be inserted
 * (i.e., the destination of the last fragment of an INSERT statement).
 */
public abstract class DataSink {
    // Fragment that this DataSink belongs to. Set by the PlanFragment enclosing this sink.
    protected PlanFragment fragment_;

    /**
     * Return an explain string for the DataSink. Each line of the explain will be prefixed
     * by "prefix"
     *
     * @param prefix each explain line will be started with the given prefix
     * @return
     */
    public abstract String getExplainString(String prefix, TExplainLevel explainLevel);

    public String getVerboseExplain(String prefix) {
        return getExplainString(prefix, TExplainLevel.VERBOSE);
    }

    protected abstract TDataSink toThrift();

    public void setFragment(PlanFragment fragment) {
        fragment_ = fragment;
    }

    public PlanFragment getFragment() {
        return fragment_;
    }

    // The declared type of each column of the table with a DECIMAL in it, for the BE to check the values against
    protected static Map<String, TTypeDesc> getDecimalColumnTypes(Table table) {
        return table.getFullSchema().stream()
                .filter(column -> CastOperator.containsDecimalV3(column.getType()))
                .collect(Collectors.toMap(Column::getName, column -> TypeSerializer.toThrift(column.getType())));
    }

    public abstract PlanNodeId getExchNodeId();

    public abstract DataPartition getOutputPartition();

    public static DataSink createDataSink(Table table) throws AnalysisException {
        if (table instanceof MysqlTable) {
            return new MysqlTableSink((MysqlTable) table);
        } else {
            throw new AnalysisException("Unknown table type " + table.getType());
        }
    }

    public static boolean canTableSinkUsePipeline(Table table) {
        if (table instanceof OlapTable) {
            return true;
        } else if (table instanceof MysqlTable) {
            return true;
        } else if (table instanceof IcebergTable) {
            return true;
        } else if (table.isPaimonTable()) {
            return true;
        } else if (table instanceof HiveTable) {
            return true;
        } else if (table instanceof TableFunctionTable) {
            return true;
        } else if (table.isBlackHoleTable()) {
            return true;
        }

        return false;
    }

    public boolean canUsePipeLine() {
        return true;
    }

    public boolean canUseRuntimeAdaptiveDop() {
        return false;
    }
}
