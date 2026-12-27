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

package com.starrocks.sql;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.PaimonTable;
import com.starrocks.connector.exception.StarRocksConnectorException;
import com.starrocks.connector.paimon.PaimonSinkExtra;
import com.starrocks.connector.paimon.PaimonUtils;
import com.starrocks.planner.DataSink;
import com.starrocks.planner.DescriptorTable;
import com.starrocks.planner.PaimonTableSink;
import com.starrocks.planner.PlanFragment;
import com.starrocks.planner.SlotDescriptor;
import com.starrocks.planner.TupleDescriptor;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.optimizer.base.ConnectorSinkShuffleSpec;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.thrift.TPaimonDmlType;
import com.starrocks.thrift.TPaimonOverwriteMode;

import java.util.Collections;

/**
 * Shared utilities for Paimon DML planners (DeletePlanner, UpdatePlanner, future MergeIntoPlanner).
 */
public final class PaimonPlannerUtils {
    private PaimonPlannerUtils() {
    }

    public static void setupPaimonDmlSink(ExecPlan execPlan, PaimonTable paimonTable,
                                          TPaimonDmlType dmlType, ConnectContext session) {
        DescriptorTable descriptorTable = execPlan.getDescTbl();
        TupleDescriptor tupleDesc = descriptorTable.createTupleDescriptor();
        for (Column column : paimonTable.getFullSchema()) {
            SlotDescriptor slotDescriptor = descriptorTable.addSlotDescriptor(tupleDesc);
            slotDescriptor.setIsMaterialized(true);
            slotDescriptor.setType(column.getType());
            slotDescriptor.setColumn(column);
            slotDescriptor.setIsNullable(PaimonUtils.isWriteColumnNullable(paimonTable, column.getName()));
        }
        tupleDesc.computeMemLayout();

        DataSink dataSink;
        try {
            PaimonSinkExtra extra = PaimonSinkExtra.from(paimonTable, TPaimonOverwriteMode.APPEND,
                    dmlType, Collections.emptyMap(), PaimonUtils.getWriteOperationId(session),
                    session.getSessionVariable().getTimeZone());
            dataSink = new PaimonTableSink(paimonTable, tupleDesc, extra);
        } catch (StarRocksConnectorException e) {
            throw new SemanticException(e.getMessage());
        }
        ConnectorSinkShuffleSpec.forTable(paimonTable).ifPresent(spec -> spec.applyToExecPlan(execPlan, dataSink));
        execPlan.getFragments().get(0).setSink(dataSink);
    }

    public static void configurePaimonSinkPipeline(ExecPlan execPlan, ConnectContext session, boolean canUsePipeline) {
        DmlPlannerUtils.configureSinkPipeline(execPlan, session, canUsePipeline,
                PlanFragment::setHasPaimonTableSink, false);
    }
}
