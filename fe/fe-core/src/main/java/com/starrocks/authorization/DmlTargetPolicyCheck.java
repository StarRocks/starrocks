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

package com.starrocks.authorization;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.HiveTable;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReportException;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.sql.analyzer.Authorizer;
import com.starrocks.sql.ast.DeleteStmt;
import com.starrocks.sql.ast.DmlStmt;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.MergeIntoStmt;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.TableRef;
import com.starrocks.sql.ast.UpdateStmt;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.Subquery;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * The security policies of an INSERT, UPDATE, DELETE or MERGE INTO target, for a statement from a client, as Trino
 * applies them (StatementAnalyzer):
 * <ul>
 *   <li>a column mask on the target refuses all four: UPDATE, DELETE and MERGE INTO read the target's rows to write
 *   them back or to match them, and a mask cannot be applied to that read without writing the masked values back
 *   or matching on them; Trino refuses an INSERT too;</li>
 *   <li>an INSERT under a row access policy writes only rows the policy lets its user see: InsertPlanner fails the
 *   statement on the first row it writes that the policy filters out. An INSERT that can replace or merge into
 *   rows already in the table is refused, as it could change rows the user may not see: INSERT OVERWRITE, an
 *   INSERT into a primary, unique or aggregate key table, and an INSERT into any table but a duplicate key, an
 *   Iceberg or a Hive one. So is an INSERT under a policy that cannot be checked on the rows the INSERT writes, as
 *   it stands before they are stored: one that reads other tables (a subquery) or an AUTO_INCREMENT column, which
 *   the storage fills in after the check;</li>
 *   <li>a row access policy on the target refuses UPDATE and MERGE INTO;</li>
 *   <li>a DELETE under a row access policy removes only the rows its user may see: DeleteAnalyzer applies the
 *   policy to the rows it reads. A DELETE that reads no rows, but hands its conditions to the storage (a
 *   duplicate, aggregate or unique key table), cannot have the policy applied and is refused.</li>
 * </ul>
 * The relations these statements read from (MERGE's source, UPDATE ... FROM, DELETE ... USING, subqueries) are
 * rewritten as a query's are (SecurityPolicyRewriteRule#markRelationsForRewrite). Statements the FE runs on its own
 * are not marked, and are not checked, as their queries are not rewritten.
 *
 * <p>The policies are looked up without audit: this only decides whether the statement may run. Where a policy is
 * applied (DeleteAnalyzer through SecurityPolicyRewriteRule, InsertPlanner), its own lookup is the audited one, so an
 * access controller that audits a policy hit (Ranger) records it once.
 */
public final class DmlTargetPolicyCheck {
    private DmlTargetPolicyCheck() {
    }

    public static void check(StatementBase statement, ConnectContext context) {
        if (!(statement instanceof DmlStmt) || !SecurityPolicyRewriteRule.isTargetUnderPolicy(statement)) {
            return;
        }
        if (context == null || context.getCurrentUserIdentity() == null) {
            return;
        }
        TableName table = targetName((DmlStmt) statement, context);
        if (table == null) {
            return;
        }

        String action = statement instanceof MergeIntoStmt ? "MERGE INTO"
                : statement instanceof UpdateStmt ? "UPDATE"
                : statement instanceof InsertStmt insert ? (insert.isOverwrite() ? "INSERT OVERWRITE" : "INSERT")
                : "DELETE";
        if (hasColumnMask(context, table)) {
            throw ErrorReportException.report(ErrorCode.ERR_ACCESS_DENIED_DML_UNDER_POLICY, action, table.toString(),
                    "column masking");
        }
        Expr rowAccess = Authorizer.getRowAccessPolicyWithoutAudit(context, table);
        if (rowAccess == null) {
            return;
        }
        if (statement instanceof DeleteStmt delete && delete.getQueryStatement() != null) {
            // DeleteAnalyzer applied the row access policy to the rows it deletes.
            return;
        }
        if (statement instanceof InsertStmt insert && !insert.isOverwrite() && appendsOnly(insert.getTargetTable())) {
            String unchecked = whyNotCheckableOnInsert(rowAccess, insert.getTargetTable());
            if (unchecked != null) {
                throw ErrorReportException.report(ErrorCode.ERR_ACCESS_DENIED_INSERT_UNDER_UNCHECKABLE_POLICY,
                        table.toString(), unchecked);
            }
            // InsertPlanner checks every row it writes against the row access policy.
            return;
        }
        throw ErrorReportException.report(ErrorCode.ERR_ACCESS_DENIED_DML_UNDER_POLICY, action, table.toString(),
                "row access");
    }

    /**
     * The table an INSERT, UPDATE, DELETE or MERGE INTO writes, or null when it writes no table (INSERT INTO FILES(),
     * into the blackhole table, or the INSERT of a CREATE TABLE AS SELECT, whose table is new).
     */
    public static TableName targetName(DmlStmt statement, ConnectContext context) {
        if (statement instanceof InsertStmt insert && (insert.useTableFunctionAsTargetTable()
                || insert.useBlackHoleTableAsTargetTable() || insert.isForCTAS())) {
            return null;
        }
        TableRef target = statement.getTableRef();
        if (target == null || target.getTableName() == null) {
            return null;
        }
        return new TableName(
                target.getCatalogName() == null ? context.getCurrentCatalog() : target.getCatalogName(),
                target.getDbName() == null ? context.getDatabase() : target.getDbName(),
                target.getTableName());
    }

    /** An INSERT into the table only adds rows: it never replaces or merges into a row already there. */
    private static boolean appendsOnly(Table table) {
        if (table instanceof OlapTable olap) {
            return olap.getKeysType() == KeysType.DUP_KEYS;
        }
        return table instanceof IcebergTable || table instanceof HiveTable;
    }

    /**
     * Why InsertPlanner cannot check the rows an INSERT writes into the table against this row access policy, or
     * null when it can. It evaluates the policy over each row as it stands before the table sink: a subquery would
     * have to be planned as a join into the INSERT, and an AUTO_INCREMENT column is still NULL there, as the sink
     * fills it in after the check.
     */
    public static String whyNotCheckableOnInsert(Expr rowAccess, Table table) {
        if (rowAccess.containsSubclass(Subquery.class)) {
            return "it reads other tables";
        }
        List<SlotRef> slots = new ArrayList<>();
        rowAccess.collect(SlotRef.class, slots);
        for (SlotRef slot : slots) {
            Column column = table == null ? null : table.getColumn(slot.getColumnName());
            if (column != null && column.isAutoIncrement()) {
                return "it reads the AUTO_INCREMENT column " + column.getName() + ", which the table fills in after "
                        + "the check";
            }
        }
        return null;
    }

    private static boolean hasColumnMask(ConnectContext context, TableName name) {
        Table table = GlobalStateMgr.getCurrentState().getMetadataMgr()
                .getTable(context, name.getCatalog(), name.getDb(), name.getTbl());
        if (table == null) {
            return false;
        }
        // The columns SecurityPolicyRewriteRule would mask.
        List<Column> columns = table.getBaseSchema().stream()
                .filter(c -> !c.getType().isUnknown()).filter(Column::isVisible).toList();
        Map<String, Expr> masking = Authorizer.getColumnMaskingPolicyWithoutAudit(context, name, columns);
        return masking != null && !masking.isEmpty();
    }
}
