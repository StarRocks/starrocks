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

import com.starrocks.catalog.Database;
import com.starrocks.catalog.InternalCatalog;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.catalog.UserIdentity;
import com.starrocks.load.rejected.RejectedRecordsTable;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.CatalogMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.MetadataMgr;
import com.starrocks.sql.analyzer.Authorizer;
import com.starrocks.sql.ast.expression.BinaryPredicate;
import com.starrocks.sql.ast.expression.BinaryType;
import com.starrocks.sql.ast.expression.BoolLiteral;
import com.starrocks.sql.ast.expression.CompoundPredicate;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.StringLiteral;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.List;

/**
 * Shared row-access-policy logic for the {@code _statistics_.rejected_records}
 * system table, consumed by every concrete {@link AccessController}
 * implementation (native, Ranger-StarRocks, Ranger-Hive).
 *
 * <p>Policy semantics:
 * <ul>
 *   <li>The built-in {@code root} user (identity equality with
 *       {@link UserIdentity#ROOT}) sees every row (returns {@code null},
 *       i.e. no predicate). The check is on the user identity, not
 *       on whether the current role grants {@code admin_priv}; users
 *       holding only the built-in admin roles
 *       ({@code db_admin}, {@code cluster_admin}, {@code user_admin},
 *       {@code security_admin}) take the next branch.</li>
 *   <li>Any other user, including admin-role holders, sees only rows
 *       whose {@code (target_database, target_table)} pair names a table
 *       or a materialized view of the default internal catalog they have
 *       {@code SELECT} on; a refresh logs the rejected rows of a
 *       materialized view under its name. A view never counts, even one
 *       that took the name of a target table that is gone. The policy is
 *       rendered as a compound {@code OR} of per-pair equality
 *       conjuncts.</li>
 *   <li>A user with {@code SELECT} on zero tables, or a query with no
 *       {@link ConnectContext} / no current user, gets a
 *       {@code BoolLiteral(false)} -- fail-closed so a forgotten identity
 *       cannot leak bad data.</li>
 * </ul>
 *
 * <p>This helper is the single source of truth for the policy. When a
 * future commit introduces a {@code has_table_privilege()} scalar SQL
 * function, only the body of {@link #buildPolicy} changes; callers still
 * get the same {@link Expr} shape back.
 *
 * <p><b>Performance note:</b> {@link #buildPolicy} enumerates every
 * table in every database in the default internal catalog and runs a
 * SELECT check by name per candidate ({@link Authorizer#checkTableAction},
 * or {@link Authorizer#checkMaterializedViewAction} for a materialized
 * view; plus, for the native access controller, a second check of each
 * grant it let through, see {@link SelectConfirmation}). Cost is therefore
 * O(#databases &times; #tables) per query against
 * {@code _statistics_.rejected_records}, and the resulting predicate
 * is a left-linear chain of {@code (db = 'x' AND table = 'y') OR ...}
 * whose depth scales with the number of SELECT-privileged tables.
 * Clusters with tens of thousands of user-owned tables should use a
 * dedicated reporting role whose grants are narrowed to only the
 * target tables, or else expect multi-second latency on the
 * rejected-records query and watch for expression-analysis stack usage
 * on the hot path. A cached enumeration + balanced OR tree is tracked
 * as follow-up work.
 */
public final class RejectedRecordsRowAccessPolicy {

    private static final Logger LOG = LogManager.getLogger(RejectedRecordsRowAccessPolicy.class);

    /**
     * A second check {@link #buildPolicy} runs on each table or materialized view that the {@code SELECT} check by
     * name let through, for an access controller whose check by name can return without a verdict. The native one
     * looks the object up by name and returns when it does not find one of that type (see
     * {@link NativeAccessController#checkObjectTypeAction}), so a table dropped while the policy enumerates them
     * would count as granted.
     */
    @FunctionalInterface
    public interface SelectConfirmation {
        /**
         * Throws unless the current user of {@code context} holds {@code SELECT} on {@code table} of {@code db}, a
         * table or a materialized view.
         */
        void confirm(ConnectContext context, Database db, Table table) throws AccessDeniedException;
    }

    private static final SelectConfirmation NO_CONFIRMATION = (context, db, table) -> {
    };

    private RejectedRecordsRowAccessPolicy() {
    }

    /**
     * @return {@code true} iff {@code tableName} refers to the
     *         {@code _statistics_.rejected_records} system table in the
     *         default internal catalog. Any other table (including Hive
     *         tables that happen to share the name) returns {@code false}
     *         so the access controller falls through to its own policy
     *         logic.
     */
    public static boolean matches(TableName tableName) {
        if (tableName == null) {
            return false;
        }
        // The catalog and privilege lookups take the internal catalog's name in any case, so a query naming
        // DEFAULT_CATALOG, or one run after SET CATALOG DEFAULT_CATALOG, reads this same table.
        String catalog = tableName.getCatalog();
        if (catalog != null && !CatalogMgr.isInternalCatalog(catalog)) {
            return false;
        }
        return RejectedRecordsTable.DATABASE_NAME.equals(tableName.getDb())
                && RejectedRecordsTable.TABLE_NAME.equals(tableName.getTbl());
    }

    /**
     * {@link #buildPolicy(ConnectContext, TableName, SelectConfirmation)} for an access controller whose
     * {@code SELECT} checks by name always decide, as Ranger's do.
     */
    public static Expr buildPolicy(ConnectContext context, TableName policyTableName) {
        return buildPolicy(context, policyTableName, NO_CONFIRMATION);
    }

    /**
     * Build the row access predicate to inject when a user queries
     * {@code _statistics_.rejected_records}.
     *
     * @param context the connect context running the query
     * @param policyTableName the {@code TableName} the policy rewrites;
     *                        used to qualify every {@link SlotRef} so the
     *                        outer {@link SecurityPolicyRewriteRule} wrap
     *                        references the correct subject table.
     * @param confirmation run on each table or materialized view the check
     *                     by name let through; only one it confirms is
     *                     kept.
     * @return an {@link Expr} to use as a {@code WHERE} predicate, or
     *         {@code null} to apply no filter (admin-only case).
     */
    public static Expr buildPolicy(ConnectContext context, TableName policyTableName,
                                   SelectConfirmation confirmation) {
        UserIdentity user = context != null ? context.getCurrentUserIdentity() : null;
        if (user != null && user.equals(UserIdentity.ROOT)) {
            return null;
        }
        if (context == null || user == null) {
            return new BoolLiteral(false);
        }

        List<TableName> accessible = enumerateAccessibleTables(context, confirmation);
        if (accessible.isEmpty()) {
            // Logging here is intentional -- a non-admin operator hitting
            // the table with zero SELECT-able targets almost always means
            // they forgot to grant privileges rather than that the result
            // set is genuinely empty.
            LOG.info("RejectedRecordsRowAccessPolicy: user {} has SELECT on 0 tables; "
                    + "returning BoolLiteral(false) for _statistics_.rejected_records query",
                    user);
            return new BoolLiteral(false);
        }
        return buildOrChain(policyTableName, accessible);
    }

    // Visible for tests; do not call in production.
    static Expr buildOrChain(TableName policyTableName, List<TableName> accessibleTables) {
        Expr combined = null;
        for (TableName target : accessibleTables) {
            Expr dbEq = new BinaryPredicate(BinaryType.EQ,
                    new SlotRef(policyTableName, "target_database"),
                    new StringLiteral(target.getDb()));
            Expr tblEq = new BinaryPredicate(BinaryType.EQ,
                    new SlotRef(policyTableName, "target_table"),
                    new StringLiteral(target.getTbl()));
            Expr pair = new CompoundPredicate(CompoundPredicate.Operator.AND, dbEq, tblEq);
            combined = (combined == null) ? pair
                    : new CompoundPredicate(CompoundPredicate.Operator.OR, combined, pair);
        }
        return combined;
    }

    /**
     * Iterate the default internal catalog and return every
     * {@code (db, table)} pair naming a table or a materialized view the
     * calling user has {@code SELECT} on. Uses the same
     * catch-the-denial idiom as {@code ViewsSystemTable} so a cluster
     * with many tables only pays the AuthorizationMgr's LoadingCache
     * lookup per table -- a linear in-memory scan.
     */
    private static List<TableName> enumerateAccessibleTables(ConnectContext context,
                                                             SelectConfirmation confirmation) {
        List<TableName> result = new ArrayList<>();
        String catalog = InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME;
        MetadataMgr metadataMgr = GlobalStateMgr.getCurrentState().getMetadataMgr();
        List<String> dbNames;
        try {
            dbNames = metadataMgr.listDbNames(context, catalog);
        } catch (Exception e) {
            LOG.warn("RejectedRecordsRowAccessPolicy: failed to list databases: {}", e.getMessage());
            return result;
        }
        for (String dbName : dbNames) {
            // Skip the system database itself so the policy never self-references.
            if (RejectedRecordsTable.DATABASE_NAME.equals(dbName)) {
                continue;
            }
            Database db = metadataMgr.getDb(context, catalog, dbName);
            if (db == null) {
                continue;
            }
            for (Table table : db.getTables()) {
                if (!isCandidate(table)) {
                    continue;
                }
                TableName candidate = new TableName(catalog, dbName, table.getName());
                try {
                    checkSelectByName(context, candidate, table);
                    confirmation.confirm(context, db, table);
                } catch (AccessDeniedException denied) {
                    continue;
                } catch (Exception e) {
                    LOG.debug("RejectedRecordsRowAccessPolicy: checking SELECT on {}.{} failed: {}",
                            dbName, candidate.getTbl(), e.getMessage());
                    continue;
                }
                // The table can be dropped or renamed while it is checked, and a grant on every table of the database
                // still confirms one that is gone. Keep the name only if it still names the table that was checked.
                if (!stillNames(db, candidate.getTbl(), table)) {
                    continue;
                }
                result.add(candidate);
            }
        }
        return result;
    }

    /**
     * Whether {@code table} is a candidate of the policy: a table or a materialized view, each checked with the
     * {@code SELECT} privilege of its own object type.
     * <ul>
     *   <li>Not a view: no load writes to one, so a view in a rejected row's target pair took the name of a table
     *       that is gone.</li>
     *   <li>Not a temporary table: the privilege lookup by name does not find it, or finds the table of the database
     *       that has the same name.</li>
     * </ul>
     */
    private static boolean isCandidate(Table table) {
        return (table.isTable() || table.isMaterializedView()) && !table.isTemporaryTable();
    }

    private static void checkSelectByName(ConnectContext context, TableName name, Table table)
            throws AccessDeniedException {
        if (table.isMaterializedView()) {
            Authorizer.checkMaterializedViewAction(context, name, PrivilegeType.SELECT);
        } else {
            Authorizer.checkTableAction(context, name, PrivilegeType.SELECT);
        }
    }

    /** Whether {@code name} still names {@code table} in {@code db}. */
    private static boolean stillNames(Database db, String name, Table table) {
        Table named = db.getTable(name);
        return named != null && named.getId() == table.getId();
    }
}
