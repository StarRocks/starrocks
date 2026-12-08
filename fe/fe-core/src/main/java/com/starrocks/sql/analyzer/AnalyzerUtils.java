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

package com.starrocks.sql.analyzer;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Joiner;
import com.google.common.base.Predicate;
import com.google.common.base.Predicates;
import com.google.common.base.Splitter;
import com.google.common.base.Strings;
import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Multimap;
import com.google.common.collect.Range;
import com.google.common.collect.Sets;
import com.starrocks.authorization.AccessDeniedException;
import com.starrocks.authorization.ObjectType;
import com.starrocks.authorization.PrivilegeType;
import com.starrocks.catalog.AggregateFunction;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.ExpressionRangePartitionInfo;
import com.starrocks.catalog.Function;
import com.starrocks.catalog.FunctionName;
import com.starrocks.catalog.FunctionSet;
import com.starrocks.catalog.IcebergTable;
import com.starrocks.catalog.InternalCatalog;
import com.starrocks.catalog.ListPartitionInfo;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.PaimonTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.PartitionInfo;
import com.starrocks.catalog.PartitionKey;
import com.starrocks.catalog.SqlFunction;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.TableName;
import com.starrocks.catalog.system.SystemTable;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.FeConstants;
import com.starrocks.common.Pair;
import com.starrocks.common.util.DateUtils;
import com.starrocks.common.util.PartitionTimeUtils;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.credential.CloudConfiguration;
import com.starrocks.credential.CloudType;
import com.starrocks.lake.LakeMaterializedView;
import com.starrocks.lake.LakeTable;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.CatalogMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.server.StorageVolumeMgr;
import com.starrocks.service.PartitionMeasure;
import com.starrocks.sql.ast.AddPartitionClause;
import com.starrocks.sql.ast.AstTraverser;
import com.starrocks.sql.ast.AstVisitorExtendInterface;
import com.starrocks.sql.ast.CTERelation;
import com.starrocks.sql.ast.ColumnDef;
import com.starrocks.sql.ast.DeleteStmt;
import com.starrocks.sql.ast.DistributionDesc;
import com.starrocks.sql.ast.ExpressionPartitionDesc;
import com.starrocks.sql.ast.FileTableFunctionRelation;
import com.starrocks.sql.ast.GroupByClause;
import com.starrocks.sql.ast.InsertStmt;
import com.starrocks.sql.ast.JoinRelation;
import com.starrocks.sql.ast.ListPartitionDesc;
import com.starrocks.sql.ast.MergeIntoStmt;
import com.starrocks.sql.ast.MergeWhenClause;
import com.starrocks.sql.ast.MergeWhenMatchedUpdateClause;
import com.starrocks.sql.ast.MergeWhenNotMatchedInsertClause;
import com.starrocks.sql.ast.MultiItemListPartitionDesc;
import com.starrocks.sql.ast.NormalizedTableFunctionRelation;
import com.starrocks.sql.ast.OrderByElement;
import com.starrocks.sql.ast.ParseNode;
import com.starrocks.sql.ast.PartitionDesc;
import com.starrocks.sql.ast.PartitionKeyDesc;
import com.starrocks.sql.ast.PartitionValue;
import com.starrocks.sql.ast.PivotRelation;
import com.starrocks.sql.ast.QualifiedName;
import com.starrocks.sql.ast.QueryPeriod;
import com.starrocks.sql.ast.QueryRelation;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.RangePartitionDesc;
import com.starrocks.sql.ast.Relation;
import com.starrocks.sql.ast.SelectListItem;
import com.starrocks.sql.ast.SelectRelation;
import com.starrocks.sql.ast.SetOperationRelation;
import com.starrocks.sql.ast.SingleRangePartitionDesc;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.ast.SubqueryRelation;
import com.starrocks.sql.ast.TableFunctionRelation;
import com.starrocks.sql.ast.TableRef;
import com.starrocks.sql.ast.TableRelation;
import com.starrocks.sql.ast.UnionRelation;
import com.starrocks.sql.ast.UpdateStmt;
import com.starrocks.sql.ast.ValuesRelation;
import com.starrocks.sql.ast.ViewRelation;
import com.starrocks.sql.ast.expression.AnalyticExpr;
import com.starrocks.sql.ast.expression.CastExpr;
import com.starrocks.sql.ast.expression.CompoundPredicate;
import com.starrocks.sql.ast.expression.DateLiteral;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprToSql;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.ast.expression.FieldReference;
import com.starrocks.sql.ast.expression.FunctionCallExpr;
import com.starrocks.sql.ast.expression.GroupingFunctionCallExpr;
import com.starrocks.sql.ast.expression.IntLiteral;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.MaxLiteral;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.ast.expression.StringLiteral;
import com.starrocks.sql.ast.expression.Subquery;
import com.starrocks.sql.ast.expression.TimestampArithmeticExpr.TimeUnit;
import com.starrocks.sql.common.ErrorType;
import com.starrocks.sql.common.MetaUtils;
import com.starrocks.sql.common.PCell;
import com.starrocks.sql.common.PCellSortedSet;
import com.starrocks.sql.common.PListCell;
import com.starrocks.sql.common.StarRocksPlannerException;
import com.starrocks.sql.optimizer.operator.scalar.CallOperator;
import com.starrocks.sql.optimizer.operator.scalar.CastOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.parser.NodePosition;
import com.starrocks.sql.parser.ParsingException;
import com.starrocks.statistic.StatsConstants;
import com.starrocks.storagevolume.StorageVolume;
import com.starrocks.thrift.TFunctionBinaryType;
import com.starrocks.type.ArrayType;
import com.starrocks.type.BooleanType;
import com.starrocks.type.DateType;
import com.starrocks.type.InvalidType;
import com.starrocks.type.MapType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.ScalarType;
import com.starrocks.type.StructField;
import com.starrocks.type.StructType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeFactory;
import org.apache.commons.lang3.StringUtils;
import org.apache.iceberg.SnapshotRef;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.stream.Collectors;

import static com.starrocks.sql.parser.ErrorMsgProxy.PARSER_ERROR_MSG;
import static com.starrocks.statistic.StatsConstants.STATISTICS_DB_NAME;

public class AnalyzerUtils {
    private static final Logger LOG = LogManager.getLogger(AnalyzerUtils.class);

    /**
     * Whether a table created without an explicit {@code DISTRIBUTED BY} clause should default to
     * range distribution. A materialized view asks
     * {@link #isEnableMvRangeDistribution(ConnectContext)} instead, which answers under a stricter
     * rule.
     */
    public static boolean isEnableRangeDistribution(ConnectContext connectContext) {
        return isRangeDistributionEnabledByClusterDefault() || isRangeDistributionEnabledBySession(connectContext);
    }

    /**
     * The same question for an asynchronous materialized view, whose cluster default additionally
     * requires {@code enable_mv_range_distribution} -- a cluster can therefore adopt
     * range-distributed tables while its materialized views stay on the previous default
     * distribution. Range distribution has no {@code DISTRIBUTED BY} syntax, so with that
     * config off the per-session opt-in below is the only remaining way to ask for it.
     */
    public static boolean isEnableMvRangeDistribution(ConnectContext connectContext) {
        return (Config.enable_mv_range_distribution && isRangeDistributionEnabledByClusterDefault())
                || isRangeDistributionEnabledBySession(connectContext);
    }

    // Range distribution comes with dynamic tablet split/merge, which is only functional in
    // shared-data mode, so the cluster default is scoped to that run mode as well as to the config.
    private static boolean isRangeDistributionEnabledByClusterDefault() {
        return Config.enable_range_distribution && RunMode.isSharedDataMode();
    }

    // An explicit per-session opt-in, so unlike the cluster default it applies in any run mode, and
    // a null context (no session to read, e.g. a replayed or internally issued statement) means no
    // opt-in.
    private static boolean isRangeDistributionEnabledBySession(ConnectContext connectContext) {
        return connectContext != null && connectContext.getSessionVariable().isEnableRangeDistribution();
    }

    // The partition format supported by date_trunc
    public static final Set<String> DATE_TRUNC_SUPPORTED_PARTITION_FORMAT =
            ImmutableSet.of("minute", "hour", "day", "month", "year");
    // The partition format supported by time_slice
    public static final Set<String> TIME_SLICE_SUPPORTED_PARTITION_FORMAT =
            ImmutableSet.of("minute", "hour", "day", "month", "year");
    // The partition format supported by mv date_trunc
    public static final Set<String> MV_DATE_TRUNC_SUPPORTED_PARTITION_FORMAT =
            ImmutableSet.of("minute", "hour", "day", "week", "month", "year");

    public static final String DEFAULT_PARTITION_NAME_PREFIX = "p";

    public static final String PARTITION_NAME_PREFIX_SPLIT = "_";

    public static String getOrDefaultDatabase(String dbName, ConnectContext context) {
        if (Strings.isNullOrEmpty(dbName)) {
            dbName = context.getDatabase();
            if (Strings.isNullOrEmpty(dbName)) {
                ErrorReport.reportSemanticException(ErrorCode.ERR_NO_DB_ERROR);
            }
        }

        return dbName;
    }

    public static void verifyNoAggregateFunctions(Expr expression, String clause) {
        List<FunctionCallExpr> functions = Lists.newArrayList();
        expression.collectAll((Predicate<Expr>) arg -> arg instanceof FunctionCallExpr &&
                ((FunctionCallExpr) arg).getFn() instanceof AggregateFunction, functions);
        if (!functions.isEmpty()) {
            throw new SemanticException(clause + " clause cannot contain aggregations", expression.getPos());
        }
    }

    public static void verifyNoWindowFunctions(Expr expression, String clause) {
        List<AnalyticExpr> functions = Lists.newArrayList();
        expression.collectAll((Predicate<Expr>) arg -> arg instanceof AnalyticExpr, functions);
        if (!functions.isEmpty()) {
            throw new SemanticException(clause + " clause cannot contain window function", expression.getPos());
        }
    }

    public static void verifyNoGroupingFunctions(Expr expression, String clause) {
        List<GroupingFunctionCallExpr> calls = Lists.newArrayList();
        expression.collectAll((Predicate<Expr>) arg -> arg instanceof GroupingFunctionCallExpr, calls);
        if (!calls.isEmpty()) {
            throw new SemanticException(clause + " clause cannot contain grouping", expression.getPos());
        }
    }

    public static void verifyNoSubQuery(Expr expression, String clause) {
        List<Subquery> calls = Lists.newArrayList();
        expression.collectAll((Predicate<Expr>) arg -> arg instanceof Subquery, calls);
        if (!calls.isEmpty()) {
            throw new SemanticException(clause + " clause cannot contain subquery", expression.getPos());
        }
    }

    public static boolean isAggregate(List<FunctionCallExpr> aggregates, List<Expr> groupByExpressions) {
        return !aggregates.isEmpty() || !groupByExpressions.isEmpty();
    }

    public static Function getDBUdfFunction(ConnectContext context, FunctionName fnName,
                                            Type[] argTypes) {
        String dbName = fnName.getDb();
        if (StringUtils.isEmpty(dbName)) {
            dbName = context.getDatabase();
        }

        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbName);
        if (db == null) {
            return null;
        }

        Function search = new Function(fnName, argTypes, InvalidType.INVALID, false);
        Function fn = db.getFunction(search, Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);

        if (fn != null) {
            try {
                Authorizer.checkFunctionAction(context, db, fn, PrivilegeType.USAGE);
            } catch (AccessDeniedException e) {
                AccessDeniedException.reportAccessDenied(
                        InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME,
                        context.getCurrentUserIdentity(), context.getCurrentRoleIds(),
                        PrivilegeType.USAGE.name(), ObjectType.FUNCTION.name(), fn.getSignature());
            }
        }

        return fn;
    }

    private static Function getGlobalUdfFunction(ConnectContext context, FunctionName fnName, Type[] argTypes) {
        Function search = new Function(fnName, argTypes, InvalidType.INVALID, false);
        Function fn = context.getGlobalStateMgr().getGlobalFunctionMgr()
                .getFunction(search, Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);
        if (fn != null) {
            try {
                Authorizer.checkGlobalFunctionAction(context, fn, PrivilegeType.USAGE);
            } catch (AccessDeniedException e) {
                AccessDeniedException.reportAccessDenied(
                        InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME,
                        context.getCurrentUserIdentity(), context.getCurrentRoleIds(),
                        PrivilegeType.USAGE.name(), ObjectType.GLOBAL_FUNCTION.name(), fn.getSignature());
            }
        }

        return fn;
    }

    public static Function getUdfFunction(ConnectContext context, FunctionName fnName, Type[] argTypes) {
        Function fn = getDBUdfFunction(context, fnName, argTypes);
        if (fn == null && context.getGlobalStateMgr() != null) {
            fn = getGlobalUdfFunction(context, fnName, argTypes);
        }
        if (fn != null) {
            if (!Config.enable_udf) {
                throw new StarRocksPlannerException(
                        "UDF is not enabled in FE, please configure enable_udf=true in fe/conf/fe.conf",
                        ErrorType.USER_ERROR);
            }
        }
        return fn;
    }

    public static boolean isPresignedBuiltin(Function fn) {
        return fn != null && fn.getBinaryType() == TFunctionBinaryType.BUILTIN
                && (FunctionSet.GET_PRESIGNED_URL.equalsIgnoreCase(fn.functionName())
                || FunctionSet.GET_PRESIGNED_FILE.equalsIgnoreCase(fn.functionName()));
    }

    public static boolean containsPresignedFunction(ParseNode node) {
        PresignedFunctionFinder finder = new PresignedFunctionFinder();
        finder.visit(node);
        return finder.found;
    }

    private static class PresignedFunctionFinder extends AstTraverser<Void, Void> {
        private boolean found;

        @Override
        public Void visitFunctionCall(FunctionCallExpr expr, Void context) {
            if (isPresignedBuiltin(expr.getFn())) {
                found = true;
            }
            // SQL UDF bodies are not expression children; inspect them too so cached plans cannot skip
            // storage volume authorization or retain stale credentials for nested presign calls.
            if (expr.getFn() instanceof SqlFunction sqlFunction
                    && sqlFunction.getAnalyzeExpr() != null) {
                visit(sqlFunction.getAnalyzeExpr(), context);
            }
            return super.visitExpression(expr, context);
        }
    }

    /**
     * Looks up the builtin GET_PRESIGNED_URL or GET_PRESIGNED_FILE for a call. Both sign with the credentials of a
     * storage volume, so, like {@link #getUdfFunction}, the lookup also authorizes: the volume is resolved, the
     * caller needs USAGE on it, and its cloud configuration is bound to a per-call copy of the function, which
     * carries it to the BE in {@code TFunction.cloud_configuration}.
     *
     * <p>The volume's LOCATIONS are deliberately not consulted: the functions sign any absolute object URI with the
     * volume's credentials.
     *
     * <p>This has to run before the generic builtin lookup, which would return the shared, unbound builtin. The
     * presign builtins declare no named arguments, so the named-argument lookups cannot resolve them either.
     *
     * @return the bound function, or null if the call is not a presign call or matches no presign overload, in
     * which case a user function that shares the name can still be found
     */
    public static Function getPresignedFunction(ConnectContext context, FunctionCallExpr node, Type[] argTypes) {
        String fnName = node.getFunctionName();
        if (!FunctionSet.GET_PRESIGNED_URL.equalsIgnoreCase(fnName)
                && !FunctionSet.GET_PRESIGNED_FILE.equalsIgnoreCase(fnName)) {
            return null;
        }
        Function fn = ExprUtils.getBuiltinFunction(fnName, argTypes, Function.CompareMode.IS_NONSTRICT_SUPERTYPE_OF);
        if (fn == null) {
            return null;
        }
        String displayName = fn.functionName().toUpperCase(Locale.ROOT);

        // The lookup accepts anything that can be cast implicitly; these functions are stricter about it.
        Type targetType = argTypes[1];
        if (FunctionSet.GET_PRESIGNED_FILE.equalsIgnoreCase(fnName)) {
            // GET_PRESIGNED_FILE
            if (!targetType.isFileType() && !targetType.isNull()) {
                throw new SemanticException(String.format("%s requires a FILE as its second argument, but got %s",
                        displayName, targetType.toSql()), node.getPos());
            }
        } else {
            // GET_PREDIGNED_URL
            if (!targetType.isStringType() && !targetType.isNull()) {
                throw new SemanticException(String.format("%s requires a string URI as its second argument, but got %s",
                        displayName, targetType.toSql()), node.getPos());
            }
        }

        // check expiration argument
        if (argTypes.length > 2 && !argTypes[2].isIntegerType() && !argTypes[2].isNull()) {
            throw new SemanticException(String.format(
                    "%s requires an integer expiration time in seconds, but got %s; use CAST to convert it",
                    displayName, argTypes[2].toSql()), node.getPos());
        }

        Expr volumeExpr = node.getChild(0);
        if (!(volumeExpr instanceof StringLiteral)) {
            throw new SemanticException(String.format(
                    "%s requires the storage volume name to be a non-NULL string literal", displayName),
                    node.getPos());
        }
        String volumeName = ((StringLiteral) volumeExpr).getStringValue();

        StorageVolume volume = GlobalStateMgr.getCurrentState().getStorageVolumeMgr().getStorageVolumeByName(volumeName);
        if (volume == null) {
            throw new SemanticException(String.format("%s: storage volume '%s' does not exist",
                    displayName, volumeName), node.getPos());
        }
        if (StorageVolumeMgr.BUILTIN_STORAGE_VOLUME.equals(volumeName)) {
            throw new SemanticException(String.format("%s cannot use the builtin storage volume '%s'",
                    displayName, volumeName), node.getPos());
        }
        try {
            Authorizer.checkStorageVolumeAction(context, volumeName, PrivilegeType.USAGE);
        } catch (AccessDeniedException e) {
            AccessDeniedException.reportAccessDenied(null, context.getCurrentUserIdentity(), context.getCurrentRoleIds(),
                    PrivilegeType.USAGE.name(), ObjectType.STORAGE_VOLUME.name(), volumeName);
        }
        if (!Boolean.TRUE.equals(volume.getEnabled())) {
            throw new SemanticException(String.format("%s: storage volume '%s' is disabled",
                    displayName, volumeName), node.getPos());
        }
        CloudConfiguration cloudConfiguration = volume.getCloudConfiguration();
        if (!StorageVolume.StorageVolumeType.S3.toString().equals(volume.getType()) || cloudConfiguration == null
                || cloudConfiguration.getCloudType() != CloudType.AWS) {
            throw new SemanticException(String.format(
                    "%s only supports S3 storage volumes, but storage volume '%s' has type %s",
                    displayName, volumeName, volume.getType()), node.getPos());
        }

        // The builtin is a shared singleton: bind the credentials to a copy that belongs to this call.
        Function bound = fn.copy();
        bound.setCloudConfiguration(cloudConfiguration);
        return bound;
    }

    // Get all the db used, the query needs to add locks to them
    public static Map<String, Database> collectAllDatabase(ConnectContext context, StatementBase statementBase) {
        Map<String, Database> dbs = Maps.newHashMap();
        new AnalyzerUtils.DBCollector(dbs, context).visit(statementBase);
        return dbs;
    }

    public static boolean isStatisticsJob(ConnectContext context, StatementBase stmt) {
        Map<String, Database> dbs = collectAllDatabase(context, stmt);
        return dbs.values().stream().anyMatch(db -> STATISTICS_DB_NAME.equals(db.getFullName()));
    }

    public static CallOperator getCallOperator(ScalarOperator operator) {
        if (operator instanceof CastOperator) {
            return getCallOperator(operator.getChild(0));
        } else if (operator instanceof CallOperator) {
            return (CallOperator) operator;
        }
        return null;
    }

    /**
     * Gather conjuncts from this expr and return them in a list.
     * A conjunct is an expr that returns a boolean, e.g., Predicates, function calls,
     * SlotRefs, etc. Hence, this method is placed here and not in Predicate.
     */
    public static List<Expr> extractConjuncts(Expr root) {
        List<Expr> conjuncts = Lists.newArrayList();
        if (null == root) {
            return conjuncts;
        }

        extractConjunctsImpl(root, conjuncts);
        return conjuncts;
    }

    private static void extractConjunctsImpl(Expr root, List<Expr> conjuncts) {
        if (!(root instanceof CompoundPredicate)) {
            conjuncts.add(root);
            return;
        }

        CompoundPredicate cpe = (CompoundPredicate) root;
        if (!CompoundPredicate.Operator.AND.equals(cpe.getOp())) {
            conjuncts.add(root);
            return;
        }

        extractConjunctsImpl(cpe.getChild(0), conjuncts);
        extractConjunctsImpl(cpe.getChild(1), conjuncts);
    }

    /**
     * Flatten AND/OR tree
     */
    public static List<Expr> flattenPredicate(Expr root) {
        List<Expr> children = Lists.newArrayList();
        if (null == root) {
            return children;
        }

        flattenPredicate(root, children);
        return children;
    }

    private static void flattenPredicate(Expr root, List<Expr> children) {
        Queue<Expr> q = Lists.newLinkedList();
        q.add(root);
        while (!q.isEmpty()) {
            Expr head = q.poll();
            if (head instanceof CompoundPredicate &&
                    (((CompoundPredicate) head).getOp() == CompoundPredicate.Operator.AND ||
                            ((CompoundPredicate) head).getOp() == CompoundPredicate.Operator.OR)) {
                q.addAll(head.getChildren());
            } else {
                children.add(head);
            }
        }
    }

    /**
     * Shallow copy the table object for query purpose
     */
    public static OlapTable getShadowCopyTable(OlapTable olapTable) {
        OlapTable copiedTable;
        if (olapTable instanceof LakeMaterializedView) {
            copiedTable = new LakeMaterializedView();
        } else if (olapTable instanceof MaterializedView) {
            copiedTable = new MaterializedView();
        } else if (olapTable instanceof LakeTable) {
            copiedTable = new LakeTable();
        } else {
            copiedTable = new OlapTable();
        }

        olapTable.copyOnlyForQuery(copiedTable);
        return copiedTable;
    }

    private static class DBCollector implements AstVisitorExtendInterface<Void, Void> {
        private final Map<String, Database> dbs;
        private final ConnectContext session;

        public DBCollector(Map<String, Database> dbs, ConnectContext session) {
            this.dbs = dbs;
            this.session = session;
        }

        @Override
        public Void visitInsertStatement(InsertStmt node, Void context) {
            TableName tableName = TableName.fromTableRef(node.getTableRef());
            getDB(tableName);
            return visit(node.getQueryStatement());
        }

        @Override
        public Void visitUpdateStatement(UpdateStmt node, Void context) {
            TableName tableName = TableName.fromTableRef(node.getTableRef());
            getDB(tableName);
            //If support DML operations through query results in the future,
            //need to add the corresponding `visit(node.getQueryStatement())`
            return null;
        }

        @Override
        public Void visitDeleteStatement(DeleteStmt node, Void context) {
            TableName tableName = TableName.fromTableRef(node.getTableRef());
            getDB(tableName);
            //If support DML operations through query results in the future,
            //need to add the corresponding `visit(node.getQueryStatement())`
            return null;
        }

        @Override
        public Void visitMergeIntoStatement(MergeIntoStmt node, Void context) {
            TableName tableName = TableName.fromTableRef(node.getTableRef());
            getDB(tableName);
            if (node.getQueryStatement() != null) {
                return visit(node.getQueryStatement());
            }
            return null;
        }

        @Override
        public Void visitQueryStatement(QueryStatement node, Void context) {
            return visit(node.getQueryRelation());
        }

        @Override
        public Void visitSelect(SelectRelation node, Void context) {
            if (node.hasWithClause()) {
                node.getCteRelations().forEach(this::visit);
            }

            return visit(node.getRelation());
        }

        @Override
        public Void visitSubqueryRelation(SubqueryRelation node, Void context) {
            return visit(node.getQueryStatement());
        }

        public Void visitView(ViewRelation node, Void context) {
            getDB(node.getName());
            return visit(node.getQueryStatement(), context);
        }

        @Override
        public Void visitSetOp(SetOperationRelation node, Void context) {
            if (node.hasWithClause()) {
                node.getCteRelations().forEach(this::visit);
            }
            node.getRelations().forEach(this::visit);
            return null;
        }

        @Override
        public Void visitJoin(JoinRelation node, Void context) {
            visit(node.getLeft());
            visit(node.getRight());
            return null;
        }

        @Override
        public Void visitCTE(CTERelation node, Void context) {
            return visit(node.getCteQueryStatement());
        }

        @Override
        public Void visitTable(TableRelation node, Void context) {
            getDB(node.getName());
            return null;
        }

        private void getDB(TableName tableName) {
            String catalog = Strings.isNullOrEmpty(tableName.getCatalog()) ? session.getCurrentCatalog() :
                    tableName.getCatalog();
            String dbName = Strings.isNullOrEmpty(tableName.getDb()) ? session.getDatabase() : tableName.getDb();

            if (Strings.isNullOrEmpty(catalog)) {
                return;
            }

            if (Strings.isNullOrEmpty(dbName)) {
                return;
            }

            if (!CatalogMgr.isInternalCatalog(catalog)) {
                return;
            }

            Database db = session.getGlobalStateMgr().getLocalMetastore().getDb(dbName);
            if (db == null) {
                return;
            }
            dbs.put(db.getFullName(), db);
        }
    }

    // Get all the selected table columns
    public static Map<TableName, Set<String>> collectAllSelectTableColumns(StatementBase statementBase) {
        SelectTableColumnCollector selectTableColumnCollector = null;
        if (statementBase instanceof UpdateStmt) {
            selectTableColumnCollector = new UpdateStmtSelectTableColumnCollector((UpdateStmt) statementBase);
        } else {
            selectTableColumnCollector = new SelectTableColumnCollector();
        }
        selectTableColumnCollector.visit(statementBase);
        return selectTableColumnCollector.getTableColumns();
    }

    private static class UpdateStmtSelectTableColumnCollector extends SelectTableColumnCollector {

        private Table updateTable;
        private TableName updateTableName;

        public UpdateStmtSelectTableColumnCollector(UpdateStmt updateStmt) {
            this.updateTable = updateStmt.getTable();
            TableRef tableRef = updateStmt.getTableRef();
            this.updateTableName = new TableName(tableRef.getCatalogName(), tableRef.getDbName(),
                    tableRef.getTableName(), tableRef.getPos());
        }

        @Override
        public Void visitSelect(SelectRelation node, Void context) {
            Relation relation = node.getRelation();
            doVisitSelect(node);
            if (relation instanceof ValuesRelation) {
                return null;
            }
            if (node.hasWithClause()) {
                node.getCteRelations().forEach(this::visit);
            }

            if (node.getOrderBy() != null) {
                for (OrderByElement orderByElement : node.getOrderBy()) {
                    visit(orderByElement.getExpr());
                }
            }

            // In the UpdateStatement, columns other than those in the assignment are taken as outputExpression for
            // the SelectRelation (even if these columns are not mentioned in the SQL),
            // which is not inline with expectations.
            boolean skipOutputExpr = (relation instanceof JoinRelation) ||
                    (relation instanceof TableRelation && ((TableRelation) relation).getTable().equals(updateTable));
            if (node.getOutputExpression() != null) {
                if (skipOutputExpr) {
                    node.getOutputExpression().stream()
                            .filter(expr -> !(expr instanceof SlotRef && ((SlotRef) expr).getQualifiedName() == null &&
                                    ((SlotRef) expr).getTblNameWithoutAnalyzed().equals(updateTableName)))
                            .forEach(this::visit);
                } else {
                    node.getOutputExpression().forEach(this::visit);
                }
            }

            if (node.getPredicate() != null) {
                visit(node.getPredicate());
            }

            if (node.getGroupBy() != null) {
                node.getGroupBy().forEach(this::visit);
            }

            if (node.getAggregate() != null) {
                node.getAggregate().forEach(this::visit);
            }

            if (node.getHaving() != null) {
                visit(node.getHaving());
            }

            return visit(node.getRelation());
        }
    }

    private static class SelectTableColumnCollector extends AstTraverser<Void, Void> {
        protected Map<TableName, Set<String>> tableColumns;
        protected Map<String, TableName> aliasMap;
        protected Set<TableName> ctes;
        protected Set<TableName> realTableAndViews;

        public SelectTableColumnCollector() {
            this.tableColumns = Maps.newHashMap();
            this.aliasMap = Maps.newHashMap();
            this.ctes = Sets.newHashSet();
            this.realTableAndViews = Sets.newHashSet();
        }

        public Map<TableName, Set<String>> getTableColumns() {
            Map<TableName, Set<String>> added = Maps.newHashMap();
            Iterator<TableName> iterator = tableColumns.keySet().iterator();
            while (iterator.hasNext()) {
                TableName next = iterator.next();
                if (aliasMap.containsKey(next.getTbl())) {
                    Set<String> columns = tableColumns.get(next);
                    iterator.remove();
                    added.put(aliasMap.get(next.getTbl()), columns);
                }
            }
            tableColumns.putAll(added);
            for (TableName cte : ctes) {
                // policy rewrite node tblName maybe real Table/View
                if (!realTableAndViews.contains(cte)) {
                    tableColumns.remove(cte);
                }
            }
            return tableColumns;
        }

        @Override
        public Void visitCTE(CTERelation node, Void context) {
            ctes.add(node.getResolveTableName());
            return super.visitCTE(node, context);
        }

        @Override
        public Void visitSubqueryRelation(SubqueryRelation node, Void context) {
            ctes.add(node.getResolveTableName());
            return super.visitSubqueryRelation(node, context);
        }

        @Override
        public Void visitTableFunction(TableFunctionRelation node, Void context) {
            // TableFunctionRelation is also a subquery
            ctes.add(node.getAlias());
            node.getChildExpressions().forEach(this::visit);
            return super.visitTableFunction(node, context);
        }

        /**
         * treat {@link NormalizedTableFunctionRelation} as JoinRelation
         **/
        @Override
        public Void visitNormalizedTableFunction(NormalizedTableFunctionRelation node, Void context) {
            return super.visitJoin(node, context);
        }

        private void visitTableAndView(TableName alias, TableName realName, boolean createByPolicyRewritten) {
            // `select ... from t1 t2` TableRelation's name is t1, alias is t2
            // but in SlotRef, tblName would be table's alias instead of name.
            // So in last stage, should find slotRef's realTableName
            if (alias != null) {
                aliasMap.put(alias.getTbl(), realName);
            }
            if (!createByPolicyRewritten) {
                realTableAndViews.add(realName);
            } else {
                // policy rewritten node should be invisible for user (treated as cte)
                ctes.add(realName);
            }
        }

        @Override
        public Void visitTable(TableRelation node, Void context) {
            visitTableAndView(node.getAlias(), node.getName(), node.isCreateByPolicyRewritten());
            return super.visitTable(node, context);
        }

        @Override
        public Void visitView(ViewRelation node, Void context) {
            visitTableAndView(node.getAlias(), node.getName(), node.isCreateByPolicyRewritten());
            // block view definition drill-down
            return null;
        }

        // find all TableRelations or ViewRelations in 'select * from ...'
        private void fillStarRelation(Relation relation, Set<TableName> starRelationNames) {
            if (relation instanceof TableRelation || relation instanceof ViewRelation) {
                // except virtual relation like FileTableFunctionRelation
                if (!(relation instanceof FileTableFunctionRelation)) {
                    starRelationNames.add(relation.getResolveTableName());
                }
            } else if (relation instanceof JoinRelation) {
                JoinRelation joinRelation = (JoinRelation) relation;
                fillStarRelation(joinRelation.getLeft(), starRelationNames);
                fillStarRelation(joinRelation.getRight(), starRelationNames);
            }
        }

        protected void doVisitSelect(SelectRelation node) {
            Relation relation = node.getRelation();
            if (node.getOutputExpression().stream().allMatch(FieldReference.class::isInstance)) {
                Set<TableName> starRelationNames = Sets.newHashSet();
                fillStarRelation(relation, starRelationNames);
                starRelationNames.forEach(name -> put(name, "*"));
            }
        }

        @Override
        public Void visitSelect(SelectRelation node, Void context) {
            doVisitSelect(node);
            if (node.getRelation() instanceof ValuesRelation) {
                return null;
            }
            return super.visitSelect(node, context);
        }

        protected void put(TableName tableName, String column) {
            tableColumns.compute(tableName, (k, v) -> {
                if (v == null) {
                    HashSet<String> strings = new HashSet<>();
                    strings.add(column);
                    return strings;
                } else {
                    v.add(column);
                    return v;
                }
            });
        }

        @Override
        public Void visitSlot(SlotRef slotRef, Void context) {
            // filter _LAMBDA_TABLE && alias SlotRef
            if (!slotRef.isFromLambda() && slotRef.getTblNameWithoutAnalyzed() != null) {
                // when used `slotRef.getColumnName()`, it would like c2.c2_sub1 instead of c2 for struct data type
                // so finally use `slotRef.getLabel()`
                put(slotRef.getTblNameWithoutAnalyzed(), slotRef.getLabel().replace("`", ""));
            }
            return null;
        }

    }

    //Get all the table used
    public static Map<TableName, Table> collectAllTable(StatementBase statementBase) {
        Map<TableName, Table> tables = Maps.newHashMap();
        new AnalyzerUtils.TableCollector(tables).visit(statementBase);
        return tables;
    }

    private static class TableCollector extends AstTraverser<Void, Void> {
        protected Map<TableName, Table> tables;
        private final Deque<Set<String>> cteNameScopes = new ArrayDeque<>();
        private final Deque<Boolean> recursiveCteScopes = new ArrayDeque<>();

        public TableCollector() {
            this.tables = Maps.newHashMap();
        }

        public TableCollector(Map<TableName, Table> dbs) {
            this.tables = dbs;
        }

        // ---------------------------------------- Query Statement --------------------------------------------------------------

        @Override
        public Void visitQueryStatement(QueryStatement statement, Void context) {
            return visit(statement.getQueryRelation());
        }

        @Override
        public Void visitSelect(SelectRelation node, Void context) {
            if (!node.hasWithClause()) {
                Void result = super.visitSelect(node, context);
                visitParserOwnedExpressions(node, context);
                return result;
            }
            cteNameScopes.push(new HashSet<>());
            recursiveCteScopes.push(node.isHasRecursiveCTE());
            try {
                Void result = super.visitSelect(node, context);
                visitParserOwnedExpressions(node, context);
                return result;
            } finally {
                recursiveCteScopes.pop();
                cteNameScopes.pop();
            }
        }

        protected void visitParserOwnedExpressions(SelectRelation node, Void context) {
        }

        protected boolean shouldVisitParserOwnedFields() {
            return false;
        }

        private void visitParserOwnedDmlClauses(List<CTERelation> cteRelations, Void context, Runnable clauses) {
            if (!shouldVisitParserOwnedFields()) {
                return;
            }
            if (cteRelations == null || cteRelations.isEmpty()) {
                clauses.run();
                return;
            }
            cteNameScopes.push(new HashSet<>());
            recursiveCteScopes.push(false);
            try {
                for (CTERelation cteRelation : cteRelations) {
                    visit(cteRelation, context);
                }
                clauses.run();
            } finally {
                recursiveCteScopes.pop();
                cteNameScopes.pop();
            }
        }

        private void visitRelations(List<Relation> relations, Void context) {
            if (relations != null) {
                for (Relation relation : relations) {
                    visit(relation, context);
                }
            }
        }

        private void visitIfPresent(ParseNode node, Void context) {
            if (node != null) {
                visit(node, context);
            }
        }

        private void visitMergeWhenClauses(List<MergeWhenClause> whenClauses, Void context) {
            if (whenClauses == null) {
                return;
            }
            for (MergeWhenClause whenClause : whenClauses) {
                visitIfPresent(whenClause.getOptionalCondition(), context);
                if (whenClause instanceof MergeWhenMatchedUpdateClause updateClause
                        && updateClause.getAssignments() != null) {
                    updateClause.getAssignments().forEach(assignment -> visitIfPresent(assignment.getExpr(), context));
                } else if (whenClause instanceof MergeWhenNotMatchedInsertClause insertClause
                        && insertClause.getValues() != null) {
                    insertClause.getValues().forEach(expr -> visitIfPresent(expr, context));
                }
            }
        }

        @Override
        public Void visitSetOp(SetOperationRelation node, Void context) {
            if (!node.hasWithClause()) {
                return super.visitSetOp(node, context);
            }
            cteNameScopes.push(new HashSet<>());
            recursiveCteScopes.push(node.isHasRecursiveCTE());
            try {
                return super.visitSetOp(node, context);
            } finally {
                recursiveCteScopes.pop();
                cteNameScopes.pop();
            }
        }

        /**
         * In {@code WITH w AS (...) (SELECT ...)} the parser puts the with clause on the parenthesized query, a
         * subquery, and the analyzer reads it there as on any query. {@link AstTraverser} walks only the subquery's
         * query, so walk its CTEs here, in a scope of their own: their tables are read whether or not the query uses
         * them, and a name the query reads that they define is a CTE, not a table.
         */
        @Override
        public Void visitSubqueryRelation(SubqueryRelation node, Void context) {
            if (!node.hasWithClause()) {
                return super.visitSubqueryRelation(node, context);
            }
            cteNameScopes.push(new HashSet<>());
            recursiveCteScopes.push(node.isHasRecursiveCTE());
            try {
                node.getCteRelations().forEach(cte -> visit(cte, context));
                return super.visitSubqueryRelation(node, context);
            } finally {
                recursiveCteScopes.pop();
                cteNameScopes.pop();
            }
        }

        // ------------------------------------------- DML Statement -------------------------------------------------------

        @Override
        public Void visitInsertStatement(InsertStmt node, Void context) {
            Table table = node.getTargetTable();
            TableName tableName = TableName.fromTableRef(node.getTableRef());
            tables.put(tableName, table);
            return super.visitInsertStatement(node, context);
        }

        @Override
        public Void visitUpdateStatement(UpdateStmt node, Void context) {
            Table table = node.getTable();
            TableName tableName = TableName.fromTableRef(node.getTableRef());
            tables.put(tableName, table);
            if (node.getQueryStatement() == null) {
                visitParserOwnedDmlClauses(node.getCommonTableExpressions(), context, () -> {
                    visitRelations(node.getFromRelations(), context);
                    visitIfPresent(node.getWherePredicate(), context);
                    if (node.getAssignments() != null) {
                        node.getAssignments().forEach(assignment -> visitIfPresent(assignment.getExpr(), context));
                    }
                });
            }
            return super.visitUpdateStatement(node, context);
        }

        @Override
        public Void visitDeleteStatement(DeleteStmt node, Void context) {
            Table table = node.getTable();
            TableName tableName = TableName.fromTableRef(node.getTableRef());
            tables.put(tableName, table);
            if (node.getQueryStatement() == null) {
                visitParserOwnedDmlClauses(node.getCommonTableExpressions(), context, () -> {
                    visitRelations(node.getUsingRelations(), context);
                    visitIfPresent(node.getWherePredicate(), context);
                });
            }
            return super.visitDeleteStatement(node, context);
        }

        @Override
        public Void visitMergeIntoStatement(MergeIntoStmt node, Void context) {
            Table table = node.getTable();
            TableName tableName = TableName.fromTableRef(node.getTableRef());
            tables.put(tableName, table);
            if (node.getQueryStatement() == null) {
                visitParserOwnedDmlClauses(null, context, () -> {
                    visitIfPresent(node.getSourceRelation(), context);
                    visitIfPresent(node.getMergeCondition(), context);
                    visitMergeWhenClauses(node.getWhenClauses(), context);
                });
            }
            return super.visitMergeIntoStatement(node, context);
        }

        @Override
        public Void visitTable(TableRelation node, Void context) {
            if (isUnresolvedCteReference(node)) {
                return null;
            }
            Table table = node.getTable();
            tables.put(node.getName(), table);
            return null;
        }

        @Override
        public Void visitPivotRelation(PivotRelation node, Void context) {
            visitIfPresent(node.getQuery(), context);
            return null;
        }

        @Override
        public Void visitCTE(CTERelation node, Void context) {
            if (node.isRecursive() && !node.isAnchor()) {
                // An analyzed recursive member consumes the current CTE through a non-anchor CTERelation.
                // Do not expand its definition again, or the collector will revisit the same recursive member.
                return null;
            }
            if (cteNameScopes.isEmpty()) {
                return super.visitCTE(node, context);
            }
            if (isInRecursiveCteScope() && node.getCteQueryStatement().getQueryRelation()
                    instanceof UnionRelation unionRelation) {
                visitRecursiveCteDefinition(node, unionRelation, context);
            } else {
                visit(node.getCteQueryStatement(), context);
            }
            addCteName(cteNameScopes.peek(), node);
            return null;
        }

        private void visitRecursiveCteDefinition(CTERelation cteRelation, SetOperationRelation setOperationRelation,
                                                 Void context) {
            List<QueryRelation> relations = setOperationRelation.getRelations();
            if (relations.isEmpty()) {
                return;
            }
            // Mirror QueryAnalyzer.tryProcessRecursiveCte: the first set-op child is the anchor.
            // The current CTE name is not visible there, so a same-named table must still be collected.
            visit(relations.get(0), context);

            // Only recursive members can see the current CTE name. Keep that visibility in a temporary
            // scope so unresolved self-references are skipped without hiding anchor base tables.
            Set<String> recursiveNames = new HashSet<>();
            addCteName(recursiveNames, cteRelation);
            cteNameScopes.push(recursiveNames);
            try {
                for (int i = 1; i < relations.size(); i++) {
                    visit(relations.get(i), context);
                }
            } finally {
                cteNameScopes.pop();
            }
        }

        private boolean isInRecursiveCteScope() {
            return !recursiveCteScopes.isEmpty() && recursiveCteScopes.peek();
        }

        private void addCteName(Set<String> names, CTERelation cteRelation) {
            if (!Strings.isNullOrEmpty(cteRelation.getName())) {
                names.add(cteRelation.getName());
            }
        }

        protected boolean isUnresolvedCteReference(TableRelation node) {
            if (node.getTable() != null || cteNameScopes.isEmpty()) {
                return false;
            }
            TableName tableName = node.getName();
            if (tableName == null || !Strings.isNullOrEmpty(tableName.getCatalog()) ||
                    !Strings.isNullOrEmpty(tableName.getDb()) || Strings.isNullOrEmpty(tableName.getTbl())) {
                return false;
            }
            String tableNameWithoutDb = tableName.getTbl();
            for (Set<String> cteNames : cteNameScopes) {
                if (cteNames.contains(tableNameWithoutDb)) {
                    return true;
                }
            }
            return false;
        }
    }

    public static Map<TableName, Table> collectAllTableWithAlias(StatementBase statementBase) {
        Map<TableName, Table> tables = Maps.newHashMap();
        new AnalyzerUtils.TableCollectorWithAlias(tables).visit(statementBase);
        return tables;
    }

    public static Map<TableName, Table> collectAllTableAndViewWithAlias(StatementBase statementBase) {
        Map<TableName, Table> tables = Maps.newHashMap();
        new AnalyzerUtils.TableAndViewCollectorWithAlias(tables).visit(statementBase);
        return tables;
    }

    public static Map<TableName, Table> collectAllTableAndViewWithAlias(SelectRelation statementBase) {
        Map<TableName, Table> tables = Maps.newHashMap();
        new AnalyzerUtils.TableAndViewCollectorWithAlias(tables).visit(statementBase);
        return tables;
    }

    public static Multimap<String, TableRelation> collectAllTableRelation(StatementBase statementBase) {
        Multimap<String, TableRelation> tableRelations = ArrayListMultimap.create();
        new AnalyzerUtils.TableRelationCollector(tableRelations).visit(statementBase);
        return tableRelations;
    }

    public static List<TableRelation> collectTableRelations(StatementBase statementBase) {
        List<TableRelation> tableRelations = Lists.newArrayList();
        new AnalyzerUtils.TableRelationsCollector(tableRelations).visit(statementBase);
        return tableRelations;
    }

    public static List<TableRelation> collectNonCTETableRelations(StatementBase statementBase) {
        List<TableRelation> tableRelations = Lists.newArrayList();
        new AnalyzerUtils.TableRelationsCollector(tableRelations, true, true).visit(statementBase);
        return tableRelations;
    }

    public static void prohibitTimeTravelQuery(StatementBase statementBase, String operation) {
        for (TableRelation tableRelation : collectTableRelations(statementBase)) {
            if (tableRelation.getQueryPeriod() == null && Strings.isNullOrEmpty(tableRelation.getQueryPeriodString())) {
                continue;
            }

            String tableName = tableRelation.getResolveTableName() != null
                    ? tableRelation.getResolveTableName().toSql()
                    : tableRelation.getName().toSql();
            String queryPeriod = Strings.nullToEmpty(tableRelation.getQueryPeriodString()).trim();
            if (queryPeriod.isEmpty()) {
                throw new SemanticException("Do not support %s with time travel clause on table %s",
                        operation, tableName);
            }
            throw new SemanticException("Do not support %s with time travel clause `%s` on table %s",
                    operation, queryPeriod, tableName);
        }
    }

    public static List<ViewRelation> collectViewRelations(StatementBase statementBase) {
        List<ViewRelation> viewRelations = Lists.newArrayList();
        new AnalyzerUtils.ViewRelationsCollector(viewRelations).visit(statementBase);
        return viewRelations;
    }

    public static Map<TableName, Relation> collectAllTableAndViewRelations(ParseNode parseNode) {
        if (parseNode == null) {
            return Collections.emptyMap();
        }
        Map<TableName, Relation> allTableAndViewRelations = new LinkedHashMap<>();
        new TableAndViewRelationsCollector(allTableAndViewRelations).visit(parseNode);
        return allTableAndViewRelations;
    }

    public static List<String> collectAllTableAndViewRelationNamesForAudit(ParseNode parseNode) {
        Map<TableName, Relation> allTableAndViewRelations = collectAllTableAndViewRelations(parseNode);
        List<String> relationNames = new ArrayList<>(allTableAndViewRelations.size());
        for (TableName tableName : allTableAndViewRelations.keySet()) {
            relationNames.add(formatTableNameForAudit(tableName));
        }
        return relationNames;
    }

    static String formatTableNameForAudit(TableName tableName) {
        StringBuilder stringBuilder = new StringBuilder();
        if (tableName.getCatalog() != null) {
            stringBuilder.append(tableName.getCatalog()).append(".");
        }
        if (tableName.getDb() != null) {
            stringBuilder.append(tableName.getDb()).append(".");
        }
        stringBuilder.append(tableName.getTbl());
        return stringBuilder.toString();
    }

    public static List<FileTableFunctionRelation> collectFileTableFunctionRelation(StatementBase statementBase) {
        List<FileTableFunctionRelation> fileTableFunctionRelations = Lists.newArrayList();
        new AnalyzerUtils.FileTableFunctionRelationsCollector(fileTableFunctionRelations).visit(statementBase);
        return fileTableFunctionRelations;
    }

    /**
     * CopySafe, i.e. the statement does not need the whole planning phase to run under the meta lock. A table
     * qualifies when either:
     * 1. the lock cannot protect it anyway, so it has no say -- see {@link Table#isMetaLockTarget}; or
     * 2. planning can work off a private snapshot of it: OlapTable and MaterializedView are shadow copied by
     * copyOnlyForQuery, unless one carries more related MVs than skip_whole_phase_lock_mv_limit and the
     * statement gives that limit a reason to apply -- see {@link CopyUnsafeTablesCollector}.
     * <p>
     * A lock target with no snapshot to plan against is copy-unsafe and does hold the lock for the whole phase.
     * No table kind is one any more -- MYSQL, ELASTICSEARCH, resource JDBC, ExternalOlapTable and the
     * resource-mapping tables all answer isMetaLockTarget() false -- but a kind nobody has classified yet would
     * be, which keeps the rule fail-closed.
     */
    public static boolean areTablesCopySafe(StatementBase statementBase) {
        CopyUnsafeTablesCollector collector = new CopyUnsafeTablesCollector();
        collector.visit(statementBase);
        return collector.isCopySafe();
    }

    public static boolean hasTemporaryTables(StatementBase statementBase) {
        Map<TableName, Table> tables = new HashMap<>();
        new AnalyzerUtils.TableCollector(tables).visit(statementBase);
        return tables.values().stream().anyMatch(t -> t.isTemporaryTable());
    }

    /**
     * Whether this statement access external tables
     */
    public static boolean hasExternalTables(StatementBase statementBase) {
        List<Table> tables = Lists.newArrayList();
        collectSpecifyExternalTables(statementBase, tables, Predicates.alwaysTrue());
        return !tables.isEmpty();
    }

    public static void copyOlapTable(StatementBase statementBase, Set<OlapTable> olapTables) {
        new AnalyzerUtils.OlapTableCollector(olapTables, true).visit(statementBase);
    }

    /**
     * The union that defines {@code cte}, if its name comes into scope partway through its definition; null if it
     * comes into scope after the whole definition.
     *
     * <p>A CTE is in scope only after its own definition: in {@code WITH t0 AS (SELECT * FROM t0)} the inner
     * {@code t0} is the table. In a WITH RECURSIVE clause a CTE defined by a union is in scope after its anchor, the
     * first operand, and before its recursive members, the other operands, as
     * {@code QueryAnalyzer#tryProcessRecursiveCte} has it: a self-reference there is the CTE, not a table. The
     * union's own with clause is in scope for all the operands, and comes before the recursive CTE's name, so a
     * same-named CTE defined there shadows it. When it finds no self-reference, the analyzer analyzes the whole
     * definition again as a CTE that is not recursive, under the same scoping.
     *
     * <p>For the walks that run before analysis, which must agree with the analyzer on what is a table. The
     * parser does not mark a CTE recursive, so {@code AstTraverser#visitCTE} does not leave the recursive members
     * out of such a walk.
     *
     * @param inRecursiveWithClause whether the with clause that defines {@code cte} is WITH RECURSIVE
     */
    public static UnionRelation recursiveCteUnion(CTERelation cte, boolean inRecursiveWithClause) {
        if (!inRecursiveWithClause || cte.getCteQueryStatement() == null) {
            return null;
        }
        if (cte.getCteQueryStatement().getQueryRelation() instanceof UnionRelation union
                && !union.getRelations().isEmpty()) {
            return union;
        }
        return null;
    }

    /** The olap tables {@link #copyOlapTable} would copy, left in place. */
    public static Set<OlapTable> collectOlapTablesToCopy(StatementBase statementBase) {
        Set<OlapTable> olapTables = new HashSet<>();
        new AnalyzerUtils.OlapTableCollector(olapTables, false).visit(statementBase);
        return olapTables;
    }

    public static void collectSourceTables(StatementBase statementBase, List<Table> sourceTables) {
        new SourceTablesCollector(sourceTables).visit(statementBase);
    }

    public static void collectSpecifyExternalTables(StatementBase statementBase, List<Table> tables,
                                                    Predicate<Table> filter) {
        new ExternalTableCollector(tables, filter).visit(statementBase);
    }

    public static Map<TableName, SubqueryRelation> collectAllSubQueryRelation(QueryStatement queryStatement) {
        Map<TableName, SubqueryRelation> subQueryRelations = Maps.newHashMap();
        new AnalyzerUtils.SubQueryRelationCollector(subQueryRelations).visit(queryStatement);
        return subQueryRelations;
    }

    /**
     * Only collect one level table name and the corresponding sub query relation.
     */
    public static Map<TableName, SubqueryRelation> collectOneLevelSubQueryRelation(QueryStatement queryStatement) {
        Map<TableName, SubqueryRelation> subQueryRelations = Maps.newHashMap();
        new AnalyzerUtils.SubQueryOneLevelRelationCollector(subQueryRelations).visit(queryStatement);
        return subQueryRelations;
    }

    public static Map<TableName, Table> collectAllTableAndView(StatementBase statementBase) {
        Map<TableName, Table> tables = Maps.newHashMap();
        new AnalyzerUtils.TableAndViewCollector(tables).visit(statementBase);
        return tables;
    }

    public static Map<TableName, Table> collectAllConnectorTableAndView(StatementBase statementBase) {
        Map<TableName, Table> tables = Maps.newHashMap();
        new AnalyzerUtils.ConnectorTableAndViewCollector(tables).visit(statementBase);
        return tables;
    }

    public static Map<TableName, Table> collectAllConnectorTableAndViewWithViewDefinition(
            QueryStatement queryStatement) {
        Map<TableName, Table> tables = Maps.newHashMap();
        collectAllConnectorTableAndViewWithViewDefinition(queryStatement, tables);
        return tables;
    }

    private static void collectAllConnectorTableAndViewWithViewDefinition(
            QueryStatement queryStatement, Map<TableName, Table> tables) {
        Map<TableName, Table> tableNameTableMap = collectAllConnectorTableAndView(queryStatement);
        for (Map.Entry<TableName, Table> entry : tableNameTableMap.entrySet()) {
            Table table = entry.getValue();
            if (table == null || table.isView()) {
                continue;
            }
            tables.put(entry.getKey(), table);
        }

        Set<ViewRelation> viewRelationSet = Sets.newHashSet(collectViewRelations(queryStatement));
        for (ViewRelation viewRelation : viewRelationSet) {
            collectAllConnectorTableAndViewWithViewDefinition(viewRelation.getQueryStatement(), tables);
            tables.put(viewRelation.getName(), viewRelation.getView());
        }
    }

    private static class TableAndViewCollector extends TableCollector {
        public TableAndViewCollector(Map<TableName, Table> dbs) {
            super(dbs);
        }

        public Void visitView(ViewRelation node, Void context) {
            Table table = node.getView();
            tables.put(node.getResolveTableName(), table);
            return null;
        }
    }

    private static class ConnectorTableAndViewCollector extends TableAndViewCollector {
        public ConnectorTableAndViewCollector(Map<TableName, Table> dbs) {
            super(dbs);
        }

        @Override
        public Void visitTable(TableRelation node, Void context) {
            Table table = node.getTable();
            if (table == null) {
                tables.put(node.getName(), null);
                return null;
            }
            // For external tables, their db/table names are case-insensitive, need to get real names of them.
            if (table.isHiveTable() || table.isHudiTable()) {
                TableName tableName =
                        new TableName(table.getCatalogName(), table.getCatalogDBName(), table.getCatalogTableName());
                tables.put(tableName, table);
            } else if (table.isIcebergTable()) {
                IcebergTable icebergTable = (IcebergTable) table;
                TableName tableName = new TableName(icebergTable.getCatalogName(), icebergTable.getCatalogDBName(),
                        icebergTable.getCatalogTableName());
                tables.put(tableName, table);
            } else if (table.isPaimonTable()) {
                PaimonTable paimonTable = (PaimonTable) table;
                TableName tableName = new TableName(paimonTable.getCatalogName(), paimonTable.getCatalogDBName(),
                        paimonTable.getCatalogTableName());
                tables.put(tableName, table);
            } else {
                tables.put(node.getName(), table);
            }
            return null;
        }
    }

    /**
     * Decides whether the planner may work off private snapshots of this statement's tables, or has to hold the
     * meta lock for the whole planning phase.
     *
     * <p>The verdict is only taken once the whole statement has been walked, because one table's verdict depends
     * on what else the statement touches -- see the MV-limit note in {@link #visitTable}. That is also why this
     * collector does not stop at the first copy-unsafe table it finds.
     */
    private static class CopyUnsafeTablesCollector extends TableCollector {
        /**
         * Native tables carrying more related MVs than {@code skip_whole_phase_lock_mv_limit}. Held aside rather
         * than counted as copy-unsafe straight away: whether that limit gets to decide depends on the rest of
         * the statement.
         */
        private final Map<TableName, Table> overTheMvLimit = Maps.newHashMap();

        /**
         * The write target of an INSERT / UPDATE / DELETE / MERGE INTO, when it is a table planning could work
         * off a snapshot of. Held aside for the same reason {@link #overTheMvLimit} is -- see
         * {@link #isCopySafe()} for what lets it through.
         */
        private final Map<TableName, Table> snapshotableWriteTarget = Maps.newHashMap();

        /** Whether the statement reads a table through a connector, i.e. one whose metadata is remote. */
        private boolean readsThroughAConnector;

        /**
         * Copy-safe when nothing in the statement forces the lock to be held for the whole planning phase.
         *
         * <p><b>Why a connector table lets a table over the MV limit through.</b> That limit is a cost
         * heuristic, not a correctness gate: correctness on the lock-free path comes from copying each
         * candidate MV ({@code MvRewritePreprocessor.copyOnlyMaterializedView}) and from OptimisticVersion
         * revalidating every table at the end. What the limit weighs is snapshot cost against lock-held time,
         * and it was calibrated for a statement whose planning is local, where both sides are CPU.
         *
         * <p>Add a table in an external catalog and the right-hand side stops being CPU. Planning will ask that
         * catalog for partitions, statistics and file lists, and every one of those is a round trip to a system
         * the FE does not control -- so the lock's hold time becomes that system's latency while it protects
         * nothing on that side, since an external table is never in the lock set to begin with. Meanwhile the
         * left-hand side has not grown: the number of MVs actually copied is capped by
         * {@code cbo_materialized_view_rewrite_related_mvs_limit} (16 by default), not by how many the table
         * carries. A bounded local copy is the better trade against an unbounded remote wait, so the limit does
         * not get to decide here.
         *
         * <p><b>Why a write target is held to the same rule.</b> Same trade, same answer: a DML whose query
         * reads through a connector runs the whole optimization -- external statistics, partition lists, file
         * lists -- and used to do all of it under the lock, because the target landed in the copy-unsafe set
         * unconditionally (see {@link #judgeWriteTarget}). The target itself is snapshot-able exactly like any
         * other native table, so what is gated here is not its safety but whether the trade is worth making.
         * Requiring a connector read keeps every purely local INSERT / UPDATE / DELETE on the path it has
         * always taken.
         */
        public boolean isCopySafe() {
            return tables.isEmpty()
                    && (readsThroughAConnector || (overTheMvLimit.isEmpty() && snapshotableWriteTarget.isEmpty()));
        }

        /**
         * A DML's write target does not reach {@link #visitTable}: {@link TableCollector} puts it straight
         * into {@code tables}. That was added for the privilege collector (#18808) -- collecting every table a
         * statement names -- long before this subclass reused the same map as a verdict, so for as long as
         * that has been so, no INSERT / UPDATE / DELETE / MERGE INTO has been copy-safe and every one of them
         * planned with the lock held. Put the target through the same verdict the other tables get instead.
         *
         * @param target    the analyzed target table, or null when the statement has not been analyzed yet
         * @param targetName the name to file it under, only used for the copy-unsafe maps
         */
        private void judgeWriteTarget(Table target, TableName targetName) {
            if (target == null) {
                // Not analyzed yet, so there is nothing to judge: stay on the locked path.
                tables.put(targetName, target);
            } else if (!target.isMetaLockTarget()) {
                // Writing into an external catalog -- INSERT INTO hive, MERGE INTO iceberg. The lock never
                // covered it, so it has no say -- same abstention visitTable applies to a table read through
                // a connector.
                readsThroughAConnector = true;
            } else if (target.isNativeTableOrMaterializedView()) {
                snapshotableWriteTarget.put(targetName, target);
            } else {
                // A lock target with no snapshot to plan against, i.e. a kind nobody has classified yet (see
                // areTablesCopySafe). The lock has to stay for the whole phase.
                tables.put(targetName, target);
            }
        }

        @Override
        public Void visitInsertStatement(InsertStmt node, Void context) {
            judgeWriteTarget(node.getTargetTable(), TableName.fromTableRef(node.getTableRef()));
            // Deliberately not super.visitInsertStatement: that is the blanket put this override replaces.
            // AstTraverser only walks the query statement from here, so do exactly that.
            if (node.getQueryStatement() != null) {
                visit(node.getQueryStatement(), context);
            }
            return null;
        }

        @Override
        public Void visitUpdateStatement(UpdateStmt node, Void context) {
            judgeWriteTarget(node.getTable(), TableName.fromTableRef(node.getTableRef()));
            if (node.getQueryStatement() != null) {
                visit(node.getQueryStatement(), context);
            }
            return null;
        }

        @Override
        public Void visitDeleteStatement(DeleteStmt node, Void context) {
            judgeWriteTarget(node.getTable(), TableName.fromTableRef(node.getTableRef()));
            if (node.getQueryStatement() != null) {
                visit(node.getQueryStatement(), context);
            }
            return null;
        }

        @Override
        public Void visitMergeIntoStatement(MergeIntoStmt node, Void context) {
            judgeWriteTarget(node.getTable(), TableName.fromTableRef(node.getTableRef()));
            if (node.getQueryStatement() != null) {
                visit(node.getQueryStatement(), context);
            }
            return null;
        }

        @Override
        public Void visitTable(TableRelation node, Void context) {
            Table table = node.getTable();
            // system table is immutable
            if (table instanceof SystemTable) {
                return null;
            }
            // A table the meta lock cannot protect has no say in how long that lock is held. Tables in an
            // external catalog are that set, and so are the internal-database tables whose data lives elsewhere
            // (resource-mapping HIVE/ICEBERG/HUDI, FILE, MYSQL, JDBC, ELASTICSEARCH, ExternalOlapTable; see
            // Table.isMetaLockTarget) -- PlannerMetaLocker.resolveTable never puts them in the lock set -- so
            // they abstain. Letting them vote only made the planner hold the *lockable* tables' locks across
            // connector RPCs while giving the voter itself zero protection: an external table's
            // planning-phase stability comes from the query-scoped ConnectorMetadata
            // (MetadataMgr.QueryMetadatas), never from the meta lock.
            //
            // Abstaining is not the same as being silent: the metadata behind such a table is remote, which
            // is exactly what makes holding the lock across this statement's planning expensive, so the
            // abstention is recorded for isCopySafe() to weigh the MV limit against.
            if (!table.isMetaLockTarget()) {
                readsThroughAConnector = true;
                return null;
            }
            // A lock target that planning can see through a private snapshot does not need the real thing
            // held: OlapTable and MV are shadow copied by copyOnlyForQuery, and OptimisticVersion revalidates
            // them on the lock-free path. The MV-count limit is the existing guard on that copy being cheap.
            int relatedMVCount = node.getTable().getRelatedMaterializedViews().size();
            boolean useNonLockOptimization = Config.skip_whole_phase_lock_mv_limit < 0 ||
                    relatedMVCount <= Config.skip_whole_phase_lock_mv_limit;
            if (table.isNativeTableOrMaterializedView()) {
                if (useNonLockOptimization) {
                    return null;
                }
                // Over the limit, so planning this table under the lock is the cheaper of the two on its own.
                // Whether it stays cheaper depends on what else the statement reads -- decided in isCopySafe().
                overTheMvLimit.put(node.getName(), node.getTable());
                return null;
            } else {
                tables.put(node.getName(), node.getTable());
            }

            // Lockable, and no snapshot to plan against: the lock has to stay for the whole phase.
            tables.put(node.getName(), node.getTable());
            return null;
        }
    }

    private static class OlapTableCollector extends TableCollector {
        private Set<OlapTable> olapTables;
        private Map<TableIndexId, OlapTable> idMap;
        // false to only collect the originals, leaving the statement on them
        private final boolean copy;

        public OlapTableCollector(Set<OlapTable> tables, boolean copy) {
            this.olapTables = tables;
            this.idMap = new HashMap<>();
            this.copy = copy;
        }

        /**
         * One table may contain multi MaterializeIndexMetas. and it's different if one has tableA and baseIndex a
         * and one has tableA and baseIndex b. So use TableId and its base table index as the key to distinguish a TableRelation.
         */
        class TableIndexId {
            long tableId;
            long baseIndexMetaId;

            public TableIndexId(long tableId, long indexMetaId) {
                this.tableId = tableId;
                this.baseIndexMetaId = indexMetaId;
            }

            @Override
            public boolean equals(Object o) {
                if (this == o) {
                    return true;
                }
                if (o == null || getClass() != o.getClass()) {
                    return false;
                }
                TableIndexId that = (TableIndexId) o;
                return tableId == that.tableId && baseIndexMetaId == that.baseIndexMetaId;
            }

            @Override
            public int hashCode() {
                return Objects.hash(tableId, baseIndexMetaId);
            }
        }

        @Override
        public Void visitInsertStatement(InsertStmt node, Void context) {
            super.visitInsertStatement(node, context);
            Table copied = copyTable(node.getTargetTable());
            if (copied != null) {
                node.setTargetTable(copied);
            }
            return null;
        }

        /**
         * The UPDATE / DELETE target has to be replaced for the same reason the INSERT target is: the planner
         * reads it for the output schema and the sink ({@code UpdatePlanner} / {@code DeletePlanner} both
         * start from {@code stmt.getTable()}), and on the lock-free path that read happens with the lock
         * released. The target also appears as a relation inside the synthesized query, so the copy handed
         * back here is the one {@link #visitTable} already made -- {@code copyTable} keys its map on
         * (table id, base index id), which is what keeps the scan and the sink on the same object.
         *
         * <p>MERGE INTO needs no such override: its target is always an Iceberg table, which
         * {@code copyTable} does not copy.
         */
        @Override
        public Void visitUpdateStatement(UpdateStmt node, Void context) {
            super.visitUpdateStatement(node, context);
            Table copied = copyTable(node.getTable());
            if (copied != null) {
                node.setTable(copied);
            }
            return null;
        }

        @Override
        public Void visitDeleteStatement(DeleteStmt node, Void context) {
            super.visitDeleteStatement(node, context);
            Table copied = copyTable(node.getTable());
            if (copied != null) {
                node.setTable(copied);
            }
            return null;
        }

        @Override
        public Void visitTable(TableRelation node, Void context) {
            Table copied = copyTable(node.getTable());
            if (copied != null) {
                node.setTable(copied);
            }
            return null;
        }

        private Table copyTable(Table originalTable) {
            // An external OLAP target is already a private copy, synced from its cluster before the lock was
            // taken (StatementPlanner.beginTransaction); a shadow copy would turn it into a plain OlapTable and
            // lose everything that sync brought in.
            if (!(originalTable instanceof OlapTable) || originalTable.isOlapExternalTable()) {
                return null;
            }
            OlapTable table = (OlapTable) originalTable;
            if (!copy) {
                olapTables.add(table);
                return null;
            }
            TableIndexId tableIndexId = new TableIndexId(table.getId(), table.getBaseIndexMetaId());
            OlapTable existed = idMap.get(tableIndexId);
            if (existed != null) {
                return existed;
            }

            OlapTable copied = getShadowCopyTable(table);
            olapTables.add(table);
            idMap.put(tableIndexId, copied);
            return copied;
        }
    }

    private static class SourceTablesCollector extends TableCollector {
        private List<Table> sourceTables;

        public SourceTablesCollector(List<Table> sourceTables) {
            super();
            this.sourceTables = sourceTables;
        }

        @Override
        public Void visitTable(TableRelation node, Void context) {
            super.visitTable(node, context);
            sourceTables.add(node.getTable());
            return null;
        }
    }

    // The conception is not very clear, be careful when use it.
    private static class ExternalTableCollector extends TableCollector {
        List<Table> tables;
        Predicate<Table> predicate;

        public ExternalTableCollector(List<Table> tables, Predicate<Table> filter) {
            this.tables = tables;
            this.predicate = filter;
        }

        @Override
        public Void visitTable(TableRelation node, Void context) {
            Table table = node.getTable();
            boolean internal = table.isNativeTableOrMaterializedView() || table.isOlapView();
            if (!internal && predicate.test(table)) {
                tables.add(table);
            }
            return null;
        }
    }

    private static class TableCollectorWithAlias extends TableCollector {
        public TableCollectorWithAlias(Map<TableName, Table> dbs) {
            super(dbs);
        }

        @Override
        public Void visitTable(TableRelation node, Void context) {
            Table table = node.getTable();
            tables.put(node.getResolveTableName(), table);
            return null;
        }
    }

    private static class TableAndViewCollectorWithAlias extends TableCollectorWithAlias {
        public TableAndViewCollectorWithAlias(Map<TableName, Table> dbs) {
            super(dbs);
        }

        public Void visitView(ViewRelation node, Void context) {
            Table table = node.getView();
            tables.put(node.getResolveTableName(), table);
            return null;
        }
    }

    private static class TableRelationCollector extends TableCollector {

        private final Multimap<String, TableRelation> tableRelations;

        public TableRelationCollector(Multimap<String, TableRelation> tableRelations) {
            super(null);
            this.tableRelations = tableRelations;
        }

        @Override
        public Void visitTable(TableRelation node, Void context) {
            String tblName = node.getTable() != null ? node.getTable().getName() : node.getName().getTbl();
            tableRelations.put(tblName, node);
            return null;
        }
    }

    private static class ViewRelationsCollector extends AstTraverser<Void, Void> {

        private final List<ViewRelation> viewRelations;

        public ViewRelationsCollector(List<ViewRelation> viewRelations) {
            this.viewRelations = viewRelations;
        }

        @Override
        public Void visitView(ViewRelation node, Void context) {
            viewRelations.add(node);
            return null;
        }
    }

    private static class TableRelationsCollector extends TableCollector {

        private final List<TableRelation> tableRelations;
        private final boolean excludeUnresolvedCteReferences;
        private final boolean collectParserOwnedExpressions;

        public TableRelationsCollector(List<TableRelation> tableRelations) {
            this(tableRelations, false, false);
        }

        public TableRelationsCollector(List<TableRelation> tableRelations, boolean excludeUnresolvedCteReferences) {
            this(tableRelations, excludeUnresolvedCteReferences, false);
        }

        public TableRelationsCollector(List<TableRelation> tableRelations, boolean excludeUnresolvedCteReferences,
                                       boolean collectParserOwnedExpressions) {
            super();
            this.tableRelations = tableRelations;
            this.excludeUnresolvedCteReferences = excludeUnresolvedCteReferences;
            this.collectParserOwnedExpressions = collectParserOwnedExpressions;
        }

        @Override
        protected void visitParserOwnedExpressions(SelectRelation node, Void context) {
            if (!collectParserOwnedExpressions) {
                return;
            }
            if (node.getOutputExpression() == null && node.getSelectList() != null) {
                for (SelectListItem item : node.getSelectList().getItems()) {
                    if (!item.isStar()) {
                        visit(item.getExpr(), context);
                    }
                }
            }
            if (node.getGroupBy() == null && node.getGroupByClause() != null) {
                GroupByClause groupByClause = node.getGroupByClause();
                if (groupByClause.getGroupingSetList() != null) {
                    groupByClause.getGroupingSetList().forEach(groupingSet ->
                            groupingSet.forEach(expr -> visit(expr, context)));
                } else if (groupByClause.getOriGroupingExprs() != null) {
                    groupByClause.getOriGroupingExprs().forEach(expr -> visit(expr, context));
                }
            }
        }

        @Override
        protected boolean shouldVisitParserOwnedFields() {
            return collectParserOwnedExpressions;
        }

        @Override
        public Void visitTable(TableRelation node, Void context) {
            if (excludeUnresolvedCteReferences && isUnresolvedCteReference(node)) {
                return null;
            }
            tableRelations.add(node);
            return null;
        }
    }

    private static class TableAndViewRelationsCollector extends AstTraverser<Void, Void> {

        private final Map<TableName, Relation> allTableAndViewRelations;

        public TableAndViewRelationsCollector(Map<TableName, Relation> tableRelations) {
            this.allTableAndViewRelations = tableRelations;
        }

        @Override
        public Void visitTable(TableRelation node, Void context) {
            if (node.isCreateByPolicyRewritten()) {
                return null;
            }
            allTableAndViewRelations.put(node.getName(), node);
            return null;
        }

        @Override
        public Void visitView(ViewRelation node, Void context) {
            if (node.isCreateByPolicyRewritten()) {
                return null;
            }
            allTableAndViewRelations.put(node.getName(), node);
            return null;
        }
    }

    private static class SubQueryRelationCollector extends TableCollector {
        Map<TableName, SubqueryRelation> subQueryRelations;

        public SubQueryRelationCollector(Map<TableName, SubqueryRelation> subQueryRelations) {
            super(null);
            this.subQueryRelations = subQueryRelations;
        }

        @Override
        public Void visitSubqueryRelation(SubqueryRelation node, Void context) {
            subQueryRelations.put(node.getResolveTableName(), node);
            return visit(node.getQueryStatement());
        }

        @Override
        public Void visitTable(TableRelation node, Void context) {
            return null;
        }
    }

    private static class SubQueryOneLevelRelationCollector extends TableCollector {
        Map<TableName, SubqueryRelation> subQueryRelations;

        public SubQueryOneLevelRelationCollector(Map<TableName, SubqueryRelation> subQueryRelations) {
            super(null);
            this.subQueryRelations = subQueryRelations;
        }

        @Override
        public Void visitSubqueryRelation(SubqueryRelation node, Void context) {
            // no recursive
            subQueryRelations.put(node.getResolveTableName(), node);
            return null;
        }

        @Override
        public Void visitTable(TableRelation node, Void context) {
            return null;
        }
    }

    private static class FileTableFunctionRelationsCollector extends AstTraverser<Void, Void> {

        private final List<FileTableFunctionRelation> fileTableFunctionRelations;

        public FileTableFunctionRelationsCollector(List<FileTableFunctionRelation> fileTableFunctionRelations) {
            this.fileTableFunctionRelations = fileTableFunctionRelations;
        }

        @Override
        public Void visitFileTableFunction(FileTableFunctionRelation node, Void context) {
            fileTableFunctionRelations.add(node);
            return null;
        }
    }

    public static Set<TableName> getAllTableNamesForAnalyzeJobStmt(long dbId, long tableId) {
        Set<TableName> tableNames = Sets.newHashSet();
        if (StatsConstants.DEFAULT_ALL_ID != tableId && StatsConstants.DEFAULT_ALL_ID != dbId) {
            Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbId);
            if (db != null && !db.isSystemDatabase()) {
                Table table = GlobalStateMgr.getCurrentState().getLocalMetastore().getTable(db.getId(), tableId);
                if (table != null && table.isOlapOrCloudNativeTable()) {
                    tableNames.add(new TableName(InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME,
                            db.getFullName(), table.getName()));
                }
            }
        } else if (StatsConstants.DEFAULT_ALL_ID == tableId && StatsConstants.DEFAULT_ALL_ID != dbId) {
            getTableNamesInDb(tableNames, dbId);
        } else {
            List<Long> dbIds = GlobalStateMgr.getCurrentState().getLocalMetastore().getDbIds();
            for (Long id : dbIds) {
                getTableNamesInDb(tableNames, id);
            }
        }

        return tableNames;
    }

    private static void getTableNamesInDb(Set<TableName> tableNames, Long id) {
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(id);
        if (db != null && !db.isSystemDatabase()) {
            for (Table table : GlobalStateMgr.getCurrentState().getLocalMetastore().getTables(db.getId())) {
                if (table == null || !table.isOlapOrCloudNativeTable()) {
                    continue;
                }
                TableName tableNameNew = new TableName(InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME,
                        db.getFullName(), table.getName());
                tableNames.add(tableNameNew);
            }
        }
    }

    public static Type transformTableColumnType(Type srcType) {
        return transformTableColumnType(srcType, true);
    }

    public static Type transformTableColumnType(Type srcType, boolean convertDouble) {
        return transformTableColumnType(srcType, convertDouble, Config.transform_type_prefer_string_for_varchar);
    }

    // For char and varchar types, use the inferred length if the length can be inferred,
    // otherwise (include null type) use the longest varchar value. When preferStringForVarchar
    // is true, every fixed-length varchar/char is widened to the OLAP max varchar length instead.
    // For double and float types, since they may be selected as key columns,
    // the key column must be an exact value, so we unified into a default decimal type.
    public static Type transformTableColumnType(Type srcType, boolean convertDouble, boolean preferStringForVarchar) {
        Type newType = srcType;
        if (srcType.isScalarType()) {
            if (PrimitiveType.VARCHAR == srcType.getPrimitiveType() ||
                    PrimitiveType.CHAR == srcType.getPrimitiveType() ||
                    PrimitiveType.NULL_TYPE == srcType.getPrimitiveType()) {
                int len = TypeFactory.getOlapMaxVarcharLength();
                if (srcType instanceof ScalarType) {
                    ScalarType scalarType = (ScalarType) srcType;
                    if (preferStringForVarchar) {
                        // always use max varchar length for char/varchar types if preferStringForVarchar is set.
                        len = TypeFactory.getOlapMaxVarcharLength();
                    } else {
                        if (scalarType.getLength() > 0) {
                            // Catalog's varchar length may larger than olap's max varchar length
                            len = Integer.min(scalarType.getLength(), TypeFactory.getOlapMaxVarcharLength());
                        }
                    }
                }
                newType = TypeFactory.createVarcharType(len);
            } else if (PrimitiveType.FLOAT == srcType.getPrimitiveType() ||
                    PrimitiveType.DOUBLE == srcType.getPrimitiveType()) {
                if (convertDouble) {
                    newType = TypeFactory.createDecimalV3Type(PrimitiveType.DECIMAL128, 38, 9);
                }
            } else if (PrimitiveType.DECIMAL256 == srcType.getPrimitiveType() ||
                    PrimitiveType.DECIMAL128 == srcType.getPrimitiveType() ||
                    PrimitiveType.DECIMAL64 == srcType.getPrimitiveType() ||
                    PrimitiveType.DECIMAL32 == srcType.getPrimitiveType()) {
                newType = TypeFactory.createDecimalV3Type(srcType.getPrimitiveType(),
                        srcType.getPrecision(), srcType.getDecimalDigits());
            } else {
                newType = TypeFactory.createType(srcType.getPrimitiveType());
            }
        } else if (srcType.isArrayType()) {
            newType = new ArrayType(transformTableColumnType(((ArrayType) srcType).getItemType(),
                    convertDouble, preferStringForVarchar));
        } else if (srcType.isMapType()) {
            newType = new MapType(transformTableColumnType(((MapType) srcType).getKeyType(),
                    convertDouble, preferStringForVarchar),
                    transformTableColumnType(((MapType) srcType).getValueType(),
                            convertDouble, preferStringForVarchar));
        } else if (srcType.isStructType()) {
            StructType structType = (StructType) srcType;
            List<StructField> mappingFields = structType.getFields().stream()
                    .map(x -> new StructField(x.getName(),
                            transformTableColumnType(x.getType(), convertDouble, preferStringForVarchar),
                            x.getComment()))
                    .collect(Collectors.toList());
            newType = new StructType(mappingFields, structType.isNamed());
        } else {
            // Default behavior is keep source type
            return newType;
        }
        return newType;
    }

    public static TableName stringToTableName(String qualifiedName) {
        // Hierarchy: catalog.database.table
        List<String> parts = Splitter.on(".").omitEmptyStrings().trimResults().splitToList(qualifiedName);
        if (parts.size() == 3) {
            return new TableName(parts.get(0), parts.get(1), parts.get(2));
        } else if (parts.size() == 2) {
            return new TableName(null, parts.get(0), parts.get(1));
        } else if (parts.size() == 1) {
            return new TableName(null, null, parts.get(0));
        } else {
            throw new ParsingException("error table name ");
        }
    }

    public static String parseLiteralExprToDateString(PartitionKey partitionKey, int offset) {
        LiteralExpr expr = partitionKey.getKeys().get(0);
        PrimitiveType type = partitionKey.getTypes().get(0);
        return parseLiteralExprToDateString(expr, type, offset);
    }

    public static String parseLiteralExprToDateString(LiteralExpr expr, PrimitiveType type, int offset) {
        if (expr instanceof DateLiteral) {
            DateLiteral lowerDate = (DateLiteral) expr;
            switch (type) {
                case DATE:
                    return DateUtils.DATE_FORMATTER_UNIX.format(lowerDate.toLocalDateTime().plusDays(offset));
                case DATETIME:
                    return DateUtils.DATE_TIME_FORMATTER_UNIX.format(lowerDate.toLocalDateTime().plusDays(offset));
                default:
                    return null;
            }
        } else if (expr instanceof IntLiteral) {
            IntLiteral intLiteral = (IntLiteral) expr;
            return String.valueOf(intLiteral.getLongValue() + offset);
        } else if (expr instanceof MaxLiteral) {
            return MaxLiteral.MAX_VALUE.toString();
        } else {
            return null;
        }
    }

    /**
     * Truncate a date/datetime string value to the partition boundary defined by granularity.
     * Returns the formatted canonical string for the partition start time.
     * This is the single source of truth for date-to-partition-boundary mapping,
     * used by both partition clause creation and dedup key generation.
     */
    public static String truncateToPartitionBoundary(String dateValue, String granularity) throws AnalysisException {
        TimeUnit timeUnit = toAutoPartitionTimeUnit(granularity,
                "unsupported automatic partition granularity: " + granularity);
        try {
            if ("NULL".equalsIgnoreCase(dateValue)) {
                dateValue = "0000-01-01";
            }
            DateTimeFormatter fmt = DateUtils.probeFormat(dateValue);
            LocalDateTime dt = DateUtils.parseStringWithDefaultHSM(dateValue, fmt);
            dt = PartitionTimeUtils.truncateToUnitStart(dt, timeUnit);
            return dt.format(PartitionTimeUtils.getPartitionNameFormatter(timeUnit));
        } catch (Exception e) {
            throw new AnalysisException("failed to parse partition value: " + dateValue);
        }
    }

    /** Resolves an automatic partition granularity into its time unit. */
    private static TimeUnit toAutoPartitionTimeUnit(String granularity, String errorMessage) throws AnalysisException {
        TimeUnit timeUnit = TimeUnit.fromName(granularity);
        if (timeUnit == null || !PartitionTimeUtils.AUTO_PARTITION_TIME_UNITS.contains(timeUnit)) {
            throw new AnalysisException(errorMessage);
        }
        return timeUnit;
    }

    public static PartitionMeasure checkAndGetPartitionMeasure(Expr expr)
            throws AnalysisException {
        long interval = 1;
        String granularity;
        if (!(expr instanceof FunctionCallExpr)) {
            throw new AnalysisException("automatic partition only support FunctionCallExpr");
        }
        FunctionCallExpr functionCallExpr = (FunctionCallExpr) expr;
        String fnName = functionCallExpr.getFunctionName();
        if (fnName.equals(FunctionSet.DATE_TRUNC)) {
            List<Expr> paramsExprs = functionCallExpr.getParams().exprs();
            if (paramsExprs.size() != 2) {
                throw new AnalysisException("date_trunc params exprs size should be 2.");
            }
            Expr granularityExpr = paramsExprs.get(0);
            if (!(granularityExpr instanceof StringLiteral)) {
                throw new AnalysisException("date_trunc granularity is not string literal.");
            }
            StringLiteral granularityLiteral = (StringLiteral) granularityExpr;
            granularity = granularityLiteral.getStringValue();
        } else if (fnName.equals(FunctionSet.TIME_SLICE)) {
            List<Expr> paramsExprs = functionCallExpr.getParams().exprs();
            if (paramsExprs.size() != 4) {
                throw new AnalysisException("time_slice params exprs size should be 4.");
            }
            Expr intervalExpr = paramsExprs.get(1);
            if (!(intervalExpr instanceof IntLiteral)) {
                throw new AnalysisException("time_slice interval is not int literal.");
            }
            Expr granularityExpr = paramsExprs.get(2);
            if (!(granularityExpr instanceof StringLiteral)) {
                throw new AnalysisException("time_slice granularity is not string literal.");
            }
            StringLiteral granularityLiteral = (StringLiteral) granularityExpr;
            IntLiteral intervalLiteral = (IntLiteral) intervalExpr;
            granularity = granularityLiteral.getStringValue();
            interval = intervalLiteral.getLongValue();
        } else {
            throw new AnalysisException("automatic partition only support data_trunc function.");
        }
        return new PartitionMeasure(interval, granularity);
    }

    public static AddPartitionClause getAddPartitionClauseFromPartitionValues(OlapTable olapTable,
                                                                              PartitionDesc partitionDesc,
                                                                              DistributionDesc distributionDesc,
                                                                              List<List<String>> partitionValues,
                                                                              boolean isTemp,
                                                                              String partitionNamePrefix)
            throws AnalysisException {
        if (partitionDesc instanceof ExpressionPartitionDesc) {
            ExpressionPartitionDesc expressionPartitionDesc = (ExpressionPartitionDesc) partitionDesc;
            PartitionMeasure measure = checkAndGetPartitionMeasure(expressionPartitionDesc.getExpr());
            PartitionInfo partitionInfo = olapTable.getPartitionInfo();
            // The caller supplies the granularity here (partition merge builds its target partition this
            // way), so the existing partitions are exactly what it intends to replace — never adopt them.
            return getAddPartitionClauseForRangePartition(olapTable, partitionValues, isTemp, partitionNamePrefix, measure,
                    distributionDesc, (ExpressionRangePartitionInfo) partitionInfo, false);
        } else {
            PartitionInfo partitionInfo = olapTable.getPartitionInfo();
            throw new AnalysisException("Unsupported partition type " + partitionInfo.getType());
        }
    }

    public static AddPartitionClause getAddPartitionClauseFromPartitionValues(OlapTable olapTable,
                                                                              List<List<String>> partitionValues,
                                                                              boolean isTemp,
                                                                              String partitionNamePrefix)
            throws AnalysisException {
        PartitionInfo partitionInfo = olapTable.getPartitionInfo();
        if (partitionInfo instanceof ExpressionRangePartitionInfo) {
            ExpressionRangePartitionInfo expressionRangePartitionInfo = (ExpressionRangePartitionInfo) partitionInfo;
            List<Expr> partitionExprs = expressionRangePartitionInfo.getPartitionExprs(olapTable.getIdToColumn());
            if (partitionExprs.size() != 1) {
                throw new AnalysisException("automatic partition only support one expression partitionExpr.");
            }
            Expr expr = partitionExprs.get(0);
            PartitionMeasure measure = checkAndGetPartitionMeasure(expr);
            // Granularity comes from the table's own expression, so an existing partition may legitimately
            // be coarser than it (partition merge is scoped by BETWEEN and leaves the expression alone).
            // A temporary partition is swapped into this table, so it must not contradict what is there.
            return getAddPartitionClauseForRangePartition(olapTable, partitionValues, isTemp, partitionNamePrefix, measure,
                    null, expressionRangePartitionInfo, isTemp);
        } else if (partitionInfo instanceof ListPartitionInfo) {
            Short replicationNum = olapTable.getTableProperty().getReplicationNum();
            DistributionDesc distributionDesc = olapTable.getDefaultDistributionInfo()
                    .toDistributionDesc(olapTable.getIdToColumn());
            Map<String, String> partitionProperties =
                    ImmutableMap.of("replication_num", String.valueOf(replicationNum));

            // table partitions for check
            PCellSortedSet tablePartitions = olapTable.getListPartitionItems();
            Set<PListCell> partitionValueSet = Sets.newHashSet();
            List<PartitionDesc> partitionDescs = Lists.newArrayList();
            for (List<String> partitionValue : partitionValues) {
                List<List<String>> partitionItems = Collections.singletonList(partitionValue);
                PListCell cell = new PListCell(partitionItems);

                // Deduplicate by partition value, not by partition name.
                // Different values may produce the same partition name via getFormatPartitionValue()
                // (e.g., "a-b" and "ab" both format to "ab"), so name-based dedup would incorrectly
                // skip the second value. Value-based dedup ensures every distinct value gets a partition.
                if (partitionValueSet.contains(cell)) {
                    continue;
                }

                List<String> formattedPartitionValue = Lists.newArrayList();
                for (String value : partitionValue) {
                    String formatValue = getFormatPartitionValue(value);
                    formattedPartitionValue.add(formatValue);
                }

                String partitionName = DEFAULT_PARTITION_NAME_PREFIX + Joiner.on("_").join(formattedPartitionValue);
                if (partitionName.length() > FeConstants.MAX_LIST_PARTITION_NAME_LENGTH) {
                    partitionName = partitionName.substring(0, FeConstants.MAX_LIST_PARTITION_NAME_LENGTH)
                            + "_" + Integer.toHexString(partitionName.hashCode());
                }
                if (partitionNamePrefix != null) {
                    if (partitionNamePrefix.contains(PARTITION_NAME_PREFIX_SPLIT)) {
                        throw new AnalysisException("partition name prefix can not contain " + PARTITION_NAME_PREFIX_SPLIT);
                    }
                    partitionName = partitionNamePrefix + PARTITION_NAME_PREFIX_SPLIT + partitionName;
                }
                partitionName = calculateUniquePartitionName(partitionName, cell, tablePartitions);
                MultiItemListPartitionDesc multiItemListPartitionDesc = new MultiItemListPartitionDesc(true,
                        partitionName, partitionItems, partitionProperties);
                multiItemListPartitionDesc.setSystem(true);
                partitionDescs.add(multiItemListPartitionDesc);
                partitionValueSet.add(cell);

                // update table partition
                tablePartitions.add(partitionName, cell);
            }
            List<String> partitionNames = partitionDescs.stream()
                    .map(PartitionDesc::getPartitionName).collect(Collectors.toList());
            ListPartitionDesc listPartitionDesc = new ListPartitionDesc(Lists.newArrayList(), partitionDescs);
            listPartitionDesc.setPartitionNames(partitionNames);
            listPartitionDesc.setSystem(true);
            return new AddPartitionClause(listPartitionDesc, distributionDesc,
                    partitionProperties, isTemp);
        } else {
            throw new AnalysisException("automatic partition only support partition by value.");
        }
    }

    /**
     * Calculate the unique partition name for list partition.
     */
    public static String calculateUniquePartitionName(String partitionName, PCell cell,
                                                      PCellSortedSet tablePartitions) throws AnalysisException {
        String orignialPartitionName = partitionName;
        int i = 0;
        // If the partition name already exists and their partition values are different, change the partition name.
        while (tablePartitions.containsName(partitionName) && !tablePartitions.getPCell(partitionName).equals(cell)) {
            // ensure partition name is unique with case-insensitive
            int diff = orignialPartitionName.hashCode();
            partitionName = orignialPartitionName + "_" + Integer.toHexString(diff + i);
            if (++i > 100) {
                // throw exception
                throw new AnalysisException("Failed to calculate unique partition name after multiple attempts.");
            }
        }
        return partitionName;
    }

    @VisibleForTesting
    public static String getFormatPartitionValue(String value) {
        StringBuilder sb = new StringBuilder();
        // When the value is negative
        if (value.length() > 0 && value.charAt(0) == '-') {
            sb.append("_");
        }
        for (int i = 0; i < value.length(); i++) {
            char ch = value.charAt(i);
            if ((ch >= 'A' && ch <= 'Z') || (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9')) {
                sb.append(ch);
            } else if (ch == '-' || ch == ':' || ch == ' ') {
                // Main user remove characters in time
            } else {
                int unicodeValue = value.codePointAt(i);
                String unicodeString = Integer.toHexString(unicodeValue);
                sb.append(unicodeString);
            }
        }
        return sb.toString();
    }

    private static AddPartitionClause getAddPartitionClauseForRangePartition(
            OlapTable olapTable,
            List<List<String>> partitionValues,
            boolean isTemp,
            String partitionPrefix,
            PartitionMeasure measure,
            DistributionDesc distributionDesc,
            ExpressionRangePartitionInfo expressionRangePartitionInfo,
            boolean adoptCoveringPartition) throws AnalysisException {
        String granularity = measure.getGranularity();
        long interval = measure.getInterval();
        Type firstPartitionColumnType = expressionRangePartitionInfo.getPartitionColumns(olapTable.getIdToColumn())
                .get(0).getType();
        Short replicationNum = olapTable.getTableProperty().getReplicationNum();
        if (distributionDesc == null) {
            distributionDesc = olapTable.getDefaultDistributionInfo().toDistributionDesc(olapTable.getIdToColumn());
        }
        Map<String, String> partitionProperties = ImmutableMap.of("replication_num", String.valueOf(replicationNum));

        List<PartitionDesc> partitionDescs = Lists.newArrayList();
        List<String> partitionNames = Lists.newArrayList();
        for (List<String> partitionValue : partitionValues) {
            if (partitionValue.size() != 1) {
                throw new AnalysisException("automatic partition only support single column for range partition.");
            }
            String partitionItem = partitionValue.get(0);
            DateTimeFormatter beginDateTimeFormat;
            LocalDateTime beginTime;
            LocalDateTime endTime;
            String partitionName;
            try {
                if ("NULL".equalsIgnoreCase(partitionItem)) {
                    partitionItem = "0000-01-01";
                }
                String truncated = truncateToPartitionBoundary(partitionItem, granularity);
                partitionName = DEFAULT_PARTITION_NAME_PREFIX + truncated;

                beginDateTimeFormat = DateUtils.probeFormat(partitionItem);
                beginTime = DateUtils.parseStringWithDefaultHSM(partitionItem, beginDateTimeFormat);
                TimeUnit timeUnit = toAutoPartitionTimeUnit(granularity,
                        "unsupported automatic partition granularity:" + granularity);
                beginTime = PartitionTimeUtils.truncateToUnitStart(beginTime, timeUnit);
                endTime = PartitionTimeUtils.plus(beginTime, timeUnit, interval);
                PartitionKeyDesc partitionKeyDesc =
                        createPartitionKeyDesc(firstPartitionColumnType, beginTime, endTime);

                // A partition may be coarser than the table's partition expression: ALTER TABLE ...
                // PARTITION BY <coarser expr> BETWEEN a AND b merges a range of partitions and, being
                // scoped by BETWEEN, deliberately leaves the expression alone. A temporary partition is
                // swapped into this table afterwards, so computing its bounds from the expression would
                // re-introduce the finer partitions the merge had removed.
                if (adoptCoveringPartition) {
                    Pair<String, PartitionKeyDesc> covering =
                            findCoveringPartition(olapTable, expressionRangePartitionInfo, partitionItem);
                    if (covering != null) {
                        partitionName = covering.first;
                        partitionKeyDesc = covering.second;
                    }
                }

                if (partitionPrefix != null) {
                    if (partitionPrefix.contains(PARTITION_NAME_PREFIX_SPLIT)) {
                        throw new AnalysisException("partition name prefix can not contain " + PARTITION_NAME_PREFIX_SPLIT);
                    }
                    partitionName = partitionPrefix + PARTITION_NAME_PREFIX_SPLIT + partitionName;
                }

                if (!partitionNames.contains(partitionName)) {
                    SingleRangePartitionDesc singleRangePartitionDesc =
                            new SingleRangePartitionDesc(true, partitionName, partitionKeyDesc, partitionProperties);
                    singleRangePartitionDesc.setSystem(true);
                    partitionDescs.add(singleRangePartitionDesc);
                    partitionNames.add(partitionName);
                }
            } catch (AnalysisException e) {
                LOG.warn("failed to analyse partition value", e);
                throw new AnalysisException(String.format("failed to analyse partition value:%s", partitionValue));
            }
        }
        RangePartitionDesc rangePartitionDesc = new RangePartitionDesc(Lists.newArrayList(), partitionDescs);
        rangePartitionDesc.setPartitionNames(partitionNames);
        rangePartitionDesc.setSystem(true);
        return new AddPartitionClause(rangePartitionDesc, distributionDesc, partitionProperties, isTemp);
    }

    /**
     * The existing (non-temporary) partition whose range covers {@code partitionItem}, as
     * (partition name, its bounds), or null when no partition covers the value.
     *
     * <p>Returning the partition's own name matters as much as its bounds: several values in one
     * request may fall into the same covering partition, and they must collapse into a single
     * partition desc instead of producing overlapping ranges under different names.
     *
     * <p>One O(log n) lookup in the table's range index per value, with nothing copied or sorted:
     * the RPC holds the table READ lock while it goes through every value of a request, and tablet
     * pre-split analyzes each sampled value as a request of its own, without the table lock.
     */
    private static Pair<String, PartitionKeyDesc> findCoveringPartition(
            OlapTable olapTable, ExpressionRangePartitionInfo partitionInfo, String partitionItem)
            throws AnalysisException {
        PartitionKey key;
        try {
            key = PartitionKey.createPartitionKey(
                    Collections.singletonList(new PartitionValue(partitionItem)),
                    partitionInfo.getPartitionColumns(olapTable.getIdToColumn()));
        } catch (AnalysisException e) {
            // Not fatal: fall back to the partition expression, which is what this path did before.
            LOG.warn("failed to look up the partition covering value {}", partitionItem, e);
            return null;
        }
        Map.Entry<Long, Range<PartitionKey>> covering = partitionInfo.getFormalPartitionContaining(key);
        if (covering == null) {
            return null;
        }
        Partition partition = olapTable.getPartition(covering.getKey());
        if (partition == null) {
            // Only possible without the table lock (pre-split): the partition went away after the lookup.
            // The bounds the expression gives are known to be wrong for this value, so reject the value
            // instead of falling back to them.
            throw new AnalysisException("partition " + covering.getKey() + " covering partition value "
                    + partitionItem + " no longer exists");
        }
        return Pair.create(partition.getName(), toPartitionKeyDesc(covering.getValue()));
    }

    private static PartitionKeyDesc toPartitionKeyDesc(Range<PartitionKey> range) {
        PartitionKey upper = range.upperEndpoint();
        PartitionValue upperValue = upper.isMaxValue()
                ? PartitionValue.MAX_VALUE
                : new PartitionValue(upper.getKeys().get(0).getStringValue());
        return new PartitionKeyDesc(
                Collections.singletonList(
                        new PartitionValue(range.lowerEndpoint().getKeys().get(0).getStringValue())),
                Collections.singletonList(upperValue));
    }

    private static PartitionKeyDesc createPartitionKeyDesc(Type partitionType, LocalDateTime beginTime,
                                                           LocalDateTime endTime) throws AnalysisException {
        boolean isMaxValue;
        if (partitionType.isDate()) {
            isMaxValue =
                    endTime.isAfter(TimeUtils.MAX_DATE.atTime(0, 0, 0));
        } else if (partitionType.isDatetime()) {
            isMaxValue = endTime.isAfter(
                    TimeUtils.MAX_DATETIME);
        } else {
            throw new AnalysisException(String.format("failed to analyse partition value:%s", partitionType));
        }
        DateTimeFormatter outputDateFormat = PartitionTimeUtils.getPartitionBoundFormatter(partitionType);
        String lowerBound = beginTime.format(outputDateFormat);

        PartitionValue upperPartitionValue;
        if (isMaxValue) {
            upperPartitionValue = PartitionValue.MAX_VALUE;
        } else {
            String upperBound = endTime.format(outputDateFormat);
            upperPartitionValue = new PartitionValue(upperBound);
        }

        return new PartitionKeyDesc(
                Collections.singletonList(new PartitionValue(lowerBound)),
                Collections.singletonList(upperPartitionValue));
    }

    public static SlotRef getSlotRefFromFunctionCall(Expr expr) {
        if (expr instanceof FunctionCallExpr) {
            ArrayList<Expr> children = expr.getChildren();
            for (Expr child : children) {
                if (child instanceof SlotRef) {
                    return (SlotRef) child;
                }
            }
        }
        return null;
    }

    public static SlotRef getSlotRefFromCast(Expr expr) {
        if (expr instanceof CastExpr) {
            CastExpr castExpr = (CastExpr) expr;
            ArrayList<Expr> children = castExpr.getChildren();
            for (Expr child : children) {
                SlotRef slotRef = null;
                if (child instanceof SlotRef) {
                    slotRef = (SlotRef) child;
                } else if (child instanceof CastExpr) {
                    slotRef = getSlotRefFromCast(child);
                } else if (child instanceof FunctionCallExpr) {
                    slotRef = getSlotRefFromFunctionCall(child);
                }
                if (slotRef != null) {
                    return slotRef;
                }
            }
        }
        return null;
    }

    public static Type[] replaceNullTypes2Booleans(Type[] types) {
        return Arrays.stream(types).map(type -> replaceNullType2Boolean(type)).toArray(Type[]::new);
    }

    /**
     * Returns true if the type is NULL or contains NULL inside an ARRAY/MAP/STRUCT. Such a type was inferred
     * from the context rather than declared, and NULL has no SQL spelling.
     */
    public static boolean containsNullType(Type type) {
        if (type.isNull()) {
            return true;
        } else if (type.isArrayType()) {
            return containsNullType(((ArrayType) type).getItemType());
        } else if (type.isMapType()) {
            MapType mapType = (MapType) type;
            return containsNullType(mapType.getKeyType()) || containsNullType(mapType.getValueType());
        } else if (type.isStructType()) {
            for (StructField field : ((StructType) type).getFields()) {
                if (containsNullType(field.getType())) {
                    return true;
                }
            }
        }
        return false;
    }

    public static Type replaceNullType2Boolean(Type type) {
        if (type.isNull()) {
            return BooleanType.BOOLEAN;
        } else if (type.isArrayType()) {
            Type childType = ((ArrayType) type).getItemType();
            Type newType = replaceNullType2Boolean(childType);
            if (!childType.equals(newType)) {
                return new ArrayType(newType);
            }
        } else if (type.isMapType()) {
            Type keyType = ((MapType) type).getKeyType();
            Type valueType = ((MapType) type).getValueType();
            Type nkt = replaceNullType2Boolean(keyType);
            Type nvt = replaceNullType2Boolean(valueType);
            if (!keyType.equals(nkt) || !valueType.equals(nvt)) {
                return new MapType(nkt, nvt);
            }
        } else if (type.isStructType()) {
            ArrayList<StructField> newFields = Lists.newArrayList();
            for (StructField sf : ((StructType) type).getFields()) {
                newFields.add(new StructField(sf.getName(), sf.getFieldId(),
                        replaceNullType2Boolean(sf.getType()), sf.getComment()));
            }
            return new StructType(newFields);
        }
        return type;
    }

    public static void replaceNullTypeInExprTree(Expr expr) {
        for (Expr child : expr.getChildren()) {
            replaceNullTypeInExprTree(child);
        }

        Type currentType = expr.getType();
        if (currentType != null) {
            Type hackedType = replaceNullType2Boolean(currentType);
            if (!currentType.equals(hackedType)) {
                expr.setType(hackedType);
            }
        }
    }

    public static void checkNondeterministicFunction(ParseNode node) {
        findFunctionCall(node, FunctionCallExpr::isNondeterministicBuiltinFnName).ifPresent(expr -> {
            throw new SemanticException("Materialized view query statement select item " +
                    ExprToSql.toSql(expr) + " not supported nondeterministic function", expr.getPos());
        });
    }

    public static Optional<FunctionCallExpr> findCurrentTimeFunction(ParseNode node) {
        return findFunctionCall(node, AnalyzerUtils::readsCurrentTime);
    }

    private static boolean readsCurrentTime(FunctionCallExpr expr) {
        Function fn = expr.getFn();
        if (fn instanceof SqlFunction sqlFunction) {
            return sqlFunction.getAnalyzeExpr() != null
                    && findCurrentTimeFunction(sqlFunction.getAnalyzeExpr()).isPresent();
        }
        // A UDF may share a time function's name with another signature.
        if (fn != null && fn.getBinaryType() != TFunctionBinaryType.BUILTIN) {
            return false;
        }
        String functionName = expr.getFunctionName();
        if (!FunctionSet.nonDeterministicTimeFunctions.contains(functionName)) {
            return false;
        }
        // unix_timestamp(x) converts its argument; only the no-argument form reads the clock.
        return !FunctionSet.UNIX_TIMESTAMP.equals(functionName) || expr.getChildren().isEmpty();
    }

    private static Optional<FunctionCallExpr> findFunctionCall(ParseNode node, Predicate<FunctionCallExpr> predicate) {
        List<FunctionCallExpr> matches = new ArrayList<>();
        new AstTraverser<Void, Void>() {
            @Override
            public Void visitFunctionCall(FunctionCallExpr expr, Void context) {
                if (!matches.isEmpty()) {
                    return null;
                }
                if (predicate.apply(expr)) {
                    matches.add(expr);
                    return null;
                }
                return super.visitFunctionCall(expr, context);
            }

            @Override
            public Void visitSetOp(SetOperationRelation node, Void context) {
                super.visitSetOp(node, context);
                if (node.getOrderBy() != null) {
                    node.getOrderBy().forEach(orderBy -> visit(orderBy.getExpr(), context));
                }
                return null;
            }

            @Override
            public Void visitValues(ValuesRelation node, Void context) {
                if (node.hasWithClause()) {
                    node.getCteRelations().forEach(cte -> visit(cte, context));
                }
                if (node.getOrderBy() != null) {
                    node.getOrderBy().forEach(orderBy -> visit(orderBy.getExpr(), context));
                }
                node.getRows().forEach(row -> row.forEach(expr -> visit(expr, context)));
                return null;
            }
        }.visit(node);
        return matches.stream().findFirst();
    }

    static class NonDeterministicAnalyzeVisitor extends AstTraverser<Void, Void> {
        Optional<String> nonDeterministicFunctionOpt = Optional.empty();

        public Pair<Boolean, String> getResult() {
            return Pair.create(nonDeterministicFunctionOpt.isPresent(), nonDeterministicFunctionOpt.orElse(null));
        }

        private boolean containsNonDeterministicFunction(FunctionCallExpr expr) {
            String functionName = expr.getFunctionName();
            if (functionName == null) {
                return false;
            }
            return FunctionSet.allNonDeterministicFunctions.contains(functionName);
        }

        @Override
        public Void visitSelect(SelectRelation node, Void context) {
            if (node.getSelectList() != null) {
                for (SelectListItem item : node.getSelectList().getItems()) {
                    Expr expr = item.getExpr();
                    if (expr instanceof FunctionCallExpr) {
                        FunctionCallExpr functionCallExpr = (FunctionCallExpr) expr;
                        if (containsNonDeterministicFunction(functionCallExpr)) {
                            nonDeterministicFunctionOpt =
                                    Optional.ofNullable(functionCallExpr.getFunctionName());
                            return null;
                        }
                    }
                }
            }
            return super.visitSelect(node, context);
        }

        @Override
        public Void visitFunctionCall(FunctionCallExpr expr, Void context) {
            if (containsNonDeterministicFunction(expr)) {
                nonDeterministicFunctionOpt = Optional.ofNullable(expr.getFunctionName());
                return null;
            }
            for (Expr param : expr.getChildren()) {
                visit(param);
                if (nonDeterministicFunctionOpt.isPresent()) {
                    return null;
                }
            }
            return null;
        }
    }

    /**
     * Check if the function is a non-deterministic function with strict mode, eg current_date/current_timestamp also
     * is treated as non-deterministic function too.
     *
     * @param node the node to check
     * @return true if node contains non-deterministic functions, false otherwise.
     */
    public static Pair<Boolean, String> containsNonDeterministicFunction(ParseNode node) {
        NonDeterministicAnalyzeVisitor visitor = new NonDeterministicAnalyzeVisitor();
        visitor.visit(node);
        return visitor.getResult();
    }

    public static void checkAutoPartitionTableLimit(FunctionCallExpr functionCallExpr, String prePartitionGranularity) {
        if (prePartitionGranularity == null) {
            return;
        }
        String functionName = functionCallExpr.getFunctionName();
        if (FunctionSet.DATE_TRUNC.equalsIgnoreCase(functionName)) {
            Expr expr = functionCallExpr.getParams().exprs().get(0);
            String functionGranularity = ((StringLiteral) expr).getStringValue();
            if (!prePartitionGranularity.equalsIgnoreCase(functionGranularity)) {
                throw new ParsingException("The partition granularity of automatic partition table " +
                        "batch creation in advance should be consistent", functionCallExpr.getPos());
            }
        } else if (FunctionSet.TIME_SLICE.equalsIgnoreCase(functionName)) {
            throw new ParsingException("time_slice does not support pre-created partitions", functionCallExpr.getPos());
        }
    }

    public static List<String> checkAndExtractPartitionCol(FunctionCallExpr expr, List<ColumnDef> columnDefs) {
        return checkAndExtractPartitionCol(expr, columnDefs, AnalyzerUtils.DATE_TRUNC_SUPPORTED_PARTITION_FORMAT);
    }

    /**
     * Check the partition expr is legal and extract partition columns
     * TODO: support date_trunc('week', dt) for normal olap table.
     *
     * @param expr                      partition expr
     * @param columnDefs                partition column defs
     * @param supportedDateTruncFormats date trunc supported formats which are a bit different bewtween mv and olap table
     * @return partition column names
     */
    public static List<String> checkAndExtractPartitionCol(FunctionCallExpr expr, List<ColumnDef> columnDefs,
                                                           Set<String> supportedDateTruncFormats) {
        String functionName = expr.getFunctionName();
        NodePosition pos = expr.getPos();
        List<String> columnList = Lists.newArrayList();
        List<Expr> paramsExpr = expr.getParams().exprs();
        if (FunctionSet.DATE_TRUNC.equals(functionName)) {
            if (paramsExpr.size() != 2) {
                throw new ParsingException(PARSER_ERROR_MSG.unsupportedExprWithInfo(ExprToSql.toSql(expr), "PARTITION BY"), pos);
            }
            Expr firstExpr = paramsExpr.get(0);
            Expr secondExpr = paramsExpr.get(1);
            String partitionColumnName;
            if (secondExpr instanceof SlotRef) {
                partitionColumnName = ((SlotRef) secondExpr).getColumnName();
                columnList.add(partitionColumnName);
            } else {
                throw new ParsingException(PARSER_ERROR_MSG.unsupportedExprWithInfo(ExprToSql.toSql(expr), "PARTITION BY"), pos);
            }

            if (firstExpr instanceof StringLiteral) {
                StringLiteral stringLiteral = (StringLiteral) firstExpr;
                String fmt = stringLiteral.getValue();
                if (!supportedDateTruncFormats.contains(fmt.toLowerCase())) {
                    throw new ParsingException(PARSER_ERROR_MSG.unsupportedExprWithInfo(ExprToSql.toSql(expr), "PARTITION BY"),
                            pos);
                }
                checkPartitionColumnTypeValid(expr, columnDefs, pos, partitionColumnName, fmt);
            } else {
                throw new ParsingException(PARSER_ERROR_MSG.unsupportedExprWithInfo(ExprToSql.toSql(expr), "PARTITION BY"), pos);
            }

        } else if (FunctionSet.TIME_SLICE.equals(functionName)) {
            if (paramsExpr.size() != 4) {
                throw new ParsingException(PARSER_ERROR_MSG.unsupportedExprWithInfo(ExprToSql.toSql(expr), "PARTITION BY"), pos);
            }
            Expr firstExpr = paramsExpr.get(0);
            String partitionColumnName;
            if (firstExpr instanceof SlotRef) {
                partitionColumnName = ((SlotRef) firstExpr).getColumnName();
                columnList.add(partitionColumnName);
            } else {
                throw new ParsingException(PARSER_ERROR_MSG.unsupportedExprWithInfo(ExprToSql.toSql(expr), "PARTITION BY"), pos);
            }
            Expr secondExpr = paramsExpr.get(1);
            Expr thirdExpr = paramsExpr.get(2);
            if (secondExpr instanceof IntLiteral && thirdExpr instanceof StringLiteral) {
                StringLiteral stringLiteral = (StringLiteral) thirdExpr;
                String fmt = stringLiteral.getValue();
                if (!AnalyzerUtils.TIME_SLICE_SUPPORTED_PARTITION_FORMAT.contains(fmt.toLowerCase())) {
                    throw new ParsingException(PARSER_ERROR_MSG.unsupportedExprWithInfo(ExprToSql.toSql(expr), "PARTITION BY"),
                            pos);
                }
                // For materialized views currently columnDefs == null
                checkPartitionColumnTypeValid(expr, columnDefs, pos, partitionColumnName, fmt);
            } else {
                throw new ParsingException(PARSER_ERROR_MSG.unsupportedExprWithInfo(ExprToSql.toSql(expr), "PARTITION BY"), pos);
            }
            Expr fourthExpr = paramsExpr.get(3);
            if (fourthExpr instanceof StringLiteral) {
                StringLiteral boundaryLiteral = (StringLiteral) fourthExpr;
                String boundary = boundaryLiteral.getValue();
                if (!"floor".equalsIgnoreCase(boundary)) {
                    throw new ParsingException(PARSER_ERROR_MSG.unsupportedExprWithInfoAndExplain(ExprToSql.toSql(expr),
                            "PARTITION BY", "Automatic partitioning does not support the ceil parameter"), pos);
                }
            } else {
                throw new ParsingException(PARSER_ERROR_MSG.unsupportedExprWithInfo(ExprToSql.toSql(expr), "PARTITION BY"), pos);
            }
        } else if (FunctionSet.STR2DATE.equals(functionName)) {
            if (paramsExpr.size() != 2) {
                throw new ParsingException(PARSER_ERROR_MSG.unsupportedExprWithInfo(ExprToSql.toSql(expr), "PARTITION BY"), pos);
            }
            Expr firstExpr = paramsExpr.get(0);
            Expr secondExpr = paramsExpr.get(1);
            if (firstExpr instanceof SlotRef) {
                SlotRef slotRef = (SlotRef) firstExpr;
                columnList.add(slotRef.getColumnName());
            } else {
                throw new ParsingException(PARSER_ERROR_MSG.unsupportedExprWithInfo(ExprToSql.toSql(expr), "PARTITION BY"), pos);
            }

            if (!(secondExpr instanceof StringLiteral)) {
                throw new ParsingException(PARSER_ERROR_MSG.unsupportedExprWithInfo(ExprToSql.toSql(expr), "PARTITION BY"), pos);
            }

        } else {
            throw new ParsingException(PARSER_ERROR_MSG.unsupportedExprWithInfo(ExprToSql.toSql(expr), "PARTITION BY"), pos);
        }
        return columnList;
    }

    private static void checkPartitionColumnTypeValid(FunctionCallExpr expr, List<ColumnDef> columnDefs,
                                                      NodePosition pos, String partitionColumnName, String fmt) {
        // For materialized views currently columnDefs == null
        if (columnDefs != null && ("hour".equalsIgnoreCase(fmt) || "minute".equalsIgnoreCase(fmt))) {
            ColumnDef partitionDef = findPartitionDefByName(columnDefs, partitionColumnName);
            if (partitionDef == null) {
                throw new ParsingException(PARSER_ERROR_MSG.unsupportedExprWithInfo(ExprToSql.toSql(expr), "PARTITION BY"), pos);
            }
            if (partitionDef.getType() != DateType.DATETIME) {
                throw new ParsingException(PARSER_ERROR_MSG.unsupportedExprWithInfoAndExplain(ExprToSql.toSql(expr),
                        "PARTITION BY", "The hour/minute parameter only supports datetime type"), pos);
            }
        }
    }

    private static ColumnDef findPartitionDefByName(List<ColumnDef> columnDefs, String partitionName) {
        for (ColumnDef columnDef : columnDefs) {
            if (partitionName.equalsIgnoreCase(columnDef.getName())) {
                return columnDef;
            }
        }
        return null;
    }

    public static boolean containsIgnoreCase(List<String> list, String soughtFor) {
        for (String current : list) {
            if (current.equalsIgnoreCase(soughtFor)) {
                return true;
            }
        }
        return false;
    }

    // rename slotRef in expr to newColName
    public static Expr renameSlotRef(Expr expr, String newColName) {
        if (expr instanceof FunctionCallExpr) {
            for (int i = 0; i < expr.getChildren().size(); i++) {
                Expr child = expr.getChildren().get(i);
                if (child instanceof SlotRef) {
                    expr.setChild(i, new SlotRef(null, newColName));
                    break;
                }
            }
            return expr;
        } else if (expr instanceof CastExpr) {
            CastExpr castExpr = (CastExpr) expr;
            ArrayList<Expr> children = castExpr.getChildren();
            for (Expr child : children) {
                return renameSlotRef(child, newColName);
            }
        }
        return expr;
    }

    public static boolean isGranularityGreater(String g1, String g2) {
        Map<String, Integer> orderMap = Map.of(
                "minute", 0,
                "hour", 1,
                "day", 2,
                "month", 3,
                "year", 4
        );

        if (g1 == null || g2 == null) {
            return false;
        }

        Integer order1 = orderMap.get(g1.toLowerCase());
        Integer order2 = orderMap.get(g2.toLowerCase());

        if (order1 == null || order2 == null) {
            return false;
        }

        return order1 > order2;
    }

    /**
     * The table an UPDATE, DELETE or MERGE writes to. An external target was resolved before the meta lock was
     * taken, because the lock covers nothing about it (see {@link PreResolvedState#WRITE_TARGET}); a miss -- an
     * internal target, or a pre-resolve that did not succeed -- resolves it here, the way it always was.
     */
    public static Table resolveWriteTarget(ConnectContext session, TableName tableName) {
        return session.getPreResolvedState().takeOrResolve(PreResolvedState.WRITE_TARGET, tableName, () -> {
            Database db = GlobalStateMgr.getCurrentState().getMetadataMgr()
                    .getDb(session, tableName.getCatalog(), tableName.getDb());
            if (db == null) {
                throw new SemanticException("Database %s is not found", tableName.getCatalogAndDb());
            }
            return MetaUtils.getSessionAwareTable(session, null, tableName);
        });
    }

    /**
     * Points the target relation of an UPDATE, DELETE or MERGE on an Iceberg branch at that branch, so the
     * statement reads the rows it rewrites from the branch. The commit goes to the same branch. Like Iceberg, the
     * branch is read and written with the table's current schema.
     */
    public static void setIcebergWriteBranch(TableRelation targetRelation, Table table, String branch) {
        if (branch == null) {
            return;
        }
        if (!(table instanceof IcebergTable icebergTable)) {
            throw new SemanticException("Only an Iceberg table can be written on a branch");
        }
        SnapshotRef snapshotRef = icebergTable.getNativeTable().refs().get(branch);
        if (snapshotRef == null) {
            throw new SemanticException("Cannot find snapshot with reference name: %s", branch);
        }
        if (!snapshotRef.isBranch()) {
            throw new SemanticException("%s is a tag, not a branch", branch);
        }
        targetRelation.setQueryPeriod(new QueryPeriod(QueryPeriod.PeriodType.VERSION, new StringLiteral(branch)));
    }

    public static TableRef normalizedTableRef(TableRef tableRef, ConnectContext context) {
        if (tableRef == null) {
            throw new SemanticException("Table ref is null");
        }
        TableName tableName = new TableName(tableRef.getCatalogName(), tableRef.getDbName(),
                tableRef.getTableName(), tableRef.getPos());
        tableName.normalization(context);
        QualifiedName qualifiedName = QualifiedName.of(
                Arrays.asList(tableName.getCatalog(), tableName.getDb(), tableName.getTbl()),
                tableRef.getPos());
        String alias = tableRef.hasExplicitAlias() ? tableRef.getExplicitAlias() : null;
        return new TableRef(qualifiedName, tableRef.getPartitionRef(), alias, tableRef.getPos());
    }
}
