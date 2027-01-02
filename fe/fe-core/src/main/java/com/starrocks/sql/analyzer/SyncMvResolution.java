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

import com.starrocks.catalog.Column;
import com.starrocks.sql.ast.MVColumnItem;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.ExprUtils;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.type.GeoType;
import com.starrocks.type.Type;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import javax.annotation.Nullable;

/**
 * The definition of a synchronous materialized view derived from its CREATE statement: one item per derived MV
 * column with its define expression, and the WHERE predicate. Or, when the statement no longer yields a definition,
 * the reason why.
 */
public class SyncMvResolution {
    private final boolean resolvable;
    private final List<MVColumnItem> items;
    @Nullable
    private final Expr whereClause;
    @Nullable
    private final String error;
    @Nullable
    private final String definitionChange;

    private SyncMvResolution(boolean resolvable, List<MVColumnItem> items, @Nullable Expr whereClause,
                             @Nullable String error, @Nullable String definitionChange) {
        this.resolvable = resolvable;
        this.items = items;
        this.whereClause = whereClause;
        this.error = error;
        this.definitionChange = definitionChange;
    }

    public static SyncMvResolution resolved(List<MVColumnItem> items, @Nullable Expr whereClause) {
        return new SyncMvResolution(true, items, whereClause, null, null);
    }

    public static SyncMvResolution unresolvable(String error) {
        return new SyncMvResolution(false, List.of(), null, error, null);
    }

    /**
     * This definition, marked as no longer matching an MV without a definition record, for {@code reason}: the view
     * is then reported as changed, and loads still compute its columns with this definition.
     */
    public SyncMvResolution withDefinitionChange(String reason) {
        return new SyncMvResolution(resolvable, items, whereClause, error, reason);
    }

    public static String typeChangeReason(String columnName, String from, String to) {
        return String.format("the type of column %s changed from %s to %s; rebuild the materialized view",
                Column.removeNamePrefix(columnName), from, to);
    }

    public boolean isResolvable() {
        return resolvable;
    }

    public List<MVColumnItem> getItems() {
        return items;
    }

    @Nullable
    public Expr getWhereClause() {
        return whereClause;
    }

    @Nullable
    public String getError() {
        return error;
    }

    // Why the definition no longer matches an MV without a definition record, or null.
    @Nullable
    public String getDefinitionChange() {
        return definitionChange;
    }

    /**
     * Maps the items onto the columns of an MV schema as {@link MVColumnItem#toMVColumn} built them at CREATE: a
     * column whose name (shadow prefix removed) is a source column name was copied from the source column and gets
     * no expression; any other column gets the define expression of the item with its name. A derived item named
     * like a source column is hidden by it. A column that is not a source column and has no item is missing.
     * Items without a column are ignored.
     */
    public Mapping mapTo(List<Column> mvSchema, List<Column> sourceSchema) {
        Map<String, Column> sources = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        sourceSchema.forEach(column -> sources.put(Column.removeNamePrefix(column.getName()), column));
        Map<String, MVColumnItem> itemsByName = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        items.forEach(item -> itemsByName.put(item.getName(), item));

        Map<String, Expr> exprs = new HashMap<>();
        List<String> hiddenColumns = new ArrayList<>();
        for (Column column : mvSchema) {
            String name = Column.removeNamePrefix(column.getName());
            MVColumnItem item = itemsByName.get(name);
            Column source = sources.get(name);
            boolean direct = item != null && isColumnReference(item);
            if (column.getType().isGeoType() || (direct && source != null && source.getType().isGeoType())) {
                String error = geoProjectionError(name, column, source, item);
                if (error != null) {
                    return new Mapping(Map.of(), List.of(), error);
                }
            }
            if (source != null) {
                if (item != null && !direct) {
                    hiddenColumns.add(column.getName());
                }
            } else if (item != null) {
                exprs.put(column.getName(), item.getDefineExpr());
            } else {
                return new Mapping(Map.of(), List.of(), missingExpressionReason(name));
            }
        }
        return new Mapping(exprs, hiddenColumns, null);
    }

    public static String missingExpressionReason(String columnName) {
        return "the definition gives no expression for column " + Column.removeNamePrefix(columnName);
    }

    @Nullable
    private static String geoProjectionError(String name, Column column, @Nullable Column source,
                                             @Nullable MVColumnItem item) {
        String reason;
        if (source == null || item == null || !isColumnReference(item)
                || !name.equalsIgnoreCase(((SlotRef) item.getDefineExpr()).getColumnName())) {
            reason = "no direct source column in the definition";
        } else if (!column.getColumnId().equals(source.getColumnId()) || column.getUniqueId() != source.getUniqueId()) {
            reason = "source column identity no longer matches";
        } else if (!column.getType().equals(source.getType()) || !column.getType().equals(item.getType())) {
            reason = String.format("stored descriptor %s, source %s, definition %s",
                    geoDescriptor(column.getType()), geoDescriptor(source.getType()), geoDescriptor(item.getType()));
        } else if (column.isAllowNull() != source.isAllowNull() || column.isAllowNull() != item.isAllowNull()) {
            reason = "source nullability no longer matches";
        } else {
            return null;
        }
        return String.format("native GEO column %s: %s; rebuild the materialized view", name, reason);
    }

    private static Object geoDescriptor(Type type) {
        return type instanceof GeoType geo ? geo.getGeoDescriptor() : type;
    }

    // A non-aggregate item that projects a source column as it is.
    private static boolean isColumnReference(MVColumnItem item) {
        return item.getAggregationType() == null && item.getDefineExpr() instanceof SlotRef slot
                && !ExprUtils.isStructFieldAccess(slot);
    }

    /**
     * Rejects presigned functions and FE metadata functions in an analyzed definition expression, also inside the
     * bodies of the SQL UDFs it calls. Both run with the identity of the context that folds them, which for a
     * restored definition is ROOT.
     */
    public static void checkAllowedFunctions(Expr analyzed) {
        if (AnalyzerUtils.containsPresignedFunction(analyzed)) {
            throw new SemanticException(
                    "Presigned functions are not allowed in a synchronous materialized view definition");
        }
        if (AnalyzerUtils.containsFunction(analyzed, fn -> fn != null && fn.isMetaFunction())) {
            throw new SemanticException(
                    "FE metadata functions are not allowed in a synchronous materialized view definition");
        }
    }

    /** How the items of a resolution map onto the columns of one MV schema. */
    public static class Mapping {
        // MV column name, as spelled in the MV schema -> define expression
        private final Map<String, Expr> exprs;
        // MV columns whose derived item is hidden by a source column of the same name
        private final List<String> hiddenColumns;
        @Nullable
        private final String definitionError;

        private Mapping(Map<String, Expr> exprs, List<String> hiddenColumns, @Nullable String definitionError) {
            this.exprs = exprs;
            this.hiddenColumns = hiddenColumns;
            this.definitionError = definitionError;
        }

        public Map<String, Expr> getExprs() {
            return exprs;
        }

        public List<String> getHiddenColumns() {
            return hiddenColumns;
        }

        // A column cannot be populated from this definition and source schema.
        @Nullable
        public String getDefinitionError() {
            return definitionError;
        }
    }
}
