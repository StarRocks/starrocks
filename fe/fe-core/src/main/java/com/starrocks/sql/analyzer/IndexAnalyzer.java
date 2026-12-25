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

import com.google.common.base.Strings;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.ColumnId;
import com.starrocks.catalog.DefaultExpr;
import com.starrocks.catalog.Index;
import com.starrocks.catalog.IndexParams;
import com.starrocks.catalog.IndexParams.IndexParamItem;
import com.starrocks.catalog.IndexParams.IndexParamType;
import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Table;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.InvertedIndexParams;
import com.starrocks.common.NgramBfIndexParamsKey;
import com.starrocks.common.VectorIndexParams;
import com.starrocks.common.VectorIndexParams.CommonIndexParamKey;
import com.starrocks.common.VectorIndexParams.IndexParamsKey;
import com.starrocks.common.VectorIndexParams.SearchParamsKey;
import com.starrocks.common.VectorIndexParams.VectorIndexType;
import com.starrocks.server.RunMode;
import com.starrocks.sql.ast.AggregateType;
import com.starrocks.sql.ast.IndexDef;
import com.starrocks.sql.ast.KeysType;
import com.starrocks.sql.ast.expression.ArrayExpr;
import com.starrocks.sql.ast.expression.CastExpr;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.LiteralExpr;
import com.starrocks.sql.ast.expression.NullLiteral;
import com.starrocks.type.ArrayType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.ScalarType;
import com.starrocks.type.Type;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

import static com.starrocks.common.InvertedIndexParams.CommonIndexParamKey.IMP_LIB;
import static com.starrocks.common.InvertedIndexParams.IndexParamsKey.DICT_GRAM_NUM;
import static com.starrocks.common.InvertedIndexParams.IndexParamsKey.PARSER;
import static com.starrocks.common.InvertedIndexParams.InvertedIndexImpType.BUILTIN;
import static com.starrocks.common.InvertedIndexParams.InvertedIndexImpType.CLUCENE;

/**
 * Analyzer for IndexDef validation and analysis.
 * This class contains all the analyze logic that was previously in IndexDef.
 */
public class IndexAnalyzer {

    private static final int MAX_INDEX_NAME_LENGTH = 64;

    // InvertedIndexUtil constants
    public static String INVERTED_INDEX_IMP_LIB_KEY = IMP_LIB.name().toLowerCase(Locale.ROOT);

    public static String INVERTED_INDEX_PARSER_KEY = PARSER.name().toLowerCase(Locale.ROOT);
    public static String INVERTED_INDEX_PARSER_NONE = "none";
    public static String INVERTED_INDEX_PARSER_STANDARD = "standard";
    public static String INVERTED_INDEX_PARSER_ENGLISH = "english";
    public static String INVERTED_INDEX_PARSER_CHINESE = "chinese";

    public static String INVERTED_INDEX_DICT_GRAM_NUM_KEY = DICT_GRAM_NUM.toString().toLowerCase(Locale.ROOT);
    public static String INVERTED_INDEX_LOWER_CASE_KEY = "lower_case";

    // BloomFilterIndexUtil constants
    public static final String FPP_KEY = NgramBfIndexParamsKey.BLOOM_FILTER_FPP.toString().toLowerCase(Locale.ROOT);
    public static final String GRAM_NUM_KEY = NgramBfIndexParamsKey.GRAM_NUM.toString().toLowerCase(Locale.ROOT);
    public static final String CASE_SENSITIVE_KEY = NgramBfIndexParamsKey.CASE_SENSITIVE.toString().toLowerCase(Locale.ROOT);
    private static final double MAX_FPP = 0.05;
    private static final double MIN_FPP = 0.0001;

    /**
     * Analyzes the basic properties of an index definition.
     *
     * @param indexDef the index definition to analyze
     * @throws SemanticException if validation fails
     */
    public static void analyze(IndexDef indexDef) {
        if (indexDef.getColumns() == null) {
            throw new SemanticException("Index can not accept null column.");
        }
        if (Strings.isNullOrEmpty(indexDef.getIndexName())) {
            throw new SemanticException("index name cannot be blank.");
        }
        if (indexDef.getIndexName().length() > MAX_INDEX_NAME_LENGTH) {
            throw new SemanticException("index name too long, the index name length at most is 64.");
        }
        TreeSet<String> distinct = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        distinct.addAll(indexDef.getColumns());
        if (indexDef.getColumns().size() != distinct.size()) {
            throw new SemanticException("columns of index has duplicated.");
        }

        // right now only support single column index
        if (indexDef.getColumns().size() != 1) {
            throw new SemanticException(indexDef.getIndexName() + " index can only apply to a single column.");
        }
    }

    /**
     * Checks that a column of the given type can carry a BITMAP index.
     *
     * @throws SemanticException if the type is not supported
     */
    public static void checkBitmapColumnType(String columnName, PrimitiveType colType) {
        // The BE writes the bitmap dictionary with a value-seek encoding, which 256-bit decimals do not have.
        if (!(colType.isDateType() ||
                colType.isFixedPointType() || (colType.isDecimalV3Type() && colType != PrimitiveType.DECIMAL256) ||
                colType.isStringType() || colType == PrimitiveType.BOOLEAN)) {
            throw new SemanticException(colType + " is not supported in bitmap index. "
                    + "invalid column: " + columnName);
        }
    }

    /**
     * Checks if a column is compatible with the specified index type and table keys type.
     *
     * @param column     the column to check
     * @param indexType  the type of the index
     * @param properties the index properties
     * @param keysType   the table keys type
     * @throws SemanticException if the column is not compatible with the index type
     */
    public static void checkColumn(Column column, IndexDef.IndexType indexType,
                                   Map<String, String> properties, KeysType keysType) {
        if (indexType == IndexDef.IndexType.BITMAP) {
            String indexColName = column.getName();
            checkBitmapColumnType(indexColName, column.getPrimitiveType());
            if ((keysType == KeysType.AGG_KEYS || keysType == KeysType.UNIQUE_KEYS) && !column.isKey()) {
                throw new SemanticException(
                        "BITMAP index only used in columns of DUP_KEYS/PRIMARY_KEYS table or key columns of"
                                + " UNIQUE_KEYS/AGG_KEYS table. invalid column: " + indexColName);
            }
        } else if (indexType == IndexDef.IndexType.GIN) {
            checkInvertedIndexValid(column, properties, keysType);
        } else if (indexType == IndexDef.IndexType.NGRAMBF) {
            checkNgramBloomFilterIndexValid(column, properties, keysType);
        } else if (indexType == IndexDef.IndexType.VECTOR) {
            checkVectorIndexValid(column, properties, keysType);
        } else {
            throw new SemanticException("Unsupported index type: " + indexType);
        }
    }

    // InvertedIndexUtil methods
    public static String getInvertedIndexParser(Map<String, String> properties) {
        String parser = properties == null ? null : properties.get(INVERTED_INDEX_PARSER_KEY);
        // default is "none" if not set
        return parser != null ? parser : INVERTED_INDEX_PARSER_NONE;
    }

    private static boolean validGinColumnType(Column column) {
        return (column.getType() instanceof ScalarType)
                && (column.getPrimitiveType() == PrimitiveType.CHAR || column.getPrimitiveType() == PrimitiveType.VARCHAR);
    }

    public static void checkInvertedIndexValid(Column column, Map<String, String> properties, KeysType keysType) {
        if (keysType != KeysType.DUP_KEYS && keysType != KeysType.PRIMARY_KEYS) {
            throw new SemanticException("The inverted index can only be build on DUPLICATE/PRIMARY_KEYS table.");
        }
        if (!validGinColumnType(column)) {
            throw new SemanticException("The inverted index can only be build on column with type of CHAR/STRING/VARCHAR type.");
        }
        lowerCasePropertyKeys(properties);

        if (properties.containsKey(INVERTED_INDEX_IMP_LIB_KEY)) {
            String impValue = properties.get(INVERTED_INDEX_IMP_LIB_KEY);
            if (!(CLUCENE.name().equalsIgnoreCase(impValue) || BUILTIN.name().equalsIgnoreCase(impValue))) {
                throw new SemanticException("Only support clucene or builtin implement for now");
            }

            if (!BUILTIN.name().equalsIgnoreCase(impValue) && RunMode.isSharedDataMode()) {
                throw new SemanticException("Clucene inverted index does not support shared data mode");
            }
        } else if (RunMode.isSharedDataMode()) {
            properties.put(INVERTED_INDEX_IMP_LIB_KEY, BUILTIN.name().toLowerCase(Locale.ROOT));
        }

        String noMatchParamKey = properties.keySet().stream()
                .filter(key -> !InvertedIndexParams.SUPPORTED_PARAM_KEYS.contains(key.toLowerCase(Locale.ROOT)))
                .collect(Collectors.joining(","));
        if (StringUtils.isNotEmpty(noMatchParamKey)) {
            throw new SemanticException(String.format("Do not support parameters %s for GIN. ", noMatchParamKey));
        }

        checkInvertedIndexParser(column.getName(), column.getPrimitiveType(), properties);
        checkInvertedIndexNgram(properties);
        checkInvertedIndexLowerCase(properties);

        // add default properties
        addDefaultProperties(properties);
    }

    // BE finds the GIN properties by exact lower-case key, so any other spelling must be folded before storing.
    private static void lowerCasePropertyKeys(Map<String, String> properties) {
        if (properties.keySet().stream().allMatch(key -> key.equals(key.toLowerCase(Locale.ROOT)))) {
            return;
        }
        Map<String, String> lowerCased = new LinkedHashMap<>();
        for (Entry<String, String> entry : properties.entrySet()) {
            String key = entry.getKey().toLowerCase(Locale.ROOT);
            if (lowerCased.containsKey(key)) {
                throw new SemanticException("Duplicated index property for GIN after lower-casing the key: " + key);
            }
            lowerCased.put(key, entry.getValue());
        }
        properties.clear();
        properties.putAll(lowerCased);
    }

    private static void addDefaultProperties(Map<String, String> properties) {
        IndexParams.getInstance().getKeySetByIndexTypeWithDefaultValue(IndexDef.IndexType.GIN).entrySet()
                .stream().filter(entry -> !properties.containsKey(entry.getKey().toLowerCase(Locale.ROOT)))
                .forEach(entry -> properties.put(entry.getKey().toLowerCase(Locale.ROOT), entry.getValue().getDefaultValue()));
    }

    public static void checkInvertedIndexParser(
            String indexColName, PrimitiveType colType, Map<String, String> properties) throws SemanticException {
        String parser = getInvertedIndexParser(properties);
        if (colType.isStringType()) {
            if (!(parser.equals(INVERTED_INDEX_PARSER_NONE)
                    || parser.equals(INVERTED_INDEX_PARSER_STANDARD)
                    || parser.equals(INVERTED_INDEX_PARSER_ENGLISH)
                    || parser.equals(INVERTED_INDEX_PARSER_CHINESE))) {
                throw new SemanticException("INVERTED index parser: " + parser
                        + " is invalid for column: " + indexColName + " of type " + colType);
            }
        } else if (!parser.equals(INVERTED_INDEX_PARSER_NONE)) {
            throw new SemanticException("INVERTED index with parser: " + parser
                    + " is not supported for column: " + indexColName + " of type " + colType);
        }
    }

    public static void checkInvertedIndexNgram(Map<String, String> properties) {
        String gramNum = properties == null ? null : properties.get(INVERTED_INDEX_DICT_GRAM_NUM_KEY);
        if (gramNum == null) {
            return;
        }

        if (!StringUtils.isNumeric(gramNum)) {
            throw new SemanticException("INVERTED index dict gram num " + gramNum + " is a invalid number.");
        }
        int realGramNum = Integer.parseInt(gramNum);
        if (realGramNum <= 0) {
            throw new SemanticException("INVERTED index dict gram num " + gramNum + " should be greater than zero.");
        }

        String impValue = properties.get(INVERTED_INDEX_IMP_LIB_KEY);
        if (!BUILTIN.name().equalsIgnoreCase(impValue)) {
            throw new SemanticException("INVERTED index with " + impValue + " implement is invalid for dict gram.");
        }
    }

    public static void checkInvertedIndexLowerCase(Map<String, String> properties) {
        String lowerCase = properties == null ? null : properties.get(INVERTED_INDEX_LOWER_CASE_KEY);
        if (lowerCase == null) {
            return;
        }

        // lower_case is only meaningful for the builtin english analyzer.
        String impValue = properties.get(INVERTED_INDEX_IMP_LIB_KEY);
        String parser = getInvertedIndexParser(properties);
        if (!BUILTIN.name().equalsIgnoreCase(impValue) || !INVERTED_INDEX_PARSER_ENGLISH.equalsIgnoreCase(parser)) {
            throw new SemanticException(
                    "INVERTED index lower_case is only supported when imp_lib is builtin and parser is english.");
        }

        if (!"true".equalsIgnoreCase(lowerCase) && !"false".equalsIgnoreCase(lowerCase)) {
            throw new SemanticException("INVERTED index lower_case should be true or false.");
        }
    }

    // VectorIndexUtil methods
    public static void checkVectorIndexValid(Column column, Map<String, String> properties, KeysType keysType) {
        if (column.isAllowNull()) {
            throw new SemanticException("The vector index can only build on non-nullable column");
        }

        // Only support create vector index on DUPLICATE/PRIMARY table or key columns of UNIQUE/AGGREGATE table.
        if (keysType != KeysType.DUP_KEYS && keysType != KeysType.PRIMARY_KEYS) {
            throw new SemanticException("The vector index can only build on DUPLICATE or PRIMARY table");
        }

        // Type should be ARRAY<float>
        if (!(column.getType() instanceof ArrayType
                && ((ArrayType) column.getType()).getItemType().isFloat())) {
            throw new SemanticException("The vector index can only be build on column with type of array<float>.");
        }

        if (properties == null || properties.isEmpty()) {
            throw new SemanticException("You should set index_type at least to add a vector index.");
        }

        // check param keys which must not be null
        Map<String, IndexParamItem> mustNotNullParams = IndexParams.getInstance().getMustNotNullParams(IndexDef.IndexType.VECTOR);

        Map<String, IndexParamItem> indexIndexParams =
                IndexParams.getInstance().getKeySetByIndexTypeAndParamType(IndexDef.IndexType.VECTOR, IndexParamType.INDEX);
        Map<String, IndexParamItem> searchIndexParams =
                IndexParams.getInstance().getKeySetByIndexTypeAndParamType(IndexDef.IndexType.VECTOR, IndexParamType.SEARCH);

        Map<VectorIndexType, Set<String>> indexParamsGroupByType =
                Arrays.stream(IndexParamsKey.values()).filter(belong -> belong.getBelongVectorIndexType() != null)
                        .collect(Collectors.groupingBy(IndexParamsKey::getBelongVectorIndexType,
                                Collectors.mapping(Enum::name, Collectors.toSet())));

        Map<VectorIndexType, Set<String>> searchParamsGroupByType =
                Arrays.stream(VectorIndexParams.SearchParamsKey.values())
                        .filter(belong -> belong.getBelongVectorIndexType() != null)
                        .collect(Collectors.groupingBy(SearchParamsKey::getBelongVectorIndexType,
                                Collectors.mapping(Enum::name, Collectors.toSet())));

        Set<String> configIndexParams = new HashSet<>();
        Set<String> configSearchParams = new HashSet<>();

        Map<String, IndexParamItem> paramsNeedDefault = IndexParams.getInstance()
                .getKeySetByIndexTypeWithDefaultValue(IndexDef.IndexType.VECTOR);

        VectorIndexType vectorIndexType = null;
        for (Entry<String, String> propEntry : properties.entrySet()) {
            String propKey = propEntry.getKey();
            String upperPropKey = propKey.toUpperCase(Locale.ROOT);
            IndexParams.getInstance().checkParams(upperPropKey, propEntry.getValue());
            mustNotNullParams.remove(upperPropKey);
            paramsNeedDefault.remove(upperPropKey);
            if (upperPropKey.equalsIgnoreCase(CommonIndexParamKey.INDEX_TYPE.name())) {
                vectorIndexType = VectorIndexType.valueOf(propEntry.getValue().toUpperCase(Locale.ROOT));
            } else if (indexIndexParams.containsKey(upperPropKey)) {
                configIndexParams.add(upperPropKey);
            } else if (searchIndexParams.containsKey(upperPropKey)) {
                configSearchParams.add(upperPropKey);
            }
        }

        if (!mustNotNullParams.isEmpty()) {
            String errorMes =
                    mustNotNullParams.values().stream().map(IndexParamItem::getAlert).collect(Collectors.joining("/"));
            throw new SemanticException(errorMes);
        }

        if (vectorIndexType == null) {
            throw new SemanticException("The vector index type is unknown");
        }

        // check whether index and search params define with wrong index type
        configIndexParams.removeAll(Optional.ofNullable(indexParamsGroupByType.get(vectorIndexType))
                .orElse(Collections.emptySet()));

        configSearchParams.removeAll(Optional.ofNullable(searchParamsGroupByType.get(vectorIndexType))
                .orElse(Collections.emptySet()));

        if (!configIndexParams.isEmpty()) {
            throw new SemanticException(String.format("Index params %s should not define with %s", configIndexParams,
                    vectorIndexType));
        }

        if (!configSearchParams.isEmpty()) {
            throw new SemanticException(String.format("Search params %s should not define with %s", configSearchParams,
                    vectorIndexType));
        }

        if (vectorIndexType == VectorIndexType.IVFPQ) {
            String m = properties.get(IndexParamsKey.M_IVFPQ.name().toUpperCase());
            if (m == null) {
                throw new SemanticException("`M_IVFPQ` is required for IVFPQ index");
            }
            // m is a valid integer which is guaranteed by checkParams.
            int mValue = Integer.parseInt(m);

            String dim = properties.get(CommonIndexParamKey.DIM.name().toUpperCase());
            int dimValue = Integer.parseInt(dim);
            if (dimValue % mValue != 0) {
                throw new SemanticException("`DIM` should be a multiple of `M_IVFPQ` for IVFPQ index");
            }

            // IVFPQ k-means training needs at least `nlist` vectors, so a build
            // threshold below nlist would start building with too few training
            // points and fail every INSERT inside faiss ('nx >= k'). Fail fast at
            // DDL time instead; BE re-floors the threshold at nlist as a second
            // line of defense.
            String threshold = getPropertyIgnoreCase(properties, CommonIndexParamKey.INDEX_BUILD_THRESHOLD.name());
            if (threshold != null) {
                // threshold is a valid integer, guaranteed by checkParams.
                int thresholdValue = Integer.parseInt(threshold);
                String nlist = getPropertyIgnoreCase(properties, IndexParamsKey.NLIST.name());
                // The NLIST default is only materialized at the end of this method,
                // so fall back to the registered default when it is not set yet.
                int nlistValue = Integer.parseInt(nlist != null ? nlist
                        : IndexParams.getInstance().getParam(IndexParamsKey.NLIST.name()).getDefaultValue());
                if (thresholdValue < nlistValue) {
                    throw new SemanticException(String.format(
                            "`index_build_threshold` (%d) must be >= `nlist` (%d) for IVFPQ index",
                            thresholdValue, nlistValue));
                }
            }
        }

        if (vectorIndexType == VectorIndexType.HNSW) {
            // User-typed property keys have not been normalized yet (lower-casing
            // happens at the end of this method), so look up case-insensitively.
            String quantizer = getPropertyIgnoreCase(properties, IndexParamsKey.QUANTIZER.name());
            String mPq = getPropertyIgnoreCase(properties, IndexParamsKey.M_PQ.name());
            String nbitsPq = getPropertyIgnoreCase(properties, IndexParamsKey.NBITS_PQ.name());
            boolean isPq = quantizer != null
                    && quantizer.equalsIgnoreCase(VectorIndexParams.QuantizerType.PQ.name());

            if (isPq) {
                if (mPq == null) {
                    throw new SemanticException("`M_PQ` is required when QUANTIZER = pq");
                }
                int mPqValue = Integer.parseInt(mPq);

                String dim = getPropertyIgnoreCase(properties, CommonIndexParamKey.DIM.name());
                int dimValue = Integer.parseInt(dim);
                if (dimValue % mPqValue != 0) {
                    throw new SemanticException(
                            "`DIM` should be a multiple of `M_PQ` for PQ-quantized HNSW index");
                }
            } else {
                // BE silently ignores M_PQ / NBITS_PQ for non-PQ quantizers; fail
                // loudly so users don't think the value took effect.
                if (mPq != null) {
                    throw new SemanticException("`M_PQ` is only allowed when QUANTIZER = pq");
                }
                if (nbitsPq != null) {
                    throw new SemanticException("`NBITS_PQ` is only allowed when QUANTIZER = pq");
                }
            }
        }

        // add default properties
        Set<String> indexParams = indexParamsGroupByType.get(vectorIndexType);
        paramsNeedDefault.keySet().removeIf(key -> !indexParams.contains(key));
        if (!paramsNeedDefault.isEmpty()) {
            addDefaultVectorProperties(properties, paramsNeedDefault);
        }

        // Lower all the keys and values of properties.
        Map<String, String> lowerProperties = properties.entrySet().stream()
                .collect(Collectors.toMap(entry -> entry.getKey().toLowerCase(), entry -> entry.getValue().toLowerCase()));
        properties.clear();
        properties.putAll(lowerProperties);
    }

    // A PK partial update gives the omitted columns of new-key rows their default, and an invalid vector fails the
    // vector index check only at publish, where it blocks the tablet. Returns the error if such a column is omitted.
    public static Optional<String> findPartialUpdateVectorIndexError(OlapTable table,
                                                                     Collection<String> writtenColumns) {
        Set<String> written = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        written.addAll(writtenColumns);
        for (Column column : findVectorIndexColumnsWithoutValidDefault(table)) {
            if (!written.contains(column.getName())) {
                return Optional.of(String.format("Partial update of table %s must include vector index column %s: "
                        + "rows with new keys would get an empty vector, which the vector index rejects. "
                        + "Use UPDATE to change existing rows only.", table.getName(), column.getName()));
            }
        }
        return Optional.empty();
    }

    // The vector index columns of a primary key table whose default the vector index rejects: a partial update must
    // write them, since its publish gives a row with a new key the default of each column it does not write.
    public static List<Column> findVectorIndexColumnsWithoutValidDefault(OlapTable table) {
        List<Column> columns = new ArrayList<>();
        if (table.getKeysType() != KeysType.PRIMARY_KEYS) {
            return columns;
        }
        for (Index index : table.getIndexes()) {
            if (index.getIndexType() != IndexDef.IndexType.VECTOR) {
                continue;
            }
            for (ColumnId columnId : index.getColumns()) {
                Column column = table.getIdToColumn().get(columnId);
                if (column != null && !isValidVectorDefault(column, index)) {
                    columns.add(column);
                }
            }
        }
        return columns;
    }

    // Whether the column's default is a vector the index accepts, as BE checks it: `dim` elements, and unit length
    // when the index expects normalized input (cosine_similarity with is_vector_normed).
    private static boolean isValidVectorDefault(Column column, Index index) {
        DefaultExpr defaultExpr = column.getDefaultExpr();
        Expr expr = defaultExpr == null ? null : defaultExpr.obtainExpr();
        if (!(expr instanceof ArrayExpr)) {
            return false;
        }
        List<Expr> elements = expr.getChildren();
        Map<String, String> properties = index.getProperties();
        String dim = getPropertyIgnoreCase(properties, CommonIndexParamKey.DIM.name());
        if (dim == null || elements.size() != Integer.parseInt(dim)) {
            return false;
        }
        boolean normalized = "true".equalsIgnoreCase(
                getPropertyIgnoreCase(properties, CommonIndexParamKey.IS_VECTOR_NORMED.name()))
                && "cosine_similarity".equalsIgnoreCase(
                getPropertyIgnoreCase(properties, CommonIndexParamKey.METRIC_TYPE.name()));
        if (!normalized) {
            return true;
        }
        double sumOfSquares = 0;
        for (Expr element : elements) {
            Expr value = element instanceof CastExpr ? element.getChild(0) : element;
            if (!(value instanceof LiteralExpr) || value instanceof NullLiteral) {
                return false;
            }
            double v = ((LiteralExpr) value).getDoubleValue();
            sumOfSquares += v * v;
        }
        return Math.abs(sumOfSquares - 1) <= 1e-3;
    }

    /**
     * Look up a property by name in a case-insensitive fashion.
     * Needed because vector-index properties are not normalized until after
     * {@link #checkVectorIndexValid} returns, but cross-field validation runs
     * before that normalization.
     */
    private static String getPropertyIgnoreCase(Map<String, String> properties, String key) {
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(key)) {
                return entry.getValue();
            }
        }
        return null;
    }

    private static void addDefaultVectorProperties(Map<String, String> properties,
                                                   Map<String, IndexParamItem> paramsNeedDefault) {
        paramsNeedDefault.forEach((key, value) -> properties.put(key.toLowerCase(Locale.ROOT), value.getDefaultValue()));
    }

    // BloomFilterIndexUtil methods
    public static double analyzeBloomFilterFpp(Map<String, String> properties) throws SemanticException {
        double bfFpp = 0;
        if (properties != null && properties.containsKey(FPP_KEY)) {
            String bfFppStr = properties.get(FPP_KEY);
            try {
                bfFpp = Double.parseDouble(bfFppStr);
            } catch (NumberFormatException e) {
                throw new SemanticException("Bloom filter fpp is not Double");
            }

            // check range
            if (bfFpp < MIN_FPP || bfFpp > MAX_FPP) {
                throw new SemanticException("Bloom filter fpp should in [" + MIN_FPP + ", " + MAX_FPP + "]");
            }
        }

        return bfFpp;
    }

    private static void analyzeBloomFilterGramNum(Map<String, String> properties) throws SemanticException {
        if (properties != null && properties.containsKey(GRAM_NUM_KEY)) {
            int gramNum = Integer.parseInt(properties.get(GRAM_NUM_KEY));
            if (gramNum <= 0) {
                throw new SemanticException("Ngram Bloom filter's gram_num should be positive number");
            }
        }
    }

    private static void analyzeBloomFilterCaseSensitive(Map<String, String> properties) throws SemanticException {
        if (properties != null && properties.containsKey(CASE_SENSITIVE_KEY)) {
            String caseSensitive = properties.get(CASE_SENSITIVE_KEY);
            if (!caseSensitive.equalsIgnoreCase("true") && !caseSensitive.equalsIgnoreCase("false")) {
                throw new SemanticException("Ngram Bloom filter's case_sensitive should be true or false");
            }
        }
    }

    private static void addDefaultBloomFilterProperties(Map<String, String> properties) {
        properties.computeIfAbsent(FPP_KEY, k -> NgramBfIndexParamsKey.BLOOM_FILTER_FPP.getIndexParamItem().getDefaultValue());
        properties.computeIfAbsent(GRAM_NUM_KEY, k -> NgramBfIndexParamsKey.GRAM_NUM.getIndexParamItem().getDefaultValue());
        properties.computeIfAbsent(CASE_SENSITIVE_KEY,
                k -> NgramBfIndexParamsKey.CASE_SENSITIVE.getIndexParamItem().getDefaultValue());
    }

    public static void checkNgramBloomFilterIndexValid(Column column, Map<String, String> properties, KeysType keysType)
            throws SemanticException {
        Type type = column.getType();

        // tinyint/float/double columns don't support
        if (!type.isStringType()) {
            throw new SemanticException(String.format("Invalid ngram bloom filter column '%s': unsupported type %s",
                    column.getName(), type));
        }

        // Only support create Ngram bloom filter on DUPLICATE/PRIMARY table or key columns of UNIQUE/AGGREGATE table.
        if (!(column.isKey() || keysType == KeysType.PRIMARY_KEYS ||
                column.getAggregationType() == AggregateType.NONE)) {
            // Otherwise the result after aggregation may be wrong
            throw new SemanticException("Ngram Bloom filter index only used in columns of DUP_KEYS/PRIMARY table or "
                    + "key columns of UNIQUE_KEYS/AGG_KEYS table. invalid column: " + column.getName());
        }
        analyzeBloomFilterFpp(properties);
        analyzeBloomFilterGramNum(properties);
        analyzeBloomFilterCaseSensitive(properties);
        // prefer add default values here instead of Index::toThrift
        addDefaultBloomFilterProperties(properties);
    }

    public static void analyseBfWithNgramBf(Table table, Set<Index> newIndexs, Set<ColumnId> bfColumns) throws AnalysisException {
        if (newIndexs.isEmpty() || bfColumns == null || bfColumns.isEmpty()) {
            return;
        }

        for (Index index : newIndexs) {
            List<ColumnId> indexColumns = index.getColumns();
            if (index.getIndexType() == IndexDef.IndexType.NGRAMBF && bfColumns.contains(indexColumns.get(0))) {
                Column column = table.getColumn(indexColumns.get(0));
                throw new AnalysisException("column " + column.getName() +
                        " should only have one bloom filter index " +
                        "or ngram bloom filter index");
            }
        }
    }
}