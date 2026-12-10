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

package com.starrocks.connector.paimon;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonArray;
import com.google.gson.JsonDeserializer;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.utils.Range;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Versioned FE/BE request carried by the internal Paimon metadata query. */
public final class PaimonGlobalIndexRequest {
    public static final int CURRENT_VERSION = 5;
    public static final int ANN_VERSION = 6;
    private static final long MAX_RESULT_BYTES = 1024L * 1024;
    private static final Gson GSON = new GsonBuilder().registerTypeAdapter(VectorQuery.class,
            (JsonDeserializer<VectorQuery>) (json, type, context) -> {
                JsonObject vector = json.getAsJsonObject();
                List<Float> values = new ArrayList<>();
                vector.getAsJsonArray("queryVector").forEach(value -> values.add(value.getAsFloat()));
                return new VectorQuery(vector.get("fieldId").getAsInt(), stringMember(vector, "fieldName"),
                        stringMember(vector, "provider"), stringMember(vector, "metric"), values, vector.get("k").getAsInt());
            }).create();

    private int version;
    private long resultBytesLimit;
    private Long snapshotId;
    private Long schemaId;
    private Long schemaTimeMillis;
    private JsonObject predicate;
    private String tablePath;
    private String branch;
    private Map<String, IndexReference> indexes;
    private String kind;
    private VectorQuery vector;
    private List<Range> partitionRanges;

    public record VectorQuery(int fieldId, String fieldName, String provider, String metric,
                              List<Float> queryVector, int k) {
        public VectorQuery {
            queryVector = queryVector == null ? null : List.copyOf(queryVector);
        }
    }

    private static final class IndexReference {
        private Integer fieldId;
        private String provider;

        private IndexReference(int fieldId) {
            this.fieldId = fieldId;
            this.provider = "btree";
        }
    }

    private PaimonGlobalIndexRequest() {
    }

    public static PaimonGlobalIndexRequest create(
            String tablePath, String branch, long snapshotId, long schemaId, long schemaTimeMillis,
            ScalarOperator condition, Map<Integer, Integer> fieldIds) {
        if (condition == null) {
            throw new IllegalArgumentException("Paimon distributed execution requires a scalar index condition");
        }
        PaimonGlobalIndexRequest request = new PaimonGlobalIndexRequest();
        request.version = CURRENT_VERSION;
        request.resultBytesLimit = Math.min(MAX_RESULT_BYTES, resultBudget() / 4);
        request.snapshotId = snapshotId;
        request.schemaId = schemaId;
        request.schemaTimeMillis = schemaTimeMillis;
        request.tablePath = tablePath;
        request.branch = branch;
        request.predicate = GSON.toJsonTree(
                PaimonIndexPredicateSerializer.toJson(condition)).getAsJsonObject();
        request.indexes = new LinkedHashMap<>();
        for (ColumnRefOperator column : condition.getColumnRefs()) {
            Integer fieldId = fieldIds.get(column.getId());
            if (fieldId == null || fieldId < 0) {
                throw new IllegalArgumentException("Missing stable field binding for " + column);
            }
            IndexReference previous = request.indexes.put(column.getName(), new IndexReference(fieldId));
            if (previous != null && !previous.fieldId.equals(fieldId)) {
                throw new IllegalArgumentException("Ambiguous index expression column " + column.getName());
            }
        }
        request.validate();
        if (request.toJson().getBytes(StandardCharsets.UTF_8).length > 64 * 1024) {
            throw new IllegalArgumentException("Paimon Global Index request is too large");
        }
        return request;
    }

    public static PaimonGlobalIndexRequest createAnn(
            String tablePath, String branch, long snapshotId, long schemaId, long schemaTimeMillis,
            int fieldId, String fieldName, String metric, List<Float> queryVector, int k) {
        PaimonGlobalIndexRequest request = new PaimonGlobalIndexRequest();
        request.version = ANN_VERSION;
        request.resultBytesLimit = Math.min(MAX_RESULT_BYTES, resultBudget() / 4);
        request.tablePath = tablePath;
        request.branch = branch;
        request.snapshotId = snapshotId;
        request.schemaId = schemaId;
        request.schemaTimeMillis = schemaTimeMillis;
        request.kind = "unfiltered_top_n";
        request.vector = new VectorQuery(fieldId, fieldName, "lumina", metric, queryVector, k);
        request.validate();
        if (request.toJson().getBytes(StandardCharsets.UTF_8).length > 64 * 1024) {
            throw new IllegalArgumentException("Paimon ANN request is too large");
        }
        return request;
    }

    public static PaimonGlobalIndexRequest createFilteredAnn(PaimonGlobalIndexRequest unfiltered,
            ScalarOperator scalar, Map<Integer, Integer> fieldIds, List<Range> partitionRanges) {
        if (unfiltered == null || !unfiltered.isAnn() || unfiltered.isFilteredAnn()) {
            throw new IllegalArgumentException("Expected an unfiltered Paimon ANN request");
        }
        PaimonGlobalIndexRequest request = parse(unfiltered.toJson());
        request.kind = "filtered_top_n";
        if (scalar != null) {
            PaimonGlobalIndexRequest filter = create(request.tablePath, request.branch, request.snapshotId,
                    request.schemaId, request.schemaTimeMillis, scalar, fieldIds);
            request.predicate = filter.predicate;
            request.indexes = filter.indexes;
        }
        request.partitionRanges = partitionRanges == null ? null : List.copyOf(partitionRanges);
        request.validate();
        if (request.toJson().getBytes(StandardCharsets.UTF_8).length > 64 * 1024) {
            throw new IllegalArgumentException("Paimon filtered ANN request is too large");
        }
        return request;
    }

    public boolean isFilteredAnn() {
        return isAnn() && "filtered_top_n".equals(kind);
    }

    public List<Range> getPartitionRanges() {
        return partitionRanges == null ? null : List.copyOf(partitionRanges);
    }

    public boolean hasScalarPredicate() {
        return predicate != null;
    }

    public int getVersion() {
        return version;
    }

    public boolean isAnn() {
        return version == ANN_VERSION;
    }

    public VectorQuery getVector() {
        return vector;
    }

    private void validateAnn() {
        if ((!"unfiltered_top_n".equals(kind) && !isFilteredAnn()) || vector == null
                || vector.fieldId() < 0 || vector.fieldName() == null || vector.fieldName().isBlank()
                || !"lumina".equals(vector.provider()) || vector.metric() == null
                || !Set.of("l2", "cosine", "inner_product").contains(vector.metric())
                || vector.queryVector() == null || vector.queryVector().isEmpty()
                || vector.queryVector().size() > 4096 || vector.k() <= 0
                || 4L + 12L * vector.k() > resultBytesLimit) {
            throw new IllegalArgumentException("Invalid Paimon ANN request");
        }
        if (isFilteredAnn()) {
            if ((predicate == null) != (indexes == null) || predicate == null && partitionRanges == null
                    || indexes != null && indexes.isEmpty()) {
                throw new IllegalArgumentException("Paimon filtered ANN requires complete filter bindings");
            }
            if (indexes != null) {
                getScalarFieldIds();
            }
            if (partitionRanges != null) {
                if (partitionRanges.isEmpty() || partitionRanges.size() > PaimonGlobalIndexPlanner.MAX_SHARDS) {
                    throw new IllegalArgumentException("Invalid Paimon ANN partition range count");
                }
                long previous = -1;
                for (Range range : partitionRanges) {
                    if (range == null || range.from < 0 || range.to < range.from || range.to == Long.MAX_VALUE
                            || range.from <= previous) {
                        throw new IllegalArgumentException("Invalid or overlapping Paimon ANN partition ranges");
                    }
                    previous = range.to;
                }
            }
        } else if (predicate != null || indexes != null || partitionRanges != null) {
            throw new IllegalArgumentException("Unfiltered Paimon ANN cannot contain filters");
        }
        for (Float value : vector.queryVector()) {
            if (value == null || !Float.isFinite(value)) {
                throw new IllegalArgumentException("Invalid Paimon ANN query vector");
            }
        }
    }

    public void validateVector(TableSchema schema) {
        if (!isAnn()) {
            throw new IllegalArgumentException("Expected a Paimon ANN request");
        }
        validate();
        DataField field = schema.idToFieldMap().get(vector.fieldId());
        if (!isAnnField(field) || !vector.fieldName().equals(field.name())) {
            throw new IllegalArgumentException("Paimon ANN requires a bound non-null ARRAY of non-null FLOAT");
        }
    }

    static boolean isAnnField(DataField field) {
        return field != null && field.type() instanceof ArrayType array && !array.isNullable()
                && !array.getElementType().isNullable()
                && array.getElementType().getTypeRoot() == DataTypeRoot.FLOAT;
    }

    private void validate() {
        if ((version != CURRENT_VERSION && version != ANN_VERSION) || snapshotId == null || snapshotId < 0
                || tablePath == null || tablePath.isBlank()
                || schemaId == null || schemaId < 0 || schemaTimeMillis == null || schemaTimeMillis < 0
                || !"main".equals(branch)) {
            throw new IllegalArgumentException("Invalid Paimon Global Index request");
        }
        if (resultBytesLimit <= 0 || resultBytesLimit > MAX_RESULT_BYTES) {
            throw new IllegalArgumentException("Invalid Paimon Global Index result limit");
        }
        if (isAnn()) {
            validateAnn();
        } else {
            if (predicate == null || indexes == null || indexes.isEmpty() || kind != null || vector != null
                    || partitionRanges != null) {
                throw new IllegalArgumentException("Invalid Paimon scalar index request");
            }
            getRequiredFieldIds();
        }
    }

    public static PaimonGlobalIndexRequest parse(String json) {
        try {
            PaimonGlobalIndexRequest request = GSON.fromJson(json, PaimonGlobalIndexRequest.class);
            if (request == null) {
                throw new IllegalArgumentException("Invalid Paimon Global Index request");
            }
            request.validate();
            if (request.isAnn()) {
                if (json.getBytes(StandardCharsets.UTF_8).length > 64 * 1024) {
                    throw new IllegalArgumentException("Paimon ANN request is too large");
                }
                validateAnnJson(JsonParser.parseString(json).getAsJsonObject());
            }
            return request;
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("Invalid Paimon Global Index request JSON", e);
        }
    }

    private static void validateAnnJson(JsonObject root) {
        boolean filtered = "filtered_top_n".equals(stringMember(root, "kind"));
        if (!filtered && (root.has("predicate") || root.has("indexes") || root.has("partitionRanges"))) {
            throw new IllegalArgumentException("Unfiltered Paimon ANN request cannot contain filters");
        }
        if (filtered && root.has("predicate") != root.has("indexes")) {
            throw new IllegalArgumentException("Paimon ANN scalar predicate and indexes must be paired");
        }
        if (filtered && root.has("predicate")) {
            if (!root.get("predicate").isJsonObject() || !root.has("indexes") || !root.get("indexes").isJsonObject()) {
                throw new IllegalArgumentException("Invalid Paimon ANN scalar filter");
            }
            for (var entry : root.getAsJsonObject("indexes").entrySet()) {
                JsonObject index = entry.getValue().getAsJsonObject();
                validateAnnInteger(index.get("fieldId"), Integer.MAX_VALUE);
                stringMember(index, "provider");
            }
        }
        if (filtered && root.has("partitionRanges")) {
            for (JsonElement element : root.getAsJsonArray("partitionRanges")) {
                JsonObject range = element.getAsJsonObject();
                validateAnnInteger(range.get("from"), Long.MAX_VALUE);
                validateAnnInteger(range.get("to"), Long.MAX_VALUE);
            }
        }
        for (String field : List.of("version", "resultBytesLimit", "snapshotId", "schemaId", "schemaTimeMillis")) {
            JsonElement value = root.get(field);
            if (value == null || !value.isJsonPrimitive() || !value.getAsJsonPrimitive().isNumber()
                    || !value.getAsString().matches("[0-9]{1,19}")
                    || value.getAsBigDecimal().compareTo(BigDecimal.valueOf(Long.MAX_VALUE)) > 0) {
                throw new IllegalArgumentException("Invalid Paimon ANN envelope integer " + field);
            }
        }
        for (String field : List.of("kind", "tablePath", "branch")) {
            stringMember(root, field);
        }
        JsonObject vector = root.getAsJsonObject("vector");
        for (String field : List.of("fieldId", "k")) {
            JsonElement value = vector.get(field);
            if (value == null || !value.isJsonPrimitive() || !value.getAsJsonPrimitive().isNumber()
                    || !value.getAsString().matches("[0-9]{1,10}")
                    || value.getAsBigDecimal().compareTo(BigDecimal.valueOf(Integer.MAX_VALUE)) > 0) {
                throw new IllegalArgumentException("Invalid Paimon ANN integer " + field);
            }
        }
        for (String field : List.of("fieldName", "provider", "metric")) {
            stringMember(vector, field);
        }
        for (JsonElement value : vector.getAsJsonArray("queryVector")) {
            if (!value.isJsonPrimitive() || !value.getAsJsonPrimitive().isNumber()) {
                throw new IllegalArgumentException("Invalid Paimon ANN vector element");
            }
        }
    }

    private static void validateAnnInteger(JsonElement value, long maximum) {
        if (value == null || !value.isJsonPrimitive() || !value.getAsJsonPrimitive().isNumber()
                || !value.getAsString().matches("[0-9]{1,19}")
                || value.getAsBigDecimal().compareTo(BigDecimal.valueOf(maximum)) > 0) {
            throw new IllegalArgumentException("Invalid Paimon ANN filter integer");
        }
    }

    public static PaimonGlobalIndexRequest parseTransport(String encoded) {
        if (encoded == null || encoded.length() > 128 * 1024) {
            throw new IllegalArgumentException("Paimon Global Index request transport is too large");
        }
        try {
            byte[] json = Base64.getDecoder().decode(encoded);
            return parse(new String(json, StandardCharsets.UTF_8));
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("Invalid Paimon Global Index request transport", e);
        }
    }

    public String toJson() {
        return GSON.toJson(this);
    }

    public String toTransportString() {
        return Base64.getEncoder().encodeToString(toJson().getBytes(StandardCharsets.UTF_8));
    }

    public long getResultBytesLimit() {
        return resultBytesLimit;
    }

    public static long resultBudget() {
        long budget = 64L * 1024 * 1024;
        var caller = com.starrocks.qe.ConnectContext.get();
        if (caller != null) {
            long memory = caller.getSessionVariable().getQueryMemLimit();
            if (memory <= 0) {
                memory = caller.getSessionVariable().getMaxExecMemByte();
            }
            if (memory > 0) {
                budget = Math.min(budget, memory / 8);
            }
        }
        return Math.max(1, budget);
    }

    List<String> getIndexedColumns() {
        return indexes.keySet().stream().sorted().toList();
    }

    public long getSnapshotId() {
        return snapshotId;
    }

    public boolean matchesSchema(long id, long timeMillis) {
        return schemaId == id && schemaTimeMillis == timeMillis;
    }

    /** Bind the request to the actual schema before creating any native index readers. */
    public void validatePredicate(TableSchema schema) {
        try {
            validateAgainstSchema(schema);
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("Invalid Paimon Global Index predicate: " + e.getMessage(), e);
        }
    }

    private void validateAgainstSchema(TableSchema schema) {
        Map<String, String> types = new LinkedHashMap<>();
        indexes.forEach((name, reference) -> {
            DataField field = schema.idToFieldMap().get(reference.fieldId);
            if (field == null || !name.equals(field.name())) {
                throw new IllegalArgumentException("Invalid Paimon Global Index field binding: " + name);
            }
            String type = switch (field.type().getTypeRoot()) {
                case BOOLEAN -> "boolean";
                case TINYINT -> "tinyint";
                case SMALLINT -> "smallint";
                case INTEGER -> "int";
                case BIGINT -> "bigint";
                case FLOAT -> "float";
                case DOUBLE -> "double";
                case CHAR, VARCHAR -> "string";
                default -> throw new IllegalArgumentException("Unsupported Paimon Global Index field type");
            };
            types.put(name, type);
        });
        validatePredicate(predicate, types, 0);
    }

    private static String stringMember(JsonObject node, String key) {
        JsonElement value = node.get(key);
        if (value == null || !value.isJsonPrimitive() || !value.getAsJsonPrimitive().isString()) {
            throw new IllegalArgumentException("Invalid Paimon Global Index predicate member: " + key);
        }
        return value.getAsString();
    }

    private static String literalType(JsonObject node) {
        String type = stringMember(node, "t");
        if (type.length() > 64) {
            throw new IllegalArgumentException("Paimon Global Index type token is too long");
        }
        type = type.toLowerCase(java.util.Locale.ROOT);
        if (type.matches("(?:string|varchar|char)(?:\\([0-9]+\\))?")) {
            return "string";
        }
        return type;
    }

    private static void validatePredicate(JsonObject node, Map<String, String> types, int depth) {
        if (depth > 128) {
            throw new IllegalArgumentException("Paimon Global Index predicate is too deep");
        }
        String operator = stringMember(node, "o");
        if (operator.equals("cp")) {
            if (!Set.of("AND", "OR").contains(stringMember(node, "ct"))) {
                throw new IllegalArgumentException("Unsupported Paimon Global Index compound predicate");
            }
            JsonArray children = node.getAsJsonArray("c");
            if (children == null || children.size() != 2) {
                throw new IllegalArgumentException("Invalid Paimon Global Index compound predicate");
            }
            for (JsonElement child : children) {
                validatePredicate(child.getAsJsonObject(), types, depth + 1);
            }
            return;
        }
        JsonArray children = node.getAsJsonArray(operator.equals("ca") ? "a" : "c");
        int expected = operator.equals("isn") ? 1 : 2;
        if (children == null || (operator.equals("ip") ? children.size() < 2 : children.size() != expected)) {
            throw new IllegalArgumentException("Invalid Paimon Global Index predicate children");
        }
        JsonObject column = children.get(0).getAsJsonObject();
        String type = types.get(stringMember(column, "n"));
        if (!"cr".equals(stringMember(column, "o")) || type == null || !type.equals(literalType(column))) {
            throw new IllegalArgumentException("Paimon Global Index column does not match schema");
        }
        switch (operator) {
            case "b":
                if (!Set.of("EQ", "NE", "LT", "LE", "GT", "GE").contains(stringMember(node, "b"))) {
                    throw new IllegalArgumentException("Unsupported Paimon Global Index binary predicate");
                }
                break;
            case "ip":
            case "isn":
                JsonElement negated = node.get("ng");
                if (negated == null || !negated.isJsonPrimitive() || !negated.getAsJsonPrimitive().isBoolean()) {
                    throw new IllegalArgumentException("Invalid Paimon Global Index negation");
                }
                break;
            case "ca":
                if (!"starts_with".equalsIgnoreCase(stringMember(node, "f")) || !type.equals("string")) {
                    throw new IllegalArgumentException("Unsupported Paimon Global Index function or field type");
                }
                break;
            default:
                throw new IllegalArgumentException("Unsupported Paimon Global Index predicate");
        }
        for (int i = 1; i < children.size(); i++) {
            validateLiteral(children.get(i).getAsJsonObject(), type);
        }
    }

    private static void validateLiteral(JsonObject node, String type) {
        JsonElement value = node.get("v");
        if (!"co".equals(stringMember(node, "o")) || !type.equals(literalType(node))
                || value == null || !value.isJsonPrimitive()) {
            throw new IllegalArgumentException("Paimon Global Index literal does not match schema");
        }
        if (type.equals("string") && value.getAsJsonPrimitive().isString()
                || type.equals("boolean") && value.getAsJsonPrimitive().isBoolean()) {
            return;
        }
        if (!value.getAsJsonPrimitive().isNumber()) {
            throw new IllegalArgumentException("Invalid Paimon Global Index literal value");
        }
        BigDecimal number = value.getAsBigDecimal();
        int bits = switch (type) {
            case "tinyint" -> 8;
            case "smallint" -> 16;
            case "int" -> 32;
            case "bigint" -> 64;
            default -> 0;
        };
        if (bits != 0) {
            BigInteger limit = BigInteger.ONE.shiftLeft(bits - 1);
            // Check exponent/range before any integer conversion: a short caller-supplied
            // value such as 1e1000000000 must not allocate a billion-digit BigInteger.
            if (number.compareTo(new BigDecimal(limit.negate())) >= 0
                    && number.compareTo(new BigDecimal(limit.subtract(BigInteger.ONE))) <= 0
                    && number.stripTrailingZeros().scale() <= 0) {
                return;
            }
        } else if (type.equals("float") && Float.isFinite(number.floatValue())
                && (number.signum() == 0 || number.floatValue() != 0)
                || type.equals("double") && Double.isFinite(number.doubleValue())
                && (number.signum() == 0 || number.doubleValue() != 0)) {
            return;
        }
        throw new IllegalArgumentException("Paimon Global Index literal is out of range");
    }

    public String getTablePath() {
        return tablePath;
    }

    public String getBranch() {
        return branch;
    }

    public Set<Integer> getRequiredFieldIds() {
        if (isAnn()) {
            Set<Integer> fields = new java.util.HashSet<>(getScalarFieldIds());
            fields.add(vector.fieldId());
            return Set.copyOf(fields);
        }
        return getScalarFieldIds();
    }

    public Set<Integer> getScalarFieldIds() {
        if (indexes == null) {
            return Set.of();
        }
        Set<Integer> result = new java.util.HashSet<>();
        indexes.forEach((column, reference) -> {
            if (column == null || column.isEmpty() || reference == null
                    || reference.fieldId == null || reference.fieldId < 0 || !"btree".equals(reference.provider)) {
                throw new IllegalArgumentException("Invalid scalar index field binding");
            }
            result.add(reference.fieldId);
        });
        return Set.copyOf(result);
    }
}
