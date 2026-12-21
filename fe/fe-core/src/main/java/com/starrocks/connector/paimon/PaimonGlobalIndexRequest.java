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
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.starrocks.common.VectorIndexParams;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.thrift.TPaimonGlobalIndexFieldBinding;
import com.starrocks.thrift.TPaimonGlobalIndexRequest;
import com.starrocks.thrift.TPaimonGlobalIndexRequestKind;
import com.starrocks.thrift.TPaimonGlobalIndexVectorQuery;
import com.starrocks.thrift.TPaimonVectorMetricType;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.utils.Range;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * In-memory request bound to the child metadata query context.
 *
 * <p>The BE envelope, index bindings and vector parameters use Thrift. Partition ranges remain
 * in FE planning, and the scalar predicate uses compact JSON from {@link PaimonIndexPredicateSerializer}.
 */
public final class PaimonGlobalIndexRequest {
    public static final int CURRENT_VERSION = 6;
    private static final int MAX_PREDICATE_BYTES = 64 * 1024;
    private static final int MAX_NAME_BYTES = 96 * 1024;
    private static final int MAX_CONTAINER_ELEMENTS = 4096;
    private static final long MAX_RESULT_BYTES = 1024L * 1024;
    private static final Gson GSON = new Gson();

    private final int version;
    private final long resultBytesLimit;
    private final long snapshotId;
    private final long schemaId;
    private final long schemaTimeMillis;
    private final String tablePath;
    private final TPaimonGlobalIndexRequestKind kind;
    private final String predicateJson;
    private final JsonObject predicate;
    private final Map<String, IndexReference> indexes;
    private final VectorQuery vector;
    private final Map<PartitionBucket, List<Range>> partitionVisibleRanges;
    private transient Object discoveryContext;

    // Paimon may reuse mutable BinaryRows. Keep map keys stable for the lifetime of the request.
    record PartitionBucket(BinaryRow partition, int bucket) {
        PartitionBucket {
            partition = partition.copy();
        }

        @Override
        public BinaryRow partition() {
            return partition.copy();
        }
    }

    public record VectorQuery(int fieldId, String fieldName,
                              VectorIndexParams.MetricsType metricType, List<Float> queryVector, int k) {
        public VectorQuery {
            queryVector = queryVector == null ? null : List.copyOf(queryVector);
        }

        public String luminaMetric() {
            if (metricType == null) {
                throw new IllegalArgumentException("Missing Paimon ANN metric type");
            }
            return switch (metricType) {
                case L2_DISTANCE -> "l2";
                case COSINE_SIMILARITY -> "cosine";
                case INNER_PRODUCT -> "inner_product";
            };
        }
    }

    private record IndexReference(int fieldId, String fieldType) {
    }

    public static final class Builder {
        private final String tablePath;
        private final long snapshotId;
        private final long schemaId;
        private final long schemaTimeMillis;
        private long resultBytesLimit = Math.min(MAX_RESULT_BYTES, resultBudget() / 4);
        private String predicateJson;
        private JsonObject predicate;
        private Map<String, IndexReference> indexes;
        private VectorQuery vector;
        private Map<PartitionBucket, List<Range>> partitionVisibleRanges;

        private Builder(String tablePath, long snapshotId, long schemaId, long schemaTimeMillis) {
            this.tablePath = tablePath;
            this.snapshotId = snapshotId;
            this.schemaId = schemaId;
            this.schemaTimeMillis = schemaTimeMillis;
        }

        public Builder withResultBytesLimit(long resultBytesLimit) {
            this.resultBytesLimit = resultBytesLimit;
            return this;
        }

        public Builder withScalarPredicate(ScalarOperator condition, Map<Integer, DataField> fields) {
            if (condition == null) {
                throw new IllegalArgumentException("Paimon distributed execution requires a scalar index condition");
            }
            if (fields == null) {
                throw new IllegalArgumentException("Missing Paimon scalar index field bindings");
            }
            JsonObject tree = GSON.toJsonTree(PaimonIndexPredicateSerializer.toJson(condition)).getAsJsonObject();
            String json = GSON.toJson(tree);
            if (json.getBytes(StandardCharsets.UTF_8).length > MAX_PREDICATE_BYTES) {
                throw new IllegalArgumentException("Paimon Global Index predicate JSON is too large");
            }
            this.predicate = tree;
            this.predicateJson = json;
            this.indexes = bindFields(condition, fields);
            return this;
        }

        public Builder withVector(int fieldId, String fieldName, VectorIndexParams.MetricsType metricType,
                                  List<Float> queryVector, int k) {
            if (metricType == null) {
                throw new IllegalArgumentException("Invalid Paimon ANN metric type");
            }
            this.vector = new VectorQuery(fieldId, fieldName, metricType, queryVector, k);
            return this;
        }

        Builder withPartitionVisibleRanges(Map<PartitionBucket, List<Range>> visible) {
            if (visible.isEmpty()) {
                throw new IllegalArgumentException("Empty Paimon ANN partition selection");
            }
            Map<PartitionBucket, List<Range>> copy = new LinkedHashMap<>();
            int count = 0;
            for (var entry : visible.entrySet()) {
                List<Range> ranges = entry.getValue();
                if (ranges.isEmpty() || ranges.size() > PaimonGlobalIndexPlanner.MAX_SHARDS - count) {
                    throw new IllegalArgumentException("Invalid Paimon ANN partition range count");
                }
                count += ranges.size();
                long previous = -1;
                for (Range range : ranges) {
                    if (range == null || range.from <= previous || range.to < range.from || range.to == Long.MAX_VALUE) {
                        throw new IllegalArgumentException("Invalid or overlapping Paimon ANN partition ranges");
                    }
                    previous = range.to;
                }
                copy.put(entry.getKey(), List.copyOf(ranges));
            }
            this.partitionVisibleRanges = Map.copyOf(copy);
            return this;
        }

        public PaimonGlobalIndexRequest build() {
            TPaimonGlobalIndexRequestKind kind = vector == null
                    ? TPaimonGlobalIndexRequestKind.SCALAR : TPaimonGlobalIndexRequestKind.ANN;
            return new PaimonGlobalIndexRequest(
                    CURRENT_VERSION, resultBytesLimit, snapshotId, schemaId, schemaTimeMillis,
                    tablePath, kind, predicateJson, predicate, indexes, vector, partitionVisibleRanges);
        }
    }

    public static Builder builder(String tablePath, long snapshotId, long schemaId,
                                  long schemaTimeMillis) {
        return new Builder(tablePath, snapshotId, schemaId, schemaTimeMillis);
    }

    private PaimonGlobalIndexRequest(int version, long resultBytesLimit, long snapshotId, long schemaId,
                                     long schemaTimeMillis, String tablePath,
                                     TPaimonGlobalIndexRequestKind kind, String predicateJson, JsonObject predicate,
                                     Map<String, IndexReference> indexes, VectorQuery vector,
                                     Map<PartitionBucket, List<Range>> partitionVisibleRanges) {
        this.version = version;
        this.resultBytesLimit = resultBytesLimit;
        this.snapshotId = snapshotId;
        this.schemaId = schemaId;
        this.schemaTimeMillis = schemaTimeMillis;
        this.tablePath = tablePath;
        this.kind = kind;
        this.predicateJson = predicateJson;
        this.predicate = predicate;
        this.indexes = indexes;
        this.vector = vector;
        this.partitionVisibleRanges = partitionVisibleRanges;
        validate();
    }

    public boolean isAnn() {
        return kind == TPaimonGlobalIndexRequestKind.ANN;
    }

    public TPaimonGlobalIndexRequestKind getKind() {
        return kind;
    }

    Map<PartitionBucket, List<Range>> getPartitionVisibleRanges() {
        return partitionVisibleRanges;
    }

    public boolean hasScalarPredicate() {
        return predicate != null;
    }

    public String getPredicateJson() {
        return predicateJson;
    }

    public int getVersion() {
        return version;
    }

    public VectorQuery getVector() {
        return vector;
    }

    // Planning memory estimate, counted once alongside all shard descriptors. This is not a wire-size limit.
    long estimatedPlanningBytes() {
        long bytes = 128L + utf8Bytes(tablePath);
        if (predicateJson != null) {
            bytes += utf8Bytes(predicateJson);
        }
        if (indexes != null) {
            for (var entry : indexes.entrySet()) {
                bytes += 32L + utf8Bytes(entry.getKey()) + utf8Bytes(entry.getValue().fieldType());
            }
        }
        if (vector != null) {
            bytes += 32L + utf8Bytes(vector.fieldName()) + Float.BYTES * (long) vector.queryVector().size();
        }
        if (partitionVisibleRanges != null) {
            for (var entry : partitionVisibleRanges.entrySet()) {
                // Group key, map entry and list, plus the copied binary partition and each range.
                bytes += 128L + entry.getKey().partition.getSizeInBytes() + 32L * entry.getValue().size();
            }
        }
        return bytes;
    }

    private static int utf8Bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8).length;
    }

    public TPaimonGlobalIndexRequest toBeThrift() {
        TPaimonGlobalIndexRequest thrift = new TPaimonGlobalIndexRequest();
        thrift.setVersion(version);
        thrift.setResult_bytes_limit(resultBytesLimit);
        thrift.setSnapshot_id(snapshotId);
        thrift.setSchema_id(schemaId);
        thrift.setSchema_time_millis(schemaTimeMillis);
        thrift.setTable_path(tablePath);
        thrift.setKind(kind);
        if (predicateJson != null) {
            thrift.setPredicate_json(predicateJson);
        }
        if (indexes != null) {
            Map<String, TPaimonGlobalIndexFieldBinding> bound = new LinkedHashMap<>();
            indexes.forEach((column, reference) -> {
                TPaimonGlobalIndexFieldBinding binding = new TPaimonGlobalIndexFieldBinding();
                binding.setField_id(reference.fieldId());
                binding.setField_type(reference.fieldType());
                bound.put(column, binding);
            });
            thrift.setIndexes(bound);
        }
        if (vector != null) {
            TPaimonGlobalIndexVectorQuery vectorThrift = new TPaimonGlobalIndexVectorQuery();
            vectorThrift.setField_id(vector.fieldId());
            vectorThrift.setField_name(vector.fieldName());
            vectorThrift.setMetric_type(toThriftMetric(vector.metricType()));
            ByteBuffer encoded = ByteBuffer.allocate(Float.BYTES * vector.queryVector().size())
                    .order(ByteOrder.LITTLE_ENDIAN);
            for (Float element : vector.queryVector()) {
                encoded.putFloat(element);
            }
            encoded.flip();
            vectorThrift.setQuery_vector_f32_le(encoded);
            vectorThrift.setK(vector.k());
            thrift.setVector(vectorThrift);
        }
        return thrift;
    }

    void attachDiscoveryContext(Object discoveryContext) {
        this.discoveryContext = discoveryContext;
    }

    Object discoveryContext() {
        return discoveryContext;
    }

    private static TPaimonVectorMetricType toThriftMetric(VectorIndexParams.MetricsType metricType) {
        if (metricType == null) {
            throw new IllegalArgumentException("Missing Paimon ANN metric type");
        }
        return switch (metricType) {
            case L2_DISTANCE -> TPaimonVectorMetricType.L2_DISTANCE;
            case COSINE_SIMILARITY -> TPaimonVectorMetricType.COSINE_SIMILARITY;
            case INNER_PRODUCT -> TPaimonVectorMetricType.INNER_PRODUCT;
        };
    }

    private void validateAnn() {
        if (vector == null || vector.fieldId() < 0
                || vector.fieldName() == null || vector.fieldName().isBlank() || vector.fieldName().indexOf('\0') >= 0
                || vector.metricType() == null
                || vector.queryVector() == null || vector.queryVector().isEmpty()
                || vector.queryVector().size() > MAX_CONTAINER_ELEMENTS || vector.k() <= 0
                || 4L + 12L * vector.k() > resultBytesLimit) {
            throw new IllegalArgumentException("Invalid Paimon ANN request");
        }
        if ((predicate == null) != (indexes == null) || (predicate == null) != (predicateJson == null)
                || indexes != null && indexes.isEmpty()) {
            throw new IllegalArgumentException("Paimon filtered ANN requires complete filter bindings");
        }
        if (getScalarFieldIds().contains(vector.fieldId())) {
            throw new IllegalArgumentException("Paimon ANN vector and scalar fields must be distinct");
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

    static void validateNames(String tablePath, String vectorName, Set<String> bindingNames) {
        if (bindingNames.size() > MAX_CONTAINER_ELEMENTS) {
            throw new IllegalArgumentException("Too many Paimon Global Index field bindings");
        }
        long nameBytes = utf8Bytes(tablePath);
        if (vectorName != null) {
            nameBytes += utf8Bytes(vectorName);
        }
        for (String name : bindingNames) {
            nameBytes += utf8Bytes(name);
        }
        if (nameBytes > MAX_NAME_BYTES) {
            throw new IllegalArgumentException("Paimon Global Index request names are too large");
        }
    }

    private void validate() {
        if (version != CURRENT_VERSION || snapshotId < 0 || tablePath == null || tablePath.isBlank()
                || schemaId < 0 || schemaTimeMillis < 0 || kind == null) {
            throw new IllegalArgumentException("Invalid Paimon Global Index request");
        }
        if (resultBytesLimit <= 0 || resultBytesLimit > MAX_RESULT_BYTES) {
            throw new IllegalArgumentException("Invalid Paimon Global Index result limit");
        }
        validateNames(tablePath, vector == null ? null : vector.fieldName(), indexes == null ? Set.of() : indexes.keySet());
        if (isAnn()) {
            validateAnn();
        } else if (kind == TPaimonGlobalIndexRequestKind.SCALAR) {
            if (predicate == null || predicateJson == null || indexes == null || indexes.isEmpty()
                    || vector != null || partitionVisibleRanges != null) {
                throw new IllegalArgumentException("Invalid Paimon scalar index request");
            }
            getRequiredFieldIds();
        } else {
            throw new IllegalArgumentException("Unsupported Paimon Global Index request kind: " + kind);
        }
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
        return indexes == null ? List.of() : indexes.keySet().stream().sorted().toList();
    }

    public long getSnapshotId() {
        return snapshotId;
    }

    public boolean matchesSchema(long id, long timeMillis) {
        return schemaId == id && schemaTimeMillis == timeMillis;
    }

    private static String keyType(DataType type) {
        return switch (type.getTypeRoot()) {
            case BOOLEAN -> "boolean";
            case TINYINT -> "tinyint";
            case SMALLINT -> "smallint";
            case INTEGER -> "int";
            case BIGINT -> "bigint";
            case CHAR, VARCHAR -> "string";
            default -> throw new IllegalArgumentException("Unsupported Paimon Global Index key type");
        };
    }

    private static Map<String, IndexReference> bindFields(ScalarOperator condition, Map<Integer, DataField> fields) {
        Map<String, IndexReference> bound = new LinkedHashMap<>();
        for (ColumnRefOperator column : condition.getColumnRefs()) {
            DataField field = fields.get(column.getId());
            if (field == null || !column.getName().equals(field.name())) {
                throw new IllegalArgumentException("Missing stable field binding for " + column);
            }
            IndexReference reference = new IndexReference(field.id(), keyType(field.type()));
            IndexReference previous = bound.put(column.getName(), reference);
            if (previous != null && !previous.equals(reference)) {
                throw new IllegalArgumentException("Ambiguous index expression column " + column.getName());
            }
        }
        return Collections.unmodifiableMap(bound);
    }

    /** Validate a single bound scalar conjunct locally without building a full request. */
    static void validateScalarConjunct(TableSchema schema, ScalarOperator condition, Map<Integer, DataField> fields) {
        if (condition == null || fields == null || condition.getColumnRefs().isEmpty()) {
            throw new IllegalArgumentException("Invalid Paimon Global Index scalar conjunct");
        }
        Map<String, IndexReference> bound = bindFields(condition, fields);
        JsonObject tree = GSON.toJsonTree(PaimonIndexPredicateSerializer.toJson(condition)).getAsJsonObject();
        if (GSON.toJson(tree).getBytes(StandardCharsets.UTF_8).length > MAX_PREDICATE_BYTES) {
            throw new IllegalArgumentException("Paimon Global Index predicate JSON is too large");
        }
        validateAgainstSchema(schema, bound, tree);
    }

    /** Bind the request to the actual schema before creating any native index readers. */
    public void validatePredicate(TableSchema schema) {
        if (predicate == null || indexes == null) {
            throw new IllegalArgumentException("Paimon Global Index request has no scalar predicate");
        }
        try {
            validateAgainstSchema(schema, indexes, predicate);
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("Invalid Paimon Global Index predicate: " + e.getMessage(), e);
        }
    }

    private static void validateAgainstSchema(TableSchema schema, Map<String, IndexReference> indexes,
                                              JsonObject predicate) {
        Map<String, String> types = new LinkedHashMap<>();
        indexes.forEach((name, reference) -> {
            DataField field = schema.idToFieldMap().get(reference.fieldId());
            if (field == null || !name.equals(field.name())) {
                throw new IllegalArgumentException("Invalid Paimon Global Index field binding: " + name);
            }
            if (!keyType(field.type()).equals(reference.fieldType())) {
                throw new IllegalArgumentException("Inconsistent Paimon Global Index key type: " + name);
            }
            types.put(name, reference.fieldType());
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
        type = type.toLowerCase(Locale.ROOT);
        if (type.matches("(?:string|varchar|char)(?:\\([0-9]+\\))?")) {
            return "string";
        }
        return type;
    }

    static void validatePredicate(JsonObject node, Map<String, String> types, int depth) {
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
        JsonElement args = node.get(operator.equals("ca") ? "a" : "c");
        JsonArray children = args != null && args.isJsonArray() ? args.getAsJsonArray() : null;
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
        }
        throw new IllegalArgumentException("Paimon Global Index literal is out of range");
    }

    public String getTablePath() {
        return tablePath;
    }

    public Set<Integer> getRequiredFieldIds() {
        if (isAnn()) {
            Set<Integer> fields = new HashSet<>(getScalarFieldIds());
            fields.add(vector.fieldId());
            return Set.copyOf(fields);
        }
        return getScalarFieldIds();
    }

    public Set<Integer> getScalarFieldIds() {
        if (indexes == null) {
            return Set.of();
        }
        Set<Integer> result = new HashSet<>();
        indexes.forEach((column, reference) -> {
            if (column == null || column.isEmpty() || reference == null
                    || reference.fieldId() < 0 || !result.add(reference.fieldId())
                    || !Set.of("boolean", "tinyint", "smallint", "int", "bigint", "string").contains(reference.fieldType())) {
                throw new IllegalArgumentException("Invalid scalar index field binding");
            }
        });
        return Set.copyOf(result);
    }
}
