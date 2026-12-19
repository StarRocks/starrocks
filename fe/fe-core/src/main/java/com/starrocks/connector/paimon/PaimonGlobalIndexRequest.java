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
import com.google.gson.JsonParser;
import com.starrocks.qe.ConnectContext;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import org.apache.paimon.predicate.CompoundPredicate;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.InstantiationUtil;

import java.io.ByteArrayInputStream;
import java.io.ObjectInputFilter;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Versioned FE/BE request carried by the internal Paimon metadata query. */
public final class PaimonGlobalIndexRequest {
    public static final int CURRENT_VERSION = 5;
    private static final int MAX_BE_JSON_BYTES = 64 * 1024;
    private static final int MAX_TRANSPORT_LENGTH = 128 * 1024;
    private static final int MAX_PARTITION_FILTER_BYTES = 96 * 1024;
    private static final String PARTITION_PREDICATE_KEY = "partitionPredicate";
    private static final Gson GSON = new Gson();
    private static final Set<String> ALLOWED_PARTITION_CLASSES = Set.of(
            "java.lang.String",
            "java.lang.Number",
            "java.lang.Boolean",
            "java.lang.Byte",
            "java.lang.Short",
            "java.lang.Integer",
            "java.lang.Long",
            "java.lang.Float",
            "java.lang.Double",
            "java.lang.Enum",
            "java.math.BigDecimal",
            "java.math.BigInteger",
            "java.util.ArrayList",
            "java.util.Arrays$ArrayList",
            "java.util.Collections$EmptyList",
            "java.util.Collections$SingletonList",
            "java.util.Collections$UnmodifiableCollection",
            "java.util.Collections$UnmodifiableList",
            "java.util.Collections$UnmodifiableRandomAccessList",
            "java.util.ImmutableCollections$List12",
            "java.util.ImmutableCollections$ListN");
    private static final ObjectInputFilter PARTITION_PREDICATE_FILTER = info -> {
        if (info.depth() > 64 || info.references() > 32768
                || info.arrayLength() > 32768 || info.streamBytes() > MAX_PARTITION_FILTER_BYTES) {
            return ObjectInputFilter.Status.REJECTED;
        }
        Class<?> clazz = info.serialClass();
        if (clazz == null) {
            return ObjectInputFilter.Status.UNDECIDED;
        }
        if (clazz == Object[].class) {
            return ObjectInputFilter.Status.ALLOWED;
        }
        while (clazz.isArray()) {
            clazz = clazz.getComponentType();
        }
        if (clazz.isPrimitive()) {
            return ObjectInputFilter.Status.ALLOWED;
        }
        String name = clazz.getName();
        if (ALLOWED_PARTITION_CLASSES.contains(name)
                || name.startsWith("org.apache.paimon.predicate.")
                || name.startsWith("org.apache.paimon.data.")
                || name.startsWith("org.apache.paimon.types.")) {
            return ObjectInputFilter.Status.ALLOWED;
        }
        return ObjectInputFilter.Status.REJECTED;
    };

    private int version;
    private long resultBytesLimit;
    private Long snapshotId;
    private Long schemaId;
    private Long schemaTimeMillis;
    private JsonObject predicate;
    private String tablePath;
    private String branch;
    private Map<String, IndexReference> indexes;
    private transient Predicate partitionPredicate;
    private transient String encodedPartitionPredicate;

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
        return create(tablePath, branch, snapshotId, schemaId, schemaTimeMillis, condition, fieldIds, null);
    }

    public static PaimonGlobalIndexRequest create(
            String tablePath, String branch, long snapshotId, long schemaId, long schemaTimeMillis,
            ScalarOperator condition, Map<Integer, Integer> fieldIds, Predicate partitionPredicate) {
        if (condition == null) {
            throw new IllegalArgumentException("Paimon distributed execution requires a scalar index condition");
        }
        PaimonGlobalIndexRequest request = new PaimonGlobalIndexRequest();
        request.version = CURRENT_VERSION;
        request.resultBytesLimit = Math.min(1024 * 1024, resultBudget() / 4);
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
        if (request.toJson().getBytes(StandardCharsets.UTF_8).length > MAX_BE_JSON_BYTES) {
            throw new IllegalArgumentException("Paimon Global Index request is too large");
        }
        if (partitionPredicate != null) {
            request.partitionPredicate = partitionPredicate;
            request.encodedPartitionPredicate = encodePartitionPredicate(partitionPredicate);
            if (request.toTransportString().length() > MAX_TRANSPORT_LENGTH) {
                throw new IllegalArgumentException("Paimon Global Index request transport is too large");
            }
        }
        return request;
    }

    private void validate() {
        if (version != CURRENT_VERSION || snapshotId == null || snapshotId < 0 || tablePath == null || tablePath.isBlank()
                || schemaId == null || schemaId < 0 || schemaTimeMillis == null || schemaTimeMillis < 0
                || !"main".equals(branch) || predicate == null || indexes == null || indexes.isEmpty()) {
            throw new IllegalArgumentException("Invalid Paimon Global Index request");
        }
        if (resultBytesLimit <= 0 || resultBytesLimit > 1024 * 1024) {
            throw new IllegalArgumentException("Invalid Paimon Global Index result limit");
        }
        getRequiredFieldIds();
    }

    public static PaimonGlobalIndexRequest parse(String json) {
        try {
            PaimonGlobalIndexRequest request = GSON.fromJson(json, PaimonGlobalIndexRequest.class);
            if (request == null) {
                throw new IllegalArgumentException("Invalid Paimon Global Index request");
            }
            request.validate();
            return request;
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("Invalid Paimon Global Index request JSON", e);
        }
    }

    public static PaimonGlobalIndexRequest parseTransport(String encoded) {
        if (encoded == null || encoded.length() > MAX_TRANSPORT_LENGTH) {
            throw new IllegalArgumentException("Paimon Global Index request transport is too large");
        }
        try {
            String json = new String(Base64.getDecoder().decode(encoded), StandardCharsets.UTF_8);
            JsonObject envelope = JsonParser.parseString(json).getAsJsonObject();
            String encodedFilter = null;
            if (envelope.has(PARTITION_PREDICATE_KEY)) {
                JsonElement element = envelope.get(PARTITION_PREDICATE_KEY);
                if (!element.isJsonPrimitive() || !element.getAsJsonPrimitive().isString()
                        || element.getAsString().isEmpty()) {
                    throw new IllegalArgumentException("Invalid Paimon Global Index partition predicate encoding");
                }
                encodedFilter = element.getAsString();
            }
            PaimonGlobalIndexRequest request = parse(json);
            request.encodedPartitionPredicate = encodedFilter;
            return request;
        } catch (RuntimeException e) {
            throw new IllegalArgumentException("Invalid Paimon Global Index request transport", e);
        }
    }

    public String toJson() {
        return GSON.toJson(this);
    }

    public String toTransportString() {
        String json;
        if (encodedPartitionPredicate == null) {
            json = toJson();
        } else {
            JsonObject envelope = GSON.toJsonTree(this).getAsJsonObject();
            envelope.addProperty(PARTITION_PREDICATE_KEY, encodedPartitionPredicate);
            json = GSON.toJson(envelope);
        }
        return Base64.getEncoder().encodeToString(json.getBytes(StandardCharsets.UTF_8));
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

    public boolean hasPartitionPredicate() {
        return partitionPredicate != null || encodedPartitionPredicate != null;
    }

    /** Lazily decode and validate the optional FE-only partition predicate against the snapshot partition type. */
    public Predicate resolvePartitionPredicate(RowType partitionType) {
        if (!hasPartitionPredicate()) {
            return null;
        }
        if (partitionType == null || partitionType.getFieldCount() == 0) {
            throw new IllegalArgumentException("Paimon table has no partition columns");
        }
        Predicate filter = partitionPredicate;
        if (filter == null) {
            ConnectContext caller = ConnectContext.get();
            if (caller == null || !caller.isMetadataContext()) {
                throw new IllegalArgumentException(
                        "Paimon Global Index partition predicate decoding requires a metadata context");
            }
            filter = decodePartitionPredicate(encodedPartitionPredicate);
            partitionPredicate = filter;
        }
        validatePartitionPredicate(filter, partitionType, 0);
        return filter;
    }

    private static String encodePartitionPredicate(Predicate predicate) {
        try {
            byte[] bytes = InstantiationUtil.serializeObject(predicate);
            if (bytes.length > MAX_PARTITION_FILTER_BYTES) {
                throw new IllegalArgumentException("Paimon Global Index partition predicate is too large");
            }
            return Base64.getEncoder().encodeToString(bytes);
        } catch (IllegalArgumentException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalArgumentException("Failed to serialize Paimon Global Index partition predicate", e);
        }
    }

    private static Predicate decodePartitionPredicate(String encoded) {
        byte[] bytes;
        try {
            bytes = Base64.getDecoder().decode(encoded);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Invalid Paimon Global Index partition predicate encoding", e);
        }
        if (bytes.length == 0 || bytes.length > MAX_PARTITION_FILTER_BYTES) {
            throw new IllegalArgumentException("Invalid or oversized Paimon Global Index partition predicate");
        }
        try (var ois = new InstantiationUtil.ClassLoaderObjectInputStream(
                new ByteArrayInputStream(bytes), Predicate.class.getClassLoader())) {
            ois.setObjectInputFilter(PARTITION_PREDICATE_FILTER);
            Object object = ois.readObject();
            if (!(object instanceof Predicate predicate)) {
                throw new IllegalArgumentException("Decoded Paimon partition filter is not a Predicate");
            }
            return predicate;
        } catch (IllegalArgumentException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalArgumentException("Failed to deserialize Paimon Global Index partition predicate", e);
        }
    }

    private static void validatePartitionPredicate(Predicate predicate, RowType partitionType, int depth) {
        if (predicate == null || depth > 128) {
            throw new IllegalArgumentException("Invalid or overly deep Paimon Global Index partition predicate");
        }
        if (predicate instanceof CompoundPredicate compound) {
            List<Predicate> children = compound.children();
            if (children == null || children.isEmpty()) {
                throw new IllegalArgumentException("Empty Paimon Global Index compound partition predicate");
            }
            for (Predicate child : children) {
                validatePartitionPredicate(child, partitionType, depth + 1);
            }
            return;
        }
        if (predicate instanceof LeafPredicate leaf) {
            int index = leaf.index();
            if (index < 0 || index >= partitionType.getFieldCount()) {
                throw new IllegalArgumentException("Paimon partition predicate field index out of bounds: " + index);
            }
            DataField field = partitionType.getFields().get(index);
            if (!field.name().equals(leaf.fieldName()) || !field.type().equals(leaf.type())) {
                throw new IllegalArgumentException("Paimon partition predicate does not match snapshot partition type");
            }
            return;
        }
        throw new IllegalArgumentException("Unsupported Paimon Global Index partition predicate: "
                + predicate.getClass().getName());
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
