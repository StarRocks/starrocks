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

import com.google.gson.JsonParser;
import com.starrocks.catalog.PaimonTable;
import com.starrocks.common.profile.Timer;
import com.starrocks.common.profile.Tracers;
import com.starrocks.connector.RemoteMetaSplit;
import com.starrocks.connector.SerializedMetaSpec;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.thrift.TPaimonGlobalIndexFile;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FallbackReadFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.Range;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

import static com.starrocks.common.profile.Tracers.Module.EXTERNAL;

/** Snapshot-bound request and shard discovery, scoped entirely to the Paimon connector. */
public final class PaimonGlobalIndexPlanner {
    public static final int MAX_SHARDS = 4096;
    private static final int MAX_FILES = 65536;
    private static final int MAX_INDEX_META_BYTES = 64 * 1024;

    private PaimonGlobalIndexPlanner() {
    }

    private record Candidate(ScalarOperator predicate, Map<Integer, DataField> fields) {
    }

    private record DiscoveryContext(String tableLocation, long snapshotId, long schemaId, long schemaTimeMillis,
                                    Snapshot snapshot, TableSchema snapshotSchema, boolean scannedAllIndexTypes,
                                    List<IndexManifestEntry> indexEntries,
                                    Map<AnnPartition, List<Range>> partitionVisibleRanges) {
    }

    public static PaimonGlobalIndexRequest planRequest(FileStoreTable table, long snapshotId,
                                                       PaimonVectorSearchQuery vectorQuery, ScalarOperator predicate,
                                                       Map<Integer, String> columnNames) {
        // Fallback scans can read multiple branches and do not apply an external row-ID bitmap.
        if (table instanceof FallbackReadFileStoreTable || snapshotId < 0 || !eligible(table.schema())
                || !"main".equals(CoreOptions.branch(table.options()))) {
            return null;
        }
        if (vectorQuery == null && (predicate == null || predicate.getColumnRefs().isEmpty())) {
            return null;
        }
        TableSchema schema = table.schema();
        Map<String, DataField> schemaFields = schema.nameToFieldMap();
        DataField vectorField = vectorQuery != null && annEligible(schema)
                ? schemaFields.get(vectorQuery.columnName()) : null;
        if (!PaimonGlobalIndexRequest.isAnnField(vectorField)) {
            vectorField = null;
        }
        boolean canTryAnn = vectorField != null;

        List<Candidate> scalarCandidates = new ArrayList<>();
        List<ScalarOperator> annPartitionPredicates = new ArrayList<>();
        List<ScalarOperator> annScalarPredicates = new ArrayList<>();
        Map<Integer, DataField> annScalarBindings = new HashMap<>();
        if (predicate != null) {
            for (ScalarOperator conjunct : Utils.extractConjuncts(predicate)) {
                if (canTryAnn && classifyAnnConjunct(schema, schemaFields, columnNames, vectorField.id(), conjunct,
                        annPartitionPredicates, annScalarPredicates, annScalarBindings, scalarCandidates)) {
                    continue;
                }
                // Any conjunct that cannot be proven exact disqualifies filtered ANN, while scalar BTree
                // pruning can still evaluate the remaining top-level AND conjuncts conservatively.
                canTryAnn = false;
                Candidate candidate = classifyScalarConjunct(schema, schemaFields, columnNames, conjunct);
                if (candidate != null) {
                    scalarCandidates.add(candidate);
                }
            }
        }
        if (!canTryAnn && scalarCandidates.isEmpty()) {
            return null;
        }

        Snapshot snapshot = null;
        TableSchema snapshotSchema = null;
        List<Predicate> partitionFilters = null;
        if (canTryAnn && !annPartitionPredicates.isEmpty()) {
            snapshot = table.snapshotManager().snapshot(snapshotId);
            snapshotSchema = table.schemaManager().schema(snapshot.schemaId());
            var partitionType = schema.logicalPartitionType();
            if (!partitionType.equals(snapshotSchema.logicalPartitionType())) {
                canTryAnn = false;
            } else {
                var converter = new PaimonPredicateConverter(partitionType);
                List<Predicate> converted = annPartitionPredicates.stream().map(converter::convert).toList();
                if (converted.stream().anyMatch(Objects::isNull)) {
                    canTryAnn = false;
                } else {
                    partitionFilters = converted;
                }
            }
            if (!canTryAnn && scalarCandidates.isEmpty()) {
                return null;
            }
        }

        final List<Predicate> activePartitionFilters = canTryAnn ? partitionFilters : null;
        java.util.function.Predicate<BinaryRow> partitionMatch = activePartitionFilters == null ? null
                : partition -> activePartitionFilters.stream().allMatch(filter -> filter.test(partition));
        boolean hasLumina = false;
        boolean scannedAllIndexTypes = !scalarCandidates.isEmpty();
        List<IndexManifestEntry> discoveredEntries;
        Set<Integer> annBtreeIndexed = new HashSet<>();
        Set<Integer> tableBtreeIndexed = new HashSet<>();
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "PaimonGlobalIndex.DiscoverIndexes")) {
            if (snapshot == null) {
                snapshot = table.snapshotManager().snapshot(snapshotId);
            }
            var handler = table.store().newIndexFileHandler();
            List<IndexManifestEntry> entries = scannedAllIndexTypes
                    ? handler.scan(snapshot, unused -> true)
                    : handler.scan(snapshot, "lumina");
            discoveredEntries = List.copyOf(entries);
            Set<Integer> annUnsupportedScalar = new HashSet<>();
            Set<Integer> tableUnsupportedScalar = new HashSet<>();
            for (IndexManifestEntry entry : discoveredEntries) {
                GlobalIndexMeta index = entry.indexFile().globalIndexMeta();
                if (index == null) {
                    continue;
                }
                String type = entry.indexFile().indexType();
                if (!scalarCandidates.isEmpty()) {
                    if ("btree".equals(type)) {
                        tableBtreeIndexed.add(index.indexFieldId());
                    } else {
                        tableUnsupportedScalar.add(index.indexFieldId());
                    }
                }
                if (!canTryAnn || partitionMatch != null && !partitionMatch.test(entry.partition())) {
                    continue;
                }
                if ("lumina".equals(type) && index.indexFieldId() == vectorField.id()) {
                    hasLumina = true;
                } else if ("btree".equals(type)) {
                    annBtreeIndexed.add(index.indexFieldId());
                } else {
                    annUnsupportedScalar.add(index.indexFieldId());
                }
            }
            tableBtreeIndexed.removeAll(tableUnsupportedScalar);
            annBtreeIndexed.removeAll(annUnsupportedScalar);
        }

        String tableLocation = table.location().toString();
        if (canTryAnn && hasLumina
                && annScalarBindings.values().stream().allMatch(field -> annBtreeIndexed.contains(field.id()))) {
            PaimonGlobalIndexRequest.Builder builder = PaimonGlobalIndexRequest.builder(
                    tableLocation, snapshotId, schema.id(), schema.timeMillis())
                    .withVector(vectorField.id(), vectorField.name(), vectorQuery.metricType(),
                            vectorQuery.queryVector(), vectorQuery.k());
            if (!annScalarPredicates.isEmpty()) {
                builder.withScalarPredicate(Utils.compoundAnd(annScalarPredicates), annScalarBindings);
            }
            boolean partitionSelected = true;
            Map<AnnPartition, List<Range>> partitionVisible = null;
            if (activePartitionFilters != null) {
                PaimonGlobalIndexRequest probe = builder.build();
                List<Range> selected = new ArrayList<>();
                partitionVisible = visibleAnnRanges(
                        table, probe, snapshot, snapshotSchema, activePartitionFilters, null);
                partitionVisible.values().forEach(selected::addAll);
                if (selected.isEmpty()) {
                    partitionSelected = false;
                } else {
                    builder.withPartitionRanges(mergeRanges(selected));
                }
            }
            if (partitionSelected) {
                PaimonGlobalIndexRequest planned = builder.build();
                planned.attachDiscoveryContext(new DiscoveryContext(
                        tableLocation, snapshotId, schema.id(), schema.timeMillis(), snapshot, snapshotSchema,
                        scannedAllIndexTypes, discoveredEntries, partitionVisible));
                return planned;
            }
        }

        if (scalarCandidates.isEmpty()) {
            return null;
        }
        List<ScalarOperator> supported = new ArrayList<>();
        Map<Integer, DataField> bindings = new HashMap<>();
        for (Candidate candidate : scalarCandidates) {
            if (candidate.fields().values().stream().allMatch(field -> tableBtreeIndexed.contains(field.id()))) {
                supported.add(candidate.predicate());
                bindings.putAll(candidate.fields());
            }
        }
        if (supported.isEmpty()) {
            return null;
        }
        PaimonGlobalIndexRequest planned = PaimonGlobalIndexRequest.builder(
                tableLocation, snapshotId, schema.id(), schema.timeMillis())
                .withScalarPredicate(Utils.compoundAnd(supported), bindings)
                .build();
        planned.attachDiscoveryContext(new DiscoveryContext(
                tableLocation, snapshotId, schema.id(), schema.timeMillis(), snapshot, snapshotSchema,
                scannedAllIndexTypes, discoveredEntries, null));
        return planned;
    }

    private static boolean classifyAnnConjunct(
            TableSchema schema, Map<String, DataField> schemaFields, Map<Integer, String> columnNames,
            int vectorFieldId, ScalarOperator conjunct, List<ScalarOperator> partitionPredicates,
            List<ScalarOperator> scalarPredicates, Map<Integer, DataField> scalarBindings,
            List<Candidate> scalarCandidates) {
        boolean supported = conjunct instanceof BinaryPredicateOperator || conjunct instanceof IsNullPredicateOperator
                || conjunct instanceof InPredicateOperator in && !in.isNotIn();
        if (!supported || !(conjunct.getChild(0) instanceof ColumnRefOperator column)
                || conjunct.getChildren().stream().skip(1)
                        .anyMatch(child -> !(child instanceof ConstantOperator literal) || literal.isNull())) {
            return false;
        }
        DataField field = schemaFields.get(columnNames.get(column.getId()));
        if (field == null || field.id() == vectorFieldId || !supportedAnnFilterKey(field.type())) {
            return false;
        }
        Map<Integer, DataField> fields = Map.of(column.getId(), field);
        ScalarOperator bound = bindColumnNames(conjunct.clone(), fields);
        try {
            PaimonGlobalIndexRequest.validateScalarConjunct(schema, bound, fields);
        } catch (IllegalArgumentException e) {
            // Every conjunct must be exact before ANN can discard any candidate.
            return false;
        }
        if (schema.partitionKeys().contains(field.name())) {
            partitionPredicates.add(bound);
        } else {
            scalarPredicates.add(bound);
            scalarBindings.put(column.getId(), field);
            scalarCandidates.add(new Candidate(bound, fields));
        }
        return true;
    }

    private static Candidate classifyScalarConjunct(TableSchema schema, Map<String, DataField> schemaFields,
                                                    Map<Integer, String> columnNames, ScalarOperator conjunct) {
        if (conjunct.getColumnRefs().isEmpty()) {
            return null;
        }
        Map<Integer, DataField> fields = new HashMap<>();
        for (ColumnRefOperator column : conjunct.getColumnRefs()) {
            // Resolve the scan's actual column, not an alias or a same-named column from another scan.
            DataField field = schemaFields.get(columnNames.get(column.getId()));
            if (field == null || schema.partitionKeys().contains(field.name()) || !supportedKey(field.type())) {
                return null;
            }
            fields.put(column.getId(), field);
        }
        try {
            ScalarOperator bound = bindColumnNames(conjunct.clone(), fields);
            PaimonGlobalIndexRequest.validateScalarConjunct(schema, bound, fields);
            return new Candidate(bound, fields);
        } catch (IllegalArgumentException ignored) {
            // Unsupported expressions remain normal data-scan predicates.
            return null;
        }
    }

    private static boolean annEligible(TableSchema schema) {
        return eligible(schema) && CoreOptions.fromMap(schema.options()).rowTrackingEnabled();
    }

    // Only the request's cloned predicate is renamed. The original predicate remains on the data scan.
    private static ScalarOperator bindColumnNames(ScalarOperator predicate, Map<Integer, DataField> fields) {
        if (predicate instanceof ColumnRefOperator column) {
            DataField field = fields.get(column.getId());
            if (field == null) {
                throw new IllegalArgumentException("Unbound Paimon index column");
            }
            return new ColumnRefOperator(column.getId(), column.getType(), field.name(), column.isNullable());
        }
        for (int i = 0; i < predicate.getChildren().size(); i++) {
            predicate.setChild(i, bindColumnNames(predicate.getChild(i), fields));
        }
        return predicate;
    }

    private static boolean eligible(TableSchema schema) {
        return schema.primaryKeys().isEmpty()
                && Boolean.parseBoolean(schema.options().getOrDefault("data-evolution.enabled", "false"));
    }

    private static boolean supportedKey(DataType type) {
        return switch (type.getTypeRoot()) {
            case BOOLEAN, TINYINT, SMALLINT, INTEGER, BIGINT, CHAR, VARCHAR -> true;
            default -> false;
        };
    }

    private static boolean supportedAnnFilterKey(DataType type) {
        return supportedKey(type) && type.getTypeRoot() != DataTypeRoot.CHAR;
    }

    private static DiscoveryContext consumeDiscovery(FileStoreTable table, PaimonGlobalIndexRequest request,
                                                     boolean requireAllIndexTypes) {
        Object raw = request.discoveryContext();
        request.attachDiscoveryContext(null);
        if (raw instanceof DiscoveryContext discovery
                && discovery.tableLocation().equals(table.location().toString())
                && discovery.snapshotId() == request.getSnapshotId()
                && request.matchesSchema(discovery.schemaId(), discovery.schemaTimeMillis())
                && (!requireAllIndexTypes || discovery.scannedAllIndexTypes())) {
            return discovery;
        }
        return null;
    }

    public static Metadata metadata(PaimonTable origin, PaimonGlobalIndexRequest request) {
        if (!(origin.getNativeTable() instanceof FileStoreTable table)
                || !request.getTablePath().equals(table.location().toString())
                || !"main".equals(org.apache.paimon.CoreOptions.branch(table.options()))
                || !request.matchesSchema(table.schema().id(), table.schema().timeMillis())) {
            throw new IllegalArgumentException("Paimon Global Index table, branch or schema changed");
        }
        if (request.isAnn()) {
            return annMetadata(table, request);
        }
        request.validatePredicate(table.schema());
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "PaimonGlobalIndex.ValidateCoverage")) {
            DiscoveryContext discovery = consumeDiscovery(table, request, true);
            Snapshot snapshot = discovery != null
                    ? discovery.snapshot()
                    : table.snapshotManager().snapshot(request.getSnapshotId());
            TableSchema schema = discovery != null && discovery.snapshotSchema() != null
                    ? discovery.snapshotSchema()
                    : table.schemaManager().schema(snapshot.schemaId());
            Set<Integer> fields = request.getRequiredFieldIds();
            if (!eligible(schema) || !eligible(table.schema()) || !schema.idToFieldMap().keySet().containsAll(fields)
                    || !loadStableScalarFields(table, table.schema()).containsAll(fields)
                    || fields.stream().anyMatch(id -> !supportedKey(schema.idToFieldMap().get(id).type()))) {
                throw new IllegalArgumentException("Paimon Global Index has incompatible key schema");
            }
            Map<Integer, List<Range>> indexes = new HashMap<>();
            List<TPaimonGlobalIndexFile> files = new ArrayList<>();
            long fileMetadataBytes = 0;
            var handler = table.store().newIndexFileHandler();
            List<IndexManifestEntry> entries = discovery != null
                    ? discovery.indexEntries()
                    : handler.scan(snapshot, unused -> true);
            for (IndexManifestEntry entry : entries) {
                GlobalIndexMeta index = entry.indexFile().globalIndexMeta();
                if (index == null || !fields.contains(index.indexFieldId())) {
                    continue;
                }
                if (!"btree".equals(entry.indexFile().indexType())) {
                    throw new IllegalArgumentException("Paimon Global Index has mixed providers");
                }
                indexes.computeIfAbsent(index.indexFieldId(), unused -> new ArrayList<>()).add(index.rowRange());
                byte[] metadata = index.indexMeta();
                if (files.size() >= MAX_FILES || metadata == null || metadata.length < 9
                        || metadata.length > MAX_INDEX_META_BYTES || entry.indexFile().fileSize() <= 0
                        || index.rowRangeStart() < 0 || index.rowRangeEnd() < index.rowRangeStart()
                        || index.rowRangeEnd() == Long.MAX_VALUE) {
                    throw new IllegalArgumentException("Invalid or oversized Paimon Global Index file metadata");
                }
                TPaimonGlobalIndexFile file = new TPaimonGlobalIndexFile();
                file.setField_id(index.indexFieldId());
                file.setPath(handler.filePath(entry).toString());
                file.setFile_size(entry.indexFile().fileSize());
                file.setRow_range_from(index.rowRangeStart());
                file.setRow_range_to(index.rowRangeEnd());
                file.setMetadata(metadata);
                fileMetadataBytes = Math.addExact(fileMetadataBytes, metadata.length + 128L
                        + file.getPath().getBytes(java.nio.charset.StandardCharsets.UTF_8).length);
                if (fileMetadataBytes > PaimonGlobalIndexRequest.resultBudget() / 4) {
                    throw new IllegalArgumentException("Paimon Global Index file metadata exceeds the planning budget");
                }
                files.add(file);
            }
            if (!indexes.keySet().containsAll(fields)) {
                throw new IllegalArgumentException("Paimon Global Index has no BTree index for a required field");
            }
            List<Range> dataRanges = new ArrayList<>();
            for (Split split : table.newSnapshotReader().withSnapshot(snapshot).withMode(ScanMode.ALL).read().splits()) {
                if (!(split instanceof DataSplit data)) {
                    throw new IllegalArgumentException("Unsupported Paimon data split");
                }
                for (DataFileMeta file : data.dataFiles()) {
                    if (file.firstRowId() == null) {
                        throw new IllegalArgumentException("Paimon data file has no stable row ID");
                    }
                    dataRanges.add(file.nonNullRowIdRange());
                }
            }
            List<Range> dataCoverage = mergeRanges(dataRanges);
            List<Range> shards = null;
            for (int field : fields) {
                List<Range> physical = mergeRanges(indexes.getOrDefault(field, List.of()), false);
                if (dataCoverage.isEmpty() || !covers(mergeRanges(physical), dataCoverage)) {
                    throw new IllegalArgumentException("Paimon Global Index does not completely cover the snapshot");
                }
                shards = shards == null ? physical : intersectRangesPreservingBoundaries(shards, physical);
            }
            if (shards == null || shards.isEmpty() || shards.size() > MAX_SHARDS) {
                throw new IllegalArgumentException("Unsupported Paimon Global Index shard count");
            }
            long payloadBytes = request.estimatedPlanningBytes();
            long payloadBudget = PaimonGlobalIndexRequest.resultBudget() / 4;
            List<RemoteMetaSplit> splits = new ArrayList<>();
            for (int id = 0; id < shards.size(); id++) {
                Range range = shards.get(id);
                if (range.from < 0 || range.to == Long.MAX_VALUE) {
                    throw new IllegalArgumentException("Invalid Paimon Global Index row ID range");
                }
                List<TPaimonGlobalIndexFile> selected = new ArrayList<>();
                long bytes = 0;
                long taskBytes = 128;
                for (TPaimonGlobalIndexFile file : files) {
                    if (file.getRow_range_from() <= range.to && file.getRow_range_to() >= range.from) {
                        selected.add(file);
                        bytes = Math.addExact(bytes, file.getFile_size());
                        // Include binary metadata, UTF-8 paths and conservative Thrift overhead.
                        taskBytes = Math.addExact(taskBytes, file.getMetadata().length + 128L
                                + file.getPath().getBytes(java.nio.charset.StandardCharsets.UTF_8).length);
                    }
                }
                payloadBytes = Math.addExact(payloadBytes, taskBytes);
                if (taskBytes > 1024 * 1024 || payloadBytes > payloadBudget) {
                    throw new IllegalArgumentException("Paimon Global Index task payload exceeds the planning budget");
                }
                splits.add(new Shard(id, range.from, range.to, bytes, request, List.copyOf(selected)));
            }
            return new Metadata(request, List.copyOf(splits));
        }
    }

    private record AnnPartition(BinaryRow value, int bucket) {
    }

    private record AnnIndexFile(AnnPartition partition, Range range, TPaimonGlobalIndexFile file) {
    }

    private static Metadata annMetadata(FileStoreTable table, PaimonGlobalIndexRequest request) {
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "PaimonGlobalIndex.AnnCoverage")) {
            DiscoveryContext discovery = consumeDiscovery(table, request, request.hasScalarPredicate());
            Snapshot snapshot = discovery != null
                    ? discovery.snapshot()
                    : table.snapshotManager().snapshot(request.getSnapshotId());
            TableSchema snapshotSchema = discovery != null && discovery.snapshotSchema() != null
                    ? discovery.snapshotSchema()
                    : table.schemaManager().schema(snapshot.schemaId());
            if (table instanceof FallbackReadFileStoreTable || !annEligible(table.schema()) || !annEligible(snapshotSchema)) {
                throw new IllegalArgumentException("Paimon ANN requires a row-tracked append-only Data Evolution snapshot");
            }
            request.validateVector(table.schema());
            request.validateVector(snapshotSchema);
            if (request.hasScalarPredicate()) {
                request.validatePredicate(table.schema());
                Set<Integer> fields = request.getScalarFieldIds();
                var snapshotFields = snapshotSchema.idToFieldMap();
                if (!loadStableScalarFields(table, table.schema()).containsAll(fields)
                        || fields.stream().anyMatch(id -> !snapshotFields.containsKey(id)
                                || !supportedAnnFilterKey(snapshotFields.get(id).type()))) {
                    throw new IllegalArgumentException("Paimon filtered ANN has incompatible scalar schema");
                }
            }
            return annShards(table, request, snapshot, snapshotSchema, discovery);
        }
    }

    private static Map<AnnPartition, List<Range>> visibleAnnRanges(
            FileStoreTable table, PaimonGlobalIndexRequest request, Snapshot snapshot, TableSchema snapshotSchema,
            List<Predicate> partitionPredicates, Set<BinaryRow> selectedPartitions) {
        Map<AnnPartition, List<Range>> visible = new HashMap<>();
        List<Range> visibleRanges = new ArrayList<>();
        var scalarNames = request.getScalarFieldIds().stream()
                .map(id -> snapshotSchema.idToFieldMap().get(id).name()).toList();
        Set<Long> checkedSchemas = new HashSet<>();
        SnapshotReader reader = table.newSnapshotReader().withSnapshot(snapshot).withMode(ScanMode.ALL);
        if (!snapshotSchema.partitionKeys().isEmpty()) {
            if (partitionPredicates != null && !partitionPredicates.isEmpty()) {
                reader = reader.withPartitionFilter(PredicateBuilder.and(partitionPredicates));
            } else if (selectedPartitions != null && !selectedPartitions.isEmpty()) {
                reader = reader.withPartitionFilter(new ArrayList<>(selectedPartitions));
            }
        }
        for (Split split : reader.read().splits()) {
            if (!(split instanceof DataSplit data)) {
                throw new IllegalArgumentException("Paimon ANN cannot prove row visibility for the data split");
            }
            if (partitionPredicates != null
                    && !partitionPredicates.stream().allMatch(filter -> filter.test(data.partition()))) {
                continue;
            }
            if (selectedPartitions != null && !selectedPartitions.contains(data.partition())) {
                continue;
            }
            if (data.isStreaming()
                    || data.deletionFiles().stream().flatMap(List::stream).anyMatch(file -> file != null)) {
                throw new IllegalArgumentException("Paimon ANN cannot prove row visibility for the data split");
            }
            var partition = new AnnPartition(data.partition(), data.bucket());
            for (DataFileMeta file : data.dataFiles()) {
                if (checkedSchemas.add(file.schemaId())) {
                    TableSchema fileSchema = file.schemaId() == snapshotSchema.id()
                            ? snapshotSchema : table.schemaManager().schema(file.schemaId());
                    request.validateVector(fileSchema);
                    if (request.hasScalarPredicate()) {
                        request.validatePredicate(fileSchema);
                    }
                }
                if (file.firstRowId() == null || file.rowCount() <= 0 || file.writeCols() != null
                        && (!file.writeCols().contains(request.getVector().fieldName())
                                || !file.writeCols().containsAll(scalarNames))) {
                    throw new IllegalArgumentException("Paimon ANN data file does not provide the indexed columns");
                }
                var range = new Range(file.firstRowId(), Math.addExact(file.firstRowId(), file.rowCount() - 1));
                visible.computeIfAbsent(partition, unused -> new ArrayList<>()).add(range);
                visibleRanges.add(range);
            }
        }
        requireDisjointAnnRanges(visibleRanges);
        return visible;
    }

    private static Metadata annShards(FileStoreTable table, PaimonGlobalIndexRequest request, Snapshot snapshot,
                                      TableSchema snapshotSchema, DiscoveryContext discovery) {
        var vector = request.getVector();
        var handler = table.store().newIndexFileHandler();
        List<Range> partitionRanges = request.getPartitionRanges();
        Map<AnnPartition, List<Range>> rangesByPartition = new HashMap<>();
        List<AnnIndexFile> files = new ArrayList<>();
        List<Range> shardRanges = new ArrayList<>();
        List<IndexManifestEntry> btreeEntries = request.hasScalarPredicate() ? new ArrayList<>() : List.of();
        Set<String> paths = new HashSet<>();
        long vectorDescriptorBytes = 0;
        long transportBudget = PaimonGlobalIndexRequest.resultBudget() / 4;
        List<IndexManifestEntry> scannedEntries = discovery != null
                ? discovery.indexEntries()
                : (request.hasScalarPredicate()
                        ? handler.scan(snapshot, unused -> true)
                        : handler.scan(snapshot, "lumina"));
        for (IndexManifestEntry entry : scannedEntries) {
            GlobalIndexMeta index = entry.indexFile().globalIndexMeta();
            if (index == null) {
                continue;
            }
            String indexType = entry.indexFile().indexType();
            if (request.hasScalarPredicate() && "btree".equals(indexType)) {
                if (request.getScalarFieldIds().contains(index.indexFieldId())) {
                    btreeEntries.add(entry);
                }
                continue;
            }
            if (!"lumina".equals(indexType) || index.indexFieldId() != vector.fieldId()) {
                continue;
            }
            if (entry.kind() != FileKind.ADD || index.rowRangeStart() < 0
                    || index.rowRangeEnd() < index.rowRangeStart() || index.rowRangeEnd() == Long.MAX_VALUE) {
                throw new IllegalArgumentException("Invalid or oversized Paimon ANN index descriptor");
            }
            Range range = index.rowRange();
            if (partitionRanges != null) {
                if (!overlaps(partitionRanges, range)) {
                    continue;
                }
                if (!covers(partitionRanges, List.of(range))) {
                    throw new IllegalArgumentException("Paimon partition filter does not match complete ANN shards");
                }
            }
            byte[] metadata = index.indexMeta();
            if (files.size() >= MAX_SHARDS || entry.indexFile().fileSize() <= 0
                    || metadata == null || metadata.length == 0 || metadata.length > MAX_INDEX_META_BYTES) {
                throw new IllegalArgumentException("Invalid or oversized Paimon ANN index descriptor");
            }
            if (entry.indexFile().rowCount() != range.count()) {
                throw new IllegalArgumentException("Paimon ANN index rows do not match its segment range");
            }
            validateAnnFileMetadata(metadata, vector);
            String path = handler.filePath(entry).toString();
            if (!paths.add(path)) {
                throw new IllegalArgumentException("Duplicate Paimon ANN index file");
            }
            var partition = new AnnPartition(entry.partition(), entry.bucket());
            rangesByPartition.computeIfAbsent(partition, unused -> new ArrayList<>()).add(range);
            shardRanges.add(range);
            TPaimonGlobalIndexFile file = new TPaimonGlobalIndexFile();
            file.setField_id(vector.fieldId());
            file.setPath(path);
            file.setFile_size(entry.indexFile().fileSize());
            file.setRow_range_from(range.from);
            file.setRow_range_to(range.to);
            file.setMetadata(metadata);
            vectorDescriptorBytes += indexDescriptorBytes(file);
            if (vectorDescriptorBytes > transportBudget) {
                throw new IllegalArgumentException("Paimon ANN descriptors exceed the planning budget");
            }
            files.add(new AnnIndexFile(partition, range, file));
        }
        if (files.isEmpty()) {
            throw new IllegalArgumentException("Paimon ANN snapshot has no Lumina index for " + vector.fieldName());
        }
        requireDisjointAnnRanges(shardRanges);
        if (partitionRanges != null && !mergeRanges(shardRanges).equals(partitionRanges)) {
            throw new IllegalArgumentException("Paimon partition filter does not match complete ANN shards");
        }
        Set<BinaryRow> selectedPartitionRows = partitionRanges == null ? null
                : rangesByPartition.keySet().stream().map(AnnPartition::value).collect(Collectors.toSet());
        Map<AnnPartition, List<Range>> visible =
                discovery != null && discovery.partitionVisibleRanges() != null && partitionRanges != null
                        ? discovery.partitionVisibleRanges()
                        : visibleAnnRanges(table, request, snapshot, snapshotSchema, null, selectedPartitionRows);
        if (visible.isEmpty() || !visible.keySet().equals(rangesByPartition.keySet())
                || visible.entrySet().stream().anyMatch(entry ->
                        !mergeRanges(entry.getValue()).equals(mergeRanges(rangesByPartition.get(entry.getKey()))))) {
            // Every segment must be wholly visible. Filtering row IDs after local Top-K would lose
            // valid candidates if obsolete rows had already filled that segment's result.
            throw new IllegalArgumentException("Paimon ANN index ranges do not exactly cover the snapshot");
        }
        Map<AnnPartition, List<TPaimonGlobalIndexFile>> scalarFiles = request.hasScalarPredicate()
                ? annScalarFiles(handler, btreeEntries, request.getScalarFieldIds(), paths,
                        rangesByPartition.keySet())
                : Map.of();
        files.sort(Comparator.comparingLong(file -> file.range().from));
        long totalTaskBytes = request.estimatedPlanningBytes();
        long totalResultBytes = 0;
        List<RemoteMetaSplit> splits = new ArrayList<>(files.size());
        for (AnnIndexFile vectorFile : files) {
            Range range = vectorFile.range();
            List<TPaimonGlobalIndexFile> selected = new ArrayList<>();
            selected.add(vectorFile.file());
            if (request.hasScalarPredicate()) {
                selectAnnScalarFiles(range, scalarFiles.getOrDefault(vectorFile.partition(), List.of()),
                        request.getScalarFieldIds(), selected);
            }
            long bytes = 0;
            long taskBytes = 128;
            for (TPaimonGlobalIndexFile file : selected) {
                bytes = Math.addExact(bytes, file.getFile_size());
                taskBytes += indexDescriptorBytes(file);
            }
            totalTaskBytes += taskBytes;
            totalResultBytes += Integer.BYTES + 12 * Math.min(vector.k(), range.count()) + 64;
            if (taskBytes > 1024 * 1024 || totalTaskBytes > transportBudget || totalResultBytes > transportBudget) {
                throw new IllegalArgumentException("Paimon ANN shard payload exceeds the planning budget");
            }
            splits.add(new Shard(splits.size(), range.from, range.to, bytes, request, List.copyOf(selected)));
        }
        return new Metadata(request, List.copyOf(splits));
    }

    private static Map<AnnPartition, List<TPaimonGlobalIndexFile>> annScalarFiles(
            IndexFileHandler handler, List<IndexManifestEntry> entries, Set<Integer> fieldIds,
            Set<String> paths, Set<AnnPartition> partitions) {
        Map<AnnPartition, List<TPaimonGlobalIndexFile>> files = new HashMap<>();
        long metadataBytes = 0;
        for (IndexManifestEntry entry : entries) {
            GlobalIndexMeta index = entry.indexFile().globalIndexMeta();
            var partition = new AnnPartition(entry.partition(), entry.bucket());
            if (index == null || !fieldIds.contains(index.indexFieldId()) || !partitions.contains(partition)) {
                continue;
            }
            byte[] metadata = index.indexMeta();
            String path = handler.filePath(entry).toString();
            if (entry.kind() != FileKind.ADD || paths.size() >= MAX_FILES || !paths.add(path)
                    || entry.indexFile().fileSize() <= 0 || index.rowRangeStart() < 0
                    || index.rowRangeEnd() < index.rowRangeStart() || index.rowRangeEnd() == Long.MAX_VALUE
                    || metadata == null || metadata.length < 9 || metadata.length > MAX_INDEX_META_BYTES) {
                throw new IllegalArgumentException("Invalid Paimon filtered ANN BTree descriptor");
            }
            TPaimonGlobalIndexFile file = new TPaimonGlobalIndexFile();
            file.setField_id(index.indexFieldId());
            file.setPath(path);
            file.setFile_size(entry.indexFile().fileSize());
            file.setRow_range_from(index.rowRangeStart());
            file.setRow_range_to(index.rowRangeEnd());
            file.setMetadata(metadata);
            metadataBytes += indexDescriptorBytes(file);
            if (metadataBytes > PaimonGlobalIndexRequest.resultBudget() / 4) {
                throw new IllegalArgumentException("Paimon filtered ANN BTree descriptors exceed the planning budget");
            }
            files.computeIfAbsent(partition, unused -> new ArrayList<>()).add(file);
        }
        files.values().forEach(list -> list.sort(Comparator.comparingLong(TPaimonGlobalIndexFile::getRow_range_from)));
        return files;
    }

    private static boolean overlaps(List<Range> sortedDisjoint, Range target) {
        for (Range range : sortedDisjoint) {
            if (range.from > target.to) {
                return false;
            }
            if (range.to >= target.from) {
                return true;
            }
        }
        return false;
    }

    private static void selectAnnScalarFiles(Range shard, List<TPaimonGlobalIndexFile> files, Set<Integer> fieldIds,
                                             List<TPaimonGlobalIndexFile> selected) {
        Map<Integer, List<Range>> coverage = new HashMap<>();
        for (TPaimonGlobalIndexFile file : files) {
            if (file.getRow_range_from() > shard.to) {
                break;
            }
            if (file.getRow_range_to() < shard.from) {
                continue;
            }
            var range = new Range(file.getRow_range_from(), file.getRow_range_to());
            var ranges = coverage.computeIfAbsent(file.getField_id(), unused -> new ArrayList<>());
            // A physical range may have multiple BTree files. Distinct ranges must not overlap.
            if (ranges.isEmpty() || !ranges.get(ranges.size() - 1).equals(range)) {
                if (!ranges.isEmpty() && ranges.get(ranges.size() - 1).to >= range.from) {
                    throw new IllegalArgumentException("Paimon filtered ANN has overlapping BTree ranges");
                }
                ranges.add(range);
            }
            selected.add(file);
        }
        for (int fieldId : fieldIds) {
            if (!covers(mergeRanges(coverage.getOrDefault(fieldId, List.of())), List.of(shard))) {
                throw new IllegalArgumentException("Paimon filtered ANN BTree index does not cover its vector shard");
            }
        }
    }

    private static long indexDescriptorBytes(TPaimonGlobalIndexFile file) {
        return file.getMetadata().length + 128L + file.getPath().getBytes(StandardCharsets.UTF_8).length;
    }

    private static void requireDisjointAnnRanges(List<Range> ranges) {
        ranges.sort(Comparator.comparingLong(range -> range.from));
        long previousEnd = -1;
        for (Range range : ranges) {
            if (range.from <= previousEnd || range.to < range.from || range.to == Long.MAX_VALUE) {
                throw new IllegalArgumentException("Paimon ANN has overlapping or invalid row ID ranges");
            }
            previousEnd = range.to;
        }
    }

    private static void validateAnnFileMetadata(byte[] bytes, PaimonGlobalIndexRequest.VectorQuery vector) {
        var metadata = JsonParser.parseString(new String(bytes, StandardCharsets.UTF_8)).getAsJsonObject();
        if (metadata.entrySet().stream().anyMatch(e -> !e.getValue().isJsonPrimitive()
                    || !e.getValue().getAsJsonPrimitive().isString()
                    || e.getKey().startsWith("extension.build.tag.") || e.getKey().equals("extension.search_with_tag"))
                || !metadata.has("index.dimension") || !metadata.has("index.type")
                || !metadata.has("distance.metric") || !metadata.has("encoding.type")
                || !Integer.toString(vector.queryVector().size()).equals(metadata.get("index.dimension").getAsString())
                || !Set.of("bruteforce", "diskann").contains(metadata.get("index.type").getAsString())
                || !vector.luminaMetric().equals(metadata.get("distance.metric").getAsString())
                || !"rawf32".equals(metadata.get("encoding.type").getAsString())) {
            throw new IllegalArgumentException("Paimon ANN index metadata does not match the vector query");
        }
    }

    public record Metadata(PaimonGlobalIndexRequest request, List<RemoteMetaSplit> splits) implements SerializedMetaSpec {
        @Override
        public String getTable() {
            return request.getTablePath();
        }

        @Override
        public List<RemoteMetaSplit> getSplits() {
            return splits;
        }
    }

    public record Shard(int id, long from, long to, long bytes, PaimonGlobalIndexRequest request,
                        List<TPaimonGlobalIndexFile> files) implements RemoteMetaSplit {
        @Override
        public String getSerializeSplit() {
            throw new UnsupportedOperationException("Paimon Global Index shards use typed scan ranges");
        }

        @Override
        public long length() {
            return bytes;
        }

        @Override
        public String path() {
            if (request.isAnn() && files != null && !files.isEmpty()
                    && files.get(0).isSetPath() && !files.get(0).getPath().isEmpty()) {
                return files.get(0).getPath();
            }
            return request.getTablePath() + "/#global-index-range/" + from + "-" + to;
        }
    }

    static List<Range> mergeRanges(List<Range> ranges) {
        return mergeRanges(ranges, true);
    }

    static List<Range> mergeRanges(List<Range> ranges, boolean mergeAdjacent) {
        if (ranges.isEmpty()) {
            return Collections.emptyList();
        }
        List<Range> sorted = ranges.stream()
                .sorted(Comparator.comparingLong((Range range) -> range.from).thenComparingLong(range -> range.to))
                .collect(Collectors.toList());
        List<Range> merged = new ArrayList<>();
        long from = sorted.get(0).from;
        long to = sorted.get(0).to;
        for (int i = 1; i < sorted.size(); i++) {
            Range current = sorted.get(i);
            boolean adjacent = mergeAdjacent && to != Long.MAX_VALUE && current.from == to + 1;
            if (current.from <= to || adjacent) {
                to = Math.max(to, current.to);
            } else {
                merged.add(new Range(from, to));
                from = current.from;
                to = current.to;
            }
        }
        merged.add(new Range(from, to));
        return merged;
    }

    static List<Range> intersectRangesPreservingBoundaries(List<Range> left, List<Range> right) {
        List<Range> intersections = new ArrayList<>();
        int leftIndex = 0;
        int rightIndex = 0;
        while (leftIndex < left.size() && rightIndex < right.size()) {
            Range leftRange = left.get(leftIndex);
            Range rightRange = right.get(rightIndex);
            long from = Math.max(leftRange.from, rightRange.from);
            long to = Math.min(leftRange.to, rightRange.to);
            if (from <= to) {
                intersections.add(new Range(from, to));
            }
            if (leftRange.to <= rightRange.to) {
                leftIndex++;
            }
            if (rightRange.to <= leftRange.to) {
                rightIndex++;
            }
        }
        return intersections;
    }

    static boolean covers(List<Range> coverage, List<Range> required) {
        int coverageIndex = 0;
        for (Range target : required) {
            while (coverageIndex < coverage.size() && coverage.get(coverageIndex).to < target.from) {
                coverageIndex++;
            }
            if (coverageIndex >= coverage.size()) {
                return false;
            }
            Range candidate = coverage.get(coverageIndex);
            if (candidate.from > target.from || candidate.to < target.to) {
                return false;
            }
        }
        return true;
    }

    private static Set<Integer> loadStableScalarFields(FileStoreTable table, TableSchema current) {
        Map<Integer, DataType> encodings = new HashMap<>();
        current.fields().forEach(field -> encodings.put(field.id(), scalarEncoding(field.type())));
        Set<Integer> stable = new HashSet<>(encodings.keySet());
        for (long id = current.id() - 1; id >= 0 && !encodings.isEmpty(); id--) {
            TableSchema previous = table.schemaManager().schema(id);
            if (previous == null || previous.id() != id) {
                throw new IllegalStateException("Missing Paimon schema history at " + id);
            }
            var fields = previous.idToFieldMap();
            encodings.entrySet().removeIf(entry -> {
                var field = fields.get(entry.getKey());
                if (field == null) {
                    return true; // Stable IDs are never reused: the field did not exist yet.
                }
                if (!entry.getValue().equals(scalarEncoding(field.type()))) {
                    stable.remove(entry.getKey());
                    return true;
                }
                return false;
            });
        }
        return Set.copyOf(stable);
    }

    private static DataType scalarEncoding(DataType type) {
        if (type.getTypeRoot() == DataTypeRoot.CHAR || type.getTypeRoot() == DataTypeRoot.VARCHAR) {
            return DataTypes.STRING();
        }
        return type.copy(true);
    }

}
