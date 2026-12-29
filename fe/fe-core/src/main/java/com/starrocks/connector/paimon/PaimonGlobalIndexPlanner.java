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
import com.starrocks.connector.ColumnTypeConverter;
import com.starrocks.sql.optimizer.Utils;
import com.starrocks.sql.optimizer.operator.scalar.BinaryPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.ColumnRefOperator;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.operator.scalar.InPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.IsNullPredicateOperator;
import com.starrocks.sql.optimizer.operator.scalar.LargeInPredicateOperator;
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

    private record Candidate(ScalarOperator predicate, Map<Integer, DataField> fields, boolean partition) {
        ScalarOperator bind() {
            return bindColumnNames(predicate.clone(), fields);
        }
    }

    record PartitionBucket(BinaryRow partition, int bucket) {
        PartitionBucket {
            partition = partition.copy();
        }
    }

    // Local to plan(). No snapshot, manifest or visibility data escapes into the child query.
    record Selection(PaimonGlobalIndexRequest request, Snapshot snapshot, TableSchema snapshotSchema,
                     List<IndexManifestEntry> entries, Predicate partitionFilter) {
    }

    // Internal decisions, not user-facing global index modes.
    public enum ScanPolicy {
        COMPLETE, AUTO, ANN_ONLY
    }

    // A zero-coverage scan has no child job. Never create Metadata with zero expected shard results.
    public record ScanPlan(Metadata metadata, PaimonIndexCoverage coverage) {
    }

    public static ScanPlan plan(FileStoreTable table, long snapshotId, PaimonVectorSearchQuery vectorQuery,
                                ScalarOperator predicate, Map<Integer, String> columnNames, Runnable beforeCoverage,
                                ScanPolicy policy) {
        Selection selection = policy == ScanPolicy.ANN_ONLY
                ? discoverRequest(table, snapshotId, vectorQuery, predicate, columnNames, true)
                : discover(table, snapshotId, vectorQuery, predicate, columnNames);
        if (policy == ScanPolicy.ANN_ONLY && (selection == null || !selection.request().isAnn())) {
            throw new IllegalArgumentException("paimon_ann_indexed_only requires an executable ANN request " +
                    "with a Lumina index and exact prefilters");
        }
        if (selection == null) {
            return null;
        }
        var binding = new TableBinding(table.location().toString(), snapshotId, table.schema().id(),
                table.schema().timeMillis());
        selection.request().validateBinding(binding);
        // Only eligible requests need caller policy checks and a child timeout covering shard planning.
        beforeCoverage.run();
        return buildPlan(table, binding, selection, policy);
    }

    static Selection discover(FileStoreTable table, long snapshotId, PaimonVectorSearchQuery vectorQuery,
                              ScalarOperator predicate, Map<Integer, String> columnNames) {
        return discoverRequest(table, snapshotId, vectorQuery, predicate, columnNames, false);
    }

    private static Selection discoverRequest(FileStoreTable table, long snapshotId, PaimonVectorSearchQuery vectorQuery,
                                              ScalarOperator predicate, Map<Integer, String> columnNames, boolean annOnly) {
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
        List<Candidate> partitionCandidates = new ArrayList<>();
        if (predicate != null) {
            Set<String> partitionKeys = Set.copyOf(schema.partitionKeys());
            for (ScalarOperator conjunct : Utils.extractConjuncts(predicate)) {
                Candidate candidate = classify(partitionKeys, schemaFields, columnNames, conjunct);
                if (candidate == null) {
                    canTryAnn = false;
                    continue;
                }
                // Keep classifying even after a residual disqualifies ANN. BTree can prune a subset of AND.
                canTryAnn = canTryAnn && exactAnnShape(candidate);
                if (candidate.partition()) {
                    partitionCandidates.add(candidate);
                } else {
                    ScalarOperator bound = candidate.bind();
                    if (validIndexPredicate(schema, bound, candidate.fields())) {
                        scalarCandidates.add(new Candidate(bound, candidate.fields(), false));
                    } else {
                        canTryAnn = false;
                    }
                }
            }
        }
        if (!canTryAnn && scalarCandidates.isEmpty()) {
            return null;
        }

        Snapshot snapshot = table.snapshotManager().snapshot(snapshotId);
        TableSchema snapshotSchema = null;
        Predicate partitionFilter = null;
        if (!partitionCandidates.isEmpty()) {
            snapshotSchema = snapshot.schemaId() == schema.id() ? schema : table.schemaManager().schema(snapshot.schemaId());
            var partitionType = schema.logicalPartitionType();
            if (snapshotSchema == null) {
                throw new IllegalStateException("Missing Paimon snapshot schema " + snapshot.schemaId());
            }
            if (!partitionType.equals(snapshotSchema.logicalPartitionType())) {
                canTryAnn = false;
            } else {
                var converter = new PaimonPredicateConverter(partitionType);
                List<Predicate> filters = new ArrayList<>();
                for (Candidate candidate : partitionCandidates) {
                    ScalarOperator bound = candidate.bind();
                    Predicate filter = converter.convert(bound);
                    if (filter == null) {
                        canTryAnn = false;
                    } else {
                        filters.add(filter);
                        // Conversion may be conservative. ANN needs exact filters before local Top-K.
                        canTryAnn = canTryAnn && exactAnnPartitionPredicate(bound, candidate.fields());
                    }
                }
                if (!filters.isEmpty()) {
                    partitionFilter = PredicateBuilder.and(filters);
                }
            }
            if (!canTryAnn && scalarCandidates.isEmpty()) {
                return null;
            }
        }

        boolean hasLumina = false;
        boolean scannedAllIndexTypes = !scalarCandidates.isEmpty();
        List<IndexManifestEntry> entries;
        Set<Integer> btreeFields = new HashSet<>();
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "PaimonGlobalIndex.DiscoverIndexes")) {
            // A new partition may have no index files at all. In indexed-only mode establish provider
            // availability on the same snapshot, then restrict actual coverage to the selected partitions.
            entries = scanIndexes(table.store().newIndexFileHandler(), snapshot, annOnly ? null : partitionFilter,
                    scannedAllIndexTypes);
            Set<Integer> unsupported = new HashSet<>();
            int inspected = 0;
            for (IndexManifestEntry entry : entries) {
                PaimonIndexCoverage.checkProgress(++inspected);
                GlobalIndexMeta index = entry.indexFile().globalIndexMeta();
                if (index == null) {
                    continue;
                }
                String type = entry.indexFile().indexType();
                if (canTryAnn && "lumina".equals(type) && index.indexFieldId() == vectorField.id()) {
                    hasLumina = true;
                }
                if ("btree".equals(type)) {
                    btreeFields.add(index.indexFieldId());
                } else {
                    unsupported.add(index.indexFieldId());
                }
            }
            btreeFields.removeAll(unsupported);
        }

        List<Candidate> supported = scalarCandidates.stream()
                .filter(candidate -> coveredBy(candidate, btreeFields)).toList();
        boolean useAnn = canTryAnn && hasLumina && supported.size() == scalarCandidates.size();
        if (!useAnn && supported.isEmpty()) {
            return null;
        }
        var builder = PaimonGlobalIndexRequest.builder();
        if (useAnn) {
            builder.withVector(vectorField.id(), vectorField.name(), vectorQuery.metricType(),
                    vectorQuery.queryVector(), vectorQuery.k());
        }
        if (!supported.isEmpty()) {
            addScalarPredicate(builder, supported);
        }
        var request = builder.build();
        if (annOnly && partitionFilter != null) {
            Predicate filter = partitionFilter;
            entries = entries.stream().filter(entry -> filter.test(entry.partition())).toList();
        }
        return new Selection(request, snapshot, snapshotSchema, entries, partitionFilter);
    }

    private static List<IndexManifestEntry> scanIndexes(IndexFileHandler handler, Snapshot snapshot,
                                                        Predicate partitionFilter, boolean allIndexTypes) {
        if (!allIndexTypes && partitionFilter == null) {
            return handler.scan(snapshot, "lumina");
        }
        // Keep non-BTree providers in scope so a field with mixed providers remains ineligible.
        return handler.scan(snapshot, entry -> entry.indexFile().globalIndexMeta() != null
                && (allIndexTypes || "lumina".equals(entry.indexFile().indexType()))
                && (partitionFilter == null || partitionFilter.test(entry.partition())));
    }

    // Classify a complete conjunct, never just the supported side of a mixed OR. Resolve aliases
    // by scan column ID and defer cloning large partition expressions until the snapshot schema is known.
    private static Candidate classify(Set<String> partitionKeys, Map<String, DataField> schemaFields,
                                      Map<Integer, String> columnNames, ScalarOperator conjunct) {
        List<ColumnRefOperator> columns = conjunct.getColumnRefs();
        if (columns.isEmpty() || conjunct instanceof LargeInPredicateOperator) {
            return null;
        }
        Map<Integer, DataField> fields = new HashMap<>();
        boolean partition = false;
        for (ColumnRefOperator column : columns) {
            String name = columnNames.get(column.getId());
            DataField field = name == null ? null : schemaFields.get(name);
            if (field == null) {
                return null;
            }
            boolean isPartition = partitionKeys.contains(field.name());
            if (fields.isEmpty()) {
                partition = isPartition;
            }
            if (partition != isPartition
                    || (partition ? !supportedPartitionKey(field.type()) : !supportedKey(field.type()))) {
                return null;
            }
            fields.put(column.getId(), field);
        }
        return new Candidate(conjunct, fields, partition);
    }

    private static boolean exactAnnShape(Candidate candidate) {
        ScalarOperator conjunct = candidate.predicate();
        return (conjunct instanceof BinaryPredicateOperator || conjunct instanceof IsNullPredicateOperator
                || conjunct instanceof InPredicateOperator in && !in.isNotIn())
                && conjunct.getChild(0) instanceof ColumnRefOperator column
                && supportedAnnFilterKey(candidate.fields().get(column.getId()).type())
                && conjunct.getChildren().stream().skip(1)
                        .allMatch(child -> child instanceof ConstantOperator literal && !literal.isNull());
    }

    // exactAnnShape already requires a direct column and non-null constants. Partition filters
    // stay in the FE, so check their types without imposing the BE scalar request size limit.
    private static boolean exactAnnPartitionPredicate(ScalarOperator bound, Map<Integer, DataField> fields) {
        var column = (ColumnRefOperator) bound.getChild(0);
        DataField field = fields.get(column.getId());
        var type = ColumnTypeConverter.fromPaimonType(field.type()).getPrimitiveType();
        if (!field.name().equals(column.getName())
                || bound.getChildren().stream().anyMatch(child -> child.getType().getPrimitiveType() != type)) {
            return false;
        }
        if (bound instanceof BinaryPredicateOperator binary) {
            return switch (binary.getBinaryType()) {
                case EQ, NE, LT, LE, GT, GE -> true;
                default -> false;
            };
        }
        return bound instanceof IsNullPredicateOperator || bound instanceof InPredicateOperator && bound.getChildren().size() > 1;
    }

    private static boolean validIndexPredicate(TableSchema schema, ScalarOperator bound, Map<Integer, DataField> fields) {
        try {
            PaimonGlobalIndexRequest.validateScalarConjunct(schema, bound, fields);
            return true;
        } catch (IllegalArgumentException ignored) {
            // Unsupported expressions remain normal data-scan predicates.
            return false;
        }
    }

    private static boolean coveredBy(Candidate candidate, Set<Integer> indexedFields) {
        return candidate.fields().values().stream().allMatch(field -> indexedFields.contains(field.id()));
    }

    private static void addScalarPredicate(PaimonGlobalIndexRequest.Builder builder, List<Candidate> candidates) {
        Map<Integer, DataField> bindings = new HashMap<>();
        candidates.forEach(candidate -> bindings.putAll(candidate.fields()));
        builder.withScalarPredicate(Utils.compoundAnd(candidates.stream().map(Candidate::predicate).toList()), bindings);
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

    private static boolean supportedPartitionKey(DataType type) {
        // Only use partition types whose literal representation matches Paimon's BinaryRow.
        return supportedAnnFilterKey(type) || type.getTypeRoot() == DataTypeRoot.DATE;
    }

    private static boolean supportedAnnFilterKey(DataType type) {
        return supportedKey(type) && type.getTypeRoot() != DataTypeRoot.CHAR;
    }

    static ScanPlan buildPlan(FileStoreTable table, TableBinding binding, Selection selection, ScanPolicy policy) {
        var request = selection.request();
        if (request.isAnn()) {
            return annMetadata(table, binding, selection, policy);
        }
        request.validatePredicate(table.schema());
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "PaimonGlobalIndex.ValidateCoverage")) {
            Snapshot snapshot = selection.snapshot();
            TableSchema schema = selection.snapshotSchema() != null
                    ? selection.snapshotSchema() : table.schemaManager().schema(snapshot.schemaId());
            Set<Integer> fields = request.getRequiredFieldIds();
            if (!eligible(schema) || !eligible(table.schema()) || !schema.idToFieldMap().keySet().containsAll(fields)
                    || !loadStableScalarFields(table, table.schema()).containsAll(fields)
                    || fields.stream().anyMatch(id -> !supportedKey(schema.idToFieldMap().get(id).type()))) {
                throw new IllegalArgumentException("Paimon Global Index has incompatible key schema");
            }
            Predicate partitionFilter = selection.partitionFilter();
            if (partitionFilter != null && !schema.logicalPartitionType().equals(table.schema().logicalPartitionType())) {
                throw new IllegalArgumentException("Paimon partition schema changed after index discovery");
            }
            Map<Integer, Map<BinaryRow, List<Range>>> indexes = new HashMap<>();
            List<TPaimonGlobalIndexFile> files = new ArrayList<>();
            Map<BinaryRow, List<TPaimonGlobalIndexFile>> partitionFiles = new HashMap<>();
            long fileMetadataBytes = 0;
            var handler = table.store().newIndexFileHandler();
            for (IndexManifestEntry entry : selection.entries()) {
                GlobalIndexMeta index = entry.indexFile().globalIndexMeta();
                if (index == null || !fields.contains(index.indexFieldId())) {
                    continue;
                }
                if (!"btree".equals(entry.indexFile().indexType())) {
                    throw new IllegalArgumentException("Paimon Global Index has mixed providers");
                }
                indexes.computeIfAbsent(index.indexFieldId(), unused -> new HashMap<>())
                        .computeIfAbsent(entry.partition(), unused -> new ArrayList<>()).add(index.rowRange());
                byte[] metadata = index.indexMeta();
                if (entry.kind() != FileKind.ADD || files.size() >= MAX_FILES || metadata == null || metadata.length < 9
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
                partitionFiles.computeIfAbsent(entry.partition(), unused -> new ArrayList<>()).add(file);
            }
            if (!indexes.keySet().containsAll(fields)) {
                throw new IllegalArgumentException("Paimon Global Index has no BTree index for a required field");
            }
            // A wide file in one partition cannot prove coverage of another partition. Keep
            // the physical file boundaries for scheduling, regardless of gaps between data files.
            Map<BinaryRow, List<Range>> dataCoverage = scalarDataCoverage(table, snapshot, partitionFilter, policy);
            boolean complete = !dataCoverage.isEmpty();
            List<Range> shards = null;
            for (int field : fields) {
                var byPartition = indexes.get(field);
                if (dataCoverage.isEmpty() || dataCoverage.entrySet().stream().anyMatch(entry ->
                        !covers(mergeRanges(byPartition.getOrDefault(entry.getKey(), List.of())), entry.getValue()))) {
                    if (policy == ScanPolicy.COMPLETE) {
                        throw new IllegalArgumentException("Paimon Global Index does not completely cover the snapshot");
                    }
                    complete = false;
                    break;
                }
                List<Range> physical = mergeRanges(byPartition.values().stream().flatMap(List::stream).toList(), false);
                shards = shards == null ? physical : intersectRangesPreservingBoundaries(shards, physical);
            }
            PaimonIndexCoverage coverage = null;
            Map<Range, BinaryRow> owners = new HashMap<>();
            if (!complete) {
                shards = new ArrayList<>();
                List<Range> visible = new ArrayList<>();
                for (var entry : dataCoverage.entrySet()) {
                    List<Range> common = entry.getValue();
                    visible.addAll(common);
                    for (int field : fields) {
                        List<Range> physical = indexes.get(field).getOrDefault(entry.getKey(), List.of());
                        common = intersectRangesPreservingBoundaries(common, mergeRanges(physical, false));
                    }
                    for (Range range : common) {
                        owners.put(range, entry.getKey());
                    }
                    shards.addAll(common);
                    PaimonIndexCoverage.checkRangeBudget((long) visible.size() + shards.size());
                }
                shards.sort(Comparator.comparingLong(range -> range.from));
                coverage = PaimonIndexCoverage.of(binding.snapshotId(), false, false, visible, shards);
                if (shards.isEmpty() || coverage.useOrdinaryScan()) {
                    return new ScanPlan(null, coverage);
                }
            }
            if (shards == null || shards.isEmpty() || shards.size() > MAX_SHARDS) {
                throw new IllegalArgumentException("Unsupported Paimon Global Index shard count");
            }
            long payloadBytes = request.estimatedPlanningBytes(binding);
            long payloadBudget = PaimonGlobalIndexRequest.resultBudget() / 4;
            List<Shard> shardsForScan = new ArrayList<>();
            for (int id = 0; id < shards.size(); id++) {
                PaimonIndexCoverage.checkProgress(id);
                Range range = shards.get(id);
                if (range.from < 0 || range.to == Long.MAX_VALUE) {
                    throw new IllegalArgumentException("Invalid Paimon Global Index row ID range");
                }
                List<TPaimonGlobalIndexFile> selected = new ArrayList<>();
                long bytes = 0;
                long taskBytes = 128;
                var candidates = complete ? files : partitionFiles.get(owners.get(range));
                for (TPaimonGlobalIndexFile file : candidates) {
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
                shardsForScan.add(new Shard(id, range.from, range.to, bytes, selected));
            }
            return new ScanPlan(new Metadata(binding, request, shardsForScan), coverage);
        }
    }

    private static SnapshotReader snapshotReader(FileStoreTable table, Snapshot snapshot, Predicate partitionFilter) {
        SnapshotReader reader = table.newSnapshotReader().withSnapshot(snapshot).withMode(ScanMode.ALL);
        return partitionFilter == null ? reader : reader.withPartitionFilter(partitionFilter);
    }

    private static Map<BinaryRow, List<Range>> scalarDataCoverage(
            FileStoreTable table, Snapshot snapshot, Predicate partitionFilter, ScanPolicy policy) {
        Map<BinaryRow, List<Range>> ranges = new HashMap<>();
        int count = 0;
        for (Split split : snapshotReader(table, snapshot, partitionFilter).read().splits()) {
            if (!(split instanceof DataSplit data)) {
                throw new IllegalArgumentException("Unsupported Paimon data split");
            }
            if (partitionFilter != null && !partitionFilter.test(data.partition())) {
                continue;
            }
            for (DataFileMeta file : data.dataFiles()) {
                PaimonIndexCoverage.checkProgress(++count);
                if (policy != ScanPolicy.COMPLETE && (count & 1023) == 0) {
                    PaimonIndexCoverage.checkRangeBudget(count);
                }
                Long first = file.firstRowId();
                if (first == null || first < 0 || file.rowCount() <= 0) {
                    throw new IllegalArgumentException("Paimon data file has no stable row ID");
                }
                ranges.computeIfAbsent(data.partition(), unused -> new ArrayList<>())
                        .add(new Range(first, Math.addExact(first, file.rowCount() - 1)));
            }
        }
        ranges.replaceAll((partition, visible) -> mergeRanges(visible));
        return ranges;
    }

    private record AnnIndexFile(PartitionBucket partition, Range range, TPaimonGlobalIndexFile file) {
    }

    private static ScanPlan annMetadata(FileStoreTable table, TableBinding binding, Selection selection,
                                        ScanPolicy policy) {
        try (Timer ignored = Tracers.watchScope(EXTERNAL, "PaimonGlobalIndex.AnnCoverage")) {
            var request = selection.request();
            TableSchema snapshotSchema = selection.snapshotSchema() != null
                    ? selection.snapshotSchema() : table.schemaManager().schema(selection.snapshot().schemaId());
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
            return annShards(table, binding, selection, snapshotSchema, policy);
        }
    }

    private static Map<PartitionBucket, List<Range>> visibleAnnRanges(
            FileStoreTable table, PaimonGlobalIndexRequest request, Snapshot snapshot, TableSchema snapshotSchema,
            Predicate partitionFilter, ScanPolicy policy) {
        Map<PartitionBucket, List<Range>> visible = new HashMap<>();
        List<Range> visibleRanges = new ArrayList<>();
        var snapshotFields = snapshotSchema.idToFieldMap();
        if (!snapshotFields.keySet().containsAll(request.getScalarFieldIds())) {
            throw new IllegalArgumentException("Paimon filtered ANN has incompatible scalar schema");
        }
        var scalarNames = request.getScalarFieldIds().stream().map(id -> snapshotFields.get(id).name()).toList();
        Set<Long> checkedSchemas = new HashSet<>();
        for (Split split : snapshotReader(table, snapshot, partitionFilter).read().splits()) {
            if (!(split instanceof DataSplit data)) {
                throw new IllegalArgumentException("Paimon ANN cannot prove row visibility for the data split");
            }
            if (partitionFilter != null && !partitionFilter.test(data.partition())) {
                continue;
            }
            if (data.isStreaming()
                    || data.deletionFiles().stream().flatMap(List::stream).anyMatch(file -> file != null)) {
                throw new IllegalArgumentException("Paimon ANN cannot prove row visibility for the data split");
            }
            var partition = new PartitionBucket(data.partition(), data.bucket());
            for (DataFileMeta file : data.dataFiles()) {
                PaimonIndexCoverage.checkProgress(visibleRanges.size());
                if (policy != ScanPolicy.COMPLETE && (visibleRanges.size() & 1023) == 0) {
                    PaimonIndexCoverage.checkRangeBudget(visibleRanges.size());
                }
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

    static long partitionPlanningBytes(Map<PartitionBucket, List<Range>> visible) {
        long bytes = 0;
        int count = 0;
        for (var entry : visible.entrySet()) {
            List<Range> ranges = entry.getValue();
            if (ranges.isEmpty() || ranges.size() > MAX_SHARDS - count) {
                throw new IllegalArgumentException("Invalid Paimon ANN partition range count");
            }
            count += ranges.size();
            bytes += 128L + entry.getKey().partition().getSizeInBytes() + 32L * ranges.size();
        }
        return bytes;
    }

    private static ScanPlan annShards(FileStoreTable table, TableBinding binding, Selection selection,
                                      TableSchema snapshotSchema, ScanPolicy policy) {
        var request = selection.request();
        var vector = request.getVector();
        var handler = table.store().newIndexFileHandler();
        var visible = visibleAnnRanges(table, request, selection.snapshot(), snapshotSchema,
                selection.partitionFilter(), policy);
        long partitionBytes = 0;
        List<Range> partitionRanges = null;
        if (visible.isEmpty() && policy != ScanPolicy.COMPLETE) {
            return new ScanPlan(null, PaimonIndexCoverage.of(binding.snapshotId(), true,
                    policy == ScanPolicy.ANN_ONLY, List.of(), List.of()));
        }
        if (selection.partitionFilter() != null) {
            if (visible.isEmpty()) {
                return null;
            }
            // Adjacent files in one bucket can be covered by a single ANN shard.
            visible.replaceAll((partition, ranges) -> mergeRanges(ranges));
            partitionBytes = partitionPlanningBytes(visible);
            partitionRanges = mergeRanges(visible.values().stream().flatMap(List::stream).toList());
        }
        Map<PartitionBucket, List<Range>> rangesByPartition = new HashMap<>();
        List<AnnIndexFile> files = new ArrayList<>();
        List<Range> shardRanges = new ArrayList<>();
        List<IndexManifestEntry> btreeEntries = request.hasScalarPredicate() ? new ArrayList<>() : List.of();
        Set<String> paths = new HashSet<>();
        long vectorDescriptorBytes = 0;
        long transportBudget = PaimonGlobalIndexRequest.resultBudget() / 4;
        for (IndexManifestEntry entry : selection.entries()) {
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
            var partition = new PartitionBucket(entry.partition(), entry.bucket());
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
        if (files.isEmpty() && policy == ScanPolicy.COMPLETE) {
            throw new IllegalArgumentException("Paimon ANN snapshot has no Lumina index for " + vector.fieldName());
        }
        requireDisjointAnnRanges(shardRanges);
        // A missing segment is a gap. A segment with invisible or foreign rows is not:
        // local Top-K might already have discarded valid candidates.
        if (policy != ScanPolicy.COMPLETE) {
            for (var entry : rangesByPartition.entrySet()) {
                if (!covers(mergeRanges(visible.getOrDefault(entry.getKey(), List.of())),
                        mergeRanges(entry.getValue()))) {
                    throw new IllegalArgumentException("Paimon ANN segment is not fully visible in its partition");
                }
            }
        } else if (visible.isEmpty() || !visible.keySet().equals(rangesByPartition.keySet())
                || visible.entrySet().stream().anyMatch(entry ->
                        !mergeRanges(entry.getValue()).equals(mergeRanges(rangesByPartition.get(entry.getKey()))))) {
            // Every segment must be wholly visible. Filtering row IDs after local Top-K would lose
            // valid candidates if obsolete rows had already filled that segment's result.
            throw new IllegalArgumentException("Paimon ANN index ranges do not exactly cover the snapshot");
        }
        Map<PartitionBucket, List<TPaimonGlobalIndexFile>> scalarFiles = request.hasScalarPredicate()
                ? annScalarFiles(handler, btreeEntries, request.getScalarFieldIds(), paths,
                        rangesByPartition.keySet())
                : Map.of();
        files.sort(Comparator.comparingLong(file -> file.range().from));
        long totalTaskBytes = request.estimatedPlanningBytes(binding) + partitionBytes;
        long totalResultBytes = 0;
        List<Shard> shardsForScan = new ArrayList<>(files.size());
        int planned = 0;
        for (AnnIndexFile vectorFile : files) {
            PaimonIndexCoverage.checkProgress(++planned);
            Range range = vectorFile.range();
            List<TPaimonGlobalIndexFile> selected = new ArrayList<>();
            selected.add(vectorFile.file());
            if (request.hasScalarPredicate()) {
                if (!selectAnnScalarFiles(range, scalarFiles.getOrDefault(vectorFile.partition(), List.of()),
                        request.getScalarFieldIds(), selected)) {
                    if (policy == ScanPolicy.COMPLETE) {
                        throw new IllegalArgumentException("Paimon filtered ANN BTree index does not cover its vector shard");
                    }
                    // Only an entire vector segment can participate in local Top-K.
                    continue;
                }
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
            shardsForScan.add(new Shard(shardsForScan.size(), range.from, range.to, bytes, selected));
        }
        PaimonIndexCoverage coverage = null;
        if (policy != ScanPolicy.COMPLETE) {
            var data = visible.values().stream().flatMap(List::stream).toList();
            var indexed = shardsForScan.stream().map(shard -> new Range(shard.from(), shard.to())).toList();
            coverage = PaimonIndexCoverage.of(binding.snapshotId(), true, policy == ScanPolicy.ANN_ONLY, data, indexed);
            if (shardsForScan.isEmpty() || coverage.useOrdinaryScan()) {
                return new ScanPlan(null, coverage);
            }
        }
        return new ScanPlan(new Metadata(binding, request, shardsForScan), coverage);
    }

    private static Map<PartitionBucket, List<TPaimonGlobalIndexFile>> annScalarFiles(
            IndexFileHandler handler, List<IndexManifestEntry> entries, Set<Integer> fieldIds,
            Set<String> paths, Set<PartitionBucket> partitions) {
        Map<PartitionBucket, List<TPaimonGlobalIndexFile>> files = new HashMap<>();
        long metadataBytes = 0;
        for (IndexManifestEntry entry : entries) {
            GlobalIndexMeta index = entry.indexFile().globalIndexMeta();
            var partition = new PartitionBucket(entry.partition(), entry.bucket());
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

    private static boolean selectAnnScalarFiles(Range shard, List<TPaimonGlobalIndexFile> files, Set<Integer> fieldIds,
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
                return false;
            }
        }
        return true;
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

    public record TableBinding(String tablePath, long snapshotId, long schemaId, long schemaTimeMillis) {
        public TableBinding {
            if (tablePath == null || tablePath.isBlank() || snapshotId < 0 || schemaId < 0 || schemaTimeMillis < 0) {
                throw new IllegalArgumentException("Invalid Paimon Global Index table binding");
            }
        }

        public void validate(PaimonTable origin) {
            // A concurrent commit may advance the latest snapshot. Always execute the pinned one.
            if (!(origin.getNativeTable() instanceof FileStoreTable table)
                    || !tablePath.equals(table.location().toString())
                    || !"main".equals(CoreOptions.branch(table.options()))
                    || schemaId != table.schema().id() || schemaTimeMillis != table.schema().timeMillis()) {
                throw new IllegalArgumentException("Paimon Global Index table, branch or schema changed");
            }
        }
    }

    public record Metadata(TableBinding binding, PaimonGlobalIndexRequest request, List<Shard> shards) {
        public Metadata {
            Objects.requireNonNull(binding, "binding");
            Objects.requireNonNull(request, "request");
            shards = List.copyOf(shards);
            if (shards.isEmpty() || shards.size() > MAX_SHARDS) {
                throw new IllegalArgumentException("Invalid Paimon Global Index shard count");
            }
            for (int i = 0; i < shards.size(); i++) {
                if (shards.get(i).id() != i) {
                    throw new IllegalArgumentException("Unexpected Paimon Global Index shard ID");
                }
            }
        }
    }

    public record Shard(int id, long from, long to, long bytes, List<TPaimonGlobalIndexFile> files) {
        public Shard {
            if (from < 0 || to < from || to == Long.MAX_VALUE) {
                throw new IllegalArgumentException("Invalid Paimon Global Index row ID range");
            }
            files = files.stream().map(TPaimonGlobalIndexFile::deepCopy).toList();
        }

        // The scheduler owns its mutable Thrift descriptors, never the planned instances.
        @Override
        public List<TPaimonGlobalIndexFile> files() {
            return files.stream().map(TPaimonGlobalIndexFile::deepCopy).toList();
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
