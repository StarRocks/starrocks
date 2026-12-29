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
package com.starrocks.connector.hive;

import com.starrocks.catalog.Column;
import com.starrocks.catalog.HiveTable;
import com.starrocks.common.Config;
import com.starrocks.connector.PartitionCastPredicatePruner;
import com.starrocks.connector.PartitionUtil;
import com.starrocks.connector.statistics.ConnectorMetadataSummary;
import com.starrocks.connector.statistics.IdentityPartitionSummary;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.type.Type;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * The partitions of a Hive table with the row counts the metastore records in their parameters.
 * <p>
 * The metastore has no table version: {@link #version()} is the number of the refresh interval the summary was built
 * in. A refresh starts from the previous summary to spare the metastore: it lists the partition names, and reads the
 * partitions it does not know and the {@link #MAX_YOUNG_PARTITIONS} latest of those created within a day, which may
 * still be loaded into. An older partition written again is noticed when every partition is read again, once a day.
 * <p>
 * A partition without a row count leaves the table uncountable ({@link #identityPartitions()} is null): the read stops
 * at the first batch that has one, and is taken up again after {@link #RETRY_UNCOUNTABLE_MS}.
 * <p>
 * Of a table with more than {@code connector_metadata_summary_max_partitions_per_table} partitions those with the
 * greatest values are read, for a table partitioned by time the latest; the others are folded by their names into ranges
 * ({@link IdentityPartitionSummary}), with the rows of a sample of them, one batch read over their whole range: each is
 * taken for the average of the sampled ones around it. To spare the metastore such a table is read again after
 * {@link #REREAD_LARGE_MS} only.
 */
final class HivePartitionSummary implements ConnectorMetadataSummary {
    private static final Logger LOG = LogManager.getLogger(HivePartitionSummary.class);
    static final int BATCH_SIZE = 1000;
    static final int MAX_YOUNG_PARTITIONS = 1000;
    // how many neighbouring sampled partitions are averaged: one alone may be an outlier
    static final int SAMPLES_AVERAGED = 50;
    private static final long YOUNG_MS = TimeUnit.DAYS.toMillis(1);
    private static final long FULL_READ_MS = TimeUnit.DAYS.toMillis(1);
    private static final long RETRY_UNCOUNTABLE_MS = TimeUnit.HOURS.toMillis(1);
    private static final long REREAD_LARGE_MS = TimeUnit.HOURS.toMillis(1);
    // the estimated heap of a kept partition besides the characters of its name
    private static final long BYTES_PER_PARTITION = 160;

    private record PartitionRows(long rows, long createTimeMillis) {
    }

    private final long version;
    private final IdentityPartitionSummary counts;
    // by partition name, those with a row count: all of the table's, or those read before one without
    private final Map<String, PartitionRows> partitions;
    private final long fullReadMillis;
    private final long lastReadMillis;
    // kept: the store asks for it under its lock, for every summary
    private final long estimatedBytes;

    private HivePartitionSummary(long version, IdentityPartitionSummary counts, Map<String, PartitionRows> partitions,
                                 long fullReadMillis, long lastReadMillis) {
        this.version = version;
        this.counts = counts;
        this.partitions = partitions;
        this.fullReadMillis = fullReadMillis;
        this.lastReadMillis = lastReadMillis;
        this.estimatedBytes = partitions.keySet().stream().mapToLong(name -> BYTES_PER_PARTITION + name.length()).sum()
                + (counts == null ? 0 : counts.estimatedBytes());
    }

    @Override
    public long version() {
        return version;
    }

    @Override
    public long partitionCount() {
        return partitions.size();
    }

    @Override
    public long estimatedBytes() {
        return estimatedBytes;
    }

    @Override
    public IdentityPartitionSummary identityPartitions() {
        return counts;
    }

    static HivePartitionSummary build(HiveMetastoreOperations hmsOps, HiveTable table, long version,
                                      ConnectorMetadataSummary kept, long nowMillis) {
        HivePartitionSummary previous = kept instanceof HivePartitionSummary summary ? summary : null;
        if (previous != null && previous.counts == null && nowMillis - previous.lastReadMillis < RETRY_UNCOUNTABLE_MS) {
            return new HivePartitionSummary(version, null, previous.partitions, previous.fullReadMillis,
                    previous.lastReadMillis);
        }
        long maxPartitions = Math.max(1, Config.connector_metadata_summary_max_partitions_per_table);
        // unless the limit was raised since
        if (previous != null && previous.counts != null && previous.counts.unreadPartitions() > 0
                && previous.partitions.size() >= maxPartitions
                && nowMillis - previous.lastReadMillis < REREAD_LARGE_MS) {
            return new HivePartitionSummary(version, previous.counts, previous.partitions, previous.fullReadMillis,
                    previous.lastReadMillis);
        }
        List<String> names = hmsOps.listPartitionNamesUncached(table);
        List<String> unread = List.of();
        if (names.size() > maxPartitions) {
            List<String> sorted = names.stream().sorted(greatestFirst(table)).toList();
            names = sorted.subList(0, (int) maxPartitions);
            unread = sorted.subList((int) maxPartitions, sorted.size());
        }
        boolean fullRead = previous == null || nowMillis - previous.fullReadMillis >= FULL_READ_MS;
        Map<String, PartitionRows> partitions = new HashMap<>();
        List<String> toRead = new ArrayList<>();
        List<String> young = new ArrayList<>();
        for (String name : names) {
            PartitionRows known = fullRead ? null : previous.partitions.get(name);
            if (known == null) {
                toRead.add(name);
                continue;
            }
            partitions.put(name, known);
            if (nowMillis - known.createTimeMillis() < YOUNG_MS) {
                young.add(name);
            }
        }
        young.sort(Comparator.comparingLong((String name) -> partitions.get(name).createTimeMillis()).reversed());
        toRead.addAll(young.subList(0, Math.min(young.size(), MAX_YOUNG_PARTITIONS)));

        boolean countable = true;
        for (int start = 0; start < toRead.size() && countable; start += BATCH_SIZE) {
            if (Thread.currentThread().isInterrupted()) {
                throw new IllegalStateException("cancelled");
            }
            List<String> batch = toRead.subList(start, Math.min(start + BATCH_SIZE, toRead.size()));
            Map<String, Partition> read = hmsOps.getPartitionsUncached(table, batch);
            for (String name : batch) {
                Partition partition = read.get(name);
                long rows = recordedRows(partition);
                if (rows < 0) {
                    partitions.remove(name);
                    countable = false;
                } else {
                    partitions.put(name, new PartitionRows(rows,
                            TimeUnit.SECONDS.toMillis(partition.getCreateTime())));
                }
            }
        }
        IdentityPartitionSummary counts = countable
                ? count(table, version, partitions, unread, sampleRows(hmsOps, table, unread)) : null;
        return new HivePartitionSummary(version, counts,
                Map.copyOf(partitions), fullRead ? nowMillis : previous.fullReadMillis, nowMillis);
    }

    // The partition names by their values, the greatest first: as text, but for the integers of the first column.
    private static Comparator<String> greatestFirst(HiveTable table) {
        Comparator<String> ascending = Comparator.naturalOrder();
        if (table.getPartitionColumns().get(0).getType().isFixedPointType()) {
            ascending = Comparator.comparing(HivePartitionSummary::firstInteger,
                    Comparator.nullsFirst(Comparator.<BigInteger>naturalOrder())).thenComparing(ascending);
        }
        return ascending.reversed();
    }

    // The value in "p=-12/q=a"; null for the default partition.
    private static BigInteger firstInteger(String name) {
        int end = name.indexOf('/');
        try {
            return new BigInteger(name.substring(name.indexOf('=') + 1, end < 0 ? name.length() : end));
        } catch (NumberFormatException e) {
            return null;
        }
    }

    // The row count the partition's parameters record; -1 without one. The metastore also keeps 0 for a partition
    // whose files were written past it: taken only when it records no bytes either.
    private static long recordedRows(Partition partition) {
        if (partition == null || partition.getParameters() == null) {
            return -1;
        }
        HiveCommonStats stats = HiveMetastoreApiConverter.toHiveCommonStats(partition.getParameters());
        return stats.getRowNums() == 0 && stats.getTotalFileBytes() != 0 ? -1 : stats.getRowNums();
    }

    private static IdentityPartitionSummary count(HiveTable table, long version, Map<String, PartitionRows> partitions,
                                                  List<String> unread, Map<String, Long> sampled) {
        IdentityPartitionSummary.Builder builder = new IdentityPartitionSummary.Builder(version,
                table.getPartitionColumnNames(), () -> Thread.interrupted());
        partitions.forEach((name, partition) -> {
            // the metastore's file count is not needed to count rows
            builder.add(values(table, name), partition.rows(), 0);
        });
        double averageRows = partitions.values().stream().mapToLong(PartitionRows::rows).average().orElse(0);
        // the partitions in order, by stretches of SAMPLES_AVERAGED sampled ones; without any, as those read
        int stretch = Math.max(1, (int) Math.ceil((double) unread.size() * SAMPLES_AVERAGED / BATCH_SIZE));
        for (int start = 0; start < unread.size(); start += stretch) {
            List<String> names = unread.subList(start, Math.min(start + stretch, unread.size()));
            averageRows = names.stream().map(sampled::get).filter(Objects::nonNull).mapToLong(Long::longValue).average()
                    .orElse(averageRows);
            for (String name : names) {
                Long rows = sampled.get(name);
                builder.addUnread(values(table, name)[0], rows == null ? averageRows : rows);
            }
        }
        return builder.build();
    }

    // The row counts of at most BATCH_SIZE of the partitions, one at random of each of as many equal stretches of the
    // list; without those the metastore has no row count of. None when the read fails, as it does for a partition dropped
    // since the names were listed: the partitions kept are counted all the same.
    private static Map<String, Long> sampleRows(HiveMetastoreOperations hmsOps, HiveTable table, List<String> names) {
        if (names.isEmpty()) {
            return Map.of();
        }
        // the same ones for the same list
        Random random = new Random(names.size());
        int samples = Math.min(BATCH_SIZE, names.size());
        List<String> sample = new ArrayList<>(samples);
        for (int i = 0; i < samples; i++) {
            int start = (int) ((long) i * names.size() / samples);
            int end = (int) ((long) (i + 1) * names.size() / samples);
            sample.add(names.get(start + random.nextInt(end - start)));
        }
        Map<String, Long> rows = new HashMap<>();
        Map<String, Partition> read;
        try {
            read = hmsOps.getPartitionsUncached(table, sample);
        } catch (RuntimeException e) {
            if (Thread.currentThread().isInterrupted()) {
                throw e;
            }
            LOG.warn("failed to sample the older partitions of {}.{}, taken for the average of the latest",
                    table.getCatalogDBName(), table.getCatalogTableName(), e);
            return rows;
        }
        for (String name : sample) {
            long recorded = recordedRows(read.get(name));
            if (recorded >= 0) {
                rows.put(name, recorded);
            }
        }
        return rows;
    }

    private static ConstantOperator[] values(HiveTable table, String partitionName) {
        List<Column> columns = table.getPartitionColumns();
        List<String> raw = PartitionUtil.toPartitionValues(partitionName);
        ConstantOperator[] values = new ConstantOperator[raw.size()];
        for (int i = 0; i < values.length; i++) {
            if (HiveMetaClient.PARTITION_NULL_VALUE.equals(raw.get(i))) {
                continue;
            }
            Type type = columns.get(i).getType();
            // the string 'null' is a value like any other in Hive, which bindValue does not take
            ConstantOperator value = type.isStringType() ? ConstantOperator.createVarchar(raw.get(i))
                    : PartitionCastPredicatePruner.bindValue(type, raw.get(i));
            values[i] = value == null ? IdentityPartitionSummary.UNBOUND : value;
        }
        return values;
    }
}
