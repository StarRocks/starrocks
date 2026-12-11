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

package com.starrocks.alter.reshard.presplit;

import com.google.common.collect.Lists;
import com.starrocks.catalog.Column;
import com.starrocks.catalog.NullVariant;
import com.starrocks.catalog.TableFunctionTable;
import com.starrocks.common.Config;
import com.starrocks.common.StarRocksException;
import com.starrocks.load.BrokerFileGroup;
import com.starrocks.persist.ColumnIdExpr;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.SqlModeHelper;
import com.starrocks.sql.ast.BrokerDesc;
import com.starrocks.sql.ast.ImportColumnDesc;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.SlotRef;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.thrift.TBrokerFileStatus;
import com.starrocks.type.IntegerType;
import com.starrocks.type.PrimitiveType;
import com.starrocks.type.ScalarType;
import com.starrocks.type.StringType;
import com.starrocks.type.VarcharType;
import com.starrocks.warehouse.cngroup.ComputeResource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static com.starrocks.alter.reshard.presplit.PresplitTestSupport.ACTIVITY_DATE;
import static com.starrocks.alter.reshard.presplit.PresplitTestSupport.MONTH_SQL;
import static com.starrocks.alter.reshard.presplit.PresplitTestSupport.activityMonth;
import static com.starrocks.alter.reshard.presplit.PresplitTestSupport.bigintColumn;
import static com.starrocks.alter.reshard.presplit.PresplitTestSupport.brokerFileStatus;
import static com.starrocks.alter.reshard.presplit.PresplitTestSupport.jsonResultBatch;
import static com.starrocks.alter.reshard.presplit.PresplitTestSupport.nullableBigintColumn;

class BrokerLoadSampleSubqueryExecutorTest {

    private static final long GIB = 1L << 30;
    private long savedByteLimit;
    private int savedMinFiles;

    @Test
    void sampleSqlCarriesTheBrokerLoadTimeZone() throws Exception {
        BrokerLoadScanContext scanContext = new BrokerLoadScanContext(
                new BrokerDesc(Map.of()), List.of(mockFileGroup("parquet")),
                List.of(List.of(brokerFileStatus("s3://b/a.parquet", 1024L))),
                Mockito.mock(ComputeResource.class), "America/Los_Angeles");
        StringBuilder capturedSql = new StringBuilder();
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                (sql, resource, timeout) -> {
                    capturedSql.append(sql);
                    return List.of();
                });

        executor.execute(new SampleRequest(scanContext, List.of(bigintColumn("sort_key")), Long.MAX_VALUE, 0L));

        Assertions.assertTrue(capturedSql.toString().startsWith(
                "SELECT /*+ SET_VAR(time_zone='America/Los_Angeles') */ `sort_key` FROM FILES("), capturedSql.toString());
    }

    @BeforeEach
    void saveScanLimits() {
        savedByteLimit = Config.tablet_pre_split_data_tier_scan_byte_limit;
        savedMinFiles = Config.tablet_pre_split_data_tier_min_scan_files;
    }

    @AfterEach
    void restoreScanLimits() {
        Config.tablet_pre_split_data_tier_scan_byte_limit = savedByteLimit;
        Config.tablet_pre_split_data_tier_min_scan_files = savedMinFiles;
    }

    @Test
    void happyPathSynthesizesFilesSqlAndDecodesRows() throws Exception {
        BrokerDesc brokerDesc = new BrokerDesc(Map.of("fs.s3a.endpoint", "s3.us-west-2.amazonaws.com"));
        List<BrokerFileGroup> fileGroups = List.of(mockFileGroup("parquet"));
        List<List<TBrokerFileStatus>> fileStatusesPerGroup = List.of(List.of(
                brokerFileStatus("s3://bucket/a.parquet", 2L * 1024L * 1024L),
                brokerFileStatus("s3://bucket/b.parquet", 2L * 1024L * 1024L)));
        StringBuilder capturedSql = new StringBuilder();

        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                /*sampleQueryRunner=*/ (sql, computeResource, ignoredQueryTimeoutSeconds) -> {
                    capturedSql.append(sql);
                    return List.of(jsonResultBatch(
                            "{\"data\":[100],\"meta\":[{\"name\":\"sort_key\",\"type\":\"BIGINT\"}]}",
                            "{\"data\":[200]}"));
                });

        SampleSubqueryExecutor.SampleExecution execution = executor.execute(
                bigintRequest(brokerDesc, fileGroups, fileStatusesPerGroup));

        List<SampleRow> rows = Lists.newArrayList(execution.rows());
        Assertions.assertEquals(2, rows.size());
        Assertions.assertEquals("100", rows.get(0).sortKeyTuple().get(0).getStringValue());
        Assertions.assertEquals("200", rows.get(1).sortKeyTuple().get(0).getStringValue());
        Assertions.assertTrue(rows.get(0).partitionSourceTuple().isEmpty(),
                "unpartitioned request must leave the partition-source tuple empty");
        Assertions.assertEquals(4L * 1024L * 1024L, execution.estimates().totalBytes());

        Assertions.assertTrue(capturedSql.toString().contains(
                "\"path\" = \"s3://bucket/a.parquet,s3://bucket/b.parquet\""),
                "comma-joined path list must appear verbatim: " + capturedSql);
        Assertions.assertTrue(capturedSql.toString().contains("\"format\" = \"parquet\""),
                "shared format must be wired through: " + capturedSql);
        Assertions.assertTrue(capturedSql.toString().contains("\"fs.s3a.endpoint\""),
                "broker properties must pass through verbatim: " + capturedSql);
    }

    @Test
    void executeForwardsRequestQueryTimeoutToRunner() throws Exception {
        // Make the soft pre-submit deadline hard: the data-tier pipeline caps the
        // sample via SampleRequest.queryTimeoutSeconds, and execute() must forward
        // that to the runner. Production applies it as query_timeout on the sample
        // context (see FilesSampleSubqueryExecutor.configureSampleContext); an
        // uncapped request forwards 0 (no cap).
        BrokerDesc brokerDesc = new BrokerDesc(Map.of("fs.s3a.endpoint", "s3.us-west-2.amazonaws.com"));
        List<BrokerFileGroup> fileGroups = List.of(mockFileGroup("parquet"));
        List<List<TBrokerFileStatus>> fileStatusesPerGroup = List.of(List.of(
                brokerFileStatus("s3://bucket/a.parquet", 2L * 1024L * 1024L)));

        AtomicInteger capturedTimeout = new AtomicInteger(-1);
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                /*sampleQueryRunner=*/ (sql, computeResource, queryTimeoutSeconds) -> {
                    capturedTimeout.set(queryTimeoutSeconds);
                    return List.of();
                });

        executor.execute(bigintRequest(brokerDesc, fileGroups, fileStatusesPerGroup)
                .withQueryTimeoutSeconds(45));
        Assertions.assertEquals(45, capturedTimeout.get(),
                "execute() must forward the request's query-timeout cap to the runner");

        executor.execute(bigintRequest(brokerDesc, fileGroups, fileStatusesPerGroup));
        Assertions.assertEquals(0, capturedTimeout.get(),
                "an uncapped request forwards 0 (no cap)");
    }

    @Test
    void brokerBackedSourceIsRejected() {
        BrokerDesc brokerBacked = new BrokerDesc("the_broker", Map.of());
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                /*sampleQueryRunner=*/ (sql, computeResource, ignoredQueryTimeoutSeconds) -> List.of());

        PreSplitSourceUnsupportedException thrown = Assertions.assertThrows(PreSplitSourceUnsupportedException.class,
                () -> executor.execute(bigintRequest(
                        brokerBacked,
                        List.of(mockFileGroup("parquet")),
                        List.of(List.of(brokerFileStatus("s3://b/x.parquet", 1024L))))));
        Assertions.assertEquals(SkipReason.UNSUPPORTED_LOAD_SOURCE, thrown.reason());
        Assertions.assertTrue(thrown.getMessage().contains("broker-backed"),
                "error should call out broker-backed rejection: " + thrown.getMessage());
    }

    @Test
    void missingBrokerDescIsRejected() {
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                /*sampleQueryRunner=*/ (sql, computeResource, ignoredQueryTimeoutSeconds) -> List.of());

        StarRocksException thrown = Assertions.assertThrows(StarRocksException.class,
                () -> executor.execute(bigintRequest(
                        /*brokerDesc=*/ null,
                        List.of(mockFileGroup("parquet")),
                        List.of(List.of(brokerFileStatus("s3://b/x.parquet", 1024L))))));
        Assertions.assertFalse(thrown instanceof PreSplitSourceUnsupportedException);
    }

    @Test
    void missingFormatIsRejected() {
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                /*sampleQueryRunner=*/ (sql, computeResource, ignoredQueryTimeoutSeconds) -> List.of());

        PreSplitSourceUnsupportedException thrown = Assertions.assertThrows(PreSplitSourceUnsupportedException.class,
                () -> executor.execute(bigintRequest(
                        new BrokerDesc(Map.of()),
                        List.of(mockFileGroup(/*format=*/ null)),
                        List.of(List.of(brokerFileStatus("s3://b/x.parquet", 1024L))))));
        Assertions.assertEquals(SkipReason.UNSUPPORTED_LOAD_SOURCE, thrown.reason());
        Assertions.assertTrue(thrown.getMessage().contains("no declared format"),
                "error should call out missing format: " + thrown.getMessage());
    }

    @Test
    void conflictingFormatsAreRejected() {
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                /*sampleQueryRunner=*/ (sql, computeResource, ignoredQueryTimeoutSeconds) -> List.of());

        PreSplitSourceUnsupportedException thrown = Assertions.assertThrows(PreSplitSourceUnsupportedException.class,
                () -> executor.execute(bigintRequest(
                        new BrokerDesc(Map.of()),
                        List.of(mockFileGroup("parquet"), mockFileGroup("orc")),
                        List.of(
                                List.of(brokerFileStatus("s3://b/x.parquet", 1024L)),
                                List.of(brokerFileStatus("s3://b/y.orc", 1024L))))));
        Assertions.assertEquals(SkipReason.UNSUPPORTED_LOAD_SOURCE, thrown.reason());
        Assertions.assertTrue(thrown.getMessage().contains("disagree on format"),
                "error should call out format mismatch: " + thrown.getMessage());
    }

    @Test
    void unsupportedFormatIsRejected() {
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                /*sampleQueryRunner=*/ (sql, computeResource, ignoredQueryTimeoutSeconds) -> List.of());

        PreSplitSourceUnsupportedException thrown = Assertions.assertThrows(PreSplitSourceUnsupportedException.class,
                () -> executor.execute(bigintRequest(
                        new BrokerDesc(Map.of()),
                        List.of(mockFileGroup("json")),
                        List.of(List.of(brokerFileStatus("s3://b/x.json", 1024L))))));
        Assertions.assertEquals(SkipReason.UNSUPPORTED_LOAD_SOURCE, thrown.reason());
        Assertions.assertTrue(thrown.getMessage().contains("not yet supported"),
                "error should call out unsupported format: " + thrown.getMessage());
    }

    @Test
    void caseInsensitiveFormatAgreement() throws Exception {
        StringBuilder capturedSql = new StringBuilder();
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                /*sampleQueryRunner=*/ (sql, computeResource, ignoredQueryTimeoutSeconds) -> {
                    capturedSql.append(sql);
                    return List.of();
                });

        executor.execute(bigintRequest(
                new BrokerDesc(Map.of()),
                List.of(mockFileGroup("PARQUET"), mockFileGroup("parquet")),
                List.of(
                        List.of(brokerFileStatus("s3://b/x.parquet", 1024L)),
                        List.of(brokerFileStatus("s3://b/y.parquet", 1024L)))));

        Assertions.assertTrue(capturedSql.toString().contains("\"format\" = \"parquet\""),
                "format must be normalized to lowercase: " + capturedSql);
    }

    @Test
    void directoriesAreSkipped() throws Exception {
        TBrokerFileStatus directoryEntry = new TBrokerFileStatus(
                "s3://b/dir", /*isDir=*/ true, /*size=*/ 999_999L, /*isSplitable=*/ false);
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                /*sampleQueryRunner=*/ (sql, computeResource, ignoredQueryTimeoutSeconds) -> List.of());

        SampleSubqueryExecutor.SampleExecution execution = executor.execute(bigintRequest(
                new BrokerDesc(Map.of()),
                List.of(mockFileGroup("parquet")),
                List.of(List.of(directoryEntry, brokerFileStatus("s3://b/dir/x.parquet", 512L)))));

        Assertions.assertEquals(512L, execution.estimates().totalBytes());
    }

    @Test
    void emptyResolvedFileListIsRejected() {
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                /*sampleQueryRunner=*/ (sql, computeResource, ignoredQueryTimeoutSeconds) -> List.of());

        StarRocksException thrown = Assertions.assertThrows(StarRocksException.class,
                () -> executor.execute(bigintRequest(
                        new BrokerDesc(Map.of()),
                        List.of(mockFileGroup("parquet")),
                        List.of(List.<TBrokerFileStatus>of()))));
        Assertions.assertFalse(thrown instanceof PreSplitSourceUnsupportedException);
        Assertions.assertTrue(thrown.getMessage().contains("no files to sample"),
                "error should call out empty resolved file list: " + thrown.getMessage());
    }

    @Test
    void pathContainingCommaIsRejected() {
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                /*sampleQueryRunner=*/ (sql, computeResource, ignoredQueryTimeoutSeconds) -> List.of());

        PreSplitSourceUnsupportedException thrown = Assertions.assertThrows(PreSplitSourceUnsupportedException.class,
                () -> executor.execute(bigintRequest(
                        new BrokerDesc(Map.of()),
                        List.of(mockFileGroup("parquet")),
                        List.of(List.of(brokerFileStatus("s3://b/contains,comma.parquet", 1024L))))));
        Assertions.assertEquals(SkipReason.UNSUPPORTED_LOAD_SOURCE, thrown.reason());
        Assertions.assertTrue(thrown.getMessage().contains("would not read as written"),
                "error should call out the path: " + thrown.getMessage());
        Assertions.assertFalse(thrown.getMessage().contains("contains,comma"));
    }

    @Test
    void pathContainingAGlobCharacterIsRejected() {
        // FILES globs every path it is given, so a file whose name holds a glob character would pull others in
        for (String path : List.of("s3://b/part-?.parquet", "s3://b/part-*.parquet")) {
            BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                    /*sampleQueryRunner=*/ (sql, computeResource, ignoredQueryTimeoutSeconds) -> List.of());

            PreSplitSourceUnsupportedException thrown = Assertions.assertThrows(
                    PreSplitSourceUnsupportedException.class,
                    () -> executor.execute(bigintRequest(
                            new BrokerDesc(Map.of()),
                            List.of(mockFileGroup("parquet")),
                            List.of(List.of(brokerFileStatus(path, 1024L))))));
            Assertions.assertEquals(SkipReason.UNSUPPORTED_LOAD_SOURCE, thrown.reason());
        }
    }

    @Test
    void pathColumnNamesFilesWouldNotReadBackAreRejected() {
        AtomicInteger runnerCalls = new AtomicInteger();
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                /*sampleQueryRunner=*/ (sql, computeResource, ignoredQueryTimeoutSeconds) -> {
                    runnerCalls.incrementAndGet();
                    return List.of();
                });

        // FILES would read ["a", "b"], then ["p"], then ["p"]
        for (String pathName : List.of("a,b", " p", "p ")) {
            BrokerFileGroup fileGroup = mockFileGroup("parquet");
            Mockito.when(fileGroup.getColumnsFromPath()).thenReturn(List.of(pathName));
            Mockito.when(fileGroup.getColumnExprList())
                    .thenReturn(List.of(identityColumn("sort_key"), identityColumn(pathName)));

            PreSplitSourceUnsupportedException thrown = Assertions.assertThrows(
                    PreSplitSourceUnsupportedException.class,
                    () -> executor.execute(bigintRequest(
                            new BrokerDesc(Map.of()),
                            List.of(fileGroup),
                            List.of(List.of(brokerFileStatus("s3://b/x.parquet", 1024L))))));
            Assertions.assertEquals(SkipReason.UNSUPPORTED_LOAD_SOURCE, thrown.reason());
        }
        Assertions.assertEquals(0, runnerCalls.get());
    }

    @Test
    void aBrokerPropertyFilesReadsAsAScanControlIsRejected() {
        AtomicInteger runnerCalls = new AtomicInteger();
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                /*sampleQueryRunner=*/ (sql, computeResource, ignoredQueryTimeoutSeconds) -> {
                    runnerCalls.incrementAndGet();
                    return List.of();
                });

        for (BrokerDesc brokerDesc : List.of(new BrokerDesc(Map.of("PATH", "s3://other/x.parquet")),
                new BrokerDesc(Map.of("list_files_only", "true")))) {
            PreSplitSourceUnsupportedException thrown = Assertions.assertThrows(
                    PreSplitSourceUnsupportedException.class,
                    () -> executor.execute(bigintRequest(
                            brokerDesc,
                            List.of(mockFileGroup("parquet")),
                            List.of(List.of(brokerFileStatus("s3://b/x.parquet", 1024L))))));
            Assertions.assertEquals(SkipReason.UNSUPPORTED_LOAD_SOURCE, thrown.reason());
            // the key is named, its value is not
            Assertions.assertFalse(thrown.getMessage().contains("s3://other"));
        }
        Assertions.assertEquals(0, runnerCalls.get());
    }

    @Test
    void aBrokerMapWithKeysEqualIgnoringCaseIsRejected() {
        AtomicInteger runnerCalls = new AtomicInteger();
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                /*sampleQueryRunner=*/ (sql, computeResource, ignoredQueryTimeoutSeconds) -> {
                    runnerCalls.incrementAndGet();
                    return List.of();
                });

        PreSplitSourceUnsupportedException thrown = Assertions.assertThrows(PreSplitSourceUnsupportedException.class,
                () -> executor.execute(bigintRequest(
                        new BrokerDesc(Map.of("case_sensitive", "false", "CASE_SENSITIVE", "true")),
                        List.of(mockFileGroup("orc")),
                        List.of(List.of(brokerFileStatus("s3://b/x.orc", 1024L))))));
        Assertions.assertEquals(SkipReason.UNSUPPORTED_LOAD_SOURCE, thrown.reason());
        // keys are named, values are not
        Assertions.assertFalse(thrown.getMessage().contains("false"));
        Assertions.assertEquals(0, runnerCalls.get());
    }

    @Test
    void columnsFromPathDisjointFromKeyIsAcceptedAndForwardedToFiles() {
        // The ordinary "Parquet under a partition directory" load:
        //   COLUMNS (sort_key, dt) COLUMNS FROM PATH AS (dt)
        // dt is the partition column and comes from the directory name; the sort key is read
        // verbatim from the file. Nothing perturbs the sampled key, so this must sample rather
        // than skip -- and columns_from_path must reach FILES so dt is projectable.
        BrokerFileGroup fileGroup = mockFileGroup("parquet");
        Mockito.when(fileGroup.getColumnsFromPath()).thenReturn(List.of("dt"));
        Mockito.when(fileGroup.getColumnExprList())
                .thenReturn(List.of(identityColumn("sort_key"), identityColumn("dt")));
        StringBuilder capturedSql = new StringBuilder();
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                (sql, computeResource, ignoredQueryTimeoutSeconds) -> {
                    capturedSql.append(sql);
                    return List.of();
                });

        Assertions.assertDoesNotThrow(() -> executor.execute(partitionedRequest(
                new BrokerDesc(Map.of()),
                List.of(fileGroup),
                List.of(List.of(brokerFileStatus("s3://b/dt=20260921/x.parquet", 1024L))))));

        Assertions.assertTrue(capturedSql.toString().contains("\"columns_from_path\" = \"dt\""),
                "columns_from_path must be forwarded to FILES: " + capturedSql);
        Assertions.assertTrue(capturedSql.toString().contains("`sort_key`")
                        && capturedSql.toString().contains("`dt`"),
                "the sub-query must project both the sort key and the path-derived partition column: "
                        + capturedSql);
    }

    @Test
    void identityColumnListIsAccepted() {
        // A COLUMNS list with no SET clause only NAMES the source fields. Both tiers are
        // Parquet/ORC-only and the BE resolves those by name, so the sampler's by-name SELECT
        // lands on the same physical column the load reads.
        BrokerFileGroup fileGroup = mockFileGroup("parquet");
        Mockito.when(fileGroup.getColumnExprList())
                .thenReturn(List.of(identityColumn("sort_key"), identityColumn("payload")));
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                /*sampleQueryRunner=*/ (sql, computeResource, ignoredQueryTimeoutSeconds) -> List.of());

        Assertions.assertDoesNotThrow(() -> executor.execute(bigintRequest(
                new BrokerDesc(Map.of()),
                List.of(fileGroup),
                List.of(List.of(brokerFileStatus("s3://b/x.parquet", 1024L))))));
    }

    @Test
    void fileGroupsDisagreeingOnColumnsFromPathAreRejected() {
        // One FILES call carries one columns_from_path list.
        BrokerFileGroup withPath = mockFileGroup("parquet");
        Mockito.when(withPath.getColumnsFromPath()).thenReturn(List.of("dt"));
        Mockito.when(withPath.getColumnExprList())
                .thenReturn(List.of(identityColumn("sort_key"), identityColumn("dt")));
        BrokerFileGroup withoutPath = mockFileGroup("parquet");
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                /*sampleQueryRunner=*/ (sql, computeResource, ignoredQueryTimeoutSeconds) -> List.of());

        PreSplitSourceUnsupportedException thrown = Assertions.assertThrows(PreSplitSourceUnsupportedException.class,
                () -> executor.execute(bigintRequest(
                        new BrokerDesc(Map.of()),
                        List.of(withPath, withoutPath),
                        List.of(List.of(brokerFileStatus("s3://b/dt=1/x.parquet", 1024L)),
                                List.of(brokerFileStatus("s3://b/y.parquet", 1024L))))));
        Assertions.assertEquals(SkipReason.UNSUPPORTED_LOAD_SOURCE, thrown.reason());
        Assertions.assertTrue(thrown.getMessage().contains("disagree on columns_from_path"),
                "error should call out the columns_from_path disagreement: " + thrown.getMessage());
    }

    @Test
    void wrongScanContextTypeThrows() {
        SampleRequest request = new SampleRequest(
                new InsertFromFilesScanContext(
                        Mockito.mock(com.starrocks.catalog.TableFunctionTable.class),
                        Mockito.mock(ComputeResource.class), "UTC"),
                List.of(bigintColumn("sort_key")),
                /*sampleByteLimit=*/ Long.MAX_VALUE,
                /*seed=*/ 0L);
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                /*sampleQueryRunner=*/ (sql, computeResource, ignoredQueryTimeoutSeconds) -> List.of());

        Assertions.assertThrows(StarRocksException.class, () -> executor.execute(request));
    }

    @Test
    void compositeSortKeyProjectsAllColumnsAndDecodesTuples() throws Exception {
        StringBuilder capturedSql = new StringBuilder();
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                /*sampleQueryRunner=*/ (sql, computeResource, ignoredQueryTimeoutSeconds) -> {
                    capturedSql.append(sql);
                    return List.of(jsonResultBatch(
                            "{\"data\":[10, 20]}",
                            "{\"data\":[30, 40]}"));
                });
        SampleRequest request = new SampleRequest(
                new BrokerLoadScanContext(
                        new BrokerDesc(Map.of()),
                        List.of(mockFileGroup("parquet")),
                        List.of(List.of(brokerFileStatus("s3://b/x.parquet", 1024L))),
                        Mockito.mock(ComputeResource.class), "UTC"),
                List.of(bigintColumn("tenant"), bigintColumn("position")),
                /*sampleByteLimit=*/ Long.MAX_VALUE,
                /*seed=*/ 0L);

        SampleSubqueryExecutor.SampleExecution execution = executor.execute(request);

        Assertions.assertTrue(capturedSql.toString().contains(
                "SELECT /*+ SET_VAR(time_zone='UTC') */ `tenant`, `position` FROM FILES"),
                "both sort-key columns must appear in the projection: " + capturedSql);
        List<SampleRow> rows = Lists.newArrayList(execution.rows());
        Assertions.assertEquals(2, rows.size());
        Assertions.assertEquals(2, rows.get(0).sortKeyTuple().size());
        Assertions.assertEquals("10", rows.get(0).sortKeyTuple().get(0).getStringValue());
        Assertions.assertEquals("20", rows.get(0).sortKeyTuple().get(1).getStringValue());
    }

    @Test
    void overlappingPartitionAndKeyRolesProjectOnceAndDecodeEveryTuple() throws Exception {
        StringBuilder capturedSql = new StringBuilder();
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                (sql, computeResource, ignoredQueryTimeoutSeconds) -> {
                    capturedSql.append(sql);
                    return List.of(jsonResultBatch("{\"data\":[20260921, 11, 37]}"));
                });
        Column partitionAndSortKey = bigintColumn("dt");
        SampleRequest request = new SampleRequest(
                new BrokerLoadScanContext(
                        new BrokerDesc(Map.of()),
                        List.of(mockFileGroup("parquet")),
                        List.of(List.of(brokerFileStatus("s3://b/x.parquet", 1024L))),
                        Mockito.mock(ComputeResource.class), "UTC"),
                List.of(partitionAndSortKey, bigintColumn("exp_id")),
                List.of(new SecondaryIndexSpec(1001L, List.of(bigintColumn("bucket_id")))),
                List.of(partitionAndSortKey),
                /*sampleByteLimit=*/ Long.MAX_VALUE,
                /*seed=*/ 0L);

        SampleSubqueryExecutor.SampleExecution execution = executor.execute(request);

        Assertions.assertTrue(capturedSql.toString().contains(
                        "SELECT /*+ SET_VAR(time_zone='UTC') */ `dt`, `exp_id`, `bucket_id` FROM FILES"),
                "the overlapping partition column must be projected only once: " + capturedSql);
        Assertions.assertFalse(capturedSql.toString().contains("`bucket_id`, `dt` FROM FILES"),
                "the partition projection must reuse the earlier dt result: " + capturedSql);
        SampleRow row = Lists.newArrayList(execution.rows()).get(0);
        Assertions.assertEquals("20260921", row.sortKeyTuple().get(0).getStringValue());
        Assertions.assertEquals("11", row.sortKeyTuple().get(1).getStringValue());
        Assertions.assertEquals("37",
                row.secondaryIndexTuples().get(0).values().get(0).getStringValue());
        Assertions.assertEquals("20260921", row.partitionSourceTuple().get(0).getStringValue(),
                "partition decoding must reuse the dt cell without changing the logical tuple contract");
    }

    @Test
    void compositeSortKeyWithNullableTrailingColumnDecodesNullVariant() throws Exception {
        // Mirrors the InsertFromFiles coverage: ORDER BY(group_id, nullable_col)
        // is valid, and null cells in the nullable column must decode to
        // NullVariant rather than failing SAMPLE_FAILED.
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                /*sampleQueryRunner=*/ (sql, computeResource, ignoredQueryTimeoutSeconds) -> List.of(jsonResultBatch(
                        "{\"data\":[1, null]}",
                        "{\"data\":[2, 42]}")));
        Column groupId = bigintColumn("group_id");
        Column nullableTrailing = nullableBigintColumn("trailing");
        SampleRequest request = new SampleRequest(
                new BrokerLoadScanContext(
                        new BrokerDesc(Map.of()),
                        List.of(mockFileGroup("parquet")),
                        List.of(List.of(brokerFileStatus("s3://b/x.parquet", 1024L))),
                        Mockito.mock(ComputeResource.class), "UTC"),
                List.of(groupId, nullableTrailing),
                /*sampleByteLimit=*/ Long.MAX_VALUE,
                /*seed=*/ 0L);

        SampleSubqueryExecutor.SampleExecution execution = executor.execute(request);

        List<SampleRow> rows = Lists.newArrayList(execution.rows());
        Assertions.assertEquals(2, rows.size());
        Assertions.assertEquals("1", rows.get(0).sortKeyTuple().get(0).getStringValue());
        Assertions.assertInstanceOf(NullVariant.class, rows.get(0).sortKeyTuple().get(1),
                "nullable trailing column null cell must decode to NullVariant");
        Assertions.assertEquals("42", rows.get(1).sortKeyTuple().get(1).getStringValue());
    }

    @Test
    void runnerReceivesComputeResourceFromScanContext() throws Exception {
        ComputeResource expectedComputeResource = Mockito.mock(ComputeResource.class);
        List<ComputeResource> capturedResources = new ArrayList<>();
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                /*sampleQueryRunner=*/ (sql, computeResource, ignoredQueryTimeoutSeconds) -> {
                    capturedResources.add(computeResource);
                    return List.of();
                });

        SampleRequest request = new SampleRequest(
                new BrokerLoadScanContext(
                        new BrokerDesc(Map.of()),
                        List.of(mockFileGroup("parquet")),
                        List.of(List.of(brokerFileStatus("s3://b/x.parquet", 1024L))),
                        expectedComputeResource, "UTC"),
                List.of(bigintColumn("sort_key")),
                /*sampleByteLimit=*/ Long.MAX_VALUE,
                /*seed=*/ 0L);
        executor.execute(request);

        Assertions.assertEquals(1, capturedResources.size());
        Assertions.assertSame(expectedComputeResource, capturedResources.get(0));
    }

    // ---------------------------------------------------------------------------------------
    // CSV. Unlike Parquet/ORC, a CSV field has no name: the load maps field i onto the i-th entry
    // of the COLUMNS list, or onto the i-th loadable base-schema column when there is no COLUMNS
    // list. The sampler must restate that layout to FILES, whose `schema` property CSV matches by
    // position, or its by-name SELECT would have nothing to bind to.
    // ---------------------------------------------------------------------------------------

    @Test
    void csvColumnListIsForwardedAsAPositionalFilesSchema() throws Exception {
        BrokerFileGroup fileGroup = csvFileGroup();
        Mockito.when(fileGroup.getFileFieldNames()).thenReturn(List.of("payload", "sort_key"));
        Mockito.when(fileGroup.getColumnExprList())
                .thenReturn(List.of(identityColumn("payload"), identityColumn("sort_key")));
        StringBuilder capturedSql = new StringBuilder();
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                (sql, computeResource, ignoredQueryTimeoutSeconds) -> {
                    capturedSql.append(sql);
                    return List.of();
                });

        executor.execute(bigintRequest(
                new BrokerDesc(Map.of()),
                List.of(fileGroup),
                List.of(List.of(brokerFileStatus("s3://b/x.csv", 1024L)))));

        Assertions.assertTrue(capturedSql.toString().contains("\"format\" = \"csv\""),
                "CSV must reach FILES as its own format: " + capturedSql);
        // payload sits FIRST, so a by-name read alone would bind sort_key to the wrong field; the
        // schema has to carry the load's order, not the sort key's.
        Assertions.assertEquals("`payload` varchar(65533), `sort_key` bigint(20)",
                capturedFilesSchema(capturedSql.toString()));
    }

    @Test
    void csvSortKeyWithUnsetVarcharLengthIsWidenedNotTruncated() throws Exception {
        // ScalarType.toSql() emits a bare "varchar" when the length was never set, and the FILES
        // schema parser defaults THAT to length 1 -- which would silently truncate every sampled
        // sort-key value to one character and wreck the boundaries. Pin the widening guard.
        BrokerFileGroup fileGroup = csvFileGroup();
        Mockito.when(fileGroup.getFileFieldNames()).thenReturn(List.of("sort_key"));
        StringBuilder capturedSql = new StringBuilder();
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                (sql, computeResource, ignoredQueryTimeoutSeconds) -> {
                    capturedSql.append(sql);
                    return List.of();
                });

        executor.execute(new SampleRequest(
                csvScanContext(List.of(fileGroup), List.of(List.of(brokerFileStatus("s3://b/x.csv", 1024L))),
                        /*targetBaseSchema=*/ List.of()),
                // VarcharType.VARCHAR has length -1
                List.of(new Column("sort_key", VarcharType.VARCHAR)),
                /*sampleByteLimit=*/ Long.MAX_VALUE,
                /*seed=*/ 0L));

        String schema = capturedFilesSchema(capturedSql.toString());
        Assertions.assertEquals("`sort_key` varchar(65533)", schema,
                "an unset-length VARCHAR sort key must widen, never render as bare `varchar`");
        List<Column> parsed = SqlParser.parseFilesSchema(schema);
        Assertions.assertEquals(StringType.DEFAULT_STRING_LENGTH,
                ((ScalarType) parsed.get(0).getType()).getLength(),
                "parsed back it must NOT collapse to varchar(1)");
    }

    @Test
    void csvFilesSchemaParsesBackToTheProjectedColumnTypes() throws Exception {
        // The schema string is only useful if FILES can parse it. Round-trip it through the same
        // parser TableFunctionTable uses, so a type this executor renders but the grammar cannot
        // read fails here rather than as a mid-load sub-query failure.
        BrokerFileGroup fileGroup = csvFileGroup();
        Mockito.when(fileGroup.getFileFieldNames()).thenReturn(List.of("sort_key", "name", "skipped"));
        Mockito.when(fileGroup.getColumnExprList()).thenReturn(List.of(
                identityColumn("sort_key"), identityColumn("name"), identityColumn("skipped")));
        StringBuilder capturedSql = new StringBuilder();
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                (sql, computeResource, ignoredQueryTimeoutSeconds) -> {
                    capturedSql.append(sql);
                    return List.of();
                });

        executor.execute(new SampleRequest(
                csvScanContext(List.of(fileGroup), List.of(List.of(brokerFileStatus("s3://b/x.csv", 1024L))),
                        /*targetBaseSchema=*/ List.of()),
                List.of(bigintColumn("sort_key"), new Column("name", new VarcharType(32))),
                /*sampleByteLimit=*/ Long.MAX_VALUE,
                /*seed=*/ 0L));

        List<Column> parsed = SqlParser.parseFilesSchema(capturedFilesSchema(capturedSql.toString()));
        Assertions.assertEquals(List.of("sort_key", "name", "skipped"),
                parsed.stream().map(Column::getName).toList());
        Assertions.assertEquals(PrimitiveType.BIGINT, parsed.get(0).getType().getPrimitiveType());
        Assertions.assertEquals(PrimitiveType.VARCHAR, parsed.get(1).getType().getPrimitiveType());
        Assertions.assertEquals(32, ((ScalarType) parsed.get(1).getType()).getLength(),
                "a projected VARCHAR key must keep its declared length, not collapse to varchar(1)");
        Assertions.assertEquals(StringType.DEFAULT_STRING_LENGTH,
                ((ScalarType) parsed.get(2).getType()).getLength(),
                "an unprojected field only has to hold its position, so it is declared as a wide string");
    }

    @Test
    void csvWithoutAColumnListTakesItsLayoutFromTheTargetBaseSchema() throws Exception {
        // No COLUMNS list: Load.initColumns derives the field order from the base schema, skipping
        // generated and auto-increment columns because neither is read from the file.
        BrokerFileGroup fileGroup = csvFileGroup();
        StringBuilder capturedSql = new StringBuilder();
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                (sql, computeResource, ignoredQueryTimeoutSeconds) -> {
                    capturedSql.append(sql);
                    return List.of();
                });

        executor.execute(new SampleRequest(
                csvScanContext(List.of(fileGroup), List.of(List.of(brokerFileStatus("s3://b/x.csv", 1024L))),
                        List.of(bigintColumn("payload"), autoIncrementColumn("id"),
                                bigintColumn("sort_key"), generatedColumn("derived"))),
                List.of(bigintColumn("sort_key")),
                /*sampleByteLimit=*/ Long.MAX_VALUE,
                /*seed=*/ 0L));

        Assertions.assertEquals("`payload` varchar(65533), `sort_key` bigint(20)",
                capturedFilesSchema(capturedSql.toString()));
    }

    @Test
    void csvWithoutAColumnListAndWithoutABaseSchemaIsRejected() {
        BrokerFileGroup fileGroup = csvFileGroup();
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                /*sampleQueryRunner=*/ (sql, computeResource, ignoredQueryTimeoutSeconds) -> List.of());

        StarRocksException thrown = Assertions.assertThrows(StarRocksException.class,
                () -> executor.execute(bigintRequest(
                        new BrokerDesc(Map.of()),
                        List.of(fileGroup),
                        List.of(List.of(brokerFileStatus("s3://b/x.csv", 1024L))))));
        Assertions.assertTrue(thrown.getMessage().contains("positional field layout is unknown"),
                "error should call out the unknown CSV layout: " + thrown.getMessage());
    }

    @Test
    void csvColumnsFromPathStaysOutOfTheSchemaAndKeepsItsOwnProperty() throws Exception {
        // COLUMNS (sort_key) COLUMNS FROM PATH AS (dt): dt is not a CSV field on either side --
        // Broker Load appends path values after the file's fields and FILES appends path columns
        // after the declared schema -- so it must not consume a position in the schema.
        BrokerFileGroup fileGroup = csvFileGroup();
        Mockito.when(fileGroup.getFileFieldNames()).thenReturn(List.of("sort_key"));
        Mockito.when(fileGroup.getColumnsFromPath()).thenReturn(List.of("dt"));
        Mockito.when(fileGroup.getColumnExprList())
                .thenReturn(List.of(identityColumn("sort_key"), identityColumn("dt")));
        StringBuilder capturedSql = new StringBuilder();
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                (sql, computeResource, ignoredQueryTimeoutSeconds) -> {
                    capturedSql.append(sql);
                    return List.of();
                });

        executor.execute(new SampleRequest(
                csvScanContext(List.of(fileGroup),
                        List.of(List.of(brokerFileStatus("s3://b/dt=20260921/x.csv", 1024L))),
                        /*targetBaseSchema=*/ List.of()),
                List.of(bigintColumn("sort_key")),
                List.of(new Column("dt", VarcharType.VARCHAR)),
                /*sampleByteLimit=*/ Long.MAX_VALUE,
                /*seed=*/ 0L));

        Assertions.assertEquals("`sort_key` bigint(20)", capturedFilesSchema(capturedSql.toString()));
        Assertions.assertTrue(capturedSql.toString().contains("\"columns_from_path\" = \"dt\""),
                "the path column must still reach FILES through columns_from_path: " + capturedSql);
    }

    @Test
    void csvDialectIsForwardedToFiles() throws Exception {
        // A different separator / enclose / escape / header skip splits a row into different
        // fields, which would move the positions the schema names.
        BrokerFileGroup fileGroup = csvFileGroup();
        Mockito.when(fileGroup.getFileFieldNames()).thenReturn(List.of("sort_key"));
        Mockito.when(fileGroup.getColumnSeparator()).thenReturn("|");
        Mockito.when(fileGroup.getRowDelimiter()).thenReturn("\r\n");
        Mockito.when(fileGroup.getEnclose()).thenReturn((byte) '"');
        Mockito.when(fileGroup.getEscape()).thenReturn((byte) '\\');
        Mockito.when(fileGroup.getSkipHeader()).thenReturn(1L);
        Mockito.when(fileGroup.isTrimspace()).thenReturn(true);
        StringBuilder capturedSql = new StringBuilder();
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                (sql, computeResource, ignoredQueryTimeoutSeconds) -> {
                    capturedSql.append(sql);
                    return List.of();
                });

        executor.execute(bigintRequest(
                new BrokerDesc(Map.of()),
                List.of(fileGroup),
                List.of(List.of(brokerFileStatus("s3://b/x.csv", 1024L)))));

        String sql = capturedSql.toString();
        Assertions.assertTrue(sql.contains("\"csv.column_separator\" = \"|\""), sql);
        Assertions.assertTrue(sql.contains("\"csv.row_delimiter\" = \"\r\n\""), sql);
        Assertions.assertTrue(sql.contains("\"csv.enclose\" = \"\\\"\""),
                "a quote enclose must be escaped inside the property literal: " + sql);
        Assertions.assertTrue(sql.contains("\"csv.escape\" = \"\\\\\""),
                "a backslash escape must be escaped inside the property literal: " + sql);
        Assertions.assertTrue(sql.contains("\"csv.skip_header\" = \"1\""), sql);
        Assertions.assertTrue(sql.contains("\"csv.trim_space\" = \"true\""), sql);
    }

    @Test
    void csvDialectLeftAtItsDefaultsIsNotForwarded() throws Exception {
        // FILES defaults to the same tab / newline / no-enclose / no-escape dialect Broker Load
        // does, so an untouched dialect emits nothing.
        BrokerFileGroup fileGroup = csvFileGroup();
        Mockito.when(fileGroup.getFileFieldNames()).thenReturn(List.of("sort_key"));
        StringBuilder capturedSql = new StringBuilder();
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                (sql, computeResource, ignoredQueryTimeoutSeconds) -> {
                    capturedSql.append(sql);
                    return List.of();
                });

        executor.execute(bigintRequest(
                new BrokerDesc(Map.of()),
                List.of(fileGroup),
                List.of(List.of(brokerFileStatus("s3://b/x.csv", 1024L)))));

        Assertions.assertFalse(capturedSql.toString().contains("csv."),
                "no csv.* property should be emitted for a default dialect: " + capturedSql);
    }

    @Test
    void csvFileGroupsWithDifferentLengthColumnListsAreRejected() {
        // The other arm of the layout comparison: lists of DIFFERENT length. One FILES call declares
        // one positional schema, so a group that names an extra field cannot share it.
        BrokerFileGroup first = csvFileGroup();
        Mockito.when(first.getFileFieldNames()).thenReturn(List.of("sort_key", "payload"));
        Mockito.when(first.getColumnExprList())
                .thenReturn(List.of(identityColumn("sort_key"), identityColumn("payload")));
        BrokerFileGroup second = csvFileGroup();
        Mockito.when(second.getFileFieldNames()).thenReturn(List.of("sort_key"));
        Mockito.when(second.getColumnExprList()).thenReturn(List.of(identityColumn("sort_key")));
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                /*sampleQueryRunner=*/ (sql, computeResource, ignoredQueryTimeoutSeconds) -> List.of());

        PreSplitSourceUnsupportedException thrown = Assertions.assertThrows(PreSplitSourceUnsupportedException.class,
                () -> executor.execute(bigintRequest(
                        new BrokerDesc(Map.of()),
                        List.of(first, second),
                        List.of(List.of(brokerFileStatus("s3://b/x.csv", 1024L)),
                                List.of(brokerFileStatus("s3://b/y.csv", 1024L))))));
        Assertions.assertEquals(SkipReason.UNSUPPORTED_LOAD_SOURCE, thrown.reason());
        Assertions.assertTrue(thrown.getMessage().contains("disagree on their column layout"),
                "error should call out the layout disagreement: " + thrown.getMessage());
    }

    @Test
    void csvFileGroupsDisagreeingOnColumnLayoutAreRejected() {
        BrokerFileGroup first = csvFileGroup();
        Mockito.when(first.getFileFieldNames()).thenReturn(List.of("sort_key", "payload"));
        Mockito.when(first.getColumnExprList())
                .thenReturn(List.of(identityColumn("sort_key"), identityColumn("payload")));
        BrokerFileGroup second = csvFileGroup();
        Mockito.when(second.getFileFieldNames()).thenReturn(List.of("payload", "sort_key"));
        Mockito.when(second.getColumnExprList())
                .thenReturn(List.of(identityColumn("payload"), identityColumn("sort_key")));
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                /*sampleQueryRunner=*/ (sql, computeResource, ignoredQueryTimeoutSeconds) -> List.of());

        PreSplitSourceUnsupportedException thrown = Assertions.assertThrows(PreSplitSourceUnsupportedException.class,
                () -> executor.execute(bigintRequest(
                        new BrokerDesc(Map.of()),
                        List.of(first, second),
                        List.of(List.of(brokerFileStatus("s3://b/x.csv", 1024L)),
                                List.of(brokerFileStatus("s3://b/y.csv", 1024L))))));
        Assertions.assertEquals(SkipReason.UNSUPPORTED_LOAD_SOURCE, thrown.reason());
        Assertions.assertTrue(thrown.getMessage().contains("disagree on their column layout"),
                "error should call out the layout disagreement: " + thrown.getMessage());
    }

    @Test
    void csvFileGroupsDisagreeingOnDialectAreRejected() {
        BrokerFileGroup first = csvFileGroup();
        Mockito.when(first.getFileFieldNames()).thenReturn(List.of("sort_key"));
        Mockito.when(first.getColumnSeparator()).thenReturn(",");
        BrokerFileGroup second = csvFileGroup();
        Mockito.when(second.getFileFieldNames()).thenReturn(List.of("sort_key"));
        Mockito.when(second.getColumnSeparator()).thenReturn("|");
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                /*sampleQueryRunner=*/ (sql, computeResource, ignoredQueryTimeoutSeconds) -> List.of());

        PreSplitSourceUnsupportedException thrown = Assertions.assertThrows(PreSplitSourceUnsupportedException.class,
                () -> executor.execute(bigintRequest(
                        new BrokerDesc(Map.of()),
                        List.of(first, second),
                        List.of(List.of(brokerFileStatus("s3://b/x.csv", 1024L)),
                                List.of(brokerFileStatus("s3://b/y.csv", 1024L))))));
        Assertions.assertEquals(SkipReason.UNSUPPORTED_LOAD_SOURCE, thrown.reason());
        Assertions.assertTrue(thrown.getMessage().contains("disagree on parsing options"),
                "error should call out the dialect disagreement: " + thrown.getMessage());
    }

    @Test
    void csvNonAsciiEncloseIsRejected() {
        // FILES takes enclose as a string and reads its first byte back; a high byte would be
        // re-encoded as two UTF-8 bytes and silently split fields differently from the load.
        BrokerFileGroup fileGroup = csvFileGroup();
        Mockito.when(fileGroup.getFileFieldNames()).thenReturn(List.of("sort_key"));
        Mockito.when(fileGroup.getEnclose()).thenReturn((byte) 0xA7);
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                /*sampleQueryRunner=*/ (sql, computeResource, ignoredQueryTimeoutSeconds) -> List.of());

        PreSplitSourceUnsupportedException thrown = Assertions.assertThrows(PreSplitSourceUnsupportedException.class,
                () -> executor.execute(bigintRequest(
                        new BrokerDesc(Map.of()),
                        List.of(fileGroup),
                        List.of(List.of(brokerFileStatus("s3://b/x.csv", 1024L))))));
        Assertions.assertEquals(SkipReason.UNSUPPORTED_LOAD_SOURCE, thrown.reason());
        Assertions.assertTrue(thrown.getMessage().contains("outside ASCII"),
                "error should call out the non-ASCII enclose byte: " + thrown.getMessage());
    }

    @Test
    void inputOverTheScanLimitSamplesAFileSubsetButSizesFromEveryFile() throws Exception {
        Config.tablet_pre_split_data_tier_scan_byte_limit = 3 * GIB;
        Config.tablet_pre_split_data_tier_min_scan_files = 1;
        List<TBrokerFileStatus> files = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            files.add(brokerFileStatus("s3://bucket/f" + i + ".parquet", GIB));
        }
        StringBuilder capturedSql = new StringBuilder();
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                (sql, computeResource, ignoredQueryTimeoutSeconds) -> {
                    capturedSql.append(sql);
                    return List.of();
                });

        SampleSubqueryExecutor.SampleExecution execution = executor.execute(bigintRequest(
                new BrokerDesc(Map.of()), List.of(mockFileGroup("parquet")), List.of(files)));

        Assertions.assertTrue(capturedSql.toString().contains(
                "\"path\" = \"s3://bucket/f2.parquet,s3://bucket/f5.parquet,s3://bucket/f7.parquet\""),
                capturedSql.toString());
        Assertions.assertTrue(capturedSql.toString().contains(
                "rand(0) < " + AbstractSqlSampleSubqueryExecutor.pickSamplingRate(3 * GIB) + " ORDER BY"),
                capturedSql.toString());
        Assertions.assertEquals(10 * GIB, execution.estimates().totalBytes());
    }

    @Test
    void pathPartitionedInputIsStratifiedAndCarriesExactPartitionBytes() throws Exception {
        Config.tablet_pre_split_data_tier_scan_byte_limit = 5 * GIB;
        Config.tablet_pre_split_data_tier_min_scan_files = 1;
        List<TBrokerFileStatus> files = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            files.add(brokerFileStatus("s3://bucket/dt=a/f" + i + ".parquet", GIB));
        }
        for (int i = 0; i < 2; i++) {
            files.add(brokerFileStatus("s3://bucket/dt=b/f" + i + ".parquet", GIB));
        }
        BrokerFileGroup fileGroup = mockFileGroup("parquet");
        Mockito.when(fileGroup.getColumnsFromPath()).thenReturn(List.of("dt"));
        StringBuilder capturedSql = new StringBuilder();
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                (sql, computeResource, ignoredQueryTimeoutSeconds) -> {
                    capturedSql.append(sql);
                    return List.of();
                });

        SampleSubqueryExecutor.SampleExecution execution = executor.execute(partitionedRequest(
                new BrokerDesc(Map.of()), List.of(fileGroup), List.of(files)));

        Assertions.assertTrue(capturedSql.toString().contains("\"path\" = \"s3://bucket/dt=a/f1.parquet,"
                + "s3://bucket/dt=a/f2.parquet,s3://bucket/dt=a/f4.parquet,s3://bucket/dt=a/f6.parquet,"
                + "s3://bucket/dt=b/f1.parquet\""), capturedSql.toString());
        List<Estimates.PartitionSourceBytes> breakdown = execution.estimates().partitionSourceBytes();
        Assertions.assertEquals(2, breakdown.size());
        Assertions.assertEquals("a", breakdown.get(0).values().get(0).getStringValue());
        Assertions.assertEquals(8 * GIB, breakdown.get(0).bytes());
        Assertions.assertEquals("b", breakdown.get(1).values().get(0).getStringValue());
        Assertions.assertEquals(2 * GIB, breakdown.get(1).bytes());
    }

    @Test
    void aPartitionColumnReadFromTheFilesScansEveryFile() throws Exception {
        Config.tablet_pre_split_data_tier_scan_byte_limit = 3 * GIB;
        Config.tablet_pre_split_data_tier_min_scan_files = 1;
        List<TBrokerFileStatus> files = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            files.add(brokerFileStatus("s3://bucket/f" + i + ".parquet", GIB));
        }
        StringBuilder capturedSql = new StringBuilder();
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                (sql, computeResource, ignoredQueryTimeoutSeconds) -> {
                    capturedSql.append(sql);
                    return List.of();
                });

        // dt is a partition source but no COLUMNS FROM PATH declares it: it is read from the files.
        executor.execute(partitionedRequest(new BrokerDesc(Map.of()), List.of(mockFileGroup("parquet")), List.of(files)));

        Assertions.assertTrue(capturedSql.toString().contains("s3://bucket/f0.parquet,s3://bucket/f1.parquet,"),
                capturedSql.toString());
        Assertions.assertTrue(capturedSql.toString().contains(
                "rand(0) < " + AbstractSqlSampleSubqueryExecutor.pickSamplingRate(10 * GIB) + " ORDER BY"));
    }

    @Test
    void inputWithinTheScanLimitProducesTheSameSqlAsWithTheLimitDisabled() throws Exception {
        List<TBrokerFileStatus> files = List.of(
                brokerFileStatus("s3://bucket/a.parquet", 2L * 1024L * 1024L),
                brokerFileStatus("s3://bucket/b.parquet", 2L * 1024L * 1024L));
        StringBuilder sqlWithDefaultLimit = new StringBuilder();
        StringBuilder sqlWithLimitDisabled = new StringBuilder();

        new BrokerLoadSampleSubqueryExecutor((sql, cr, t) -> {
            sqlWithDefaultLimit.append(sql);
            return List.of();
        }).execute(bigintRequest(new BrokerDesc(Map.of()), List.of(mockFileGroup("parquet")), List.of(files)));
        Config.tablet_pre_split_data_tier_scan_byte_limit = 0L;
        new BrokerLoadSampleSubqueryExecutor((sql, cr, t) -> {
            sqlWithLimitDisabled.append(sql);
            return List.of();
        }).execute(bigintRequest(new BrokerDesc(Map.of()), List.of(mockFileGroup("parquet")), List.of(files)));

        Assertions.assertEquals(sqlWithLimitDisabled.toString(), sqlWithDefaultLimit.toString());
    }

    /** Extracts the value of the FILES {@code schema} property from a captured sub-query. */
    private static String capturedFilesSchema(String sampleSql) {
        java.util.regex.Matcher matcher =
                java.util.regex.Pattern.compile("\"schema\" = \"(.*?)\"(?:, |\\))").matcher(sampleSql);
        Assertions.assertTrue(matcher.find(), "sub-query carries no FILES schema property: " + sampleSql);
        return matcher.group(1);
    }

    private static BrokerFileGroup csvFileGroup() {
        return mockFileGroup("csv");
    }

    private static Column autoIncrementColumn(String name) {
        Column column = new Column(name, IntegerType.BIGINT);
        column.setIsAutoIncrement(true);
        return column;
    }

    private static Column generatedColumn(String name) {
        Column column = new Column(name, IntegerType.BIGINT);
        column.setGeneratedColumnExpr(ColumnIdExpr.create(new SlotRef(null, "sort_key")));
        return column;
    }

    private static BrokerLoadScanContext csvScanContext(
            List<BrokerFileGroup> fileGroups,
            List<List<TBrokerFileStatus>> fileStatusesPerGroup,
            List<Column> targetBaseSchema) {
        return new BrokerLoadScanContext(new BrokerDesc(Map.of()), fileGroups, fileStatusesPerGroup,
                Mockito.mock(ComputeResource.class), "UTC", targetBaseSchema, Map.of(), Map.of(), List.of(),
                SampleSessionSemantics.NONE, null, List.of(), List.of(), null, List.of());
    }

    /** An {@code ImportColumnDesc} that only names a source field (expr == null -> isColumn()). */
    private static ImportColumnDesc identityColumn(String columnName) {
        return new ImportColumnDesc(columnName);
    }

    /** A request carrying one visible rollup that sorts by {@code rollup_key}. */
    private static SampleRequest rollupRequest(BrokerLoadScanContext scanContext) {
        return new SampleRequest(
                scanContext,
                List.of(bigintColumn("sort_key")),
                List.of(new SecondaryIndexSpec(/*indexMetaId=*/ 1001L,
                        List.of(bigintColumn("rollup_key")))),
                /*partitionSourceColumns=*/ List.of(),
                /*sampleByteLimit=*/ Long.MAX_VALUE,
                /*seed=*/ 0L);
    }

    /** A request whose target is partitioned by {@code dt}, so the sub-query projects it. */
    private static SampleRequest partitionedRequest(
            BrokerDesc brokerDesc,
            List<BrokerFileGroup> fileGroups,
            List<List<TBrokerFileStatus>> fileStatusesPerGroup) {
        return new SampleRequest(
                new BrokerLoadScanContext(brokerDesc, fileGroups, fileStatusesPerGroup,
                        Mockito.mock(ComputeResource.class), "UTC"),
                List.of(bigintColumn("sort_key")),
                List.of(new Column("dt", VarcharType.VARCHAR)),
                /*sampleByteLimit=*/ Long.MAX_VALUE,
                /*seed=*/ 0L);
    }

    private static BrokerFileGroup mockFileGroup(String fileFormat) {
        BrokerFileGroup fileGroup = Mockito.mock(BrokerFileGroup.class);
        Mockito.when(fileGroup.getFileFormat()).thenReturn(fileFormat);
        return fileGroup;
    }

    private static SampleRequest bigintRequest(
            BrokerDesc brokerDesc,
            List<BrokerFileGroup> fileGroups,
            List<List<TBrokerFileStatus>> fileStatusesPerGroup) {
        return new SampleRequest(
                new BrokerLoadScanContext(brokerDesc, fileGroups, fileStatusesPerGroup,
                        Mockito.mock(ComputeResource.class), "UTC"),
                List.of(bigintColumn("sort_key")),
                /*sampleByteLimit=*/ Long.MAX_VALUE,
                /*seed=*/ 0L);
    }

    // ---- generated sampled columns ----

    private static final Column ACCOUNT_ID = bigintColumn("account_id");
    private static final Column TENANT_ID = bigintColumn("tenant_id");
    private static final Column ACTIVITY_MONTH = activityMonth();

    private static BrokerLoadScanContext generatedColumnScanContext(
            List<BrokerFileGroup> fileGroups, List<List<TBrokerFileStatus>> fileStatusesPerGroup,
            List<Column> targetBaseSchema) {
        return new BrokerLoadScanContext(new BrokerDesc(Map.of()), fileGroups, fileStatusesPerGroup,
                Mockito.mock(ComputeResource.class), "UTC", targetBaseSchema,
                Map.of(), Map.of("activity_date_month", MONTH_SQL), List.of(ACTIVITY_DATE), SampleSessionSemantics.NONE,
                null, List.of(), List.of(), null, List.of());
    }

    /** A sample of one parquet file for the generated-column target, whose scan context carries no base schema. */
    private static SampleRequest generatedRequest(BrokerFileGroup fileGroup, List<Column> sortKey,
                                                  List<SecondaryIndexSpec> rollups, List<Column> partitionColumns) {
        return new SampleRequest(generatedColumnScanContext(List.of(fileGroup),
                List.of(List.of(brokerFileStatus("s3://b/x.parquet", 1024L))), List.of()),
                sortKey, rollups, partitionColumns, /*sampleByteLimit=*/ Long.MAX_VALUE, /*seed=*/ 0L);
    }

    private static StringBuilder runCapturingSql(SampleRequest request) throws Exception {
        StringBuilder capturedSql = new StringBuilder();
        new BrokerLoadSampleSubqueryExecutor((sql, computeResource, ignoredQueryTimeoutSeconds) -> {
            capturedSql.append(sql);
            return List.of();
        }).execute(request);
        return capturedSql;
    }

    @Test
    void theScanContextsSessionSemanticsReachTheRunner() throws Exception {
        SampleSessionSemantics semantics = new SampleSessionSemantics(SqlModeHelper.MODE_DEFAULT,
                Map.of(SessionVariable.TIME_ZONE, "Asia/Shanghai"));
        BrokerLoadScanContext scanContext = new BrokerLoadScanContext(new BrokerDesc(Map.of()),
                List.of(mockFileGroup("parquet")), List.of(List.of(brokerFileStatus("s3://b/x.parquet", 1024L))),
                Mockito.mock(ComputeResource.class), "Asia/Shanghai", List.of(), Map.of(), Map.of(), List.of(),
                semantics, null, List.of(), List.of(), null, List.of());
        PresplitTestSupport.SemanticsRecordingRunner runner = new PresplitTestSupport.SemanticsRecordingRunner();

        new BrokerLoadSampleSubqueryExecutor(runner).execute(
                new SampleRequest(scanContext, List.of(bigintColumn("sort_key")), Long.MAX_VALUE, 0L));

        Assertions.assertEquals(List.of(semantics), runner.received);
    }

    @Test
    void generatedRollupSortKeyIsProjectedAsItsExpression() throws Exception {
        StringBuilder sql = runCapturingSql(generatedRequest(mockFileGroup("parquet"), List.of(ACCOUNT_ID),
                List.of(new SecondaryIndexSpec(/*indexMetaId=*/ 1001L, List.of(ACTIVITY_MONTH, ACCOUNT_ID))), List.of()));

        Assertions.assertTrue(sql.toString().startsWith(
                "SELECT /*+ SET_VAR(time_zone='UTC') */ `account_id`, CAST(" + MONTH_SQL + " AS datetime), `account_id` "
                        + "FROM FILES("), sql.toString());
    }

    @Test
    void csvSchemaDeclaresTheColumnsAGeneratedColumnReads() throws Exception {
        // No COLUMNS list: the file's fields are the non-generated base columns in order, and activity_date
        // -- read by the generated partition column -- must be declared with its own type.
        StringBuilder sql = runCapturingSql(new SampleRequest(
                generatedColumnScanContext(List.of(csvFileGroup()),
                        List.of(List.of(brokerFileStatus("s3://b/x.csv", 1024L))),
                        List.of(ACCOUNT_ID, ACTIVITY_DATE, TENANT_ID, ACTIVITY_MONTH)),
                List.of(ACCOUNT_ID), List.of(TENANT_ID, ACTIVITY_MONTH),
                /*sampleByteLimit=*/ Long.MAX_VALUE, /*seed=*/ 0L));

        Assertions.assertEquals("`account_id` bigint(20), `activity_date` datetime, `tenant_id` bigint(20)",
                capturedFilesSchema(sql.toString()));
    }

    @Test
    void columnsListNeedNotNameAGeneratedSortKeyColumn() throws Exception {
        // A COLUMNS list can never name a generated column; its inputs are what the load reads.
        BrokerFileGroup fileGroup = mockFileGroup("parquet");
        Mockito.when(fileGroup.getColumnExprList())
                .thenReturn(List.of(identityColumn("account_id"), identityColumn("activity_date")));

        StringBuilder sql = runCapturingSql(generatedRequest(fileGroup, List.of(ACTIVITY_MONTH, ACCOUNT_ID), List.of(),
                List.of()));

        Assertions.assertTrue(sql.toString().startsWith(
                "SELECT /*+ SET_VAR(time_zone='UTC') */ CAST(" + MONTH_SQL + " AS datetime), `account_id` FROM FILES("),
                sql.toString());
    }

    @Test
    void columnsListNeedNotNameAGeneratedPartitionColumn() throws Exception {
        // COLUMNS (account_id, activity_date, tenant_id) on a table partitioned by (tenant_id, activity_date_month):
        // the list can never name the generated column, which the load computes from activity_date.
        BrokerFileGroup fileGroup = mockFileGroup("parquet");
        Mockito.when(fileGroup.getColumnExprList()).thenReturn(List.of(identityColumn("account_id"),
                identityColumn("activity_date"), identityColumn("tenant_id")));

        StringBuilder sql = runCapturingSql(generatedRequest(fileGroup, List.of(ACCOUNT_ID), List.of(),
                List.of(TENANT_ID, ACTIVITY_MONTH)));

        Assertions.assertTrue(sql.toString().startsWith(
                "SELECT /*+ SET_VAR(time_zone='UTC') */ `account_id`, `tenant_id`, CAST(" + MONTH_SQL + " AS datetime) "
                        + "FROM FILES("), sql.toString());
    }

    @Test
    void columnsListNamingAPathPartitionColumnIsAccepted() throws Exception {
        // COLUMNS (sort_key, dt) COLUMNS FROM PATH AS (dt): the path column is part of the COLUMNS list.
        BrokerFileGroup fileGroup = mockFileGroup("parquet");
        Mockito.when(fileGroup.getColumnsFromPath()).thenReturn(List.of("dt"));
        Mockito.when(fileGroup.getColumnExprList())
                .thenReturn(List.of(identityColumn("sort_key"), identityColumn("dt")));

        Assertions.assertDoesNotThrow(() -> runCapturingSql(new SampleRequest(
                new BrokerLoadScanContext(new BrokerDesc(Map.of()), List.of(fileGroup),
                        List.of(List.of(brokerFileStatus("s3://b/dt=20260921/x.parquet", 1024L))),
                        Mockito.mock(ComputeResource.class), "UTC"),
                List.of(bigintColumn("sort_key")), List.of(new Column("dt", VarcharType.VARCHAR)),
                /*sampleByteLimit=*/ Long.MAX_VALUE, /*seed=*/ 0L)));
    }

    // ---- the column mapping the hook resolved into the scan context ----

    private static final Column V = bigintColumn("v");

    /** A scan context carrying the mapping the hook resolved: default constants, expressions and the WHERE. */
    private static BrokerLoadScanContext mappedContext(
            List<BrokerFileGroup> fileGroups, List<List<TBrokerFileStatus>> fileStatusesPerGroup,
            Map<String, String> constants, Map<String, String> expressions, String where, List<Column> whereInputColumns) {
        return mappedContext(fileGroups, fileStatusesPerGroup, constants, expressions, where, whereInputColumns,
                List.of(), List.of());
    }

    /** {@link #mappedContext} that also lists the path-fed keys and the sampled columns no file feeds. */
    private static BrokerLoadScanContext mappedContext(
            List<BrokerFileGroup> fileGroups, List<List<TBrokerFileStatus>> fileStatusesPerGroup,
            Map<String, String> constants, Map<String, String> expressions, String where, List<Column> whereInputColumns,
            List<String> pathKeyColumns, List<String> sampledColumnsNotReadFromFiles) {
        return new BrokerLoadScanContext(new BrokerDesc(Map.of()), fileGroups, fileStatusesPerGroup,
                Mockito.mock(ComputeResource.class), "UTC", List.of(), constants, expressions, List.of(),
                SampleSessionSemantics.NONE, where, whereInputColumns, pathKeyColumns, null,
                sampledColumnsNotReadFromFiles);
    }

    private static List<List<TBrokerFileStatus>> oneFile(String path) {
        return List.of(List.of(brokerFileStatus(path, 1024L)));
    }

    private static BrokerLoadSampleSubqueryExecutor idleExecutor() {
        return new BrokerLoadSampleSubqueryExecutor((sql, computeResource, ignoredQueryTimeoutSeconds) -> List.of());
    }

    @Test
    void theScanContextsWhereReachesTheSource() throws Exception {
        SampleRequest request = new SampleRequest(mappedContext(List.of(mockFileGroup("parquet")),
                oneFile("s3://b/x.parquet"), Map.of(), Map.of(), "`v` > 0", List.of(V)),
                List.of(bigintColumn("sort_key")), Long.MAX_VALUE, 0L);

        Assertions.assertEquals("`v` > 0", idleExecutor().resolveSource(request).wherePredicateSqlOrNull());
    }

    @Test
    void aCarriedFormatDeclineStopsTheDataTierBeforeAnyFilesQuery() {
        // FORMAT AS 'csv' on a .parquet file: the load reads it as Parquet, which a csv FILES call would not.
        BrokerLoadScanContext scanContext = new BrokerLoadScanContext(new BrokerDesc(Map.of()), List.of(csvFileGroup()),
                oneFile("s3://bucket/f.parquet"), Mockito.mock(ComputeResource.class), "UTC",
                List.of(bigintColumn("sort_key")), Map.of(), Map.of(), List.of(), SampleSessionSemantics.NONE, null,
                List.of(), List.of(), "files of more than one format", List.of());
        StringBuilder capturedSql = new StringBuilder();
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                (sql, computeResource, ignoredQueryTimeoutSeconds) -> {
                    capturedSql.append(sql);
                    return List.of();
                });
        SampleRequest request = new SampleRequest(scanContext, List.of(bigintColumn("sort_key")), Long.MAX_VALUE, 0L);

        PreSplitSourceUnsupportedException thrown = Assertions.assertThrows(PreSplitSourceUnsupportedException.class,
                () -> executor.execute(request));
        Assertions.assertEquals(SkipReason.UNSUPPORTED_LOAD_SOURCE, thrown.reason());
        Assertions.assertTrue(thrown.getMessage().contains("files of more than one format"), thrown.getMessage());
        Assertions.assertEquals(0, capturedSql.length(), "no FILES query was built or run");
    }

    @Test
    void fileGroupMappingsAreLeftToTheHook() throws Exception {
        // A group WHERE, a negative load and a SET entry on the sort key: the executor reads none of them from the
        // group, only what the hook resolved into the scan context, whose WHERE is null here.
        BrokerFileGroup fileGroup = mockFileGroup("parquet");
        Mockito.when(fileGroup.getWhereExpr()).thenReturn(Mockito.mock(Expr.class));
        Mockito.when(fileGroup.isNegative()).thenReturn(true);
        Mockito.when(fileGroup.getColumnExprList())
                .thenReturn(List.of(new ImportColumnDesc("sort_key", Mockito.mock(Expr.class))));
        SampleRequest request = new SampleRequest(mappedContext(List.of(fileGroup), oneFile("s3://b/x.parquet"),
                Map.of(), Map.of(), null, List.of()), List.of(bigintColumn("sort_key")), Long.MAX_VALUE, 0L);

        Assertions.assertNull(idleExecutor().resolveSource(request).wherePredicateSqlOrNull());
    }

    @Test
    void aSortKeyReadFromThePathIsProjectedAsACastOfThePathColumn() throws Exception {
        // COLUMNS (rollup_key) COLUMNS FROM PATH AS (sort_key): the sample still reads rollup_key from the files.
        BrokerFileGroup fileGroup = mockFileGroup("parquet");
        Mockito.when(fileGroup.getColumnsFromPath()).thenReturn(List.of("sort_key"));
        Mockito.when(fileGroup.getColumnExprList())
                .thenReturn(List.of(identityColumn("rollup_key"), identityColumn("sort_key")));
        SampleRequest request = rollupRequest(mappedContext(List.of(fileGroup), oneFile("s3://b/sort_key=7/x.parquet"),
                Map.of(), Map.of("sort_key", "`sort_key`"), null, List.of()));

        Assertions.assertEquals(List.of("CAST(`sort_key` AS bigint(20))"),
                idleExecutor().resolveSampleSpec(request).sortKeyProjectionIdents());
    }

    @Test
    void aDefaultFilledSortKeyIsProjectedAsItsConstant() throws Exception {
        // COLUMNS (payload, rollup_key) omits sort_key, which the load fills with its default; the sample still
        // reads rollup_key from the files.
        BrokerFileGroup fileGroup = mockFileGroup("parquet");
        Mockito.when(fileGroup.getColumnExprList())
                .thenReturn(List.of(identityColumn("payload"), identityColumn("rollup_key")));
        SampleRequest request = rollupRequest(mappedContext(List.of(fileGroup), oneFile("s3://b/x.parquet"),
                Map.of("sort_key", "'7'"), Map.of(), null, List.of()));

        Assertions.assertEquals(List.of("CAST('7' AS bigint(20))"),
                idleExecutor().resolveSampleSpec(request).sortKeyProjectionIdents());
    }

    @Test
    void aPartitionColumnTheLoadFillsWithItsDefaultStillSamplesAFileSubset() throws Exception {
        // A default puts every row in one partition, so the files a subset leaves out cannot hold another one.
        Config.tablet_pre_split_data_tier_scan_byte_limit = 3 * GIB;
        Config.tablet_pre_split_data_tier_min_scan_files = 1;
        List<TBrokerFileStatus> files = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            files.add(brokerFileStatus("s3://bucket/f" + i + ".parquet", GIB));
        }
        SampleRequest request = new SampleRequest(mappedContext(List.of(mockFileGroup("parquet")), List.of(files),
                Map.of("dt", "'a'"), Map.of(), null, List.of()), List.of(bigintColumn("sort_key")),
                List.of(new Column("dt", VarcharType.VARCHAR)), Long.MAX_VALUE, 0L);

        Assertions.assertEquals("s3://bucket/f2.parquet,s3://bucket/f5.parquet,s3://bucket/f7.parquet",
                idleExecutor().resolveSource(request).filesProperties().get(TableFunctionTable.PROPERTY_PATH));
    }

    @Test
    void aCsvWhereColumnIsDeclaredAtItsTargetType() throws Exception {
        // COLUMNS (sort_key, v), where v is no key. Declared varchar(65533), v would reach the WHERE as text.
        BrokerFileGroup fileGroup = csvFileGroup();
        Mockito.when(fileGroup.getFileFieldNames()).thenReturn(List.of("sort_key", "v"));
        Mockito.when(fileGroup.getColumnExprList()).thenReturn(List.of(identityColumn("sort_key"), identityColumn("v")));
        SampleRequest request = new SampleRequest(mappedContext(List.of(fileGroup), oneFile("s3://b/x.csv"),
                Map.of(), Map.of(), "`v` > 0", List.of(V)), List.of(bigintColumn("sort_key")), Long.MAX_VALUE, 0L);

        Assertions.assertEquals("`sort_key` bigint(20), `v` bigint(20)",
                idleExecutor().resolveSource(request).filesProperties().get(TableFunctionTable.PROPERTY_SCHEMA));
    }

    @Test
    void aRequestWhoseKeysAreNotReadFromTheFilesIsDeclined() throws Exception {
        // COLUMNS (rollup_key, v) COLUMNS FROM PATH AS (sort_key). Once optimized, the WHERE reads no column of the
        // files, so it cannot keep one in the scan.
        BrokerFileGroup fileGroup = mockFileGroup("parquet");
        Mockito.when(fileGroup.getColumnsFromPath()).thenReturn(List.of("sort_key"));
        Mockito.when(fileGroup.getColumnExprList())
                .thenReturn(List.of(identityColumn("rollup_key"), identityColumn("v"), identityColumn("sort_key")));
        BrokerLoadScanContext scanContext = mappedContext(List.of(fileGroup), oneFile("s3://b/sort_key=7/x.parquet"),
                Map.of(), Map.of("sort_key", "`sort_key`"), "TRUE OR `v` > 0", List.of(V),
                List.of("sort_key"), List.of("sort_key"));
        AtomicInteger runnerCalls = new AtomicInteger();
        BrokerLoadSampleSubqueryExecutor executor = new BrokerLoadSampleSubqueryExecutor(
                (sql, computeResource, ignoredQueryTimeoutSeconds) -> {
                    runnerCalls.incrementAndGet();
                    return List.of();
                });

        // The base index's request, as the single-partition pipeline builds one per index.
        SampleRequest baseRequest = new SampleRequest(scanContext, List.of(bigintColumn("sort_key")), Long.MAX_VALUE, 0L);
        PreSplitSourceUnsupportedException thrown = Assertions.assertThrows(PreSplitSourceUnsupportedException.class,
                () -> executor.execute(baseRequest));
        Assertions.assertEquals(SkipReason.UNSUPPORTED_LOAD_SOURCE, thrown.reason());
        Assertions.assertEquals(0, runnerCalls.get());

        // The rollup's request reads rollup_key from the files, and so does a request that carries both keys.
        executor.execute(new SampleRequest(scanContext, List.of(bigintColumn("rollup_key")), Long.MAX_VALUE, 0L));
        Assertions.assertEquals(1, runnerCalls.get());
        executor.execute(rollupRequest(scanContext));
        Assertions.assertEquals(2, runnerCalls.get());
    }

    @Test
    void aParquetSampleDeclaresExactlyThePhysicalFieldsItReads() throws Exception {
        // COLUMNS (Sort_Key, v) COLUMNS FROM PATH AS (p), partitioned by p. The file also holds a physical field p
        // whose value differs from the path's: FILES must not declare it, or it would reject the duplicate p. The
        // SELECT still names `sort_key`, which FILES resolves against `Sort_Key` without regard to case.
        BrokerFileGroup fileGroup = mockFileGroup("parquet");
        Mockito.when(fileGroup.getColumnsFromPath()).thenReturn(List.of("p"));
        Mockito.when(fileGroup.getColumnExprList())
                .thenReturn(List.of(identityColumn("Sort_Key"), identityColumn("v"), identityColumn("p")));
        SampleRequest request = new SampleRequest(mappedContext(List.of(fileGroup), oneFile("s3://b/p=a/x.parquet"),
                Map.of(), Map.of(), "`v` > 0", List.of(V)), List.of(bigintColumn("sort_key")),
                List.of(new Column("p", new VarcharType(16))), Long.MAX_VALUE, 0L);

        Map<String, String> properties = idleExecutor().resolveSource(request).filesProperties();
        Assertions.assertEquals("`Sort_Key` bigint(20), `v` bigint(20)", properties.get(TableFunctionTable.PROPERTY_SCHEMA));
        Assertions.assertEquals("p", properties.get(TableFunctionTable.PROPERTY_COLUMNS_FROM_PATH));
    }

    @Test
    void aParquetSampleLeavesDefaultFilledAndPathKeysOutOfTheSchema() throws Exception {
        // Sort key (sort_key, b, p) and COLUMNS (sort_key) COLUMNS FROM PATH AS (p): b takes its default.
        BrokerFileGroup fileGroup = mockFileGroup("parquet");
        Mockito.when(fileGroup.getColumnsFromPath()).thenReturn(List.of("p"));
        Mockito.when(fileGroup.getColumnExprList()).thenReturn(List.of(identityColumn("sort_key"), identityColumn("p")));
        SampleRequest request = new SampleRequest(mappedContext(List.of(fileGroup), oneFile("s3://b/p=a/x.parquet"),
                Map.of("b", "'7'"), Map.of("p", "`p`"), null, List.of()),
                List.of(bigintColumn("sort_key"), bigintColumn("b"), new Column("p", new VarcharType(16))),
                Long.MAX_VALUE, 0L);

        Assertions.assertEquals("`sort_key` bigint(20)",
                idleExecutor().resolveSource(request).filesProperties().get(TableFunctionTable.PROPERTY_SCHEMA));
    }

    /** Fifteen 1 GiB files under p=a and one 64 MiB file under p=b, all under dt=1. */
    private static List<TBrokerFileStatus> unevenPathLayout() {
        List<TBrokerFileStatus> files = new ArrayList<>();
        for (int i = 0; i < 15; i++) {
            files.add(brokerFileStatus(String.format("s3://b/dt=1/p=a/f%02d.parquet", i), GIB));
        }
        files.add(brokerFileStatus("s3://b/dt=1/p=b/f0.parquet", 64L << 20));
        return files;
    }

    /** COLUMNS (k) COLUMNS FROM PATH AS (dt, p) into a table partitioned by dt and sorted by (p, k). */
    private static SampleRequest pathSortKeyRequest(List<String> pathKeyColumns) {
        BrokerFileGroup fileGroup = mockFileGroup("parquet");
        Mockito.when(fileGroup.getColumnsFromPath()).thenReturn(List.of("dt", "p"));
        Mockito.when(fileGroup.getColumnExprList())
                .thenReturn(List.of(identityColumn("k"), identityColumn("dt"), identityColumn("p")));
        return new SampleRequest(mappedContext(List.of(fileGroup), List.of(unevenPathLayout()), Map.of(),
                Map.of("p", "`p`"), null, List.of(), pathKeyColumns, List.of()),
                List.of(new Column("p", new VarcharType(16)), bigintColumn("k")),
                List.of(new Column("dt", new VarcharType(8))), Long.MAX_VALUE, 0L);
    }

    @Test
    void aPathKeyIsDeclinedWhenOnlyAFileSubsetIsScanned() {
        Config.tablet_pre_split_data_tier_scan_byte_limit = 4 * GIB;
        Config.tablet_pre_split_data_tier_min_scan_files = 1;

        PreSplitProfile profile = new PreSplitProfile();
        try (PreSplitProfile.Scope ignored = PreSplitProfile.startAttempt(profile, LoadKind.BROKER_LOAD)) {
            PreSplitSourceUnsupportedException thrown = Assertions.assertThrows(
                    PreSplitSourceUnsupportedException.class,
                    () -> idleExecutor().resolveSource(pathSortKeyRequest(List.of("p"))));
            Assertions.assertEquals(SkipReason.UNSUPPORTED_LOAD_SOURCE, thrown.reason());
        }
        // The declined subset is never scanned, so the profile lists no file selection for it.
        Assertions.assertNull(profile.toRuntimeProfile().getInfoString("DataTierFileSelection"));
    }

    @Test
    void aPathKeyIsAdmittedWhenEveryFileIsScanned() throws Exception {
        Config.tablet_pre_split_data_tier_scan_byte_limit = 32 * GIB;
        Config.tablet_pre_split_data_tier_min_scan_files = 1;

        String paths = idleExecutor().resolveSource(pathSortKeyRequest(List.of("p")))
                .filesProperties().get(TableFunctionTable.PROPERTY_PATH);
        Assertions.assertEquals(16, paths.split(",").length, paths);
    }

    @Test
    void aFileSubsetIsKeptWhenNoKeyComesFromThePath() throws Exception {
        // As for a LIST partition on p: each path value is its own partition, so the hook lists no path key.
        Config.tablet_pre_split_data_tier_scan_byte_limit = 4 * GIB;
        Config.tablet_pre_split_data_tier_min_scan_files = 1;

        String paths = idleExecutor().resolveSource(pathSortKeyRequest(List.of()))
                .filesProperties().get(TableFunctionTable.PROPERTY_PATH);
        Assertions.assertEquals(4, paths.split(",").length, paths);
        Assertions.assertFalse(paths.contains("/p=b/"), paths);
    }
}
