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

package com.starrocks.persist.image;

import java.util.Objects;

/**
 * Identifies one section of a format-v3 image. The numeric value is what goes into
 * {@code IndexEntryPB.type}; the name only serves logging.
 *
 * <p>Values are assigned from per-module ranges and are never reused. The open-source
 * range is [1, 20000); enterprise sections extend this class and use [20001, ...), the
 * same convention as {@code SRMetaBlockID}. The value space is independent of
 * {@code SRMetaBlockID}: a v2 block may map to several v3 sections.
 */
public class SectionId {
    public static final SectionId INVALID = new SectionId(0, "INVALID");
    public static final SectionId NODE_MGR = new SectionId(10, "NODE_MGR");
    public static final SectionId LOCAL_METASTORE_DB = new SectionId(20, "LOCAL_METASTORE_DB");
    public static final SectionId LOCAL_METASTORE_TABLE = new SectionId(21, "LOCAL_METASTORE_TABLE");
    public static final SectionId LOCAL_METASTORE_PARTITION = new SectionId(22, "LOCAL_METASTORE_PARTITION");
    public static final SectionId CATALOG_RECYCLE_BIN_DB = new SectionId(40, "CATALOG_RECYCLE_BIN_DB");
    public static final SectionId CATALOG_RECYCLE_BIN_TABLE = new SectionId(41, "CATALOG_RECYCLE_BIN_TABLE");
    public static final SectionId CATALOG_RECYCLE_BIN_PARTITION = new SectionId(42, "CATALOG_RECYCLE_BIN_PARTITION");
    public static final SectionId CATALOG_RECYCLE_BIN_INDEX = new SectionId(43, "CATALOG_RECYCLE_BIN_INDEX");
    public static final SectionId VARIABLE_MGR = new SectionId(50, "VARIABLE_MGR");
    public static final SectionId RESOURCE_MGR = new SectionId(60, "RESOURCE_MGR");
    public static final SectionId EXPORT_MGR = new SectionId(70, "EXPORT_MGR");
    public static final SectionId GLOBAL_TRANSACTION_MGR = new SectionId(90, "GLOBAL_TRANSACTION_MGR");
    public static final SectionId COLOCATE_TABLE_INDEX = new SectionId(100, "COLOCATE_TABLE_INDEX");
    public static final SectionId ROUTINE_LOAD_MGR = new SectionId(110, "ROUTINE_LOAD_MGR");
    public static final SectionId LOAD_MGR = new SectionId(120, "LOAD_MGR");
    public static final SectionId SMALL_FILE_MGR = new SectionId(130, "SMALL_FILE_MGR");
    public static final SectionId DELETE_MGR = new SectionId(150, "DELETE_MGR");
    public static final SectionId ANALYZE_JOB = new SectionId(160, "ANALYZE_JOB");
    public static final SectionId ANALYZE_STATUS = new SectionId(161, "ANALYZE_STATUS");
    public static final SectionId ANALYZE_BASIC_STATS = new SectionId(162, "ANALYZE_BASIC_STATS");
    public static final SectionId ANALYZE_HISTOGRAM_STATS = new SectionId(163, "ANALYZE_HISTOGRAM_STATS");
    public static final SectionId ANALYZE_EXTERNAL_BASIC_STATS = new SectionId(164, "ANALYZE_EXTERNAL_BASIC_STATS");
    public static final SectionId ANALYZE_EXTERNAL_HISTOGRAM_STATS = new SectionId(165, "ANALYZE_EXTERNAL_HISTOGRAM_STATS");
    public static final SectionId ANALYZE_MULTI_COLUMN_STATS = new SectionId(166, "ANALYZE_MULTI_COLUMN_STATS");
    public static final SectionId RESOURCE_GROUP_MGR = new SectionId(170, "RESOURCE_GROUP_MGR");
    public static final SectionId TASK = new SectionId(200, "TASK");
    public static final SectionId TASK_RUN_STATUS = new SectionId(201, "TASK_RUN_STATUS");
    public static final SectionId CATALOG_MGR = new SectionId(210, "CATALOG_MGR");
    public static final SectionId INSERT_OVERWRITE_JOB = new SectionId(220, "INSERT_OVERWRITE_JOB");
    public static final SectionId INSERT_OVERWRITE_TABLE_JOBS = new SectionId(221, "INSERT_OVERWRITE_TABLE_JOBS");
    public static final SectionId COMPACTION_MGR = new SectionId(230, "COMPACTION_MGR");
    public static final SectionId STREAM_LOAD_TASK = new SectionId(240, "STREAM_LOAD_TASK");
    public static final SectionId STREAM_LOAD_MULTI_STMT_TASK = new SectionId(241, "STREAM_LOAD_MULTI_STMT_TASK");
    public static final SectionId MATERIALIZED_VIEW_MGR = new SectionId(250, "MATERIALIZED_VIEW_MGR");
    public static final SectionId GLOBAL_FUNCTION_MGR = new SectionId(260, "GLOBAL_FUNCTION_MGR");
    public static final SectionId DICTIONARY_MGR = new SectionId(280, "DICTIONARY_MGR");
    public static final SectionId DICTIONARY_NAME = new SectionId(281, "DICTIONARY_NAME");
    public static final SectionId PIPE_MGR = new SectionId(310, "PIPE_MGR");
    public static final SectionId HISTORICAL_NODE_MGR = new SectionId(350, "HISTORICAL_NODE_MGR");
    public static final SectionId GTID_GENERATOR = new SectionId(400, "GTID_GENERATOR");

    private final int value;
    private final String name;

    protected SectionId(int value, String name) {
        this.value = value;
        this.name = Objects.requireNonNull(name, "name");
    }

    public int getValue() {
        return value;
    }

    public String getName() {
        return name;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof SectionId && ((SectionId) o).value == value;
    }

    @Override
    public int hashCode() {
        return value;
    }

    @Override
    public String toString() {
        return name + "(" + value + ")";
    }
}
