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


package com.starrocks.sql.ast;

import com.google.common.base.Strings;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.Pair;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.LogUtil;
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.common.util.Util;
import com.starrocks.load.RoutineLoadDesc;
import com.starrocks.load.routineload.KafkaProgress;
import com.starrocks.load.routineload.LoadDataSourceType;
import com.starrocks.load.routineload.PulsarRoutineLoadJob;
import com.starrocks.load.routineload.RoutineLoadExecutionMode;
import com.starrocks.load.routineload.RoutineLoadJob;
import com.starrocks.load.routineload.RoutineLoadPropertyNames;
import com.starrocks.persist.OriginStatementInfo;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.sql.ast.expression.Expr;
import com.starrocks.sql.ast.expression.Subquery;
import com.starrocks.sql.parser.NodePosition;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Predicate;
import java.util.regex.Pattern;

/*
 Create routine Load statement,  continually load data from a streaming app

 syntax:
      CREATE ROUTINE LOAD [database.]name on table
      [load properties]
      [PROPERTIES
      (
          desired_concurrent_number = xxx,
          max_error_number = xxx,
          k1 = v1,
          ...
          kn = vn
      )]
      FROM type of routine load
      [(
          k1 = v1,
          ...
          kn = vn
      )]

      load properties:
          load property [[,] load property] ...

      load property:
          column separator | columns_mapping | partitions | where

      column separator:
          COLUMNS TERMINATED BY xxx
      columns_mapping:
          COLUMNS (c1, c2, c3 = c1 + c2)
      partitions:
          PARTITIONS (p1, p2, p3)
      where:
          WHERE c1 > 1

      type of routine load:
          KAFKA,
          PULSAR
*/
public class CreateRoutineLoadStmt extends DdlStmt {
    private static final Logger LOG = LogManager.getLogger(CreateRoutineLoadStmt.class);

    // routine load properties
    public static final String DESIRED_CONCURRENT_NUMBER_PROPERTY = "desired_concurrent_number";
    // max error number in ten thousand records
    public static final String MAX_ERROR_NUMBER_PROPERTY = "max_error_number";
    // The maximum error rate that can be tolerated in a batch of data. 
    // If the error rate exceeds this, the job will be paused.
    public static final String MAX_FILTER_RATIO_PROPERTY = "max_filter_ratio";

    public static final String MAX_BATCH_INTERVAL_SEC_PROPERTY = "max_batch_interval";
    public static final String MAX_BATCH_ROWS_PROPERTY = "max_batch_rows";
    public static final String MAX_BATCH_SIZE_PROPERTY = "max_batch_size";  // deprecated
    public static final String TASK_CONSUME_SECOND = "task_consume_second";
    public static final String TASK_TIMEOUT_SECOND = "task_timeout_second";
    public static final int TASK_TIMEOUT_SECOND_TASK_CONSUME_SECOND_RATIO = 4;
    public static final String LOG_REJECTED_RECORD_NUM_PROPERTY = "log_rejected_record_num";

    // the value is csv or json, default is csv
    public static final String FORMAT = "format";
    public static final String STRIP_OUTER_ARRAY = "strip_outer_array";
    public static final String JSONPATHS = "jsonpaths";
    public static final String JSONROOT = "json_root";
    public static final String ENVELOPE = "envelope";
    public static final String ENVELOPE_DEBEZIUM = "debezium";

    // csv properties
    public static final String TRIMSPACE = "trim_space";
    public static final String ENCLOSE = "enclose";
    public static final String ESCAPE = "escape";

    public static final String PAUSE_ON_FATAL_PARSE_ERROR = "pause_on_fatal_parse_error";

    // kafka type properties
    public static final String KAFKA_BROKER_LIST_PROPERTY = "kafka_broker_list";
    public static final String KAFKA_TOPIC_PROPERTY = "kafka_topic";
    // optional
    public static final String KAFKA_PARTITIONS_PROPERTY = "kafka_partitions";
    public static final String KAFKA_OFFSETS_PROPERTY = "kafka_offsets";
    public static final String KAFKA_DEFAULT_OFFSETS = "kafka_default_offsets";
    // when "true", kafka_partitions/kafka_offsets only seed the starting offsets and the job
    // keeps discovering new partitions from the broker instead of pinning the partition list
    public static final String KAFKA_PARTITION_DISCOVERY = "kafka_partition_discovery";
    // optional
    public static final String CONFLUENT_SCHEMA_REGISTRY_URL = "confluent.schema.registry.url";

    // pulsar type properties
    public static final String PULSAR_SERVICE_URL_PROPERTY = "pulsar_service_url";
    public static final String PULSAR_TOPIC_PROPERTY = "pulsar_topic";
    public static final String PULSAR_SUBSCRIPTION_PROPERTY = "pulsar_subscription";
    // optional
    public static final String PULSAR_PARTITIONS_PROPERTY = "pulsar_partitions";
    public static final String PULSAR_INITIAL_POSITIONS_PROPERTY = "pulsar_initial_positions";
    public static final String PULSAR_DEFAULT_INITIAL_POSITION = "pulsar_default_initial_position";

    private static final String NAME_TYPE = "ROUTINE LOAD NAME";
    // from: https://github.com/apache/kafka/blob/trunk/clients/src/main/java/org/apache/kafka/common/utils/Utils.java#L97
    private static final String ENDPOINT_REGEX = ".*?\\[?([0-9a-zA-Z\\-%._:]*)\\]?:(\\d+)";

    private static final ImmutableSet<String> PROPERTIES_SET = new ImmutableSet.Builder<String>()
            .add(DESIRED_CONCURRENT_NUMBER_PROPERTY)
            .add(MAX_ERROR_NUMBER_PROPERTY)
            .add(MAX_FILTER_RATIO_PROPERTY)
            .add(MAX_BATCH_INTERVAL_SEC_PROPERTY)
            .add(MAX_BATCH_ROWS_PROPERTY)
            .add(MAX_BATCH_SIZE_PROPERTY)
            .add(PAUSE_ON_FATAL_PARSE_ERROR)
            .add(FORMAT)
            .add(JSONPATHS)
            .add(STRIP_OUTER_ARRAY)
            .add(JSONROOT)
            .add(ENVELOPE)
            .add(LoadStmt.STRICT_MODE)
            .add(LoadStmt.TIMEZONE)
            .add(LoadStmt.PARTIAL_UPDATE)
            .add(LoadStmt.MERGE_CONDITION)
            .add(TRIMSPACE)
            .add(ENCLOSE)
            .add(ESCAPE)
            .add(LOG_REJECTED_RECORD_NUM_PROPERTY)
            .add(TASK_CONSUME_SECOND)
            .add(TASK_TIMEOUT_SECOND)
            .add(PropertyAnalyzer.PROPERTIES_WAREHOUSE)
            .addAll(RoutineLoadPropertyNames.LEGACY_NAMES.keySet())
            .add(RoutineLoadExecutionMode.PROPERTY)
            .build();

    private static final ImmutableSet<String> KAFKA_PROPERTIES_SET = new ImmutableSet.Builder<String>()
            .add(KAFKA_BROKER_LIST_PROPERTY)
            .add(KAFKA_TOPIC_PROPERTY)
            .add(KAFKA_PARTITIONS_PROPERTY)
            .add(KAFKA_OFFSETS_PROPERTY)
            .add(CONFLUENT_SCHEMA_REGISTRY_URL)
            .build();

    private static final ImmutableSet<String> PULSAR_PROPERTIES_SET = new ImmutableSet.Builder<String>()
            .add(PULSAR_SERVICE_URL_PROPERTY)
            .add(PULSAR_TOPIC_PROPERTY)
            .add(PULSAR_SUBSCRIPTION_PROPERTY)
            .add(PULSAR_PARTITIONS_PROPERTY)
            .add(PULSAR_INITIAL_POSITIONS_PROPERTY)
            .build();

    private String confluentSchemaRegistryUrl;
    private LabelName labelName;
    private final String tableName;
    private final List<ParseNode> loadPropertyList;
    private final Map<String, String> jobProperties;
    private final String typeName;
    private final Map<String, String> dataSourceProperties;

    // the following variables will be initialized after analyze
    // -1 as unset, the default value will set in RoutineLoadJob
    private String name;
    private String dbName;
    private RoutineLoadDesc routineLoadDesc;
    private int desiredConcurrentNum = 1;
    private long maxErrorNum = -1;
    private double maxFilterRatio = 1;
    private long maxBatchIntervalS = -1;
    private long maxBatchRows = -1;
    private long taskConsumeSecond;
    private long taskTimeoutSecond;
    // the descriptive property names the statement used, with normalized values; see RoutineLoadPropertyNames
    private Map<String, String> descriptivePropertyValues = Maps.newHashMap();
    private RoutineLoadExecutionMode executionMode = RoutineLoadExecutionMode.CLASSIC;
    private long logRejectedRecordNum = 0;
    private boolean strictMode = true;
    private String timezone = TimeUtils.DEFAULT_TIME_ZONE;
    private boolean partialUpdate = false;
    private String mergeConditionStr;
    private String partialUpdateMode = "row";
    private boolean pauseOnFatalParseError = RoutineLoadJob.DEFAULT_PAUSE_ON_FATAL_PARSE_ERROR;
    /**
     * RoutineLoad support json data.
     * Require Params:
     * 1) dataFormat = "json"
     * 2) jsonPaths = "$.XXX.xxx"
     */
    private String format = ""; //default is csv.
    private String jsonPaths = "";
    private String jsonRoot = ""; // MUST be a jsonpath string
    private boolean stripOuterArray = false;
    private String envelope = "";

    // for csv
    private boolean trimspace = false;
    private byte enclose = 0;
    private byte escape = 0;

    // kafka related properties
    private String kafkaBrokerList;
    private String kafkaTopic;
    // pair<partition id, offset>
    private List<Pair<Integer, Long>> kafkaPartitionOffsets = Lists.newArrayList();

    // custom kafka property map<key, value>
    private Map<String, String> customKafkaProperties = Maps.newHashMap();

    // analyzed from property.kafka_partition_discovery; when true the kafka_partitions list
    // only seeds the starting offsets instead of pinning the consumed partitions
    private boolean kafkaPartitionDiscovery = false;

    // pulsar related properties
    private String pulsarServiceUrl;
    private String pulsarTopic;
    private String pulsarSubscription;
    private List<String> pulsarPartitions = Lists.newArrayList();
    // pair<partition, position>, might be empty
    private List<Pair<String, Long>> pulsarPartitionInitialPositions = Lists.newArrayList();

    // custom pulsar property map<key, value>
    private Map<String, String> customPulsarProperties = Maps.newHashMap();

    public static final Predicate<Long> DESIRED_CONCURRENT_NUMBER_PRED = (v) -> v > 0L;
    public static final Predicate<Long> MAX_ERROR_NUMBER_PRED = (v) -> v >= 0L;
    public static final Predicate<Long> MAX_BATCH_ROWS_PRED = (v) -> v >= 200000;
    public static final Predicate<Long> LOG_REJECTED_RECORD_NUM_PRED = (v) -> v >= -1L;

    public CreateRoutineLoadStmt(LabelName labelName, String tableName, List<ParseNode> loadPropertyList,
                                 Map<String, String> jobProperties,
                                 String typeName, Map<String, String> dataSourceProperties) {
        this(labelName, tableName, loadPropertyList, jobProperties, typeName,
                dataSourceProperties, NodePosition.ZERO);
    }

    public CreateRoutineLoadStmt(LabelName labelName, String tableName, List<ParseNode> loadPropertyList,
                                 Map<String, String> jobProperties,
                                 String typeName, Map<String, String> dataSourceProperties,
                                 NodePosition pos) {
        super(pos);
        this.labelName = labelName;
        this.tableName = tableName;
        this.loadPropertyList = loadPropertyList;
        this.jobProperties = jobProperties == null ? Maps.newHashMap() : jobProperties;
        this.typeName = typeName.toUpperCase();
        this.dataSourceProperties = dataSourceProperties;
    }

    public String getConfluentSchemaRegistryUrl() {
        return confluentSchemaRegistryUrl;
    }

    public void setConfluentSchemaRegistryUrl(String confluentSchemaRegistryUrl) {
        this.confluentSchemaRegistryUrl = confluentSchemaRegistryUrl;
    }

    public long getTaskConsumeSecond() {
        return taskConsumeSecond;
    }

    public long getTaskTimeoutSecond() {
        return taskTimeoutSecond;
    }

    public Map<String, String> getDescriptivePropertyValues() {
        return descriptivePropertyValues;
    }

    public RoutineLoadExecutionMode getExecutionMode() {
        return executionMode;
    }

    public boolean isTrimspace() {
        return trimspace;
    }

    public byte getEnclose() {
        return enclose;
    }

    public byte getEscape() {
        return escape;
    }

    public LabelName getLabelName() {
        return this.labelName;
    }

    public void setLabelName(LabelName labelName) {
        this.labelName = labelName;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public String getDBName() {
        return dbName;
    }

    public void setDBName(String dbName) {
        this.dbName = dbName;
    }

    public String getTableName() {
        return tableName;
    }

    public String getTypeName() {
        return typeName;
    }

    public RoutineLoadDesc getRoutineLoadDesc() {
        return routineLoadDesc;
    }

    public void setRoutineLoadDesc(RoutineLoadDesc routineLoadDesc) {
        this.routineLoadDesc = routineLoadDesc;
    }

    public int getDesiredConcurrentNum() {
        return desiredConcurrentNum;
    }

    public long getMaxErrorNum() {
        return maxErrorNum;
    }

    public double getMaxFilterRatio() {
        return maxFilterRatio;
    }

    public long getMaxBatchIntervalS() {
        return maxBatchIntervalS;
    }

    public long getMaxBatchRows() {
        return maxBatchRows;
    }

    public long getLogRejectedRecordNum() {
        return logRejectedRecordNum;
    }

    public boolean isStrictMode() {
        return strictMode;
    }

    public String getTimezone() {
        return timezone;
    }

    public boolean isPartialUpdate() {
        return partialUpdate;
    }

    public String getPartialUpdateMode() {
        return partialUpdateMode;
    }

    public String getMergeConditionStr() {
        return mergeConditionStr;
    }

    public boolean isPauseOnFatalParseError() {
        return pauseOnFatalParseError;
    }

    public String getFormat() {
        return format;
    }

    public boolean isStripOuterArray() {
        return stripOuterArray;
    }

    public String getJsonPaths() {
        return jsonPaths;
    }

    public String getJsonRoot() {
        return jsonRoot;
    }

    public String getEnvelope() {
        return envelope;
    }

    public String getKafkaBrokerList() {
        return kafkaBrokerList;
    }

    public String getKafkaTopic() {
        return kafkaTopic;
    }

    public List<Pair<Integer, Long>> getKafkaPartitionOffsets() {
        return kafkaPartitionOffsets;
    }

    public Map<String, String> getCustomKafkaProperties() {
        return customKafkaProperties;
    }

    public boolean isKafkaPartitionDiscovery() {
        return kafkaPartitionDiscovery;
    }

    public String getPulsarServiceUrl() {
        return pulsarServiceUrl;
    }

    public String getPulsarTopic() {
        return pulsarTopic;
    }

    public String getPulsarSubscription() {
        return pulsarSubscription;
    }

    public List<String> getPulsarPartitions() {
        return pulsarPartitions;
    }

    public List<Pair<String, Long>> getPulsarPartitionInitialPositions() {
        return pulsarPartitionInitialPositions;
    }

    public Map<String, String> getCustomPulsarProperties() {
        return customPulsarProperties;
    }

    public List<ParseNode> getLoadPropertyList() {
        return loadPropertyList;
    }

    public final Map<String, String> getJobProperties() {
        return jobProperties;
    }

    public final Map<String, String> getDataSourceProperties() {
        return dataSourceProperties;
    }

    public static RoutineLoadDesc getLoadDesc(OriginStatementInfo origStmt, Map<String, String> sessionVariables) {

        // parse the origin stmt to get routine load desc
        try {
            List<StatementBase> stmts = com.starrocks.sql.parser.SqlParser.parse(
                    origStmt.originStmt, buildSessionVariables(sessionVariables));
            StatementBase stmt = stmts.get(origStmt.idx);
            if (stmt instanceof CreateRoutineLoadStmt) {
                return CreateRoutineLoadStmt.
                        buildLoadDesc(((CreateRoutineLoadStmt) stmt).getLoadPropertyList());
            } else if (stmt instanceof AlterRoutineLoadStmt) {
                return CreateRoutineLoadStmt.
                        buildLoadDesc(((AlterRoutineLoadStmt) stmt).getLoadPropertyList());
            } else {
                throw new IOException("stmt is neither CreateRoutineLoadStmt nor AlterRoutineLoadStmt");
            }
        } catch (Exception e) {
            LOG.error("error happens when parsing create/alter routine load stmt: " +
                    LogUtil.redactSqlForLog(origStmt.originStmt, null), LogUtil.desensitize(e));
            return null;
        }
    }

    public static RoutineLoadDesc buildLoadDesc(List<ParseNode> loadPropertyList) throws StarRocksException {
        if (loadPropertyList == null) {
            return null;
        }
        ColumnSeparator columnSeparator = null;
        RowDelimiter rowDelimiter = null;
        ImportColumnsStmt importColumnsStmt = null;
        ImportWhereStmt importWhereStmt = null;
        PartitionRef partitionNames = null;
        ImportMetadataStmt importMetadataStmt = null;
        for (ParseNode parseNode : loadPropertyList) {
            if (parseNode instanceof ColumnSeparator) {
                // check column separator
                if (columnSeparator != null) {
                    throw new AnalysisException("repeat setting of column separator");
                }
                columnSeparator = (ColumnSeparator) parseNode;
            } else if (parseNode instanceof RowDelimiter) {
                // check row delimiter
                if (rowDelimiter != null) {
                    throw new AnalysisException("repeat setting of row delimiter");
                }
                rowDelimiter = (RowDelimiter) parseNode;
            } else if (parseNode instanceof ImportColumnsStmt) {
                // check columns info
                if (importColumnsStmt != null) {
                    throw new AnalysisException("repeat setting of columns info");
                }
                importColumnsStmt = (ImportColumnsStmt) parseNode;
            } else if (parseNode instanceof ImportMetadataStmt) {
                // check INCLUDE METADATA clause
                if (importMetadataStmt != null) {
                    throw new AnalysisException("repeat setting of INCLUDE METADATA");
                }
                importMetadataStmt = (ImportMetadataStmt) parseNode;
            } else if (parseNode instanceof ImportWhereStmt) {
                // check where expr
                if (importWhereStmt != null) {
                    throw new AnalysisException("repeat setting of where predicate");
                }
                importWhereStmt = (ImportWhereStmt) parseNode;

                ArrayList<Expr> matched = new ArrayList<>();
                importWhereStmt.getExpr().collect(Subquery.class, matched);
                if (matched.size() != 0) {
                    throw new AnalysisException("the predicate cannot contain subqueries");
                }
            } else if (parseNode instanceof PartitionRef) {
                // check partition names
                if (partitionNames != null) {
                    throw new AnalysisException("repeat setting of partition names");
                }
                partitionNames = (PartitionRef) parseNode;
                if (partitionNames.getPartitionNames().isEmpty()) {
                    throw new AnalysisException("No partition specifed in partition lists");
                }
                if (partitionNames.getPartitionNames().stream().anyMatch(Strings::isNullOrEmpty)) {
                    throw new AnalysisException("there are empty partition name");
                }
            }
        }
        RoutineLoadDesc routineLoadDesc = new RoutineLoadDesc(columnSeparator, rowDelimiter, importColumnsStmt,
                importWhereStmt, partitionNames);
        routineLoadDesc.setMetadata(importMetadataStmt);
        return routineLoadDesc;
    }

    // A Kafka job without execution_mode takes the configured default; only Kafka jobs can run coordinated.
    private RoutineLoadExecutionMode analyzeExecutionMode(String value) throws AnalysisException {
        boolean kafka = LoadDataSourceType.KAFKA.name().equals(typeName);
        if (value == null) {
            return kafka ? RoutineLoadExecutionMode.defaultForNewJob() : RoutineLoadExecutionMode.CLASSIC;
        }
        RoutineLoadExecutionMode mode = RoutineLoadExecutionMode.parse(value);
        if (mode == RoutineLoadExecutionMode.COORDINATED && !kafka) {
            throw new AnalysisException(RoutineLoadExecutionMode.PROPERTY + " coordinated supports only Kafka");
        }
        return mode;
    }

    public void checkJobProperties() throws StarRocksException {
        // the execution mode decides the bounds and defaults of the load interval below
        executionMode = analyzeExecutionMode(this.jobProperties.get(RoutineLoadExecutionMode.PROPERTY));
        // The checks below read the legacy names; a descriptive name is resolved into its legacy name first.
        Map<String, String> jobProperties = RoutineLoadPropertyNames.resolve(this.jobProperties, executionMode);
        descriptivePropertyValues = RoutineLoadPropertyNames.descriptiveValues(jobProperties);

        Optional<String> optional = jobProperties.keySet().stream().filter(
                entity -> !PROPERTIES_SET.contains(entity)).findFirst();
        if (optional.isPresent()) {
            throw new AnalysisException(optional.get() + " is invalid property");
        }

        desiredConcurrentNum =
                ((Long) Util.getLongPropertyOrDefault(jobProperties.get(DESIRED_CONCURRENT_NUMBER_PROPERTY),
                        Config.max_routine_load_task_concurrent_num,
                        DESIRED_CONCURRENT_NUMBER_PRED,
                        DESIRED_CONCURRENT_NUMBER_PROPERTY + " should > 0")).intValue();

        maxErrorNum = Util.getLongPropertyOrDefault(jobProperties.get(MAX_ERROR_NUMBER_PROPERTY),
                RoutineLoadJob.DEFAULT_MAX_ERROR_NUM, MAX_ERROR_NUMBER_PRED,
                MAX_ERROR_NUMBER_PROPERTY + " should >= 0");

        if (jobProperties.containsKey(MAX_FILTER_RATIO_PROPERTY)) {
            String maxFilterRatioStr = jobProperties.get(MAX_FILTER_RATIO_PROPERTY);
            try {
                maxFilterRatio = Double.valueOf(maxFilterRatioStr);
            } catch (NumberFormatException exception) {
                throw new StarRocksException("Incorrect format of max_filter_ratio", exception);
            }
            if (maxFilterRatio < 0.0 || maxFilterRatio > 1.0) {
                throw new StarRocksException(MAX_FILTER_RATIO_PROPERTY + " must between 0.0 and 1.0.");
            }
        }

        long minLoadIntervalSecond = executionMode.getMinLoadIntervalSecond();
        maxBatchIntervalS = Util.getLongPropertyOrDefault(jobProperties.get(MAX_BATCH_INTERVAL_SEC_PROPERTY),
                executionMode.getDefaultLoadIntervalSecond(), v -> v >= minLoadIntervalSecond,
                MAX_BATCH_INTERVAL_SEC_PROPERTY + " should >= " + minLoadIntervalSecond);

        maxBatchRows = Util.getLongPropertyOrDefault(jobProperties.get(MAX_BATCH_ROWS_PROPERTY),
                RoutineLoadJob.DEFAULT_MAX_BATCH_ROWS, MAX_BATCH_ROWS_PRED,
                MAX_BATCH_ROWS_PROPERTY + " should >= 200000");

        logRejectedRecordNum = Util.getLongPropertyOrDefault(jobProperties.get(LOG_REJECTED_RECORD_NUM_PROPERTY),
                0, LOG_REJECTED_RECORD_NUM_PRED,
                LOG_REJECTED_RECORD_NUM_PROPERTY + " should >= -1");

        strictMode = Util.getBooleanPropertyOrDefault(jobProperties.get(LoadStmt.STRICT_MODE),
                RoutineLoadJob.DEFAULT_STRICT_MODE,
                LoadStmt.STRICT_MODE + " should be a boolean");

        partialUpdate = Util.getBooleanPropertyOrDefault(jobProperties.get(LoadStmt.PARTIAL_UPDATE),
                false,
                LoadStmt.PARTIAL_UPDATE + " should be a boolean");

        mergeConditionStr = jobProperties.get(LoadStmt.MERGE_CONDITION);

        partialUpdateMode = jobProperties.get(LoadStmt.PARTIAL_UPDATE_MODE);

        if (ConnectContext.get() != null) {
            timezone = ConnectContext.get().getSessionVariable().getTimeZone();
        }
        timezone = TimeUtils.checkTimeZoneValidAndStandardize(jobProperties.getOrDefault(LoadStmt.TIMEZONE, timezone));

        pauseOnFatalParseError = Util.getBooleanPropertyOrDefault(jobProperties.get(PAUSE_ON_FATAL_PARSE_ERROR),
                RoutineLoadJob.DEFAULT_PAUSE_ON_FATAL_PARSE_ERROR,
                PAUSE_ON_FATAL_PARSE_ERROR + " should be a boolean");

        format = jobProperties.get(FORMAT);
        if (format != null) {
            if (format.equalsIgnoreCase("csv")) {
                format = ""; // if it's not json, then it's mean csv and set empty
            } else if (format.equalsIgnoreCase("json")) {
                format = "json";
                jsonPaths = jobProperties.get(JSONPATHS);
                jsonRoot = jobProperties.get(JSONROOT);
                stripOuterArray = Boolean.valueOf(jobProperties.getOrDefault(STRIP_OUTER_ARRAY, "false"));
            } else if (format.equalsIgnoreCase("avro")) {
                format = "avro";
                jsonPaths = jobProperties.get(JSONPATHS);
            } else {
                throw new StarRocksException("Format type is invalid. format=`" + format + "`");
            }
        } else {
            format = "csv"; // default csv
        }

        // Parse envelope property (e.g. "debezium")
        if (jobProperties.containsKey(ENVELOPE)) {
            envelope = jobProperties.get(ENVELOPE);
            if (!envelope.equalsIgnoreCase(ENVELOPE_DEBEZIUM)) {
                throw new StarRocksException("Unknown envelope type: " + envelope);
            }
            if (!format.equalsIgnoreCase("json")) {
                throw new StarRocksException(ENVELOPE + " can only be specified when format is json");
            }
            if (!Strings.isNullOrEmpty(jsonRoot)) {
                throw new StarRocksException(JSONROOT + " cannot be specified when envelope is set");
            }
            if (stripOuterArray) {
                throw new StarRocksException(STRIP_OUTER_ARRAY + " cannot be specified when envelope is set");
            }
        }

        if (format.equalsIgnoreCase("csv") || format.isEmpty()) {
            trimspace = Boolean.valueOf(jobProperties.getOrDefault(TRIMSPACE, "false"));
            if (jobProperties.containsKey(ENCLOSE)) {
                enclose = (byte) jobProperties.get(ENCLOSE).charAt(0);
            } else {
                enclose = 0;
            }
            if (jobProperties.containsKey(ESCAPE)) {
                escape = (byte) jobProperties.get(ESCAPE).charAt(0);
            } else {
                escape = 0;
            }
        }

        if (jobProperties.containsKey(TASK_CONSUME_SECOND) && jobProperties.containsKey(TASK_TIMEOUT_SECOND)) {
            String taskConsumeSecondStr = jobProperties.get(TASK_CONSUME_SECOND);
            try {
                taskConsumeSecond = Long.parseLong(taskConsumeSecondStr);
            } catch (NumberFormatException e) {
                throw new StarRocksException(e.getMessage());
            }
            String taskTimeoutSecondStr = jobProperties.get(TASK_TIMEOUT_SECOND);
            try {
                taskTimeoutSecond = Long.parseLong(taskTimeoutSecondStr);
            } catch (NumberFormatException e) {
                throw new StarRocksException(e.getMessage());
            }
            if (taskConsumeSecond >= taskTimeoutSecond) {
                throw new StarRocksException("task_timeout_second must be larger than task_consume_second");
            }
        } else if (jobProperties.containsKey(TASK_CONSUME_SECOND) || jobProperties.containsKey(TASK_TIMEOUT_SECOND)) {
            if (jobProperties.containsKey(TASK_CONSUME_SECOND)) {
                String taskConsumeSecondStr = jobProperties.get(TASK_CONSUME_SECOND);
                try {
                    taskConsumeSecond = Long.parseLong(taskConsumeSecondStr);
                } catch (NumberFormatException e) {
                    throw new StarRocksException(e.getMessage());
                }
                taskTimeoutSecond = taskConsumeSecond * TASK_TIMEOUT_SECOND_TASK_CONSUME_SECOND_RATIO;
            }
            if (jobProperties.containsKey(TASK_TIMEOUT_SECOND)) {
                String taskTimeoutSecondStr = jobProperties.get(TASK_TIMEOUT_SECOND);
                try {
                    taskTimeoutSecond = Long.parseLong(taskTimeoutSecondStr);
                } catch (NumberFormatException e) {
                    throw new StarRocksException(e.getMessage());
                }
                taskConsumeSecond = taskTimeoutSecond / TASK_TIMEOUT_SECOND_TASK_CONSUME_SECOND_RATIO;
            }
        } else {
            taskConsumeSecond = Config.routine_load_task_consume_second;
            taskTimeoutSecond = Config.routine_load_task_timeout_second;
        }
    }

    public void checkDataSourceProperties() throws AnalysisException {
        LoadDataSourceType type;
        try {
            type = LoadDataSourceType.valueOf(typeName);
        } catch (IllegalArgumentException e) {
            throw new AnalysisException("routine load job does not support this type " + typeName);
        }
        switch (type) {
            case KAFKA:
                checkKafkaProperties();
                break;
            case PULSAR:
                checkPulsarProperties();
                break;
            default:
                break;
        }
    }

    private void checkKafkaProperties() throws AnalysisException {
        Optional<String> optional = dataSourceProperties.keySet().stream()
                .filter(entity -> !KAFKA_PROPERTIES_SET.contains(entity))
                .filter(entity -> !entity.startsWith("property.")).findFirst();
        if (optional.isPresent()) {
            throw new AnalysisException(optional.get() + " is invalid kafka custom property");
        }

        // check broker list
        kafkaBrokerList = Strings.nullToEmpty(dataSourceProperties.get(KAFKA_BROKER_LIST_PROPERTY)).replaceAll(" ", "");
        if (Strings.isNullOrEmpty(kafkaBrokerList)) {
            throw new AnalysisException(KAFKA_BROKER_LIST_PROPERTY + " is a required property");
        }
        validateKafkaBrokerList(kafkaBrokerList);

        // check topic
        kafkaTopic = Strings.nullToEmpty(dataSourceProperties.get(KAFKA_TOPIC_PROPERTY)).replaceAll(" ", "");
        if (Strings.isNullOrEmpty(kafkaTopic)) {
            throw new AnalysisException(KAFKA_TOPIC_PROPERTY + " is a required property");
        }

        // check custom kafka property before check partitions,
        // because partitions can use kafka_default_offsets property
        analyzeKafkaCustomProperties(dataSourceProperties, customKafkaProperties);

        // check partitions
        String kafkaPartitionsString = dataSourceProperties.get(KAFKA_PARTITIONS_PROPERTY);
        if (kafkaPartitionsString != null) {
            analyzeKafkaPartitionProperty(kafkaPartitionsString, customKafkaProperties, kafkaPartitionOffsets);
        }

        // check offset
        String kafkaOffsetsString = dataSourceProperties.get(KAFKA_OFFSETS_PROPERTY);
        if (kafkaOffsetsString != null) {
            analyzeKafkaOffsetProperty(kafkaOffsetsString, kafkaPartitionOffsets);
        }

        // kafka_partition_discovery decides whether the kafka_partitions list pins the consumed
        // partitions or only seeds their starting offsets, so it requires the list to be present
        if (customKafkaProperties.containsKey(KAFKA_PARTITION_DISCOVERY) && kafkaPartitionOffsets.isEmpty()) {
            throw new AnalysisException("property." + KAFKA_PARTITION_DISCOVERY + " is only meaningful when "
                    + KAFKA_PARTITIONS_PROPERTY + " is specified");
        }
        // value format already validated in analyzeKafkaCustomProperties
        kafkaPartitionDiscovery = Boolean.parseBoolean(customKafkaProperties.get(KAFKA_PARTITION_DISCOVERY));

        String confluentSchemaRegistryUrlString = dataSourceProperties.get(CONFLUENT_SCHEMA_REGISTRY_URL);
        if (confluentSchemaRegistryUrlString == null) {
            if (format == null) {
                format = jobProperties.get(FORMAT);
                if (format != null) {
                    if (format.equalsIgnoreCase("avro")) {
                        format = "avro";
                    }
                }
            }
            if (format.equals("avro")) {
                throw new AnalysisException(CONFLUENT_SCHEMA_REGISTRY_URL + " is a required property");
            }
        } else {
            confluentSchemaRegistryUrl = confluentSchemaRegistryUrlString;
        }
    }

    public static void analyzeKafkaPartitionProperty(String kafkaPartitionsString,
                                                     Map<String, String> customKafkaProperties,
                                                     List<Pair<Integer, Long>> kafkaPartitionOffsets)
            throws AnalysisException {
        String trimedKafkaPartitionsStr = kafkaPartitionsString.trim();
        if (trimedKafkaPartitionsStr.isEmpty()) {
            throw new AnalysisException(KAFKA_PARTITIONS_PROPERTY + " could not be a empty string");
        }

        // get kafka default offset if set
        Long kafkaDefaultOffset = null;
        if (customKafkaProperties.containsKey(KAFKA_DEFAULT_OFFSETS)) {
            kafkaDefaultOffset = getKafkaOffset(customKafkaProperties.get(KAFKA_DEFAULT_OFFSETS));
        }

        String[] kafkaPartitionsStringList = trimedKafkaPartitionsStr.split(",");
        for (String s : kafkaPartitionsStringList) {
            kafkaPartitionOffsets.add(
                    Pair.create(getIntegerValueFromString(s.trim(), "kafka partition"),
                            kafkaDefaultOffset == null ? KafkaProgress.OFFSET_END_VAL : kafkaDefaultOffset));
        }
    }

    public static void analyzeKafkaOffsetProperty(String kafkaOffsetsString,
                                                  List<Pair<Integer, Long>> kafkaPartitionOffsets)
            throws AnalysisException {
        kafkaOffsetsString = kafkaOffsetsString.trim();
        if (kafkaOffsetsString.isEmpty()) {
            throw new AnalysisException(KAFKA_OFFSETS_PROPERTY + " could not be a empty string");
        }
        String[] kafkaOffsetsStringList = kafkaOffsetsString.split(",");
        if (kafkaOffsetsStringList.length != kafkaPartitionOffsets.size()) {
            throw new AnalysisException("Partitions number should be equals to offsets number");
        }

        for (int i = 0; i < kafkaOffsetsStringList.length; i++) {
            kafkaPartitionOffsets.get(i).second = getKafkaOffset(kafkaOffsetsStringList[i]);
        }
    }

    // Get kafka offset from string
    // defined in librdkafka/rdkafkacpp.h
    // OFFSET_BEGINNING: -2
    // OFFSET_END: -1
    public static long getKafkaOffset(String offsetStr) throws AnalysisException {
        offsetStr = offsetStr.trim();
        long offset = -1;
        try {
            offset = getLongValueFromString(offsetStr, "kafka offset");
            if (offset < 0) {
                throw new AnalysisException("Can not specify offset smaller than 0");
            }
        } catch (AnalysisException e) {
            if (offsetStr.equalsIgnoreCase(KafkaProgress.OFFSET_BEGINNING)) {
                offset = KafkaProgress.OFFSET_BEGINNING_VAL;
            } else if (offsetStr.equalsIgnoreCase(KafkaProgress.OFFSET_END)) {
                offset = KafkaProgress.OFFSET_END_VAL;
            } else {
                throw e;
            }
        }
        return offset;
    }

    public static void analyzeKafkaCustomProperties(Map<String, String> dataSourceProperties,
                                                    Map<String, String> customKafkaProperties) throws AnalysisException {
        for (Map.Entry<String, String> dataSourceProperty : dataSourceProperties.entrySet()) {
            if (dataSourceProperty.getKey().startsWith("property.")) {
                String propertyKey = dataSourceProperty.getKey();
                String propertyValue = dataSourceProperty.getValue();
                String[] propertyValueArr = propertyKey.split("\\.");
                if (propertyValueArr.length < 2) {
                    throw new AnalysisException("kafka property value could not be a empty string");
                }
                customKafkaProperties.put(propertyKey.substring(propertyKey.indexOf(".") + 1), propertyValue);
            }
            // can be extended in the future which other prefix
        }

        // check kafka_default_offsets
        if (customKafkaProperties.containsKey(KAFKA_DEFAULT_OFFSETS)) {
            getKafkaOffset(customKafkaProperties.get(KAFKA_DEFAULT_OFFSETS));
        }

        // check kafka_partition_discovery
        if (customKafkaProperties.containsKey(KAFKA_PARTITION_DISCOVERY)) {
            String value = customKafkaProperties.get(KAFKA_PARTITION_DISCOVERY);
            if (!"true".equalsIgnoreCase(value) && !"false".equalsIgnoreCase(value)) {
                throw new AnalysisException("Invalid value " + value + " of property."
                        + KAFKA_PARTITION_DISCOVERY + ", it must be true or false");
            }
        }
    }

    public static void validateKafkaBrokerList(String brokerList) throws AnalysisException {
        if (Strings.isNullOrEmpty(brokerList)) {
            throw new AnalysisException("kafka_broker_list cannot be empty");
        }

        String cleanBrokerList = brokerList.replaceAll(" ", "");
        String[] brokers = cleanBrokerList.split(",");

        for (String broker : brokers) {
            if (!Pattern.matches(ENDPOINT_REGEX, broker)) {
                throw new AnalysisException(
                    String.format("%s: %s does not match pattern %s",
                        KAFKA_BROKER_LIST_PROPERTY, broker, ENDPOINT_REGEX));
            }
        }
    }

    private void checkPulsarProperties() throws AnalysisException {
        Optional<String> optional = dataSourceProperties.keySet().stream()
                .filter(entity -> !PULSAR_PROPERTIES_SET.contains(entity))
                .filter(entity -> !entity.startsWith("property.")).findFirst();
        if (optional.isPresent()) {
            throw new AnalysisException(optional.get() + " is invalid pulsar custom property");
        }

        // check service url
        pulsarServiceUrl = Strings.nullToEmpty(dataSourceProperties.get(PULSAR_SERVICE_URL_PROPERTY)).replaceAll(" ", "");
        if (Strings.isNullOrEmpty(pulsarServiceUrl)) {
            throw new AnalysisException(PULSAR_SERVICE_URL_PROPERTY + " is a required property");
        }

        String[] pulsarServiceUrlList = this.pulsarServiceUrl.split(",");
        for (String serviceUrl : pulsarServiceUrlList) {
            if (!Pattern.matches(ENDPOINT_REGEX, serviceUrl)) {
                throw new AnalysisException(PULSAR_SERVICE_URL_PROPERTY + ":" + serviceUrl
                        + " not match pattern " + ENDPOINT_REGEX);
            }
        }

        // check topic
        pulsarTopic = Strings.nullToEmpty(dataSourceProperties.get(PULSAR_TOPIC_PROPERTY)).replaceAll(" ", "");
        if (Strings.isNullOrEmpty(pulsarTopic)) {
            throw new AnalysisException(PULSAR_TOPIC_PROPERTY + " is a required property");
        }

        // check subscription
        pulsarSubscription = Strings.nullToEmpty(dataSourceProperties.get(PULSAR_SUBSCRIPTION_PROPERTY)).replaceAll(" ", "");
        if (Strings.isNullOrEmpty(pulsarSubscription)) {
            throw new AnalysisException(PULSAR_SUBSCRIPTION_PROPERTY + " is a required property");
        }

        // check custom pulsar property before check partitions,
        // because partitions can use pulsar_default_position property
        analyzePulsarCustomProperties(dataSourceProperties, customPulsarProperties);

        // check partitions
        String pulsarPartitionsString = dataSourceProperties.get(PULSAR_PARTITIONS_PROPERTY);
        if (pulsarPartitionsString != null) {
            analyzePulsarPartitionProperty(pulsarPartitionsString, customPulsarProperties, pulsarPartitions,
                    pulsarPartitionInitialPositions);
        }

        // check positions
        String pulsarPositionString = dataSourceProperties.get(PULSAR_INITIAL_POSITIONS_PROPERTY);
        if (pulsarPositionString != null) {
            analyzePulsarPositionProperty(pulsarPositionString, pulsarPartitions, pulsarPartitionInitialPositions);
        }
    }

    public static void analyzePulsarPartitionProperty(String pulsarPartitionsString,
                                                      Map<String, String> customPulsarProperties,
                                                      List<String> pulsarPartitions,
                                                      List<Pair<String, Long>> pulsarPartitionInitialPositions)
            throws AnalysisException {
        pulsarPartitionsString = pulsarPartitionsString.replaceAll(" ", "");
        if (pulsarPartitionsString.isEmpty()) {
            throw new AnalysisException(PULSAR_PARTITIONS_PROPERTY + " could not be a empty string");
        }

        String[] pulsarPartitionsStringList = pulsarPartitionsString.split(",");
        for (String s : pulsarPartitionsStringList) {
            pulsarPartitions.add(s);
        }

        // get default initial positions if set
        if (customPulsarProperties.containsKey(PULSAR_DEFAULT_INITIAL_POSITION)) {
            Long pulsarDefaultInitialPosition = getPulsarPosition(customPulsarProperties.get(PULSAR_DEFAULT_INITIAL_POSITION));
            pulsarPartitions.stream().forEach(
                    entry -> pulsarPartitionInitialPositions.add(Pair.create(entry, pulsarDefaultInitialPosition)));
        }
    }

    public static void analyzePulsarPositionProperty(String pulsarPositionsString,
                                                     List<String> pulsarPartitions,
                                                     List<Pair<String, Long>> pulsarPartitionInitialPositions)
            throws AnalysisException {
        pulsarPositionsString = pulsarPositionsString.replaceAll(" ", "");
        if (pulsarPositionsString.isEmpty()) {
            throw new AnalysisException(PULSAR_INITIAL_POSITIONS_PROPERTY + " could not be a empty string");
        }
        String[] pulsarPositionsStringList = pulsarPositionsString.split(",");
        if (pulsarPositionsStringList.length != pulsarPartitions.size()) {
            throw new AnalysisException("Partitions number should be equals to positions number");
        }

        if (!pulsarPartitionInitialPositions.isEmpty()) {
            for (int i = 0; i < pulsarPositionsStringList.length; i++) {
                pulsarPartitionInitialPositions.get(i).second = getPulsarPosition(pulsarPositionsStringList[i]);
            }
        } else {
            for (int i = 0; i < pulsarPositionsStringList.length; i++) {
                pulsarPartitionInitialPositions.add(Pair.create(pulsarPartitions.get(i),
                        getPulsarPosition(pulsarPositionsStringList[i])));
            }
        }
    }

    // Get pulsar position from string
    // defined in pulsar-client-cpp/InitialPosition.h
    // InitialPositionLatest: 0
    // InitialPositionEarliest: 1
    public static long getPulsarPosition(String positionStr) throws AnalysisException {
        long position;
        if (positionStr.equalsIgnoreCase(PulsarRoutineLoadJob.POSITION_EARLIEST)) {
            position = PulsarRoutineLoadJob.POSITION_EARLIEST_VAL;
        } else if (positionStr.equalsIgnoreCase(PulsarRoutineLoadJob.POSITION_LATEST)) {
            position = PulsarRoutineLoadJob.POSITION_LATEST_VAL;
        } else {
            throw new AnalysisException("Only POSITION_EARLIEST or POSITION_LATEST can be specified");
        }
        return position;
    }

    public static void analyzePulsarCustomProperties(Map<String, String> dataSourceProperties,
                                                     Map<String, String> customPulsarProperties) throws AnalysisException {
        for (Map.Entry<String, String> dataSourceProperty : dataSourceProperties.entrySet()) {
            if (dataSourceProperty.getKey().startsWith("property.")) {
                String propertyKey = dataSourceProperty.getKey();
                String propertyValue = dataSourceProperty.getValue();
                String[] propertyValueArr = propertyKey.split("\\.");
                if (propertyValueArr.length < 2) {
                    throw new AnalysisException("pulsar property value could not be a empty string");
                }
                customPulsarProperties.put(propertyKey.substring(propertyKey.indexOf(".") + 1), propertyValue);
            }
            // can be extended in the future which other prefix
        }
    }

    private static int getIntegerValueFromString(String valueString, String propertyName) throws AnalysisException {
        if (valueString.isEmpty()) {
            throw new AnalysisException(propertyName + " could not be a empty string");
        }
        int value = -1;
        try {
            value = Integer.parseInt(valueString);
        } catch (NumberFormatException e) {
            ErrorReport.reportAnalysisException(ErrorCode.ERR_INVALID_VALUE, propertyName, valueString, "an integer");
        }
        return value;
    }

    private static long getLongValueFromString(String valueString, String propertyName) throws AnalysisException {
        if (valueString.isEmpty()) {
            throw new AnalysisException(propertyName + " could not be a empty string");
        }
        long value = -1L;
        try {
            value = Long.valueOf(valueString);
        } catch (NumberFormatException e) {
            ErrorReport.reportAnalysisException(ErrorCode.ERR_INVALID_VALUE, propertyName, valueString,
                    String.format("an integer, %s, or %s", KafkaProgress.OFFSET_BEGINNING, KafkaProgress.OFFSET_END));
        }
        return value;
    }

    private static SessionVariable buildSessionVariables(Map<String, String> sessionVariables) {
        SessionVariable sessionVariable = new SessionVariable();
        if (sessionVariables == null) {
            return sessionVariable;
        }
        if (sessionVariables.containsKey(SessionVariable.SQL_MODE)) {
            sessionVariable.setSqlMode(Long.parseLong(sessionVariables.get(SessionVariable.SQL_MODE)));
        }

        if (sessionVariables.containsKey(SessionVariable.PARSE_TOKENS_LIMIT)) {
            sessionVariable.setParseTokensLimit(Integer.parseInt(
                    sessionVariables.get(SessionVariable.PARSE_TOKENS_LIMIT)));
        }
        return sessionVariable;
    }

    @Override
    public <R, C> R accept(AstVisitor<R, C> visitor, C context) throws RuntimeException {
        return ((AstVisitorExtendInterface<R, C>) visitor).visitCreateRoutineLoadStatement(this, context);
    }
}
