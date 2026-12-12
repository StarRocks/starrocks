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

package com.starrocks.catalog;

import com.google.common.base.Preconditions;
import com.google.common.base.Splitter;
import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.starrocks.common.CsvFormat;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.util.CompressionUtils;
import com.starrocks.common.util.ParseUtil;
import com.starrocks.fs.FileSystem;
import com.starrocks.load.Load;
import com.starrocks.planner.DescriptorTable;
import com.starrocks.proto.PGetFileSchemaResult;
import com.starrocks.proto.PSlotDescriptor;
import com.starrocks.qe.SessionVariable;
import com.starrocks.rpc.BackendServiceClient;
import com.starrocks.rpc.PGetFileSchemaRequest;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.sql.analyzer.SemanticException;
import com.starrocks.sql.ast.ImportColumnDesc;
import com.starrocks.sql.ast.LoadStmt;
import com.starrocks.sql.ast.expression.Delimiter;
import com.starrocks.sql.optimizer.operator.scalar.ConstantOperator;
import com.starrocks.sql.optimizer.rewrite.ScalarOperatorFunctions;
import com.starrocks.sql.parser.ParsingException;
import com.starrocks.sql.parser.SqlParser;
import com.starrocks.system.ComputeNode;
import com.starrocks.thrift.TBrokerFileStatus;
import com.starrocks.thrift.TBrokerRangeDesc;
import com.starrocks.thrift.TBrokerScanRange;
import com.starrocks.thrift.TBrokerScanRangeParams;
import com.starrocks.thrift.TColumn;
import com.starrocks.thrift.TFileType;
import com.starrocks.thrift.TGetFileSchemaRequest;
import com.starrocks.thrift.THdfsProperties;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TParquetOptions;
import com.starrocks.thrift.TScanRange;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.thrift.TTableDescriptor;
import com.starrocks.thrift.TTableFunctionTable;
import com.starrocks.thrift.TTableType;
import com.starrocks.type.BooleanType;
import com.starrocks.type.DateType;
import com.starrocks.type.IntegerType;
import com.starrocks.type.StringType;
import com.starrocks.type.Type;
import com.starrocks.type.TypeDeserializer;
import com.starrocks.type.VarcharType;
import org.apache.commons.collections4.ListUtils;
import org.apache.hadoop.fs.FileStatus;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.thrift.TException;

import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.Future;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkNotNull;

public class TableFunctionTable extends Table {
    public static final Set<TableWriteTrait> WRITE_TRAITS = Collections.unmodifiableSet(EnumSet.of(
            TableWriteTrait.CONNECTOR_FILE_SINK, TableWriteTrait.PIPELINE_SINK, TableWriteTrait.TABLE_SINK_FRAGMENT,
            TableWriteTrait.NO_LOAD_TRANSACTION));

    private static final Logger LOG = LogManager.getLogger(TableFunctionTable.class);

    private static final String PARQUET = "parquet";
    private static final String ORC = "orc";
    private static final String CSV = "csv";
    private static final String AVRO = "avro";

    private static final Set<String> SUPPORTED_FORMATS;
    static {
        SUPPORTED_FORMATS = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
        SUPPORTED_FORMATS.add(PARQUET);
        SUPPORTED_FORMATS.add(ORC);
        SUPPORTED_FORMATS.add(CSV);
        SUPPORTED_FORMATS.add(AVRO);
    }

    private static final List<Column> LIST_FILES_COLUMNS = new SchemaBuilder()
            .column("PATH", StringType.STRING)
            .column("SIZE", IntegerType.BIGINT)
            .column("IS_DIR", BooleanType.BOOLEAN)
            .column("MODIFICATION_TIME", DateType.DATETIME)
            .build();

    private static final int DEFAULT_AUTO_DETECT_SAMPLE_FILES = 2;
    private static final int DEFAULT_AUTO_DETECT_SAMPLE_ROWS = 500;

    public static final String FAKE_PATH = "fake://";
    public static final String PROPERTY_PATH = "path";
    public static final String PROPERTY_FORMAT = "format";
    public static final String PROPERTY_COMPRESSION = "compression";
    public static final String PROPERTY_TARGET_MAX_FILE_SIZE = "target_max_file_size";
    public static final String PROPERTY_SINGLE = "single";
    public static final String PROPERTY_PARTITION_BY = "partition_by";
    private static final String PROPERTY_FILE_NAME_PREFIX = "file_name_prefix";
    private static final String PROPERTY_ALLOW_OVERWRITE = "allow_overwrite";
    // The prefix starts an object key and is matched as a glob before the unload, so it is kept to plain
    // name characters: no '/', and no glob or URI special characters.
    private static final Pattern FILE_NAME_PREFIX_PATTERN = Pattern.compile("[A-Za-z0-9._-]+");
    // The characters that make a glob match something other than themselves. The BE writes to "path" as it is, but
    // the check for files already named with the prefix matches "path" as a glob.
    private static final Pattern GLOB_CHARACTERS = Pattern.compile("[*?\\[\\]{}\\\\]");
    private static final String FILE_SCHEME_PREFIX = "file:";
    // path -> the unloads with a file_name_prefix on this FE that claimed it and are still writing,
    // see claimFileNamePrefix
    private static final Map<String, List<TableFunctionTable>> PREFIX_UNLOADS_IN_PROGRESS = new HashMap<>();

    public static final String PROPERTY_COLUMNS_FROM_PATH = "columns_from_path";
    private static final String PROPERTY_STRICT_MODE = LoadStmt.STRICT_MODE;

    public static final String PROPERTY_AUTO_DETECT_SAMPLE_FILES = "auto_detect_sample_files";
    public static final String PROPERTY_AUTO_DETECT_SAMPLE_ROWS = "auto_detect_sample_rows";
    public static final String PROPERTY_AUTO_DETECT_TYPES = "auto_detect_types";

    private static final String PROPERTY_FILL_MISMATCH_COLUMN_WITH = "fill_mismatch_column_with";

    public static final String PROPERTY_CSV_COLUMN_SEPARATOR = "csv.column_separator";
    public static final String PROPERTY_CSV_ROW_DELIMITER = "csv.row_delimiter";
    public static final String PROPERTY_CSV_SKIP_HEADER = "csv.skip_header";
    public static final String PROPERTY_CSV_ENCLOSE = "csv.enclose";
    public static final String PROPERTY_CSV_ESCAPE = "csv.escape";
    public static final String PROPERTY_CSV_TRIM_SPACE = "csv.trim_space";
    private static final String PROPERTY_CSV_INCLUDE_HEADER = "csv.include_header";

    private static final String PROPERTY_PARQUET_USE_LEGACY_ENCODING = "parquet.use_legacy_encoding";
    private static final Set<String> SUPPORTED_PARQUET_VERSIONS = Sets.newHashSet("1.0", "2.4", "2.6");
    private static final String PROPERTY_PARQUET_VERSION = "parquet.version";

    private static final String PROPERTY_LIST_FILES_ONLY = "list_files_only";
    private static final String PROPERTY_LIST_RECURSIVELY = "list_recursively";

    public static final String PROPERTY_SCHEMA = "schema";

    /**
     * The properties the FILES read path parses to choose the files, rows and columns it returns. Compared
     * without regard to case, as FILES properties are parsed.
     */
    public static final Set<String> SCAN_CONTROL_PROPERTIES;

    static {
        Set<String> scanControls = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        scanControls.addAll(List.of(PROPERTY_PATH, PROPERTY_LIST_FILES_ONLY, PROPERTY_LIST_RECURSIVELY,
                PROPERTY_FORMAT, PROPERTY_SCHEMA, PROPERTY_COLUMNS_FROM_PATH, PROPERTY_STRICT_MODE,
                PROPERTY_AUTO_DETECT_SAMPLE_FILES, PROPERTY_AUTO_DETECT_SAMPLE_ROWS, PROPERTY_AUTO_DETECT_TYPES,
                PROPERTY_FILL_MISMATCH_COLUMN_WITH, PROPERTY_CSV_COLUMN_SEPARATOR, PROPERTY_CSV_ROW_DELIMITER,
                PROPERTY_CSV_SKIP_HEADER, PROPERTY_CSV_ENCLOSE, PROPERTY_CSV_ESCAPE, PROPERTY_CSV_TRIM_SPACE));
        SCAN_CONTROL_PROPERTIES = Collections.unmodifiableSet(scanControls);
    }

    public enum MisMatchFillValue {
        NONE,       // error
        NULL;

        public static MisMatchFillValue fromString(String value) {
            for (MisMatchFillValue fillValue : values()) {
                if (fillValue.name().equalsIgnoreCase(value)) {
                    return fillValue;
                }
            }
            return null;
        }

        public static List<String> getCandidates() {
            return Arrays.stream(values()).map(p -> p.name().toLowerCase()).collect(Collectors.toList());
        }
    }

    public enum FilesTableType {
        LOAD,
        UNLOAD,
        QUERY,
        LIST
    }

    private String path;
    private String format;

    private FilesTableType filesTableType = FilesTableType.QUERY;

    // for load/query data
    private int autoDetectSampleFiles = DEFAULT_AUTO_DETECT_SAMPLE_FILES;
    private int autoDetectSampleRows = DEFAULT_AUTO_DETECT_SAMPLE_ROWS;
    private boolean autoDetectTypes = true;

    private List<String> columnsFromPath = new ArrayList<>();
    private boolean strictMode = false;
    private final Map<String, String> properties;

    private List<TBrokerFileStatus> fileStatuses = Lists.newArrayList();

    private MisMatchFillValue misMatchFillValue = MisMatchFillValue.NONE;

    private Optional<List<Column>> explicitSchemaColumns = Optional.empty();

    // for unload data
    private String compressionType;
    private Optional<List<Integer>> partitionColumnIDs = Optional.empty();
    private boolean writeSingleFile;
    private long targetMaxFileSize;
    // when set, starts the unloaded file names instead of the query id
    private String fileNamePrefix;
    // whether the unload may overwrite files that are already named with fileNamePrefix
    private boolean allowOverwrite = false;

    // CSV format options
    private String csvColumnSeparator = "\t";
    private String csvRowDelimiter = "\n";
    private byte csvEnclose;
    private byte csvEscape;
    private long csvSkipHeader;
    private boolean csvTrimSpace;
    private boolean csvIncludeHeader = false;

    // PARQUET format options
    private boolean parquetUseLegacyEncoding = false;
    // default 2.6
    private String parquetVersion = "2.6";

    // for list files
    private boolean listFilesOnly = false;
    private boolean listRecursively = false;

    // Ctor for load data / query data / list files via table function
    public TableFunctionTable(Map<String, String> properties) throws DdlException {
        this(properties, null);
    }

    // Ctor for load data / query data / list files via table function
    public TableFunctionTable(Map<String, String> properties, Consumer<TableFunctionTable> pushDownSchemaFunc)
            throws DdlException {
        super(TableType.TABLE_FUNCTION);
        super.setId(-1);
        super.setName("table_function_table");
        this.properties = properties;

        parseProperties();

        if (listFilesOnly) {
            this.filesTableType = FilesTableType.LIST;
            setSchemaForListFiles();
        } else {
            // set filesTableType as LOAD in insert analyzer, and default is QUERY
            setSchemaForLoadAndQuery();
        }

        if (pushDownSchemaFunc != null) {
            pushDownSchemaFunc.accept(this);
        }
    }

    // Ctor for unload data via table function
    public TableFunctionTable(List<Column> columns, Map<String, String> properties, SessionVariable sessionVariable) {
        super(TableType.TABLE_FUNCTION);
        checkNotNull(properties, "properties is null");
        checkNotNull(sessionVariable, "sessionVariable is null");
        this.properties = properties;
        this.filesTableType = FilesTableType.UNLOAD;
        parsePropertiesForUnload(columns, sessionVariable);
        setNewFullSchema(columns);
    }

    private void setSchemaForLoadAndQuery() throws DdlException {
        parseFilesForLoadAndQuery();

        List<Column> columns;
        if (explicitSchemaColumns.isPresent()) {
            columns = new ArrayList<>(explicitSchemaColumns.get());
        } else if (path.startsWith(FAKE_PATH)) {
            columns = new ArrayList<>();
            columns.add(new Column("col_int", IntegerType.INT));
            columns.add(new Column("col_string", VarcharType.VARCHAR));
        } else {
            columns = getFileSchema();
        }

        // get columns from path
        columns.addAll(getSchemaFromPath());

        // check duplicate columns
        checkDuplicateColumns(columns);

        // set schema
        setNewFullSchema(columns);
    }

    private void checkDuplicateColumns(List<Column> columns) throws DdlException {
        Set<String> colNameSet = Sets.newTreeSet(String.CASE_INSENSITIVE_ORDER);
        for (Column col : columns) {
            String colName = col.getName();
            if (!colNameSet.add(colName)) {
                List<String> colNames = columns.stream().map(Column::getName).collect(Collectors.toList());
                String msg = String.format("%s in files table schema [%s]", ErrorCode.ERR_DUP_FIELDNAME.formatErrorMsg(colName),
                        String.join(", ", colNames));
                throw new DdlException(msg);
            }
        }
    }

    private void setSchemaForListFiles() {
        setNewFullSchema(LIST_FILES_COLUMNS);
    }

    @Override
    public boolean supportInsert() {
        return true;
    }

    // for load
    public List<TBrokerFileStatus> loadFileList() {
        return fileStatuses;
    }

    // for list files
    // must be consistent with list files schema
    public List<List<String>> listFilesAndDirs() {
        List<List<String>> files = Lists.newArrayList();
        try {
            List<String> pieces = Splitter.on(",").trimResults().omitEmptyStrings().splitToList(path);
            for (String piece : ListUtils.emptyIfNull(pieces)) {
                List<FileStatus> fileStatuses = Lists.newArrayList();
                fileStatuses.addAll(listFilesAndDirs(piece, listRecursively, properties));

                if (!listRecursively && !fileStatuses.isEmpty()) {
                    List<FileStatus> newFileStatuses = Lists.newArrayList();
                    for (FileStatus fStatus : fileStatuses) {
                        if (!fStatus.isDirectory()) {
                            newFileStatuses.add(fStatus);
                            continue;
                        }

                        // if the path is directory, return files and sub directories in this directory
                        String dirPath = fStatus.getPath().toString() + "/*";
                        newFileStatuses.addAll(listFilesAndDirs(dirPath, false, properties));
                    }

                    fileStatuses.clear();
                    fileStatuses.addAll(newFileStatuses);
                }

                for (FileStatus fStatus : fileStatuses) {
                    List<String> fileInfo = Lists.newArrayList(
                            fStatus.getPath().toString(),
                            String.valueOf(fStatus.getLen()),
                            String.valueOf(fStatus.isDirectory()),
                            ScalarOperatorFunctions.fromUnixTime(
                                    ConstantOperator.createBigint(fStatus.getModificationTime() / 1000)).getVarchar());
                    files.add(fileInfo);
                }
            }

            if (files.isEmpty()) {
                ErrorReport.reportDdlException(ErrorCode.ERR_NO_FILES_FOUND, path);
            }
            return files;
        } catch (StarRocksException e) {
            LOG.warn("failed to parse files", e);
            throw new SemanticException("failed to parse files: " + e.getMessage());
        }
    }

    private static List<FileStatus> listFilesAndDirs(String path, boolean listRecursively, Map<String, String> properties)
            throws StarRocksException {
        URI uri = null;
        try {
            uri = new URI(path);
        } catch (URISyntaxException e) {
            throw new StarRocksException(e);
        }

        List<FileStatus> files = Lists.newArrayList();
        String normalizedPath = uri.normalize().toString();
        for (FileStatus fStatus : FileSystem.getFileSystem(normalizedPath, properties).globList(normalizedPath, false)) {
            files.add(fStatus);
            if (listRecursively && fStatus.isDirectory()) {
                files.addAll(listFilesAndDirs(fStatus.getPath().toString() + "/*", true, properties));
            }
        }
        return files;
    }

    @Override
    public Map<String, String> getProperties() {
        return properties;
    }

    /**
     * Re-derives the fields that come from the load properties {@code InsertAnalyzer} pushes down
     * from the enclosing INSERT into the {@code FILES()} property map.
     *
     * <p>Needed because the push-down does not always run before this table is built. Two callers
     * resolve a {@code FILES()} schema outside the planner meta lock and before
     * {@code InsertAnalyzer#analyzeProperties}: {@code StatementPlanner}'s lock-free pre-analysis
     * for an INSERT that mixes {@code FILES()} with locked tables, and the Sample-Based Tablet
     * Pre-Split hook. {@code QueryAnalyzer#resolveTableRef} then reuses the instance they built
     * instead of rebuilding it, so the constructor parsed the property map while the pushed-down
     * keys were still absent and every derived field kept its default -- silently dropping, for
     * example, the {@code strict_mode} the statement (or the session default) asked for.
     */
    public void applyPushedDownLoadProperties(Map<String, String> pushedDownProperties) {
        if (pushedDownProperties.containsKey(PROPERTY_STRICT_MODE)) {
            strictMode = Boolean.parseBoolean(pushedDownProperties.get(PROPERTY_STRICT_MODE));
        }
    }

    @Override
    public TTableDescriptor toThrift(List<DescriptorTable.ReferencedPartitionInfo> partitions) {
        TTableDescriptor tTableDescriptor = new TTableDescriptor(id, TTableType.TABLE_FUNCTION_TABLE, fullSchema.size(),
                0, "_table_function_table", "_table_function_db");

        TTableFunctionTable tTableFunctionTable = this.toTTableFunctionTable();
        tTableDescriptor.setTableFunctionTable(tTableFunctionTable);
        return tTableDescriptor;
    }

    public TTableFunctionTable toTTableFunctionTable() {
        TTableFunctionTable tTableFunctionTable = new TTableFunctionTable();
        List<TColumn> tColumns = getFullSchema().stream().map(Column::toThrift).collect(Collectors.toList());
        tTableFunctionTable.setPath(path);
        tTableFunctionTable.setColumns(tColumns);
        tTableFunctionTable.setFile_format(format);
        tTableFunctionTable.setWrite_single_file(writeSingleFile);
        if (fileNamePrefix != null) {
            tTableFunctionTable.setFile_name_prefix(fileNamePrefix);
        }
        if (allowOverwrite) {
            // without it the writers open their files with MUST_CREATE, which HDFS and local disks enforce
            tTableFunctionTable.setAllow_overwrite(true);
        }
        Preconditions.checkState(CompressionUtils.getConnectorSinkCompressionType(compressionType).isPresent());
        tTableFunctionTable.setCompression_type(CompressionUtils.getConnectorSinkCompressionType(compressionType).get());
        tTableFunctionTable.setTarget_max_file_size(targetMaxFileSize);
        if (CSV.equalsIgnoreCase(format)) {
            tTableFunctionTable.setCsv_column_seperator(csvColumnSeparator);
            tTableFunctionTable.setCsv_row_delimiter(csvRowDelimiter);
            tTableFunctionTable.setCsv_include_header(csvIncludeHeader);
            if (csvEnclose != 0) {
                tTableFunctionTable.setCsv_enclose(csvEnclose);
            }
            if (csvEscape != 0) {
                tTableFunctionTable.setCsv_escape(csvEscape);
            }
        }
        tTableFunctionTable.setParquet_use_legacy_encoding(parquetUseLegacyEncoding);
        TParquetOptions parquetOptions = new TParquetOptions();
        parquetOptions.setVersion(parquetVersion);
        tTableFunctionTable.setParquet_options(parquetOptions);
        partitionColumnIDs.ifPresent(tTableFunctionTable::setPartition_column_ids);
        return tTableFunctionTable;
    }

    public String getFormat() {
        return format;
    }

    public String getPath() {
        return path;
    }

    public String getFileNamePrefix() {
        return fileNamePrefix;
    }

    public void setFilesTableType(FilesTableType filesTableType) {
        this.filesTableType = filesTableType;
    }

    public boolean isLoadType() {
        return filesTableType == FilesTableType.LOAD;
    }

    public boolean isListFilesOnly() {
        return listFilesOnly;
    }

    private void parseProperties() throws DdlException {
        if (properties == null) {
            throw new DdlException("Please set properties of table function");
        }

        path = properties.get(PROPERTY_PATH);
        if (Strings.isNullOrEmpty(path)) {
            throw new DdlException("path is null. Please add properties(path='xxx') when create table");
        }

        if (properties.containsKey(PROPERTY_LIST_FILES_ONLY)) {
            String property = properties.get(PROPERTY_LIST_FILES_ONLY);
            listFilesOnly = ParseUtil.parseBooleanValue(property, PROPERTY_LIST_FILES_ONLY);
        }

        if (listFilesOnly) {
            parsePropertiesForListFiles(properties);
        } else {
            parsePropertiesForLoad(properties);
        }
    }

    private void parsePropertiesForListFiles(Map<String, String> properties) {
        if (properties.containsKey(PROPERTY_LIST_RECURSIVELY)) {
            String property = properties.get(PROPERTY_LIST_RECURSIVELY);
            listRecursively = ParseUtil.parseBooleanValue(property, PROPERTY_LIST_RECURSIVELY);
        }
    }

    private void parsePropertiesForLoad(Map<String, String> properties) throws DdlException {
        format = properties.get(PROPERTY_FORMAT);
        if (Strings.isNullOrEmpty(format)) {
            throw new DdlException("format is null. Please add properties(format='xxx') when create table");
        }

        if (!SUPPORTED_FORMATS.contains(format.toLowerCase())) {
            throw new DdlException("not supported format: " + format);
        }

        if (properties.containsKey(PROPERTY_SCHEMA)) {
            rejectIfPresent(properties, PROPERTY_AUTO_DETECT_SAMPLE_FILES, PROPERTY_SCHEMA);
            rejectIfPresent(properties, PROPERTY_AUTO_DETECT_SAMPLE_ROWS, PROPERTY_SCHEMA);
            rejectIfPresent(properties, PROPERTY_AUTO_DETECT_TYPES, PROPERTY_SCHEMA);

            String schemaStr = properties.get(PROPERTY_SCHEMA);
            if (Strings.isNullOrEmpty(schemaStr) || schemaStr.trim().isEmpty()) {
                throw new DdlException("'schema' property is empty");
            }
            try {
                List<Column> cols = SqlParser.parseFilesSchema(schemaStr);
                if (cols.isEmpty()) {
                    throw new DdlException("'schema' declares no columns");
                }
                explicitSchemaColumns = Optional.of(cols);
            } catch (ParsingException e) {
                throw new DdlException("invalid 'schema': " + e.getMessage(), e);
            }
        }

        String colsFromPathProp = properties.get(PROPERTY_COLUMNS_FROM_PATH);
        if (!Strings.isNullOrEmpty(colsFromPathProp)) {
            String[] colsFromPath = colsFromPathProp.split(",");
            for (String col : colsFromPath) {
                columnsFromPath.add(col.trim());
            }
        }

        if (properties.containsKey(PROPERTY_STRICT_MODE)) {
            strictMode = Boolean.parseBoolean(properties.get(PROPERTY_STRICT_MODE));
        }

        if (properties.containsKey(PROPERTY_AUTO_DETECT_SAMPLE_FILES)) {
            String property = properties.get(PROPERTY_AUTO_DETECT_SAMPLE_FILES);
            try {
                autoDetectSampleFiles = Integer.parseInt(property);
            } catch (NumberFormatException e) {
                ErrorReport.reportDdlException(
                        ErrorCode.ERR_INVALID_VALUE, PROPERTY_AUTO_DETECT_SAMPLE_FILES, property, "int number");
            }
        }

        if (properties.containsKey(PROPERTY_FILL_MISMATCH_COLUMN_WITH)) {
            String property = properties.get(PROPERTY_FILL_MISMATCH_COLUMN_WITH);
            misMatchFillValue = MisMatchFillValue.fromString(property);
            if (misMatchFillValue == null) {
                String msg = String.format("%s (case insensitive)", String.join(", ", MisMatchFillValue.getCandidates()));
                ErrorReport.reportSemanticException(
                        ErrorCode.ERR_INVALID_VALUE, PROPERTY_FILL_MISMATCH_COLUMN_WITH, property, msg);
            }
        }

        // csv properties
        if (properties.containsKey(PROPERTY_AUTO_DETECT_SAMPLE_ROWS)) {
            String property = properties.get(PROPERTY_AUTO_DETECT_SAMPLE_ROWS);
            try {
                autoDetectSampleRows = Integer.parseInt(property);
            } catch (NumberFormatException e) {
                ErrorReport.reportDdlException(
                        ErrorCode.ERR_INVALID_VALUE, PROPERTY_AUTO_DETECT_SAMPLE_ROWS, property, "int number");
            }
        }

        if (properties.containsKey(PROPERTY_AUTO_DETECT_TYPES)) {
            String property = properties.get(PROPERTY_AUTO_DETECT_TYPES);
            if (property.equalsIgnoreCase("true")) {
                autoDetectTypes = true;
            } else if (property.equalsIgnoreCase("false")) {
                autoDetectTypes = false;
            } else {
                throw new DdlException(
                    String.format(
                        "Illegal value of %s: %s, only true/false allowed", PROPERTY_AUTO_DETECT_TYPES, property
                    )
                );
            }
        }

        if (properties.containsKey(PROPERTY_CSV_COLUMN_SEPARATOR)) {
            csvColumnSeparator = Delimiter.convertDelimiter(properties.get(PROPERTY_CSV_COLUMN_SEPARATOR));
            int len = csvColumnSeparator.getBytes(StandardCharsets.UTF_8).length;
            if (len > CsvFormat.MAX_COLUMN_SEPARATOR_LENGTH || len == 0) {
                ErrorReport.reportDdlException(ErrorCode.ERR_ILLEGAL_BYTES_LENGTH,
                        PROPERTY_CSV_COLUMN_SEPARATOR, 1, CsvFormat.MAX_COLUMN_SEPARATOR_LENGTH);
            }
        }

        if (properties.containsKey(PROPERTY_CSV_ROW_DELIMITER)) {
            csvRowDelimiter = Delimiter.convertDelimiter(properties.get(PROPERTY_CSV_ROW_DELIMITER));
            int len = csvRowDelimiter.getBytes(StandardCharsets.UTF_8).length;
            if (len > CsvFormat.MAX_ROW_DELIMITER_LENGTH || len == 0) {
                ErrorReport.reportDdlException(ErrorCode.ERR_ILLEGAL_BYTES_LENGTH,
                        PROPERTY_CSV_ROW_DELIMITER, 1, CsvFormat.MAX_ROW_DELIMITER_LENGTH);
            }
        }

        if (properties.containsKey(PROPERTY_CSV_ENCLOSE)) {
            byte[] bs = properties.get(PROPERTY_CSV_ENCLOSE).getBytes();
            if (bs.length == 0) {
                throw new DdlException("empty property csv.enclose");
            }
            csvEnclose = bs[0];
        }

        if (properties.containsKey(PROPERTY_CSV_ESCAPE)) {
            byte[] bs = properties.get(PROPERTY_CSV_ESCAPE).getBytes();
            if (bs.length == 0) {
                throw new DdlException("empty property csv.escape");
            }
            csvEscape = bs[0];
        }

        if (properties.containsKey(PROPERTY_CSV_SKIP_HEADER)) {
            try {
                csvSkipHeader = Integer.parseInt(properties.get(PROPERTY_CSV_SKIP_HEADER));
            } catch (NumberFormatException e) {
                throw new DdlException("failed to parse csv.skip_header: ", e);
            }
        }

        if (properties.containsKey(PROPERTY_CSV_TRIM_SPACE)) {
            String property = properties.get(PROPERTY_CSV_TRIM_SPACE);
            if (property.equalsIgnoreCase("true")) {
                csvTrimSpace = true;
            } else if (property.equalsIgnoreCase("false")) {
                csvTrimSpace = false;
            } else {
                throw new DdlException("illegal value of csv.trim_space: " + property + ", only true/false allowed");
            }
        }
    }

    private void parseFilesForLoadAndQuery() throws DdlException {
        try {
            // fake:// is a faked path, for testing purpose
            if (path.startsWith("fake://")) {
                TBrokerFileStatus file1 = new TBrokerFileStatus();
                file1.isDir = false;
                file1.path = "fake://some_bucket/some_dir/file1";
                file1.size = 1024;
                fileStatuses.add(file1);

                TBrokerFileStatus file2 = new TBrokerFileStatus();
                file2.isDir = false;
                file2.path = "fake://some_bucket/some_dir/file2";
                file2.size = 2048;
                fileStatuses.add(file2);
                return;
            }
            List<String> pieces = Splitter.on(",").trimResults().omitEmptyStrings().splitToList(path);
            for (String piece : ListUtils.emptyIfNull(pieces)) {
                List<FileStatus> fileStatusList = FileSystem.getFileSystem(piece, properties).globList(piece, true);
                for (FileStatus fileStatus : fileStatusList) {
                    TBrokerFileStatus brokerFileStatus = new TBrokerFileStatus();
                    brokerFileStatus.setPath(fileStatus.getPath().toString());
                    brokerFileStatus.setIsDir(fileStatus.isDirectory());
                    brokerFileStatus.setSize(fileStatus.getLen());
                    brokerFileStatus.setIsSplitable(true);
                    fileStatuses.add(brokerFileStatus);
                }
            }
        } catch (StarRocksException e) {
            LOG.error("parse files error", e);
            throw new DdlException("failed to parse files", e);
        }

        if (fileStatuses.isEmpty()) {
            ErrorReport.reportDdlException(ErrorCode.ERR_NO_FILES_FOUND, path);
        }
    }

    private PGetFileSchemaRequest getGetFileSchemaRequest(List<TBrokerFileStatus> filelist) throws TException {
        TBrokerScanRangeParams params = new TBrokerScanRangeParams();
        params.setUse_broker(false);
        params.setSrc_slot_ids(new ArrayList<>());
        params.setProperties(properties);
        params.setSchema_sample_file_count(autoDetectSampleFiles);
        params.setSchema_sample_file_row_count(autoDetectSampleRows);
        params.setSchema_sample_types(autoDetectTypes);
        params.setEnclose(csvEnclose);
        params.setEscape(csvEscape);
        params.setSkip_header(csvSkipHeader);
        params.setTrim_space(csvTrimSpace);
        params.setFlexible_column_mapping(true);
        if (csvColumnSeparator.getBytes(StandardCharsets.UTF_8).length == 1) {
            params.setColumn_separator(csvColumnSeparator.getBytes()[0]);
        } else {
            params.setMulti_column_separator(csvColumnSeparator);
        }

        if (csvRowDelimiter.getBytes(StandardCharsets.UTF_8).length == 1) {
            params.setRow_delimiter(csvRowDelimiter.getBytes()[0]);
        } else {
            params.setMulti_row_delimiter(csvRowDelimiter);
        }

        try {
            String path = filelist.get(0).path;
            THdfsProperties hdfsProperties = FileSystem.getFileSystem(path, properties).getHdfsProperties(path);
            params.setHdfs_properties(hdfsProperties);
        } catch (StarRocksException e) {
            throw new TException("failed to parse files: " + e.getMessage());
        }

        TBrokerScanRange brokerScanRange = new TBrokerScanRange();
        brokerScanRange.setParams(params);
        brokerScanRange.setBroker_addresses(Lists.newArrayList());

        for (int i = 0; i < filelist.size(); ++i) {
            TBrokerRangeDesc rangeDesc = new TBrokerRangeDesc();
            rangeDesc.setFile_type(TFileType.FILE_BROKER);
            rangeDesc.setFormat_type(Load.getFormatType(format, filelist.get(i).path));
            rangeDesc.setPath(filelist.get(i).path);
            rangeDesc.setSplittable(filelist.get(i).isSplitable);
            rangeDesc.setStart_offset(0);
            rangeDesc.setFile_size(filelist.get(i).size);
            rangeDesc.setSize(filelist.get(i).size);
            rangeDesc.setNum_of_columns_from_file(0);
            rangeDesc.setColumns_from_path(new ArrayList<>());
            brokerScanRange.addToRanges(rangeDesc);
        }

        TScanRange scanRange = new TScanRange();
        scanRange.setBroker_scan_range(brokerScanRange);

        final TGetFileSchemaRequest tRequest = new TGetFileSchemaRequest();
        tRequest.setScan_range(scanRange);

        final PGetFileSchemaRequest pRequest = new PGetFileSchemaRequest();
        pRequest.setRequest(tRequest);
        return pRequest;
    }

    private List<Column> getFileSchema() throws DdlException {
        if (fileStatuses.isEmpty()) {
            return Lists.newArrayList();
        }
        TNetworkAddress address;
        List<Long> nodeIds = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackendIds(true);
        if (RunMode.isSharedDataMode()) {
            nodeIds.addAll(GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getComputeNodeIds(true));
        }
        if (nodeIds.isEmpty()) {
            if (RunMode.isSharedNothingMode()) {
                throw new DdlException("Failed to send proxy request. No alive backends");
            } else {
                throw new DdlException("Failed to send proxy request. No alive backends or compute nodes");
            }
        }

        Collections.shuffle(nodeIds);
        ComputeNode node = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackendOrComputeNode(nodeIds.get(0));
        address = new TNetworkAddress(node.getHost(), node.getBrpcPort());

        PGetFileSchemaResult result;
        try {
            PGetFileSchemaRequest request = getGetFileSchemaRequest(fileStatuses);
            Future<PGetFileSchemaResult> future = BackendServiceClient.getInstance().getFileSchema(address, request);
            result = future.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new DdlException("failed to get file schema", e);
        } catch (Exception e) {
            throw new DdlException("failed to get file schema: " + e.getMessage());
        }

        if (TStatusCode.findByValue(result.status.statusCode) != TStatusCode.OK) {
            throw new DdlException("failed to get file schema, path: " + path + ", error: " + result.status.errorMsgs);
        }

        List<Column> columns = new ArrayList<>();
        for (PSlotDescriptor slot : result.schema) {
            boolean isNullable = slot.isIsNullable() ? slot.isNullable : slot.nullIndicatorBit != -1;
            columns.add(new Column(slot.colName, TypeDeserializer.fromProtobuf(slot.slotType), isNullable));
        }
        return columns;
    }

    private List<Column> getSchemaFromPath() {
        List<Column> columns = new ArrayList<>();
        for (String colName : columnsFromPath) {
            columns.add(new Column(colName, StringType.DEFAULT_STRING, true));
        }
        return columns;
    }

    public List<ImportColumnDesc> getColumnExprList(Set<String> scanColumns) {
        List<ImportColumnDesc> exprs = new ArrayList<>();
        List<Column> columns = super.getFullSchema();
        for (Column column : columns) {
            String colName = column.getName();
            exprs.add(new ImportColumnDesc(colName, scanColumns.contains(colName)));
        }
        return exprs;
    }

    public List<String> getColumnsFromPath() {
        return columnsFromPath;
    }

    public boolean isStrictMode() {
        return strictMode;
    }

    public boolean isFlexibleColumnMapping() {
        return misMatchFillValue != MisMatchFillValue.NONE;
    }

    public boolean hasExplicitSchema() {
        return explicitSchemaColumns.isPresent();
    }

    @Override
    public String toString() {
        return String.format("TABLE('path'='%s', 'format'='%s')", path, format);
    }

    /**
     * Not a lock target: every FILES() call builds its own instance, which is never published in a database, so
     * there is nothing for the meta lock to protect -- and no reason for it to keep the other tables of the
     * statement under the lock for the whole planning phase, whether FILES() is read or written.
     */
    @Override
    public boolean isMetaLockTarget() {
        return false;
    }

    @Override
    public boolean isSupported() {
        return true;
    }

    @Override
    public List<String> getPartitionColumnNames() {
        return partitionColumnIDs.map(integers -> integers.stream()
                .map(id -> fullSchema.get(id).getName())
                .collect(Collectors.toList()))
                .orElseGet(ArrayList::new);
    }

    public List<Integer> getPartitionColumnIDs() {
        return partitionColumnIDs.map(Collections::unmodifiableList)
                .orElseGet(ArrayList::new);
    }

    public boolean isWriteSingleFile() {
        return writeSingleFile;
    }

    public String getCsvColumnSeparator() {
        return csvColumnSeparator;
    }

    public String getCsvRowDelimiter() {
        return csvRowDelimiter;
    }

    public byte getCsvEnclose() {
        return csvEnclose;
    }

    public byte getCsvEscape() {
        return csvEscape;
    }

    public long getCsvSkipHeader() {
        return csvSkipHeader;
    }

    public Boolean getCsvTrimSpace() {
        return csvTrimSpace;
    }

    public void parsePropertiesForUnload(List<Column> columns, SessionVariable sessionVariable) {
        if (properties.containsKey(PROPERTY_SCHEMA)) {
            throw new SemanticException(
                    "'schema' is not supported in INSERT INTO FILES (unload); " +
                    "output columns are determined by the SELECT list");
        }

        List<String> columnNames = columns.stream()
                .map(Column::getName)
                .collect(Collectors.toList());

        // parse table function properties
        String single = properties.getOrDefault(PROPERTY_SINGLE, "false");
        if (!single.equalsIgnoreCase("true") && !single.equalsIgnoreCase("false")) {
            throw new SemanticException("got invalid parameter \"single\" = \"%s\", expect a boolean value (true or false).",
                    single);
        }

        this.writeSingleFile = single.equalsIgnoreCase("true");

        // validate properties
        if (!properties.containsKey(PROPERTY_PATH)) {
            throw new SemanticException(
                    "path is a mandatory property. \"path\" = \"s3://path/to/your/location/\"");
        }
        this.path = properties.get(PROPERTY_PATH);
        if (!this.path.endsWith("/")) {
            this.path += "/";
        }

        if (properties.containsKey(PROPERTY_FILE_NAME_PREFIX)) {
            String prefix = properties.get(PROPERTY_FILE_NAME_PREFIX);
            if (!FILE_NAME_PREFIX_PATTERN.matcher(prefix).matches()) {
                throw new SemanticException("got invalid parameter \"file_name_prefix\" = \"%s\", expect a non-empty " +
                        "string of letters, digits, '_', '-' and '.'. Put directories in \"path\".", prefix);
            }
            this.fileNamePrefix = prefix;
            String directories = directoriesOf(path);
            if (GLOB_CHARACTERS.matcher(directories).find()) {
                throw new SemanticException("got invalid parameter \"path\" = \"%s\" for \"file_name_prefix\", " +
                        "expect directories without any of * ? [ ] { } \\", path);
            }
            // The listing that checks for files already named with the prefix drops an empty directory, while the BE
            // keeps it in an S3 or Azure Blob Storage object key, so the check would look at another directory.
            if (directories.contains("//")) {
                throw new SemanticException("got invalid parameter \"path\" = \"%s\" for \"file_name_prefix\", " +
                        "expect directories without consecutive '/'", path);
            }
        }

        String allowOverwrite = properties.getOrDefault(PROPERTY_ALLOW_OVERWRITE, "false");
        if (!allowOverwrite.equalsIgnoreCase("true") && !allowOverwrite.equalsIgnoreCase("false")) {
            throw new SemanticException("got invalid parameter \"allow_overwrite\" = \"%s\", " +
                    "expect a boolean value (true or false).", allowOverwrite);
        }
        this.allowOverwrite = allowOverwrite.equalsIgnoreCase("true");
        if (this.allowOverwrite && fileNamePrefix == null) {
            throw new SemanticException("\"allow_overwrite\" can only be used with \"file_name_prefix\". " +
                    "Without a prefix, file names start with the query id and never collide.");
        }

        if (!properties.containsKey(PROPERTY_FORMAT)) {
            throw new SemanticException("format is a mandatory property. " +
                    "Use any of (parquet, orc, csv)");
        }
        this.format = properties.get(PROPERTY_FORMAT);

        if (!SUPPORTED_FORMATS.contains(format)) {
            throw new SemanticException(String.format("Unsupported format %s. " +
                    "Use any of (parquet, orc, csv)", format));
        }

        // csv writes columns by position; other formats keep the names in a schema that readers resolve by name
        if (!CSV.equalsIgnoreCase(format)) {
            Set<String> seenColumnNames = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
            Set<String> duplicateColumnNames = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
            for (String columnName : columnNames) {
                if (!seenColumnNames.add(columnName)) {
                    duplicateColumnNames.add(columnName);
                }
            }
            if (!duplicateColumnNames.isEmpty()) {
                throw new SemanticException("expect column names to be distinct (case-insensitive) for " + format +
                        " format, but got duplicate(s): " + duplicateColumnNames);
            }
        }

        // if max_file_size is not specified, use target max file size from session
        if (properties.containsKey(PROPERTY_TARGET_MAX_FILE_SIZE)) {
            this.targetMaxFileSize = Long.parseLong(properties.get(PROPERTY_TARGET_MAX_FILE_SIZE));
        } else {
            this.targetMaxFileSize = sessionVariable.getConnectorSinkTargetMaxFileSize();
        }

        // if compression codec is not specified, use compression codec from session
        if (properties.containsKey(PROPERTY_COMPRESSION)) {
            this.compressionType = properties.get(PROPERTY_COMPRESSION);
        } else {
            this.compressionType = sessionVariable.getConnectorSinkCompressionCodec();
        }
        if (CompressionUtils.getConnectorSinkCompressionType(compressionType).isEmpty()) {
            throw new SemanticException(String.format("Unsupported compression codec %s. " +
                    "Use any of (uncompressed, snappy, lz4, zstd, gzip)", compressionType));
        }

        if (writeSingleFile && properties.containsKey(PROPERTY_PARTITION_BY)) {
            throw new SemanticException("cannot use partition_by and single simultaneously.");
        }

        if (properties.containsKey(PROPERTY_PARTITION_BY)) {
            // parse and validate partition columns
            List<String> partitionColumnNames = Arrays.asList(properties.get(PROPERTY_PARTITION_BY).split(","));
            partitionColumnNames.replaceAll(String::trim);
            Set<String> seenPartitionColumnNames = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
            partitionColumnNames = partitionColumnNames.stream()
                    .filter(seenPartitionColumnNames::add)
                    .collect(Collectors.toList());

            // resolve each name case-insensitively to exactly one output column
            List<String> unmatchedPartitionColumnNames = new ArrayList<>();
            List<String> ambiguousPartitionColumnNames = new ArrayList<>();
            List<Integer> partitionColumnIDs = new ArrayList<>();
            for (String partitionColumnName : partitionColumnNames) {
                List<Integer> matchedIDs = IntStream.range(0, columnNames.size())
                        .filter(i -> columnNames.get(i).equalsIgnoreCase(partitionColumnName))
                        .boxed()
                        .collect(Collectors.toList());
                if (matchedIDs.isEmpty()) {
                    unmatchedPartitionColumnNames.add(partitionColumnName);
                } else if (matchedIDs.size() > 1) {
                    ambiguousPartitionColumnNames.add(partitionColumnName);
                } else {
                    partitionColumnIDs.add(matchedIDs.get(0));
                }
            }
            if (!unmatchedPartitionColumnNames.isEmpty()) {
                throw new SemanticException("partition columns expected to be a subset of " + columnNames +
                        ", but got extra columns: " + unmatchedPartitionColumnNames);
            }
            if (!ambiguousPartitionColumnNames.isEmpty()) {
                throw new SemanticException("partition column(s) " + ambiguousPartitionColumnNames +
                        " are ambiguous, more than one output column has the same name");
            }

            for (Integer partitionColumnID : partitionColumnIDs) {
                Column partitionColumn = columns.get(partitionColumnID);
                Type type = partitionColumn.getType();
                if (type.isBoolean() || type.isIntegerType() || type.isDateType() || type.isStringType()) {
                    continue;
                }
                throw new SemanticException("partition column does not support type of " + type);
            }

            if (fileNamePrefix != null) {
                // The BE writes each partition column as "<name>=<value>/", so a '/' in a name adds a directory
                // level that the check for files already named with the prefix does not look into.
                List<String> namesWithSlash = partitionColumnIDs.stream()
                        .map(columnNames::get)
                        .filter(name -> name.contains("/"))
                        .collect(Collectors.toList());
                if (!namesWithSlash.isEmpty()) {
                    throw new SemanticException("partition column(s) %s contain '/', which \"file_name_prefix\" " +
                            "does not support. Rename them in the SELECT list.", namesWithSlash);
                }
            }

            this.partitionColumnIDs = Optional.of(partitionColumnIDs);
        }

        // csv options
        if (properties.containsKey(PROPERTY_CSV_COLUMN_SEPARATOR)) {
            csvColumnSeparator = Delimiter.convertDelimiter(properties.get(PROPERTY_CSV_COLUMN_SEPARATOR));
            int len = csvColumnSeparator.getBytes(StandardCharsets.UTF_8).length;
            if (len > CsvFormat.MAX_COLUMN_SEPARATOR_LENGTH || len == 0) {
                throw new SemanticException("The valid bytes length for '%s' is [%d, %d]",
                        PROPERTY_CSV_COLUMN_SEPARATOR, 1, CsvFormat.MAX_COLUMN_SEPARATOR_LENGTH);
            }
        }

        if (properties.containsKey(PROPERTY_CSV_ROW_DELIMITER)) {
            csvRowDelimiter = Delimiter.convertDelimiter(properties.get(PROPERTY_CSV_ROW_DELIMITER));
            int len = csvRowDelimiter.getBytes(StandardCharsets.UTF_8).length;
            if (len > CsvFormat.MAX_ROW_DELIMITER_LENGTH || len == 0) {
                throw new SemanticException("The valid bytes length for '%s' is [%d, %d]", PROPERTY_CSV_ROW_DELIMITER,
                        1, CsvFormat.MAX_ROW_DELIMITER_LENGTH);
            }
        }

        if (properties.containsKey(PROPERTY_CSV_INCLUDE_HEADER)) {
            String includeHeader = properties.get(PROPERTY_CSV_INCLUDE_HEADER);
            if (!includeHeader.equalsIgnoreCase("true") && !includeHeader.equalsIgnoreCase("false")) {
                throw new SemanticException("got invalid parameter \"csv.include_header\" = \"%s\", " +
                        "expect a boolean value (true or false).", includeHeader);
            }
            this.csvIncludeHeader = includeHeader.equalsIgnoreCase("true");
        }

        // csv enclose & escape options: accept exactly one single-byte ASCII character.
        // Reject empty, multi-character, or multi-byte (non-ASCII) values so that the
        // byte transmitted to BE unambiguously represents the user's intent.
        if (properties.containsKey(PROPERTY_CSV_ENCLOSE)) {
            byte[] bs = properties.get(PROPERTY_CSV_ENCLOSE).getBytes(StandardCharsets.UTF_8);
            if (bs.length != 1) {
                throw new SemanticException(
                        "csv.enclose must be a single-byte ASCII character, got \"%s\" (%d bytes)",
                        properties.get(PROPERTY_CSV_ENCLOSE), bs.length);
            }
            this.csvEnclose = bs[0];
        }

        if (properties.containsKey(PROPERTY_CSV_ESCAPE)) {
            byte[] bs = properties.get(PROPERTY_CSV_ESCAPE).getBytes(StandardCharsets.UTF_8);
            if (bs.length != 1) {
                throw new SemanticException(
                        "csv.escape must be a single-byte ASCII character, got \"%s\" (%d bytes)",
                        properties.get(PROPERTY_CSV_ESCAPE), bs.length);
            }
            this.csvEscape = bs[0];
        }

        // parquet options
        if (properties.containsKey(PROPERTY_PARQUET_USE_LEGACY_ENCODING)) {
            String useLegacyEncoding = properties.getOrDefault(PROPERTY_PARQUET_USE_LEGACY_ENCODING, "false");
            if (!useLegacyEncoding.equalsIgnoreCase("true") && !useLegacyEncoding.equalsIgnoreCase("false")) {
                throw new SemanticException("got invalid parameter \"parquet.use_legacy_encoding\" = \"%s\", " +
                        "expect a boolean value (true or false).", useLegacyEncoding);
            }
            this.parquetUseLegacyEncoding = useLegacyEncoding.equalsIgnoreCase("true");
        }

        if (properties.containsKey(PROPERTY_PARQUET_VERSION)) {
            String versionStr = properties.get(PROPERTY_PARQUET_VERSION);
            if (!SUPPORTED_PARQUET_VERSIONS.contains(versionStr)) {
                ErrorReport.reportSemanticException(ErrorCode.ERR_INVALID_VALUE, PROPERTY_PARQUET_VERSION, versionStr,
                        String.join(", ", SUPPORTED_PARQUET_VERSIONS));
            }
            parquetVersion = versionStr;
        }
    }

    /**
     * Prepares an unload with "file_name_prefix" to write. Its file names carry no query id, so another unload to
     * the same path with an overlapping prefix would replace its files, and if that unload then failed, its cleanup
     * would delete them by name. So this claims the path and prefix on this FE until releaseFileNamePrefix, failing
     * while another running unload holds an overlapping claim, and then checks that no file is named with the prefix
     * yet, unless "allow_overwrite" is set or the path is a file:// one. INSERT statements run on the leader FE, so the
     * claim covers the cluster. The check lists remote storage, so this runs right before the unload starts instead of
     * during analysis.
     *
     * @return whether a claim was taken, which the caller must release once the unload has finished; false for an
     * unload without "file_name_prefix"
     */
    public boolean claimFileNamePrefix() throws StarRocksException {
        if (fileNamePrefix == null) {
            return false;
        }
        synchronized (PREFIX_UNLOADS_IN_PROGRESS) {
            List<TableFunctionTable> unloads = PREFIX_UNLOADS_IN_PROGRESS.computeIfAbsent(path, k -> new ArrayList<>());
            for (TableFunctionTable unload : unloads) {
                String prefixInUse = unload.fileNamePrefix;
                if (prefixInUse.startsWith(fileNamePrefix) || fileNamePrefix.startsWith(prefixInUse)) {
                    throw new StarRocksException(String.format("another unload is writing under \"%s\" with %s " +
                                    "\"%s\", which overlaps \"%s\" of this one. Wait for it to finish, or use another " +
                                    "prefix or path.", path, PROPERTY_FILE_NAME_PREFIX, prefixInUse, fileNamePrefix));
                }
            }
            unloads.add(this);
        }
        boolean checked = false;
        try {
            checkFileNamePrefixNotUsed();
            checked = true;
        } finally {
            // whatever the listing throws, a failed check must not keep the prefix claimed
            if (!checked) {
                releaseFileNamePrefix();
            }
        }
        return true;
    }

    public void releaseFileNamePrefix() {
        synchronized (PREFIX_UNLOADS_IN_PROGRESS) {
            List<TableFunctionTable> unloads = PREFIX_UNLOADS_IN_PROGRESS.get(path);
            if (unloads != null && unloads.removeIf(unload -> unload == this) && unloads.isEmpty()) {
                PREFIX_UNLOADS_IN_PROGRESS.remove(path);
            }
        }
    }

    // Fails when files that the unload could overwrite already exist, unless "allow_overwrite" is set.
    private void checkFileNamePrefixNotUsed() throws StarRocksException {
        if (allowOverwrite) {
            return;
        }
        // A file:// path is a directory that only the BE and CN nodes have to mount for an unload, so a listing on this
        // FE would look at another directory. The writers on those nodes still fail on a file of the same name.
        if (path.regionMatches(true, 0, FILE_SCHEME_PREFIX, 0, FILE_SCHEME_PREFIX.length())) {
            return;
        }
        // with partition_by, the files go one directory level down per partition column
        String pattern = path + "*/".repeat(partitionColumnIDs.map(List::size).orElse(0)) + fileNamePrefix + "*";
        List<FileStatus> existingFiles;
        try {
            // only files can collide with the names the unload writes: a directory such as "orders_archive/" cannot
            existingFiles = FileSystem.getFileSystem(pattern, properties).globList(pattern, true);
        } catch (StarRocksException e) {
            throw new StarRocksException(String.format("failed to check whether files named with %s \"%s\" " +
                            "already exist under \"%s\": %s. Set \"%s\" = \"true\" to skip the check and overwrite " +
                            "such files.", PROPERTY_FILE_NAME_PREFIX, fileNamePrefix, path, e.getMessage(),
                    PROPERTY_ALLOW_OVERWRITE), e);
        }
        if (!existingFiles.isEmpty()) {
            throw new StarRocksException(String.format("%s \"%s\" is already used under \"%s\", for example by " +
                            "\"%s\". Remove those files, use another prefix or path, or set \"%s\" = \"true\" to " +
                            "overwrite them.", PROPERTY_FILE_NAME_PREFIX, fileNamePrefix, path,
                    existingFiles.get(0).getPath(), PROPERTY_ALLOW_OVERWRITE));
        }
    }

    // The directories of a location: what follows "scheme://authority", which may hold brackets for an IPv6 host.
    private static String directoriesOf(String location) {
        int schemeEnd = location.indexOf("://");
        if (schemeEnd < 0) {
            return location;
        }
        int directoriesStart = location.indexOf('/', schemeEnd + 3);
        return directoriesStart < 0 ? "" : location.substring(directoriesStart);
    }

    private static class SchemaBuilder {
        private List<Column> columns;

        public SchemaBuilder() {
            columns = Lists.newArrayList();
        }

        public SchemaBuilder column(String name, Type type) {
            columns.add(new Column(name, type, false, null, true, null, ""));
            return this;
        }

        public List<Column> build() {
            return columns;
        }
    }

    private static void rejectIfPresent(Map<String, String> props, String key, String against)
            throws DdlException {
        if (props.containsKey(key)) {
            throw new DdlException(
                    String.format("'%s' cannot be used together with '%s'", key, against));
        }
    }

    @Override
    public Set<TableWriteTrait> getWriteTraits() {
        return WRITE_TRAITS;
    }
}
