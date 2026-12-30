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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/fe/fe-core/src/main/java/org/apache/doris/catalog/Database.java

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package com.starrocks.catalog;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.gson.annotations.SerializedName;
import com.starrocks.catalog.Table.TableType;
import com.starrocks.catalog.system.information.InfoSchemaDb;
import com.starrocks.catalog.system.sys.SysDb;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.ErrorCode;
import com.starrocks.common.ErrorReport;
import com.starrocks.common.FeConstants;
import com.starrocks.common.Pair;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.io.Writable;
import com.starrocks.common.util.concurrent.lock.LockType;
import com.starrocks.common.util.concurrent.lock.Locker;
import com.starrocks.memory.estimate.IgnoreMemoryTrack;
import com.starrocks.persist.DropInfo;
import com.starrocks.persist.gson.SubtypeNotFoundException;
import com.starrocks.persist.proto.DatabasePB;
import com.starrocks.persist.proto.FunctionPB;
import com.starrocks.server.CatalogMgr;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.statistic.StatsConstants;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.zip.Adler32;

/**
 * Internal representation of db-related metadata. Owned by GlobalStateMgr instance.
 * Not thread safe.
 * <p/>
 * The static initialization method loadDb is the only way to construct a Db
 * object.
 * <p/>
 * Tables are stored in a map from the table name to the table object. They may
 * be loaded 'eagerly' at construction or 'lazily' on first reference. Tables
 * are accessed via getTable which may trigger a metadata read in two cases: *
 * if the table has never been loaded * if the table loading failed on the
 * previous attempt
 */
public class Database extends MetaObject implements Writable {
    private static final Logger LOG = LogManager.getLogger(Database.class);
    // empirical value.
    // assume that the time a lock is held by thread is less than 100ms
    public static final long TRY_LOCK_TIMEOUT_MS = 100L;

    @SerializedName(value = "i")
    private long id;
    @SerializedName(value = "n")
    private String fullQualifiedName;
    // user define function
    @SerializedName(value = "f")
    private ConcurrentMap<String, List<Function>> name2Function = Maps.newConcurrentMap();
    @SerializedName(value = "d")
    private volatile long dataQuotaBytes;
    @SerializedName(value = "r")
    private volatile long replicaQuotaSize;

    @IgnoreMemoryTrack
    private final Map<String, Table> nameToTable;
    private final Map<Long, Table> idToTable;

    // catalogName is set if the database comes from an external catalog
    private String catalogName;

    // This param is used to make sure db not dropped when leader node writes wal,
    // so this param does not need to be persisted,
    // and this param maybe not right when the db is dropped and the catalog has done a checkpoint,
    // but that's ok to meet our needs.
    private volatile boolean exist = true;

    // For external database location like hdfs://name_node:9000/user/hive/warehouse/test.db/
    private String location;

    // not realtime usedQuota value to make a fast check for database data and replica quota
    public volatile AtomicLong usedDataQuotaBytes = new AtomicLong(0);
    public volatile AtomicLong usedReplicaQuotaBytes = new AtomicLong(0);

    public Database() {
        this(0, null);
    }

    public Database(long id, String name) {
        this(id, name, "");
    }

    public Database(long id, String name, String location) {
        this.id = id;
        this.fullQualifiedName = name;
        if (this.fullQualifiedName == null) {
            this.fullQualifiedName = "";
        }
        this.idToTable = new ConcurrentHashMap<>();
        this.nameToTable = new ConcurrentHashMap<>();
        this.dataQuotaBytes = FeConstants.DEFAULT_DB_DATA_QUOTA_BYTES;
        this.replicaQuotaSize = FeConstants.DEFAULT_DB_REPLICA_QUOTA_SIZE;
        this.location = location;
    }

    public long getId() {
        return id;
    }

    /**
     * Get the unique id of database in string format, since we already ensure
     * the uniqueness of id for internal database, we just convert it to string
     * and return.
     * Note: for external database, we use database name as the privilege entry
     * id, not the uuid returned by this interface.
     *
     * @return unique id of database in string format
     */
    public String getUUID() {
        if (CatalogMgr.isExternalCatalog(catalogName)) {
            return catalogName + "." + fullQualifiedName;
        }
        return Long.toString(id);
    }

    public String getOriginName() {
        return fullQualifiedName;
    }

    public String getFullName() {
        return fullQualifiedName;
    }

    public String getLocation() {
        return location;
    }

    public Database setLocation(String location) {
        this.location = location;
        return this;
    }

    public void setDataQuota(long newQuota) {
        Preconditions.checkArgument(newQuota >= 0L);
        LOG.info("database[{}] set quota from {} to {}", fullQualifiedName, dataQuotaBytes, newQuota);
        this.dataQuotaBytes = newQuota;
    }

    public void setReplicaQuota(long newQuota) {
        Preconditions.checkArgument(newQuota >= 0L);
        LOG.info("database[{}] set replica quota from {} to {}", fullQualifiedName, replicaQuotaSize, newQuota);
        this.replicaQuotaSize = newQuota;
    }

    public long getDataQuota() {
        return dataQuotaBytes;
    }

    public long getReplicaQuota() {
        return replicaQuotaSize;
    }

    public boolean isTableExist(Table table) {
        if (table.isTemporaryTable()) {
            return idToTable.containsKey(table.getId());
        } else {
            return nameToTable.containsKey(table.getName());
        }
    }

    public boolean registerTableUnlocked(Table table) {
        if (table == null) {
            return false;
        }
        if (table.isTemporaryTable()) {
            long tableId = table.getId();
            if (idToTable.containsKey(tableId)) {
                return false;
            }
            idToTable.put(tableId, table);
        } else {
            String tableName = table.getName();
            if (nameToTable.containsKey(tableName)) {
                return false;
            }
            idToTable.put(table.getId(), table);
            nameToTable.put(table.getName(), table);
        }
        return true;
    }

    public void unRegisterTableUnlocked(Table table) {
        if (table == null) {
            return;
        }

        idToTable.remove(table.getId());
        if (!table.isTemporaryTable()) {
            nameToTable.remove(table.getName());
        }
    }

    public void dropTable(String tableName, boolean isSetIfExists, boolean isForce) throws DdlException {
        Table table;
        Locker locker = new Locker();
        locker.lockDatabase(id, LockType.WRITE);
        try {
            table = nameToTable.get(tableName);
            if (table == null && isSetIfExists) {
                return;
            }
            if (table == null) {
                ErrorReport.reportDdlException(ErrorCode.ERR_BAD_TABLE_ERROR, tableName);
                return;
            }
            if (!isForce &&
                    GlobalStateMgr.getCurrentState().getGlobalTransactionMgr().existCommittedTxns(id, table.getId(), null)) {
                throw new DdlException("There are still some transactions in the COMMITTED state waiting to be completed. " +
                        "The table [" + table.getName() +
                        "] cannot be dropped. If you want to forcibly drop(cannot be recovered)," +
                        " please use \"DROP TABLE <table> FORCE\".");
            }
            DropInfo info = new DropInfo(id, table.getId(), -1L, isForce);
            GlobalStateMgr.getCurrentState().getEditLog().logDropTable(info, wal -> {
                unprotectDropTable(table.getId(), isForce, false);
            });
        } finally {
            locker.unLockDatabase(id, LockType.WRITE);
        }

        if (isForce) {
            table.delete(getId(), false);
        }

        LOG.info("Finished log drop table '{}' from database '{}'. tableId: {} tableType: {} force: {}",
                tableName, fullQualifiedName, table.getId(), table.getType(), isForce);
    }

    public void dropTemporaryTable(long tableId, String tableName, boolean isSetIfExists, boolean isForce) throws DdlException {
        Table table;
        Locker locker = new Locker();
        locker.lockDatabase(id, LockType.WRITE);
        try {
            table = idToTable.get(tableId);
            if (table == null) {
                if (isSetIfExists) {
                    return;
                }
                ErrorReport.reportDdlException(ErrorCode.ERR_BAD_TABLE_ERROR, tableName);
            }
            DropInfo info = new DropInfo(id, table.getId(), -1L, isForce);
            GlobalStateMgr.getCurrentState().getEditLog().logDropTable(info, wal -> {
                unprotectDropTemporaryTable(tableId, isForce, false);
            });
        } finally {
            locker.unLockDatabase(id, LockType.WRITE);
        }

        // A temporary table can never be recovered, so every drop of one deletes it, forced or not, as dropTable
        // does for a force drop, and LocalMetastore#replayDropTable deletes it the same way. A cloud-native table
        // then sits in the recycle bin as unrecoverable on every frontend until the leader's recycle bin erases it;
        // that erase, journaled, is what takes it out of the other recycle bins and its tablets out of every
        // TabletInvertedIndex.
        try {
            table.delete(getId(), false);
        } catch (Exception e) {
            // The drop is journaled and done, so the caller must still take the table out of its session: otherwise
            // this frontend, once a follower, fails to replay the session's next temporary table of the same name.
            // The delete fails so when this frontend stops being the leader while it runs, as the journal then
            // refuses the record the delete writes for an auto-increment column. Delete the table as a replayed drop
            // does, which writes nothing to the journal: this frontend then holds it in its recycle bin like every
            // other one, and lets it go with the erase that the next leader journals.
            LOG.warn("Failed to delete dropped temporary table '{}' of database '{}', deleting it as a replayed "
                    + "drop does. tableId: {}", tableName, fullQualifiedName, tableId, e);
            table.delete(getId(), true);
        }
    }

    /**
     * Drop a table from this database.
     *
     * <p>
     * Note: Prefer to modify {@link Table#onDrop(Database, boolean, boolean)} and
     * {@link Table#delete(long, boolean)} rather than this function.
     *
     * @param tableId     the id of the table to be dropped
     * @param isForceDrop is this a force drop
     * @param isReplay    is this a log replay operation
     * @return The dropped table
     */
    public Table unprotectDropTable(long tableId, boolean isForceDrop, boolean isReplay) {
        Table table = dropTable(tableId);
        if (table != null) {
            table.onDrop(this, isForceDrop, isReplay);
            if (!isForceDrop) {
                GlobalStateMgr.getCurrentState().getRecycleBin().recycleTable(id, table, true);
            }
            LOG.info("Finished drop table '{}' from database '{}'. tableId: {} force: {} replay: {}",
                    table.getName(), getOriginName(), tableId, isForceDrop, isReplay);
        }
        return table;
    }

    public Table unprotectDropTemporaryTable(long tableId, boolean isForceDrop, boolean isReplay) {
        Table table = dropTemporaryTable(tableId);
        if (table != null) {
            table.onDrop(this, isForceDrop, isReplay);
            LOG.info("Finished drop temporary table '{}' from database '{}', tableId: {}, sessionId: {}",
                    table.getName(), getOriginName(), tableId, ((OlapTable) table).getSessionId());
        }
        return table;
    }

    public Table dropTable(long tableId) {
        Table table = this.idToTable.get(tableId);
        if (table != null) {
            this.nameToTable.remove(table.getName());
            this.idToTable.remove(tableId);
        }
        return table;
    }

    public Table dropTable(String tableName) {
        Table table = this.nameToTable.get(tableName);
        if (table != null) {
            this.nameToTable.remove(tableName);
            this.idToTable.remove(table.getId());
        }
        return table;
    }

    public Table dropTemporaryTable(long tableId) {
        Table table = this.idToTable.get(tableId);
        if (table != null) {
            Preconditions.checkArgument(table.isTemporaryTable(), "table should be temporary table");
            this.idToTable.remove(tableId);
        }
        return table;
    }

    public List<Table> getTables() {
        return new ArrayList<>(idToTable.values());
    }

    public int getTableNumber() {
        return idToTable.size();
    }

    public List<Table> getTemporaryTables() {
        return idToTable.values().stream().filter(t -> t.isTemporaryTable()).collect(Collectors.toList());
    }

    public List<Table> getViews() {
        List<Table> views = new ArrayList<>();
        for (Table table : idToTable.values()) {
            if (TableType.VIEW == table.getType()) {
                views.add(table);
            }
        }
        return views;
    }

    public List<MaterializedView> getMaterializedViews() {
        return idToTable.values().stream()
                .filter(Table::isMaterializedView)
                .map(x -> (MaterializedView) x)
                .collect(Collectors.toList());
    }

    /**
     * Returns an unmodifiable view of the table names in this database.
     *
     * <p>NOTE: despite the "WithLock" suffix, this method acquires <b>no</b>
     * database lock. The name is retained for API compatibility with
     * existing callers. {@code nameToTable} is a {@link ConcurrentHashMap},
     * and its {@code keySet()} is already a thread-safe weakly-consistent
     * view, so no locking is required to read it safely. Callers that need
     * a stable snapshot must copy the returned set themselves (e.g.
     * {@code new HashSet<>(db.getTableNamesViewWithLock())}).
     */
    public Set<String> getTableNamesViewWithLock() {
        return Collections.unmodifiableSet(this.nameToTable.keySet());
    }

    /**
     * This is a thread-safe method when idToTable is a concurrent hash map
     */
    public Table getTable(long tableId) {
        return idToTable.get(tableId);
    }

    public Table getTable(String tableName) {
        return nameToTable.get(tableName);
    }

    /**
     * Every visible rollup or synchronous materialized view named {@code indexName}, with its table. A synchronous
     * materialized view's name is unique in the database, but a rollup's only in its table, so more than one table
     * can have one.
     *
     * <p>The base index of a table, which is named after the table, is left out: {@code [_SYNC_MV_]} reads a
     * materialized index that cannot be read by a table name, and a table is read by its name.
     *
     * <p>A temporary table is visible only in the session that created it, and {@link #idToTable} holds every
     * session's: the ones of other sessions than {@code sessionId} are left out, as a name lookup leaves them out.
     */
    public List<Pair<Table, MaterializedIndexMeta>> getMaterializedViewIndexes(String indexName, UUID sessionId) {
        // TODO: add an index to speed it up.
        List<Pair<Table, MaterializedIndexMeta>> indexes = new ArrayList<>();
        for (Table table : idToTable.values()) {
            if (table instanceof OlapTable) {
                OlapTable olapTable = (OlapTable) table;
                if (olapTable.isTemporaryTable() && !olapTable.getSessionId().equals(sessionId)) {
                    continue;
                }
                for (MaterializedIndexMeta mvMeta : olapTable.getVisibleIndexMetas()) {
                    if (mvMeta.getIndexMetaId() == olapTable.getBaseIndexMetaId()) {
                        continue;
                    }
                    String name = olapTable.getIndexNameByMetaId(mvMeta.getIndexMetaId());
                    if (name == null) {
                        continue;
                    }
                    if (name.equals(indexName)) {
                        indexes.add(Pair.create(table, mvMeta));
                    }
                }
            }
        }
        return indexes;
    }

    @Override
    public int getSignature(int signatureVersion) {
        Adler32 adler32 = new Adler32();
        adler32.update(signatureVersion);
        adler32.update(this.fullQualifiedName.getBytes(StandardCharsets.UTF_8));
        return Math.abs((int) adler32.getValue());
    }

    public boolean isExist() {
        return exist;
    }




    @Override
    public int hashCode() {
        return Long.hashCode(id);
    }

    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof Database)) {
            return false;
        }

        Database database = (Database) obj;

        if (idToTable != database.idToTable) {
            if (idToTable.size() != database.idToTable.size()) {
                return false;
            }
            for (Entry<Long, Table> entry : idToTable.entrySet()) {
                long key = entry.getKey();
                if (!database.idToTable.containsKey(key)) {
                    return false;
                }
                if (!entry.getValue().equals(database.idToTable.get(key))) {
                    return false;
                }
            }
        }

        return (id == database.id) && (fullQualifiedName.equals(database.fullQualifiedName)
                && dataQuotaBytes == database.dataQuotaBytes);
    }

    public void setName(String name) {
        this.fullQualifiedName = name;
    }

    public void setCatalogName(String name) {
        this.catalogName = name;
    }

    public String getCatalogName() {
        return catalogName;
    }

    public synchronized void addFunction(Function function) throws StarRocksException {
        addFunction(function, false, false);
    }

    public synchronized void addFunction(Function function, boolean allowExists, boolean createIfNotExists) throws
            StarRocksException {
        if (checkAddFunction(function, allowExists, createIfNotExists)) {
            GlobalFunctionMgr.assignIdToUserDefinedFunction(function);
            GlobalStateMgr.getCurrentState().getEditLog().logAddFunction(function, wail -> addFunctionInternal(function));
        }
    }

    private synchronized void addFunctionInternal(Function function) {
        String functionName = function.getFunctionName().getFunction();
        List<Function> existFuncs = name2Function.getOrDefault(functionName, ImmutableList.of());
        name2Function.put(functionName, GlobalFunctionMgr.addOrReplaceFunction(function, existFuncs));
    }

    public static void replayCreateFunctionLog(Function function) {
        String dbName = function.getFunctionName().getDb();
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbName);
        if (db == null) {
            throw new Error("unknown database when replay log, db=" + dbName);
        }
        db.addFunctionInternal(function);
    }

    private boolean checkAddFunction(Function function, boolean allowExists, boolean createIfNotExists)
            throws StarRocksException {
        String functionName = function.getFunctionName().getFunction();
        List<Function> existFuncs = name2Function.getOrDefault(functionName, ImmutableList.of());
        if (allowExists && createIfNotExists) {
            // In most DB system (like MySQL, Oracle, Snowflake etc.), these two conditions are not allowed to use together
            throw new StarRocksException(
                    "\"IF NOT EXISTS\" and \"OR REPLACE\" cannot be used together in the same CREATE statement");
        }
        for (Function existFunc : existFuncs) {
            if (function.compare(existFunc, Function.CompareMode.IS_IDENTICAL)) {
                if (createIfNotExists) {
                    LOG.info("create function [{}] which already exists", functionName);
                    return false;
                } else if (!allowExists) {
                    throw new StarRocksException("function already exists");
                }
            }
        }
        return true;
    }

    public synchronized void dropFunction(FunctionSearchDesc function, boolean dropIfExists) throws StarRocksException {
        if (checkDropFunction(function, dropIfExists)) {
            GlobalStateMgr.getCurrentState().getEditLog().logDropFunction(function, wal -> dropFunctionInternal(function));
        }
    }

    public synchronized void dropFunctionForRestore(Function function) {
        FunctionSearchDesc fnDesc = new FunctionSearchDesc(function.getFunctionName(), function.getArgs(), function.hasVarArgs());
        dropFunctionInternal(fnDesc);
    }

    public synchronized void replayDropFunction(FunctionSearchDesc functionSearchDesc) {
        dropFunctionInternal(functionSearchDesc);
    }

    public static void replayDropFunctionLog(FunctionSearchDesc functionSearchDesc) {
        String dbName = functionSearchDesc.getName().getDb();
        Database db = GlobalStateMgr.getCurrentState().getLocalMetastore().getDb(dbName);
        if (db == null) {
            throw new Error("unknown database when replay log, db=" + dbName);
        }
        db.replayDropFunction(functionSearchDesc);
    }

    public Function getFunction(FunctionSearchDesc function) {
        String functionName = function.getName().getFunction();
        List<Function> existFuncs = name2Function.get(functionName);
        if (existFuncs == null) {
            return null;
        }
        Function func = null;
        for (Function existFunc : existFuncs) {
            if (function.isIdentical(existFunc)) {
                func = existFunc;
                break;
            }
        }
        return func;
    }

    private void dropFunctionInternal(FunctionSearchDesc function) {
        String functionName = function.getName().getFunction();
        List<Function> existFuncs = name2Function.get(functionName);
        if (existFuncs == null) {
            return;
        }
        boolean isFound = false;
        List<Function> newFunctions = new ArrayList<>();
        for (Function existFunc : existFuncs) {
            if (function.isIdentical(existFunc)) {
                isFound = true;
            } else {
                newFunctions.add(existFunc);
            }
        }
        if (!isFound) {
            return;
        }
        if (newFunctions.isEmpty()) {
            name2Function.remove(functionName);
        } else {
            name2Function.put(functionName, newFunctions);
        }
    }

    private boolean checkDropFunction(FunctionSearchDesc function, boolean dropIfExists) throws StarRocksException {
        String functionName = function.getName().getFunction();
        List<Function> existFuncs = name2Function.get(functionName);
        if (existFuncs == null) {
            if (dropIfExists) {
                LOG.info("drop function [{}] which does not exist", functionName);
                return false;
            }
            throw new StarRocksException("Unknown function, function=" + function.toString());
        }
        boolean isFound = false;
        for (Function existFunc : existFuncs) {
            if (function.isIdentical(existFunc)) {
                isFound = true;
            } 
        }
        if (!isFound) {
            if (dropIfExists) {
                LOG.info("drop function [{}] which does not exist", functionName);
                return false;
            }
            throw new StarRocksException("Unknown function, function=" + function.toString());
        }
        return true;
    }

    public synchronized Function getFunction(Function desc, Function.CompareMode mode) {
        List<Function> fns = name2Function.get(desc.getFunctionName().getFunction());
        if (fns == null) {
            return null;
        }
        return Function.getFunction(fns, desc, mode);
    }

    public synchronized List<Function> getFunctions() {
        List<Function> functions = Lists.newArrayList();
        for (Map.Entry<String, List<Function>> entry : name2Function.entrySet()) {
            functions.addAll(entry.getValue());
        }
        return functions;
    }

    public synchronized Map<String, List<Function>> getNameToFunction() {
        return Maps.newHashMap(name2Function);
    }

    public synchronized List<Function> getFunctionsByName(String functionName) {
        return name2Function.getOrDefault(functionName, ImmutableList.of());
    }

    public boolean isSystemDatabase() {
        return fullQualifiedName.equalsIgnoreCase(InfoSchemaDb.DATABASE_NAME) ||
                fullQualifiedName.equalsIgnoreCase(SysDb.DATABASE_NAME);
    }

    public boolean isStatisticsDatabase() {
        return fullQualifiedName.equalsIgnoreCase(StatsConstants.STATISTICS_DB_NAME);
    }

    public static boolean isSystemDatabase(String fullQualifiedName) {
        return fullQualifiedName.equalsIgnoreCase(InfoSchemaDb.DATABASE_NAME) ||
                fullQualifiedName.equalsIgnoreCase(SysDb.DATABASE_NAME);
    }

    public static boolean isStatisticsDatabase(String fullQualifiedName) {
        return fullQualifiedName.equalsIgnoreCase(StatsConstants.STATISTICS_DB_NAME);
    }

    public static boolean isSystemOrInternalDatabase(String dbName) {
        return isSystemDatabase(dbName) || isStatisticsDatabase(dbName);
    }

    // the invoker should hold db's writeLock
    public void setExist(boolean exist) {
        this.exist = exist;
    }

    public boolean getExist() {
        return exist;
    }

    public List<PhysicalPartition> getPartitionSamples() {
        return this.idToTable.values()
                .stream()
                .filter(table -> table instanceof OlapTable)
                .map(table -> ((OlapTable) table).getPartitionSample())
                .filter(Objects::nonNull)
                .collect(Collectors.toList());
    }

    public int getOlapPartitionsCount() {
        return this.idToTable.values()
                .stream()
                .filter(table -> table instanceof OlapTable)
                .mapToInt(table -> ((OlapTable) table).getPartitionsCount())
                .sum();
    }

    /** Image v3 form: the database without its tables, which are entries of the TABLE section. */
    public DatabasePB toProto() {
        DatabasePB.Builder builder = DatabasePB.newBuilder()
                .setMeta(toMetaObjectProto())
                .setId(id)
                .setDataQuotaBytes(dataQuotaBytes)
                .setReplicaQuotaSize(replicaQuotaSize);
        if (fullQualifiedName != null) {
            builder.setFullQualifiedName(fullQualifiedName);
        }
        // Keyed by function name in memory; each function carries its name.
        for (List<Function> functions : name2Function.values()) {
            for (Function function : functions) {
                if (function != null) {
                    builder.addFunctions(function.toProto());
                }
            }
        }
        return builder.build();
    }

    public static Database fromProto(DatabasePB pb) {
        // The same constructor GSON uses.
        Database database = new Database();
        if (pb.hasMeta()) {
            database.fillFromMetaObjectProto(pb.getMeta());
        }
        database.id = pb.getId();
        Preconditions.checkArgument(pb.hasFullQualifiedName() && !pb.getFullQualifiedName().isEmpty(),
                "missing name of image database %s", database.id);
        database.fullQualifiedName = pb.getFullQualifiedName();
        database.name2Function = Maps.newConcurrentMap();
        for (FunctionPB functionPb : pb.getFunctionsList()) {
            Function function;
            try {
                function = Function.fromProto(functionPb);
            } catch (SubtypeNotFoundException e) {
                if (!Config.metadata_ignore_unknown_subtype) {
                    throw e;
                }
                // Match v2's per-function filtering; propagating to the entry reader would skip the whole database.
                LOG.warn("ignore function {} in database {} ({}): unknown subtype {}",
                        functionPb.getCore().getName().getFn(), database.fullQualifiedName,
                        database.id, e.getSubtype(), e);
                continue;
            }
            FunctionName name = function.getFunctionName();
            Preconditions.checkArgument(name != null && name.getFunction() != null && !name.getFunction().isEmpty(),
                    "missing function name in image database %s (%s)", database.fullQualifiedName, database.id);
            database.name2Function.computeIfAbsent(name.getFunction(), ignored -> new ArrayList<>()).add(function);
        }
        if (pb.hasDataQuotaBytes()) {
            database.dataQuotaBytes = pb.getDataQuotaBytes();
        }
        if (pb.hasReplicaQuotaSize()) {
            database.replicaQuotaSize = pb.getReplicaQuotaSize();
        }
        return database;
    }
}
