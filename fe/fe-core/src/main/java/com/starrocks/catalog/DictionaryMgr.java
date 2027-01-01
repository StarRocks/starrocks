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
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.google.gson.annotations.SerializedName;
import com.starrocks.authorization.PrivilegeBuiltinConstants;
import com.starrocks.common.AnalysisException;
import com.starrocks.common.Config;
import com.starrocks.common.DdlException;
import com.starrocks.common.MetaNotFoundException;
import com.starrocks.common.Pair;
import com.starrocks.common.StarRocksException;
import com.starrocks.common.Status;
import com.starrocks.common.ThreadPoolManager;
import com.starrocks.common.io.Writable;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.common.util.UUIDUtil;
import com.starrocks.persist.DictionaryMgrInfo;
import com.starrocks.persist.DropDictionaryInfo;
import com.starrocks.persist.ImageWriter;
import com.starrocks.persist.UpdateDictionaryLog;
import com.starrocks.persist.UpdateDictionaryMgrLog;
import com.starrocks.persist.WALApplier;
import com.starrocks.persist.gson.GsonPostProcessable;
import com.starrocks.persist.image.ImageWriterV3;
import com.starrocks.persist.image.SectionId;
import com.starrocks.persist.image.SectionLoader;
import com.starrocks.persist.image.SectionWriter;
import com.starrocks.persist.metablock.SRMetaBlockEOFException;
import com.starrocks.persist.metablock.SRMetaBlockException;
import com.starrocks.persist.metablock.SRMetaBlockID;
import com.starrocks.persist.metablock.SRMetaBlockReader;
import com.starrocks.persist.metablock.SRMetaBlockWriter;
import com.starrocks.persist.proto.DictionaryMgrPB;
import com.starrocks.persist.proto.DictionaryNamePB;
import com.starrocks.persist.proto.DictionaryPB;
import com.starrocks.planner.DataSink;
import com.starrocks.planner.DescriptorTable;
import com.starrocks.planner.DictionaryCacheSink;
import com.starrocks.planner.PlanFragment;
import com.starrocks.planner.ScanNode;
import com.starrocks.proto.PProcessDictionaryCacheRequest;
import com.starrocks.proto.PProcessDictionaryCacheRequestType;
import com.starrocks.proto.PProcessDictionaryCacheResult;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.DefaultCoordinator;
import com.starrocks.qe.QeProcessorImpl;
import com.starrocks.qe.scheduler.Coordinator;
import com.starrocks.rpc.BackendServiceClient;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.WarehouseManager;
import com.starrocks.sql.StatementPlanner;
import com.starrocks.sql.ast.CreateDictionaryStmt;
import com.starrocks.sql.ast.OriginStatement;
import com.starrocks.sql.ast.QueryStatement;
import com.starrocks.sql.ast.StatementBase;
import com.starrocks.sql.parser.ParsingException;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.system.Backend;
import com.starrocks.system.ComputeNode;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TStatusCode;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.warehouse.Warehouse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

public class DictionaryMgr implements Writable, GsonPostProcessable {
    private static final Logger LOG = LoggerFactory.getLogger(DictionaryMgr.class);

    @SerializedName(value = "dictionariesMapById")
    private Map<Long, Dictionary> dictionariesMapById = new HashMap<>();
    @SerializedName(value = "dictionariesIdMapByName")
    private Map<String, Long> dictionariesIdMapByName = new HashMap<>();
    @SerializedName(value = "nextTxnId")
    private volatile long nextTxnId = 1L;
    @SerializedName(value = "nextDictionaryId")
    private volatile long nextDictionaryId = 1L;

    private Set<Long> unfinishedRefreshTasks = Sets.newHashSet();
    private final Set<Long> runningRefreshTasks = Sets.newHashSet();

    private final Lock lock = new ReentrantLock();

    private final ExecutorService executor =
            ThreadPoolManager.newDaemonFixedThreadPool(
                    Config.refresh_dictionary_cache_thread_num, Integer.MAX_VALUE, "refresh-dictionary-cache-pool",
                    true);

    public DictionaryMgr() {
    }

    public void scheduleTasks() {
        lock.lock();
        try {
            if (!GlobalStateMgr.getCurrentState().isLeader()) {
                return;
            }

            List<UpdateDictionaryLog> updateDictionaryLogList = Lists.newArrayList();
            long ts = System.currentTimeMillis();
            for (Map.Entry<Long, Dictionary> entry : dictionariesMapById.entrySet()) {
                long id = entry.getKey();
                Dictionary dictionary = dictionariesMapById.get(id);
                // regular schedule
                if ((dictionary.getNextSchedulableTime() <= System.currentTimeMillis() &&
                        !unfinishedRefreshTasks.contains(id)) ||
                        // follower -> leader when dictionary is refreshing.
                        (dictionary.isRefreshing() && !runningRefreshTasks.contains(id))) {
                    UpdateDictionaryLog updateDictionaryLog = new UpdateDictionaryLog(id, ts);
                    updateDictionaryLog.setState(Dictionary.DictionaryState.REFRESHING);
                    updateDictionaryLogList.add(updateDictionaryLog);
                }
            }

            if (!updateDictionaryLogList.isEmpty()) {
                GlobalStateMgr.getCurrentState().getEditLog().logModifyDictionaryMgr(
                        new UpdateDictionaryMgrLog(updateDictionaryLogList),
                        wal -> {
                            for (UpdateDictionaryLog log : updateDictionaryLogList) {
                                Dictionary dict = dictionariesMapById.get(log.getDictionaryId());
                                dict.setRefreshing(log.getTs());
                                unfinishedRefreshTasks.add(dict.getDictionaryId());
                            }
                        });
            }

            for (Long dictionaryId : unfinishedRefreshTasks) {
                // new added task
                if (!runningRefreshTasks.contains(dictionaryId)) {
                    resigerUnfinishedToRunningUnlocked(dictionaryId);

                    RefreshDictionaryCacheWorker task =
                            new RefreshDictionaryCacheWorker(dictionariesMapById.get(dictionaryId),
                                    getAndIncrementTxnIdUnlocked());
                    try {
                        submit(task);
                    } catch (RejectedExecutionException e) {
                        runningRefreshTasks.remove(dictionaryId); // re-schedule later
                    }
                }
            }
        } finally {
            lock.unlock();
        }
    }

    public static void fillBackendsOrComputeNodes(List<TNetworkAddress> nodes) {
        List<Backend> backends = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getAvailableBackends();
        for (Backend backend : backends) {
            nodes.add(backend.getBrpcAddress());
        }

        List<ComputeNode> computeNodes =
                GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getAvailableComputeNodes();
        for (ComputeNode cn : computeNodes) {
            nodes.add(cn.getBrpcAddress());
        }
    }

    public static Pair<Boolean, String> processDictionaryCacheInteranl(PProcessDictionaryCacheRequest request,
                                                                       List<TNetworkAddress> beNodes,
                                                                       List<PProcessDictionaryCacheResult> results) {
        for (TNetworkAddress address : beNodes) {
            PProcessDictionaryCacheResult result = null;
            try {
                Future<PProcessDictionaryCacheResult> future =
                        BackendServiceClient.getInstance().processDictionaryCache(address, request);
                result = future.get();
            } catch (Exception e) {
                LOG.warn(" processDictionaryCache failed in: " + address + " rpc error :" + e.getMessage());
                return new Pair<>(true, e.getMessage());
            }

            TStatusCode code = TStatusCode.findByValue(result.status.statusCode);
            if (code != TStatusCode.OK) {
                LOG.warn(" processDictionaryCache failed in: " + address + " err msg " + result.status.errorMsgs);
                String errMsg = result.status.errorMsgs.size() == 0 ? "" : result.status.errorMsgs.get(0);
                return new Pair<>(true, errMsg);
            }

            if (results != null) {
                results.add(result);
            }
        }
        LOG.info("finish processDictionaryCache dictionary id: {}, request type: {}",
                request.dictId, request.txnId, request.type);
        return new Pair<>(false, "");
    }

    public void createDictionary(CreateDictionaryStmt stmt, String catalogName, String dbName) throws DdlException {
        Dictionary dictionary = new Dictionary(getAndIncrementDictionaryId(), stmt.getDictionaryName(),
                stmt.getQueryableObject(), catalogName, dbName, stmt.getDictionaryKeys(),
                stmt.getDictionaryValues(), stmt.getProperties());
        dictionary.buildDictionaryProperties();
        GlobalStateMgr.getCurrentState().getEditLog()
                .logCreateDictionary(dictionary, wal -> addDictionary(dictionary));

        if (dictionary.needWarmUp()) {
            try {
                refreshDictionary(stmt.getDictionaryName());
            } catch (MetaNotFoundException e) {
                throw new DdlException("create dictionary failed: " + e.getMessage());
            }
        } else {
            dictionary.updateNextSchedulableTime(dictionary.getRefreshInterval());
        }
    }

    public void dropDictionary(String dictionaryName, boolean isCacheOnly)
            throws MetaNotFoundException {
        Dictionary dictionary = null;
        lock.lock();
        try {
            dictionary = getDictionaryByName(dictionaryName);
            if (dictionary == null) {
                throw new MetaNotFoundException("refreshed dictionary not found");
            }

            if (!isCacheOnly) {
                DropDictionaryInfo info = new DropDictionaryInfo(dictionaryName);
                final Dictionary finalDictionary = dictionary;
                GlobalStateMgr.getCurrentState().getEditLog().logDropDictionary(info, wal -> {
                    dropDictionaryInternal(finalDictionary);
                });
            }
        } finally {
            lock.unlock();
        }
        if (isCacheOnly) {
            // reset dictionary state if just clear the dictionary cache
            getDictionaryByName(dictionaryName).resetState();
        }
        clearDictionaryCache(dictionary, false);
    }

    private void dropDictionaryInternal(Dictionary dictionary) {
        dictionariesMapById.remove(dictionary.getDictionaryId());
        dictionariesIdMapByName.remove(dictionary.getDictionaryName());
        unfinishedRefreshTasks.remove(dictionary.getDictionaryId());
    }

    public void replayDropDictionary(String dictionaryName) {
        Dictionary dictionary;
        lock.lock();
        try {
            dictionary = getDictionaryByName(dictionaryName);
            if (dictionary != null) {
                dropDictionaryInternal(dictionary);
            }
        } finally {
            lock.unlock();
        }
        if (dictionary != null) {
            clearDictionaryCache(dictionary, false);
        }
    }

    public void refreshDictionary(String dictionaryName) throws MetaNotFoundException {
        lock.lock();
        try {
            Dictionary dictionary = getDictionaryByName(dictionaryName);
            if (dictionary == null) {
                throw new MetaNotFoundException("refreshed dictionary not found");
            }

            long ts = System.currentTimeMillis();
            UpdateDictionaryLog updateDictionaryLog = new UpdateDictionaryLog(dictionary.getDictionaryId(), ts);
            updateDictionaryLog.setState(Dictionary.DictionaryState.REFRESHING);
            GlobalStateMgr.getCurrentState().getEditLog().logModifyDictionaryMgr(
                    new UpdateDictionaryMgrLog(Lists.newArrayList(updateDictionaryLog)),
                    wal -> dictionary.setRefreshing(ts));
            unfinishedRefreshTasks.add(dictionary.getDictionaryId());
        } finally {
            lock.unlock();
        }
    }

    public void cancelRefreshDictionary(String dictionaryName) {
        lock.lock();
        try {
            Dictionary dictionary = getDictionaryByName(dictionaryName);
            clearDictionaryCache(dictionary, true);
        } finally {
            lock.unlock();
        }
    }

    public void clearDictionaryCache(Dictionary dictionary, boolean cancel) {
        PProcessDictionaryCacheRequest request = new PProcessDictionaryCacheRequest();
        request.dictId = dictionary.getDictionaryId();
        request.isCancel = cancel;
        request.type = PProcessDictionaryCacheRequestType.CLEAR;

        List<TNetworkAddress> beNodes = Lists.newArrayList();
        fillBackendsOrComputeNodes(beNodes);

        DictionaryMgr.processDictionaryCacheInteranl(request, beNodes, null);
    }

    public void addDictionary(Dictionary dictionary) {
        lock.lock();
        try {
            dictionariesMapById.put(dictionary.getDictionaryId(), dictionary);
            dictionariesIdMapByName.put(dictionary.getDictionaryName(), dictionary.getDictionaryId());
            // init for every dictionary
            dictionary.setLastSuccessVersion(0L);
        } finally {
            lock.unlock();
        }
    }

    public boolean isExist(String dictionaryName) {
        lock.lock();
        boolean isExist = false;
        try {
            for (Map.Entry<Long, Dictionary> entry : dictionariesMapById.entrySet()) {
                Dictionary dictionary = entry.getValue();
                if (dictionaryName.equals(dictionary.getDictionaryName())) {
                    isExist = true;
                    break;
                }
            }
        } finally {
            lock.unlock();
        }
        return isExist;
    }

    public void unresigerRunningAndUnfinised(long dictionaryId) {
        lock.lock();
        try {
            runningRefreshTasks.remove(dictionaryId);
            unfinishedRefreshTasks.remove(dictionaryId);
        } finally {
            lock.unlock();
        }
    }

    public Dictionary getDictionaryByName(String dictionaryName) {
        return dictionariesMapById.get(dictionariesIdMapByName.get(dictionaryName));
    }

    // Called from query threads, so take the lock: the map is a plain HashMap. CANCEL REFRESH holds the lock
    // while it calls every node, so wait at most timeoutMs. Returns null if the dictionary does not exist or
    // the lock stays busy.
    public Dictionary tryGetDictionaryById(long dictionaryId, long timeoutMs) throws InterruptedException {
        if (!lock.tryLock(timeoutMs, TimeUnit.MILLISECONDS)) {
            return null;
        }
        try {
            return dictionariesMapById.get(dictionaryId);
        } finally {
            lock.unlock();
        }
    }

    private void resigerUnfinishedToRunningUnlocked(long dictionaryId) {
        Preconditions.checkState(unfinishedRefreshTasks.contains(dictionaryId));
        Preconditions.checkState(!runningRefreshTasks.contains(dictionaryId));

        runningRefreshTasks.add(dictionaryId);
    }

    public long getAndIncrementTxnIdUnlocked() {
        long curTxnId = nextTxnId;
        GlobalStateMgr.getCurrentState().getEditLog().logModifyDictionaryMgr(
                new UpdateDictionaryMgrLog(this.nextTxnId + 1, this.nextDictionaryId),
                wal -> ++nextTxnId);
        return curTxnId;
    }

    private long getAndIncrementDictionaryId() {
        lock.lock();
        try {
            long curDictionaryId = nextDictionaryId;
            GlobalStateMgr.getCurrentState().getEditLog().logModifyDictionaryMgr(
                    new UpdateDictionaryMgrLog(this.nextTxnId, this.nextDictionaryId + 1),
                    wal -> ++nextDictionaryId);
            return curDictionaryId;
        } finally {
            lock.unlock();
        }
    }

    public Map<Long, Dictionary> getDictionariesMapById() {
        return dictionariesMapById;
    }

    public Map<String, Long> getDictionariesIdMapByName() {
        return dictionariesIdMapByName;
    }

    public Set<Long> getUnfinishedRefreshTasks() {
        return unfinishedRefreshTasks;
    }

    public long getNextTxnId() {
        return nextTxnId;
    }

    public long getNextDictionaryId() {
        return nextDictionaryId;
    }

    public long getLastSuccessTxnId(long dictionaryId) {
        return dictionariesMapById.get(dictionaryId).getLastSuccessVersion();
    }

    private Coordinator.Factory getCoordinatorFactory() {
        return new DefaultCoordinator.Factory();
    }

    private void submit(RefreshDictionaryCacheWorker task) throws RejectedExecutionException {
        if (task == null) {
            return;
        }
        executor.submit(task);
    }

    public Pair<Map<TNetworkAddress, PProcessDictionaryCacheResult>, String> getDictionaryStatistic(Dictionary dictionary) {
        PProcessDictionaryCacheRequest request = new PProcessDictionaryCacheRequest();
        request.dictId = dictionary.getDictionaryId();
        request.type = PProcessDictionaryCacheRequestType.STATISTIC;

        List<TNetworkAddress> beNodes = Lists.newArrayList();
        fillBackendsOrComputeNodes(beNodes);

        List<PProcessDictionaryCacheResult> results = Lists.newArrayList();
        Pair<Boolean, String> ret = DictionaryMgr.processDictionaryCacheInteranl(request, beNodes, results);
        Map<TNetworkAddress, PProcessDictionaryCacheResult> resultMap = new HashMap<>();
        if (results.size() < beNodes.size()) {
            Preconditions.checkState(ret.first);
            return new Pair<>(null, ret.second);
        }
        Preconditions.checkState(results.size() == beNodes.size());

        for (int i = 0; i < results.size(); i++) {
            resultMap.put(beNodes.get(i), results.get(i));
        }
        return new Pair<>(resultMap, "");
    }

    public List<List<String>> getAllInfo(String dictionaryName) throws Exception {
        List<List<String>> allInfo = Lists.newArrayList();
        lock.lock();
        try {
            for (Map.Entry<Long, Dictionary> entry : dictionariesMapById.entrySet()) {
                Dictionary dictionary = entry.getValue();
                if (dictionaryName != null && !dictionary.getDictionaryName().equals(dictionaryName)) {
                    continue;
                }

                allInfo.add(dictionary.getInfo());

                Pair<Map<TNetworkAddress, PProcessDictionaryCacheResult>, String> ret = getDictionaryStatistic(dictionary);
                Map<TNetworkAddress, PProcessDictionaryCacheResult> resultMap = ret.first;
                String errMsg = ret.second;
                if (resultMap == null) {
                    allInfo.get(allInfo.size() - 1).add("Can not get memory info, errMsg: " + errMsg);
                    continue;
                }

                String memoryUsage = "";
                for (Map.Entry<TNetworkAddress, PProcessDictionaryCacheResult> result : resultMap.entrySet()) {
                    TNetworkAddress address = result.getKey();
                    memoryUsage += address.getHostname() + ":" + String.valueOf(address.getPort()) + " : ";

                    if (result.getValue() != null) {
                        memoryUsage += String.valueOf(result.getValue().dictionaryMemoryUsage) + ", ";
                    } else {
                        memoryUsage += "Can not get Memory info" + ", ";
                    }
                }
                allInfo.get(allInfo.size() - 1).add(memoryUsage.substring(0, memoryUsage.length() - 2));
            }
        } finally {
            lock.unlock();
        }
        return allInfo;
    }

    public void replayCreateDictionary(Dictionary dictionary) {
        dictionary.updateNextSchedulableTime(dictionary.getRefreshInterval());
        addDictionary(dictionary);
    }

    public void replayModifyDictionaryMgr(DictionaryMgrInfo info) {
        long newNextTxnId = info.getNextTxnId();
        long newNextDictionaryId = info.getNextDictionaryId();
        List<Dictionary> dictionaries = info.getDictionaries();

        if (newNextTxnId > this.nextTxnId) {
            this.nextTxnId = newNextTxnId;
        }

        if (newNextDictionaryId > this.nextDictionaryId) {
            this.nextDictionaryId = newNextDictionaryId;
        }

        if (dictionaries != null && !dictionaries.isEmpty()) {
            lock.lock();
            try {
                for (Dictionary dictionary : dictionaries) {
                    // update dictionary object state
                    if (dictionariesMapById.containsKey(dictionary.getDictionaryId())) {
                        dictionariesMapById.put(dictionary.getDictionaryId(), dictionary);
                    } else {
                        LOG.warn("dictionary {}, id {} has been deleted",
                                dictionary.getDictionaryName(), dictionary.getDictionaryId());
                    }
                }
            } finally {
                lock.unlock();
            }
        }
    }

    public void replayModifyDictionaryMgr(UpdateDictionaryMgrLog log) {
        long newNextTxnId = log.getNextTxnId();
        long newNextDictionaryId = log.getNextDictionaryId();

        if (newNextTxnId > this.nextTxnId) {
            this.nextTxnId = newNextTxnId;
        }

        if (newNextDictionaryId > this.nextDictionaryId) {
            this.nextDictionaryId = newNextDictionaryId;
        }

        List<UpdateDictionaryLog> dictionaryLogList = log.getDictionaryLogList();
        if (dictionaryLogList != null && !dictionaryLogList.isEmpty()) {
            lock.lock();
            try {
                for (UpdateDictionaryLog dictionaryLog : dictionaryLogList) {
                    Dictionary dictionary = dictionariesMapById.get(dictionaryLog.getDictionaryId());
                    if (dictionary != null) {
                        if (dictionaryLog.getState() != null) {
                            switch (dictionaryLog.getState()) {
                                case COMMITTING:
                                    dictionary.setCommitting();
                                    break;
                                case FINISHED:
                                    dictionary.setFinished(dictionaryLog.getTs(), dictionaryLog.getLastSuccessVersion());
                                    break;
                                case CANCELLED:
                                    dictionary.setCancelled();
                                    break;
                                case REFRESHING:
                                    dictionary.setRefreshing(dictionaryLog.getTs());
                                    break;
                                default:
                                    break;
                            }
                        }
                        if (dictionaryLog.isResetStateBeforeRefresh()) {
                            dictionary.resetStateBeforeRefresh();
                        }
                        if (dictionaryLog.getErrorMsg() != null) {
                            dictionary.setErrorMsg(dictionaryLog.getErrorMsg());
                        }
                    } else {
                        LOG.warn("dictionary id {} has been deleted", dictionaryLog.getDictionaryId());
                    }
                }
            } finally {
                lock.unlock();
            }
        }
    }

    public void save(ImageWriter imageWriter) throws IOException, SRMetaBlockException {
        SRMetaBlockWriter writer = imageWriter.getBlockWriter(SRMetaBlockID.DICTIONARY_MGR, 1);
        writer.writeJson(this);
        writer.close();
    }

    public void load(SRMetaBlockReader reader)
            throws SRMetaBlockEOFException, IOException, SRMetaBlockException {
        DictionaryMgr data = reader.readJson(DictionaryMgr.class);

        this.dictionariesMapById = data.getDictionariesMapById();
        this.dictionariesIdMapByName = data.getDictionariesIdMapByName();
        this.nextTxnId = data.getNextTxnId();
        this.nextDictionaryId = data.getNextDictionaryId();
    }



    @Override
    public void gsonPostProcess() throws IOException {
        lock.lock();
        try {
            for (Map.Entry<Long, Dictionary> entry : dictionariesMapById.entrySet()) {
                // init for every dictionary
                entry.getValue().resetState();
            }
        } finally {
            lock.unlock();
        }
    }

    public class RefreshDictionaryCacheWorker implements Runnable {
        private Dictionary dictionary;
        private long txnId;
        private List<TNetworkAddress> beNodes = Lists.newArrayList();
        private boolean error;
        private String errMsg;

        public RefreshDictionaryCacheWorker(Dictionary dictionary, long txnId) {
            this.dictionary = dictionary;
            this.txnId = txnId;
            this.error = false;
            this.errMsg = "";
            initializeBeNodesAddress();
        }

        private void initializeBeNodesAddress() {
            fillBackendsOrComputeNodes(this.beNodes);
        }

        protected void setError(boolean isError, String errMsg) {
            this.error = isError;
            this.errMsg = errMsg;
        }

        private ConnectContext buildConnectContext() {
            ConnectContext context = ConnectContext.buildInner();
            context.setCurrentCatalog(dictionary.getCatalogName());
            context.setDatabase(dictionary.getDbName());
            context.setGlobalStateMgr(GlobalStateMgr.getCurrentState());
            context.setCurrentUserIdentity(UserIdentity.ROOT);
            context.setCurrentRoleIds(Sets.newHashSet(PrivilegeBuiltinConstants.ROOT_ROLE_ID));
            context.setQualifiedUser(UserIdentity.ROOT.getUser());
            // Set warehouse FIRST: ConnectContext.setCurrentWarehouse() replaces sessionVariable
            // with a fresh clone of defaultSessionVariable, which would discard every override
            // applied below.
            WarehouseManager manager = GlobalStateMgr.getCurrentState().getWarehouseMgr();
            Warehouse warehouse = manager.getBackgroundWarehouse();
            context.setCurrentWarehouse(warehouse.getName());
            context.getSessionVariable().setTimeZone(TimeUtils.DEFAULT_TIME_ZONE);
            context.getSessionVariable().setEnablePipelineEngine(true);
            context.getSessionVariable().setPipelineDop(0);
            context.getSessionVariable().setEnableProfile(false);
            context.getSessionVariable().setEnableMaterializedViewRewrite(false);
            context.getSessionVariable().setParallelExecInstanceNum(1);
            context.getSessionVariable().setQueryTimeoutS(3600); // 1h
            context.setQueryId(UUIDUtil.genUUID());
            context.setExecutionId(UUIDUtil.toTUniqueId(context.getQueryId()));
            context.setStartTime();
            return context;
        }

        private QueryStatement getStatement(String sqlString, ConnectContext context) throws AnalysisException {
            Preconditions.checkNotNull(sqlString);
            List<StatementBase> stmts = null;
            try {
                stmts = com.starrocks.sql.parser.SqlParser.parse(sqlString, context.getSessionVariable());
            } catch (ParsingException parsingException) {
                throw new AnalysisException(parsingException.getMessage());
            }
            Preconditions.checkState(stmts.size() == 1);
            QueryStatement parsedStmt = (QueryStatement) stmts.get(0);
            parsedStmt.setOrigStmt(new OriginStatement(sqlString, 0));

            return parsedStmt;
        }

        private ExecPlan plan(StatementBase stmt, ConnectContext context) throws Exception {
            ExecPlan execPlan = null;
            execPlan = StatementPlanner.plan(stmt, context);
            DataSink dataSink = new DictionaryCacheSink(this.beNodes, dictionary, txnId);
            PlanFragment sinkFragment = execPlan.getFragments().get(0);
            sinkFragment.setSink(dataSink);

            return execPlan;
        }

        private void execute(ExecPlan execPlan, ConnectContext context) throws Exception {
            TUniqueId queryId = context.getExecutionId();

            List<PlanFragment> fragments = execPlan.getFragments();
            List<ScanNode> scanNodes = execPlan.getScanNodes();
            DescriptorTable descTable = execPlan.getDescTbl();
            Coordinator coord = getCoordinatorFactory().createRefreshDictionaryCacheScheduler(
                    context, queryId, descTable, fragments, scanNodes, execPlan);

            QeProcessorImpl.INSTANCE.registerQuery(queryId, coord);
            int leftTimeSecond = context.getExecTimeout();
            coord.setTimeoutSecond(leftTimeSecond);
            coord.exec();

            if (coord.join(leftTimeSecond)) {
                Status status = coord.getExecStatus();
                if (!status.ok()) {
                    error = true;
                    LOG.warn("execute dictionary cache sink failed " + status.getErrorMsg());
                    throw new StarRocksException(status.getErrorMsg());
                }
            } else {
                throw new StarRocksException("refresh dictionary cache timeout");
            }

            LOG.info("execute dictionary cache sink success, dictionary id: {}", dictionary.getDictionaryId());
        }

        private void refresh() throws Exception {
            if (error) {
                return;
            }

            // 1. context for plan
            ConnectContext context = buildConnectContext();
            try (var scope = context.bindScope()) {
                // 2. get statement througth sql string
                QueryStatement stmt = getStatement(dictionary.buildQuery(), context);

                // 3. get the exec plan with dictionary cache sink
                ExecPlan execPlan = plan(stmt, context);

                // 4. exec the query plan
                try {
                    execute(execPlan, context);
                } finally {
                    QeProcessorImpl.INSTANCE.unregisterQuery(context.getExecutionId());
                }
            }
        }

        private void begin() {
            Preconditions.checkState(!error);
            PProcessDictionaryCacheRequest request = new PProcessDictionaryCacheRequest();
            request.dictId = dictionary.getDictionaryId();
            request.txnId = txnId;
            request.type = PProcessDictionaryCacheRequestType.BEGIN;

            Pair<Boolean, String> ret = DictionaryMgr.processDictionaryCacheInteranl(request, beNodes, null);
            error = ret.first;
            errMsg = ret.second;
        }

        protected void commit() {
            if (error) {
                return;
            }
            UpdateDictionaryLog updateDictionaryLog =
                    new UpdateDictionaryLog(dictionary.getDictionaryId(), System.currentTimeMillis());
            updateDictionaryLog.setState(Dictionary.DictionaryState.COMMITTING);
            GlobalStateMgr.getCurrentState().getEditLog().logModifyDictionaryMgr(
                    new UpdateDictionaryMgrLog(Lists.newArrayList(updateDictionaryLog)),
                    wal -> dictionary.setCommitting());

            PProcessDictionaryCacheRequest request = new PProcessDictionaryCacheRequest();
            request.dictId = dictionary.getDictionaryId();
            request.txnId = txnId;
            request.type = PProcessDictionaryCacheRequestType.COMMIT;

            Pair<Boolean, String> ret = DictionaryMgr.processDictionaryCacheInteranl(request, beNodes, null);
            error = ret.first;
            errMsg = ret.second;
        }

        protected void finish() {
            long ts = System.currentTimeMillis();
            UpdateDictionaryLog updateDictionaryLog = new UpdateDictionaryLog(dictionary.getDictionaryId(), ts);
            WALApplier walApplier;
            if (!error) {
                updateDictionaryLog.setState(Dictionary.DictionaryState.FINISHED);
                updateDictionaryLog.setErrorMsg("");
                updateDictionaryLog.setLastSuccessVersion(txnId);
                walApplier = wal -> {
                    dictionary.setFinished(ts, txnId);
                    dictionary.setErrorMsg(""); // reset error msg
                };
            } else if (dictionary.getIgnoreFailedRefresh() &&
                    dictionary.getState() == Dictionary.DictionaryState.REFRESHING) {
                updateDictionaryLog.setResetStateBeforeRefresh(true);
                updateDictionaryLog.setErrorMsg("Cancelled and rollback to previous state, errMsg: " + errMsg);
                walApplier = wal -> {
                    dictionary.resetStateBeforeRefresh();
                    dictionary.setErrorMsg(updateDictionaryLog.getErrorMsg());
                };
            } else {
                updateDictionaryLog.setState(Dictionary.DictionaryState.CANCELLED);
                updateDictionaryLog.setErrorMsg(errMsg);
                walApplier = wal -> {
                    dictionary.setCancelled();
                    dictionary.setErrorMsg(errMsg);
                };
            }

            GlobalStateMgr.getCurrentState().getEditLog().logModifyDictionaryMgr(
                    new UpdateDictionaryMgrLog(Lists.newArrayList(updateDictionaryLog)), walApplier);
            unresigerRunningAndUnfinised(dictionary.getDictionaryId());
        }

        @Override
        public void run() {
            // begin refresh dictionary cache txn
            begin();

            // refresh dictionary cache by executing query plan
            try {
                refresh();
            } catch (Exception e) {
                LOG.warn("refresh dictionary cache failed, ", e.getMessage());
                errMsg = e.getMessage();
                error = true;
            }

            // commit refresh dictionary cache txn
            commit();

            // finish 
            finish();
        }
    }

    public void save(ImageWriterV3 imageWriter) throws IOException {
        try (SectionWriter writer = imageWriter.beginSection(SectionId.DICTIONARY_MGR)) {
            writer.writeManager(DictionaryMgrPB.newBuilder().setNextTxnId(nextTxnId)
                    .setNextDictionaryId(nextDictionaryId).build());
            for (Dictionary dictionary : dictionariesMapById.values()) {
                writer.writeEntry(dictionary.toProto());
            }
        }
        try (SectionWriter writer = imageWriter.beginSection(SectionId.DICTIONARY_NAME)) {
            for (Map.Entry<String, Long> entry : dictionariesIdMapByName.entrySet()) {
                writer.writeEntry(DictionaryNamePB.newBuilder().setName(entry.getKey())
                        .setDictionaryId(entry.getValue()).build());
            }
        }
    }

    public List<Pair<SectionId, SectionLoader>> getImageV3Loaders() {
        return List.of(
                Pair.create(SectionId.DICTIONARY_MGR, reader -> {
                    DictionaryMgrPB pb = reader.readManager(DictionaryMgrPB.parser());
                    if (pb.hasNextTxnId()) {
                        nextTxnId = pb.getNextTxnId();
                    }
                    if (pb.hasNextDictionaryId()) {
                        nextDictionaryId = pb.getNextDictionaryId();
                    }
                    dictionariesMapById = new HashMap<>();
                    reader.readEntries(DictionaryPB.parser(), entry -> {
                        Dictionary dictionary = Dictionary.fromProto(entry);
                        dictionariesMapById.put(dictionary.getDictionaryId(), dictionary);
                    });
                }),
                Pair.create(SectionId.DICTIONARY_NAME, reader -> {
                    dictionariesIdMapByName = new HashMap<>();
                    reader.readEntries(DictionaryNamePB.parser(),
                            pb -> dictionariesIdMapByName.put(pb.getName(), pb.getDictionaryId()));
                    gsonPostProcess();
                }));
    }
}
