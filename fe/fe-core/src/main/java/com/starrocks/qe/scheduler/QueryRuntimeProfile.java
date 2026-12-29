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

package com.starrocks.qe.scheduler;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.starrocks.common.Config;
import com.starrocks.common.Pair;
import com.starrocks.common.Status;
import com.starrocks.common.ThreadPoolManager;
import com.starrocks.common.util.Counter;
import com.starrocks.common.util.DebugUtil;
import com.starrocks.common.util.ProfileManager;
import com.starrocks.common.util.ProfilingExecPlan;
import com.starrocks.common.util.RuntimeProfile;
import com.starrocks.common.util.concurrent.MarkedCountDownLatch;
import com.starrocks.datacache.DataCacheSelectMetrics;
import com.starrocks.datacache.LoadDataCacheMetrics;
import com.starrocks.load.loadv2.LoadJob;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.scheduler.dag.FragmentInstanceExecState;
import com.starrocks.qe.scheduler.dag.JobSpec;
import com.starrocks.sql.plan.ExecPlan;
import com.starrocks.task.LoadEtlTask;
import com.starrocks.thrift.TLoadDataCacheMetrics;
import com.starrocks.thrift.TReportExecStatusParams;
import com.starrocks.thrift.TSinkCommitInfo;
import com.starrocks.thrift.TTabletCommitInfo;
import com.starrocks.thrift.TTabletFailInfo;
import com.starrocks.thrift.TUniqueId;
import com.starrocks.thrift.TUnit;
import org.apache.commons.collections.CollectionUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

public class QueryRuntimeProfile {
    private static final Logger LOG = LogManager.getLogger(QueryRuntimeProfile.class);

    /**
     * Set the queue size to a large value. The decision to execute the profile process task asynchronously
     * occurs when a listener is added to {@link QueryRuntimeProfile#profileDoneSignal}. The function
     * {@link QueryRuntimeProfile#addListener} will then determine if the size of the queued task exceeds
     * queue size.
     */
    private static final ThreadPoolExecutor EXECUTOR =
            ThreadPoolManager.newDaemonCacheThreadPool(
                    ThreadPoolManager.cpuIntensiveThreadPoolSize(),
                    ThreadPoolManager.cpuIntensiveThreadPoolSize() * 4,
                    "profile-worker", true);

    /**
     * The value is meaningless, and it is just used as a value placeholder of {@link MarkedCountDownLatch}.
     */
    private static final Long MARKED_COUNT_DOWN_VALUE = -1L;

    public static final String LOAD_CHANNEL_PROFILE_NAME = "LoadChannel";

    private final JobSpec jobSpec;

    private final ConnectContext connectContext;

    /**
     * True indicates that the profile has been reported.
     * <p> When {@link SessionVariable#isEnableLoadProfile()} is enabled,
     * if the time costs of stream load is less than {@link Config#stream_load_profile_collect_threshold_second},
     * the profile will not be reported to FE to reduce the overhead of profile under high-frequency import
     */
    private volatile boolean profileAlreadyReported = false;

    private RuntimeProfile queryProfile;
    private List<RuntimeProfile> fragmentProfiles;

    // The load channel profile is only present if loading to OlapTables.
    // The hierarchy is LoadChannel -> Channel(BE) -> Index
    private final Optional<RuntimeProfile> loadChannelProfile;

    /**
     * The number of instances of this query.
     * <p> It is equal to the number of backends executing plan fragments on behalf of this query.
     */
    private MarkedCountDownLatch<TUniqueId, Long> profileDoneSignal = null;

    private Supplier<RuntimeProfile> topProfileSupplier;
    private ExecPlan execPlan;
    private final AtomicLong lastRuntimeProfileUpdateTime = new AtomicLong(System.currentTimeMillis());
    // whether this profile is belong to short-circuit query
    private final boolean isShortCircuit;

    // ------------------------------------------------------------------------------------
    // Fields for load.
    // ------------------------------------------------------------------------------------
    private final List<String> deltaUrls = Lists.newArrayList();
    private final Map<String, String> loadCounters = Maps.newHashMap();
    private String trackingUrl = "";
    private final Set<String> rejectedRecordPaths = Sets.newHashSet();

    // ------------------------------------------------------------------------------------
    // Fields for export.
    // ------------------------------------------------------------------------------------
    private final List<String> exportFiles = Lists.newCopyOnWriteArrayList();
    private final List<TTabletCommitInfo> commitInfos = Lists.newCopyOnWriteArrayList();
    private final List<TTabletFailInfo> failInfos = Lists.newCopyOnWriteArrayList();

    // ------------------------------------------------------------------------------------
    // Fields for external table sink
    // ------------------------------------------------------------------------------------
    private final List<TSinkCommitInfo> sinkCommitInfos = Lists.newCopyOnWriteArrayList();

    // Fields for datacache
    private final DataCacheSelectMetrics dataCacheSelectMetrics = new DataCacheSelectMetrics();

    public QueryRuntimeProfile(ConnectContext connectContext,
                               JobSpec jobSpec,
                               boolean isShortCircuit) {
        this.connectContext = connectContext;
        this.jobSpec = jobSpec;
        this.isShortCircuit = isShortCircuit;

        this.queryProfile = new RuntimeProfile("Execution");

        if (jobSpec.hasOlapTableSink()) {
            loadChannelProfile = Optional.of(new RuntimeProfile(LOAD_CHANNEL_PROFILE_NAME));
            queryProfile.addChild(loadChannelProfile.get());
        } else {
            loadChannelProfile = Optional.empty();
        }
    }

    public void initFragmentProfiles(int numFragments) {
        this.fragmentProfiles = new ArrayList<>(numFragments);
        for (int i = 0; i < numFragments; i++) {
            RuntimeProfile profile = new RuntimeProfile("Fragment " + i);
            fragmentProfiles.add(profile);
            queryProfile.addChild(profile);
        }
    }

    public List<RuntimeProfile> getFragmentProfiles() {
        return fragmentProfiles;
    }

    public boolean hasLoadChannelProfile() {
        return loadChannelProfile.isPresent() && !loadChannelProfile.get().getChildList().isEmpty();
    }

    public List<String> getDeltaUrls() {
        return deltaUrls;
    }

    public Map<String, String> getLoadCounters() {
        return loadCounters;
    }

    public String getTrackingUrl() {
        return trackingUrl;
    }

    public List<String> getRejectedRecordPaths() {
        return new ArrayList<>(rejectedRecordPaths);
    }

    public List<TTabletCommitInfo> getCommitInfos() {
        return commitInfos;
    }

    public List<TTabletFailInfo> getFailInfos() {
        return failInfos;
    }

    public List<TSinkCommitInfo> getSinkCommitInfos() {
        return sinkCommitInfos;
    }

    public List<String> getExportFiles() {
        return exportFiles;
    }

    public boolean isProfileAlreadyReported() {
        return profileAlreadyReported;
    }

    public synchronized void setTopProfileSupplier(Supplier<RuntimeProfile> topProfileSupplier) {
        this.topProfileSupplier = topProfileSupplier;
    }

    public void setExecPlan(ExecPlan execPlan) {
        this.execPlan = execPlan;
    }

    public void clearExportStatus() {
        exportFiles.clear();
    }

    public void attachInstances(Collection<TUniqueId> instanceIds) {
        // to keep things simple, make async Cancel() calls wait until plan fragment
        // execution has been initiated, otherwise we might try to cancel fragment
        // execution at backends where it hasn't even started
        profileDoneSignal = new MarkedCountDownLatch<>(instanceIds.size());
        instanceIds.forEach(instanceId -> profileDoneSignal.addMark(instanceId, MARKED_COUNT_DOWN_VALUE));
    }

    public void attachExecutionProfiles(Collection<FragmentInstanceExecState> executions) {
        Map<Integer, List<RuntimeProfile>> profiles = Maps.newHashMap();
        for (FragmentInstanceExecState execState : executions) {
            if (!execState.computeTimeInProfile(fragmentProfiles.size())) {
                return;
            }
            if (execState.getProfile() == null) {
                continue;
            }
            profiles.computeIfAbsent(execState.getFragmentIndex(), k -> Lists.newArrayList());
            profiles.get(execState.getFragmentIndex()).add(execState.getProfile());
        }
        profiles.forEach((k, v) -> fragmentProfiles.get(k).addChildren(v));
    }

    public void finishInstance(TUniqueId instanceId) {
        if (profileDoneSignal != null) {
            profileDoneSignal.markedCountDown(instanceId, MARKED_COUNT_DOWN_VALUE);
        }
    }

    public void finishAllInstances(Status status) {
        if (profileDoneSignal != null) {
            profileDoneSignal.countDownToZero(status);
        }
    }

    public boolean isFinished() {
        return profileDoneSignal != null && profileDoneSignal.getCount() == 0;
    }

    public boolean addListener(Consumer<Boolean> task) {
        if (EXECUTOR.getQueue().remainingCapacity() <= 0) {
            return false;
        }

        // short circuit point query will get profile from be synchronously, so just submit task here
        if (isShortCircuit) {
            EXECUTOR.submit(() -> {
                task.accept(true);
            });
            return true;
        }

        // We need to make sure this submission won't be rejected by set the queue size to Integer.MAX_VALUE
        profileDoneSignal.addListener(() -> EXECUTOR.submit(() -> {
            task.accept(true);
        }));
        return true;
    }

    public boolean waitForProfileFinished(long timeout, TimeUnit unit) {
        boolean res = false;
        try {
            res = profileDoneSignal.await(timeout, unit);
        } catch (InterruptedException e) { // NOSONAR
            LOG.warn("profile signal await error", e);
        }

        return res;
    }

    public RuntimeProfile getQueryProfile() {
        return queryProfile;
    }

    public void updateLoadChannelProfile(TReportExecStatusParams params) {
        if (params.isSetLoad_channel_profile() && loadChannelProfile.isPresent()) {
            loadChannelProfile.get().update(params.load_channel_profile);
            if (LOG.isDebugEnabled()) {
                StringBuilder builder = new StringBuilder();
                loadChannelProfile.get().prettyPrint(builder, "");
                LOG.debug("Load channel profile for query_id={} after reported by instance_id={}\n{}",
                        DebugUtil.printId(jobSpec.getQueryId()),
                        DebugUtil.printId(params.getFragment_instance_id()),
                        builder);
            }
        }
    }

    public void updateProfile(FragmentInstanceExecState execState, TReportExecStatusParams params) {
        if (params.isSetProfile()) {
            profileAlreadyReported = true;
        }

        // Update runtime profile when query is still in process.
        //
        // We need to export profile to ProfileManager before update this profile, because:
        // Each fragment instance will report its state based on their on own timer, and basically, these
        // timers are consistent. So we can assume that all the instances will report profile in a very short
        // time range, if we choose to export the profile to profile manager after update this instance's profile,
        // the whole profile may include the information from the previous report, except for the current instance,
        // which leads to inconsistency.
        //
        // So the profile update strategy looks like this: During a short time interval, each instance will report
        // its execState information. However, when receiving the information reported by the first instance of the
        // current batch, the previous reported state will be synchronized to the profile manager.
        long now = System.currentTimeMillis();
        long lastTime = lastRuntimeProfileUpdateTime.get();
        Supplier<RuntimeProfile> topProfileSupplier = this.topProfileSupplier;
        ExecPlan plan = execPlan;
        if (topProfileSupplier != null && plan != null && (connectContext != null &&
                // broker load is async job, we can't get the job running time through the session start time,
                // so we put the judgment logic in BE
                connectContext.isProfileEnabled() || jobSpec.isBrokerLoad()) &&
                // If it's the last done report, avoiding duplicate trigger
                (!execState.isFinished() || profileDoneSignal.getLeftMarks().size() > 1) &&
                // Interval * 0.95 * 1000 to allow a certain range of deviation
                now - lastTime > (connectContext.getSessionVariable().getRuntimeProfileReportInterval() * 950L) &&
                lastRuntimeProfileUpdateTime.compareAndSet(lastTime, now)) {
            RuntimeProfile profile = topProfileSupplier.get();
            profile.addChild(buildQueryProfile(connectContext.needMergeProfile() || jobSpec.isBrokerLoad()));
            ProfilingExecPlan profilingPlan = plan.getProfilingPlan();
            saveRunningProfile(profilingPlan, profile);
            LOG.debug("update profile, profilingPlan: {}, profile: {}", profilingPlan, profile);
        }
    }

    public synchronized void saveRunningProfile(ProfilingExecPlan profilingPlan, RuntimeProfile profile) {
        // topProfileSupplier may be null when the query is finished.
        // And here to make sure that runtime profile won't overwrite the final profile
        if (topProfileSupplier == null) {
            return;
        }
        ProfileManager.getInstance().pushProfile(profilingPlan, profile);
    }

    public void finalizeProfile() {
        fragmentProfiles.forEach(RuntimeProfile::sortChildren);
    }

    public void updateDataCacheSelectMetrics(long backendId, TLoadDataCacheMetrics tLoadDataCacheMetrics) {
        LoadDataCacheMetrics loadDataCacheMetrics = LoadDataCacheMetrics.buildFromThrift(tLoadDataCacheMetrics);
        dataCacheSelectMetrics.updateLoadDataCacheMetrics(backendId, loadDataCacheMetrics);
    }

    public DataCacheSelectMetrics getDataCacheSelectMetrics() {
        return dataCacheSelectMetrics;
    }

    public void updateLoadInformation(FragmentInstanceExecState execState, TReportExecStatusParams params) {
        if (params.isSetDelta_urls()) {
            deltaUrls.addAll(params.getDelta_urls());
        }
        if (params.isSetLoad_counters()) {
            updateLoadCounters(params.getLoad_counters());
        }
        if (params.isSetTracking_url()) {
            trackingUrl = params.tracking_url;
        }
        if (params.isSetExport_files()) {
            exportFiles.addAll(params.getExport_files());
        }
        if (params.isSetCommitInfos()) {
            commitInfos.addAll(params.getCommitInfos());
        }
        if (params.isSetFailInfos()) {
            failInfos.addAll(params.getFailInfos());
        }
        if (params.isSetRejected_record_path()) {
            rejectedRecordPaths.add(execState.getAddress().getHostname() + ":" + params.getRejected_record_path());
        }
        if (params.isSetSink_commit_infos()) {
            sinkCommitInfos.addAll(params.getSink_commit_infos());
        }
        if (params.isSetLoad_datacache_metrics()) {
            updateDataCacheSelectMetrics(params.backend_id, params.load_datacache_metrics);
        }
    }

    public RuntimeProfile buildQueryProfile(boolean needMerge) {
        if (!needMerge) {
            return queryProfile;
        }
        if (!jobSpec.isEnablePipeline()) {
            return mergeNonPipelineProfile();
        }

        RuntimeProfile newQueryProfile = new RuntimeProfile(queryProfile.getName());
        long start = System.nanoTime();
        newQueryProfile.copyAllInfoStringsFrom(queryProfile, null);
        newQueryProfile.copyAllCountersFrom(queryProfile);

        // QueryPeakMemoryUsage, QueryCumulativeCpuTime and QuerySpillBytes are query-level values of one BE,
        // attached to every fragment instance report of that BE. Take the max per BE, then sum over BEs;
        // summing over instances would count each BE once per instance.
        Map<String, Long> peakMemoryEachBE = Maps.newHashMap();
        Map<String, Long> cpuTimeEachBE = Maps.newHashMap();
        Map<String, Long> spillBytesEachBE = Maps.newHashMap();
        long maxQueryPeakMemoryUsage = 0;
        long maxQueryExecutionWallTime = 0;

        List<RuntimeProfile> newFragmentProfiles = Lists.newArrayList();
        for (RuntimeProfile fragmentProfile : fragmentProfiles) {
            RuntimeProfile newFragmentProfile = new RuntimeProfile(fragmentProfile.getName());
            newFragmentProfiles.add(newFragmentProfile);
            newFragmentProfile.copyAllInfoStringsFrom(fragmentProfile, null);
            newFragmentProfile.copyAllCountersFrom(fragmentProfile);

            if (fragmentProfile.getChildList().isEmpty()) {
                continue;
            }

            List<RuntimeProfile> instanceProfiles = fragmentProfile.getChildList().stream()
                    .map(pair -> pair.first)
                    .collect(Collectors.toList());

            Set<String> backendAddresses = Sets.newHashSet();
            Set<String> instanceIds = Sets.newHashSet();
            Set<String> missingInstanceIds = Sets.newHashSet();
            for (RuntimeProfile instanceProfile : instanceProfiles) {
                // Setup backend meta infos
                backendAddresses.add(instanceProfile.getInfoString("Address"));
                instanceIds.add(instanceProfile.getInfoString("InstanceId"));
                if (CollectionUtils.isEmpty(instanceProfile.getChildList())) {
                    missingInstanceIds.add(instanceProfile.getInfoString("InstanceId"));
                }

                // Get query level peak memory usage, cpu cost, wall time
                String beAddress = instanceProfile.getInfoString("Address");
                Counter reported = instanceProfile.getCounter("QueryCumulativeCpuTime");
                if (reported != null) {
                    cpuTimeEachBE.merge(beAddress, reported.getValue(), Long::max);
                }
