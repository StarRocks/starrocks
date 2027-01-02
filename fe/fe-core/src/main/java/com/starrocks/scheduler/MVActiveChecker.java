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

package com.starrocks.scheduler;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import com.starrocks.alter.AlterJobMgr;
import com.starrocks.catalog.Database;
import com.starrocks.catalog.MaterializedView;
import com.starrocks.catalog.MvId;
import com.starrocks.catalog.Table;
import com.starrocks.catalog.mv.ExternalBaseTableChangeDetector;
import com.starrocks.common.Config;
import com.starrocks.common.FeConstants;
import com.starrocks.common.MaterializedViewExceptions;
import com.starrocks.common.util.LeaderDaemon;
import com.starrocks.common.util.ParseUtil;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.qe.ConnectContext;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.statistic.StatisticUtils;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Collection;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * A daemon thread that check the MV active status, try to activate the MV it's inactive.
 */
public class MVActiveChecker extends LeaderDaemon {

    private static final Logger LOG = LogManager.getLogger(MVActiveChecker.class);

    private static final Map<MvId, MvActiveInfo> MV_ACTIVE_INFO = Maps.newConcurrentMap();

    public MVActiveChecker() {
        super("mv-active-checker", Config.mv_active_checker_interval_seconds * 1000);
    }

    @Override
    protected void onStopped() {
        // MV_ACTIVE_INFO holds per-MV failure backoff state used only by the leader's activation
        // loop. Drop it on demotion so the next leader (or this FE on re-election) starts fresh
        // rather than honoring backoff windows accumulated under the previous leader session.
        MV_ACTIVE_INFO.clear();
    }

    public static final String MV_BACKUP_INACTIVE_REASON = "it's in backup and will be activated after restore if possible";

    // there are some reasons that we don't active mv automatically, eg: mv backup/restore which may cause to refresh all
    // mv's data behind which is not expected.
    private static final Set<String> MV_NO_AUTOMATIC_ACTIVE_REASONS = ImmutableSet.of(
            MV_BACKUP_INACTIVE_REASON,
            MaterializedViewExceptions.INACTIVE_REASON_FOR_BASE_TABLE_OPTIMIZED,
            MaterializedViewExceptions.INACTIVE_REASON_FOR_CONSECUTIVE_FAILURES,
            MaterializedViewExceptions.INACTIVE_REASON_FOR_INCREMENTAL_BREAKING,
            MaterializedViewExceptions.INACTIVE_REASON_FOR_MV_SCHEMA_MISMATCH,
            // the mv's data was built on a schema its external base table no longer has
            MaterializedViewExceptions.INACTIVE_REASON_FOR_EXTERNAL_BASE_TABLE_CHANGED
    );

    @Override
    protected void runAfterLeaseValid() {
        // reset if the interval has been changed
        setInterval(Config.mv_active_checker_interval_seconds * 1000L);

        // Independent of the automatic activation below: this inactivates, and has its own switch.
        try {
            ExternalBaseTableChangeDetector.processPending();
        } catch (Throwable e) {
            LOG.warn("Failed to check the materialized views whose external base tables were reloaded", e);
        }

        if (!Config.enable_mv_automatic_active_check || FeConstants.runningUnitTest) {
            return;
        }

        try {
            process();
        } catch (Throwable e) {
            LOG.warn("Failed to process one round of MVActiveChecker", e);
        }
    }

    @VisibleForTesting
    public void runForTest(boolean clearGrace) {
        if (clearGrace) {
            clearGracePeriod();
        }
        process();
    }

    @VisibleForTesting
    private void clearGracePeriod() {
        MV_ACTIVE_INFO.clear();
    }

    private void process() {
        Collection<Database> dbs = GlobalStateMgr.getCurrentState().getLocalMetastore().getIdToDb().values();
        for (Database db : CollectionUtils.emptyIfNull(dbs)) {
            for (Table table : CollectionUtils.emptyIfNull(
                    GlobalStateMgr.getCurrentState().getLocalMetastore().getTables(db.getId()))) {
                if (table.isMaterializedView()) {
                    MaterializedView mv = (MaterializedView) table;
                    if (!mv.isActive()) {
                        try {
                            tryToActivate(mv, true);
                        } catch (Exception e) {
                            LOG.warn("[MVActiveChecker] failed to activate MV {} in database {}",
                                    mv.getName(), db.getFullName(), e);
                        }
                    }
                }
            }
        }
    }

    public static void tryToActivate(MaterializedView mv) {
        tryToActivate(mv, false);
    }

    /**
     * Whether this inactive reason never self-heals via retry (manual inactivation, or one of the
     * automatic reasons above); callers that would otherwise keep retrying should skip instead.
     */
    public static boolean isNonAutoActivatableReason(String reason) {
        String r = Optional.ofNullable(reason).orElse("");
        return AlterJobMgr.MANUAL_INACTIVE_MV_REASON.equalsIgnoreCase(r)
                || MV_NO_AUTOMATIC_ACTIVE_REASONS.stream().anyMatch(r::contains);
    }

    /**
     * @param mv
     * @param checkGracePeriod whether check the grace period, usually background active would check it, but foreground
     *                         job doesn't
     */
    public static void tryToActivate(MaterializedView mv, boolean checkGracePeriod) {
        if (mv.isActive() || isNonAutoActivatableReason(mv.getInactiveReason())) {
            return;
        }

        long dbId = mv.getDbId();
        Optional<String> dbName = GlobalStateMgr.getCurrentState().getLocalMetastore().mayGetDb(dbId).map(Database::getFullName);
        if (!dbName.isPresent()) {
            LOG.warn("[MVActiveChecker] cannot activate MV {} since database {} not found", mv.getName(), dbId);
            return;
        }

        MvActiveInfo activeInfo = MV_ACTIVE_INFO.get(mv.getMvId());
        if (checkGracePeriod && activeInfo != null && activeInfo.isInGracePeriod()) {
            LOG.warn("[MVActiveChecker] skip active MV {} since it's in grace-period", mv);
            return;
        }

        boolean activeOk = executeActivate(mv, dbName.get());
        if (activeOk) {
            MV_ACTIVE_INFO.remove(mv.getMvId());
        } else {
            if (activeInfo != null) {
                activeInfo.next();
            } else {
                MV_ACTIVE_INFO.put(mv.getMvId(), MvActiveInfo.firstFailure());
            }
        }
    }

    /**
     * Runs ALTER MATERIALIZED VIEW ... ACTIVE whatever the view is inactive for, outside the backoff this checker
     * keeps. Returns whether the view is active afterwards.
     */
    public static boolean activate(MaterializedView mv) {
        Optional<String> dbName = GlobalStateMgr.getCurrentState().getLocalMetastore().mayGetDb(mv.getDbId())
                .map(Database::getFullName);
        return dbName.isPresent() && executeActivate(mv, dbName.get());
    }

    private static boolean executeActivate(MaterializedView mv, String dbName) {
        String mvFullName = ParseUtil.backquote(dbName) + "." + ParseUtil.backquote(mv.getName());
        String sql = String.format("ALTER MATERIALIZED VIEW %s active", mvFullName);
        LOG.info("[MVActiveChecker] Start to activate MV {} because of its inactive reason: {}",
                mvFullName, mv.getInactiveReason());
        try {
            ConnectContext connect = StatisticUtils.buildConnectContext();
            connect.setStatisticsContext(false);
            connect.setDatabase(dbName);
            // Hand the caller's thread its own context back: a refresh activates its view from the thread it runs in.
            try (ConnectContext.ScopeGuard ignored = connect.bindScope()) {
                connect.executeSql(sql);
            }
        } catch (Exception e) {
            LOG.warn("[MVActiveChecker] activate MV {} failed", mvFullName, e);
            return false;
        }
        if (mv.isActive()) {
            LOG.info("[MVActiveChecker] activate MV {} successfully", mvFullName);
            return true;
        }
        LOG.warn("[MVActiveChecker] activate MV {} failed", mvFullName);
        return false;
    }

    public static class MvActiveInfo {
        // Use 2 ** N as failure backoff, and set the max to 30 minutes
        public static final long MAX_BACKOFF_MINUTES = 60;
        private static final long BACKOFF_BASE = 2;
        private static final long MAX_BACKOFF_TIMES = (long) (Math.log(MAX_BACKOFF_MINUTES) / Math.log(BACKOFF_BASE));

        private LocalDateTime nextActive;
        private int failureTimes = 0;

        public static MvActiveInfo firstFailure() {
            MvActiveInfo info = new MvActiveInfo();
            info.next();
            return info;
        }

        /**
         * If in grace period, it should not activate the mv
         */
        public boolean isInGracePeriod() {
            LocalDateTime now = LocalDateTime.now(TimeUtils.getSystemTimeZone().toZoneId());
            return now.isBefore(nextActive);
        }

        public LocalDateTime getNextActive() {
            return nextActive;
        }

        public void next() {
            LocalDateTime lastActive = LocalDateTime.now(TimeUtils.getSystemTimeZone().toZoneId());
            this.failureTimes++;
            this.nextActive = lastActive.plus(failureBackoff(failureTimes));
        }

        private Duration failureBackoff(int failureTimes) {
            if (failureTimes >= MAX_BACKOFF_TIMES) {
                return Duration.ofMinutes(MAX_BACKOFF_MINUTES);
            }
            long expBackoff = (long) Math.pow(BACKOFF_BASE, failureTimes);
            return Duration.ofMinutes(expBackoff);
        }
    }

}
