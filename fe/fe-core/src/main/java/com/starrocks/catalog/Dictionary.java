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

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.gson.annotations.SerializedName;
import com.starrocks.common.DdlException;
import com.starrocks.common.io.Writable;
import com.starrocks.common.util.TimeUtils;
import com.starrocks.persist.image.ProtoEnums;
import com.starrocks.persist.image.ProtoLists;
import com.starrocks.persist.proto.DictionaryPB;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

public class Dictionary implements Writable {
    // Dictionary properties
    public static final String PROPERTIES_DICTIONARY_WARM_UP = "dictionary_warm_up";
    public static final String PROPERTIES_DICTIONARY_MEMORY_LIMIT = "dictionary_memory_limit";
    public static final String PROPERTIES_DICTIONARY_REFRESH_INTERVAL = "dictionary_refresh_interval";
    public static final String PROPERTIES_DICTIONARY_READ_LATEST = "dictionary_read_latest";
    public static final String PROPERTIES_DICTIONARY_IGNORE_FAILED_REFRESH = "dictionary_ignore_failed_refresh";

    public enum DictionaryState {
        UNINITIALIZED,
        REFRESHING,
        COMMITTING,
        FINISHED,
        CANCELLED
    }

    @SerializedName(value = "dictionaryId")
    private long dictionaryId;
    @SerializedName(value = "dictionaryName")
    private String dictionaryName;
    @SerializedName(value = "catalogName")
    private String catalogName = InternalCatalog.DEFAULT_INTERNAL_CATALOG_NAME;
    @SerializedName(value = "dbName")
    private String dbName;
    @SerializedName(value = "queryableObject")
    private String queryableObject;

    @SerializedName(value = "dictionaryKeys")
    private List<String> dictionaryKeys = Lists.newArrayList();
    @SerializedName(value = "dictionaryValues")
    private List<String> dictionaryValues = Lists.newArrayList();

    @SerializedName(value = "nextSchedulableTime")
    private AtomicLong nextSchedulableTime = new AtomicLong(Long.MAX_VALUE); // ms

    private Map<String, String> properties = Maps.newHashMap();

    // =============== Runtime parameter ===========================
    // This parameters are serialized ONLY use for sync refresh state from leader
    // to follower. When FE restart, all kinds of this runtime parameter will be
    // reset.
    @SerializedName(value = "lastSuccessRefreshTime")
    private long lastSuccessRefreshTime = 0;
    @SerializedName(value = "lastSuccessFinishedTime")
    private long lastSuccessFinishedTime = 0;
    @SerializedName(value = "state")
    private DictionaryState state = DictionaryState.UNINITIALIZED;
    @SerializedName(value = "stateBeforeRefresh")
    private DictionaryState stateBeforeRefresh = null;
    @SerializedName(value = "runtimeErrMsg")
    private String runtimeErrMsg;
    @SerializedName(value = "lastSuccessVersion")
    private long lastSuccessVersion = 0;
    // =============== Runtime parameter ===========================

    public Dictionary(long dictionaryId, String dictionaryName, String queryableObject,
                      String catalogName, String dbName, List<String> dictionaryKeys,
                      List<String> dictionaryValues, Map<String, String> properties) {
        this.dictionaryId = dictionaryId;
        this.dictionaryName = dictionaryName;
        this.catalogName = catalogName;
        this.dbName = dbName;
        this.queryableObject = queryableObject;
        this.dictionaryKeys = dictionaryKeys;
        this.dictionaryValues = dictionaryValues;
        this.properties = properties;
        this.runtimeErrMsg = "";
    }

    public Dictionary() {}

    // properties
    private boolean warmUp = true; // only use when create dictionary but not in restart
    @SerializedName(value = "dictionaryMemoryLimit")
    private long memoryLimit = 2147483648L; // 2G by default
    @SerializedName(value = "dictionaryRefreshInterval")
    private int refreshInterval = 0; // ms, if <= 0, means do not refresh automatically
    @SerializedName(value = "dictionaryReadLatest")
    private boolean readLatest = false;
    @SerializedName(value = "dictionaryIgnoreFailedRefresh")
    private boolean ignoreFailedRefresh = false;

    public long getDictionaryId() {
        return dictionaryId;
    }

    public String getDictionaryName() {
        return dictionaryName;
    }

    public String getCatalogName() {
        return catalogName;
    }

    public String getDbName() {
        return dbName;
    }

    public String getQueryableObject() {
        return queryableObject;
    }

    public List<String> getKeys() {
        return dictionaryKeys;
    }

    public List<String> getValues() {
        return dictionaryValues;
    }

    public boolean needWarmUp() {
        return warmUp;
    }

    public long getMemoryLimit() {
        return memoryLimit;
    }

    public int getRefreshInterval() {
        return refreshInterval;
    }

    public long getNextSchedulableTime() {
        return nextSchedulableTime.get();
    }

    // Only for test
    public void setNextSchedulableTime(long nextSchedulableTime) {
        this.nextSchedulableTime.set(nextSchedulableTime);
    }

    public void updateNextSchedulableTime(long refreshInterval) {
        if (refreshInterval > 0) {
            nextSchedulableTime.set(System.currentTimeMillis() + refreshInterval);
        } else {
            // Auto refresh is disabled. Pin to Long.MAX_VALUE so that the dictionary is never
            // picked by the regular schedule. This also heals a stale nextSchedulableTime
            // persisted by older versions, which used to re-arm the schedule on every refresh.
            nextSchedulableTime.set(Long.MAX_VALUE);
        }
    }

    public boolean getReadLatest() {
        return readLatest;
    }

    public boolean getIgnoreFailedRefresh() {
        return ignoreFailedRefresh;
    }

    private void buildWarmUp(String value) throws DdlException {
        if (value.equalsIgnoreCase("TRUE")) {
            warmUp = true;
        } else if (value.equalsIgnoreCase("FALSE")) {
            warmUp = false;
        } else {
            throw new DdlException("parse dictionary_warm_up failed" +
                                   ", given parameter: " + value);
        }
    }

    private void buildMemoryLimit(String value) throws DdlException {
        long factor = 1;
        boolean truncateLastTwoWords = false;
        boolean truncateLastWord = false;
        if (value.length() > 1) {
            String lastWord = value.substring(value.length() - 1);
            String lastTwoWords = value.substring(value.length() - 2);

            if (lastTwoWords.equalsIgnoreCase("KB")) {
                truncateLastTwoWords = true;
                factor = 1024;
            } else if (lastTwoWords.equalsIgnoreCase("MB")) {
                truncateLastTwoWords = true;
                factor = 1024 * 1024;
            } else if (lastTwoWords.equalsIgnoreCase("GB")) {
                truncateLastTwoWords = true;
                factor = 1024 * 1024 * 1024;
            } else if (lastWord.equalsIgnoreCase("B")) {
                truncateLastWord = true;
                factor = 1;
            } else if (lastWord.equalsIgnoreCase("K")) {
                truncateLastWord = true;
                factor = 1024;
            } else if (lastWord.equalsIgnoreCase("M")) {
                truncateLastWord = true;
                factor = 1024 * 1024;
            } else if (lastWord.equalsIgnoreCase("G")) {
                truncateLastWord = true;
                factor = 1024 * 1024 * 1024;
            }
        }

        try {
            String parseString = "";
            if (truncateLastTwoWords) {
                parseString = value.substring(0, value.length() - 2);
            } else if (truncateLastWord) {
                parseString = value.substring(0, value.length() - 1);
            } else {
                parseString = value;
            }
            memoryLimit = Long.parseLong(parseString) * factor;
        } catch (Exception e) {
            throw new DdlException("parse dictionary_memory_limit failed" +
                                   ", given parameter: " + value);
        }
        return;
    }

    private void buildRefreshInterval(String value) throws DdlException {
        // refreshInterval is stored as int milliseconds, so a value whose millisecond form
        // does not fit an int must be rejected explicitly instead of wrapping silently.
        long intervalSeconds;
        try {
            intervalSeconds = Long.parseLong(value);
        } catch (NumberFormatException e) {
            throw new DdlException("parse dictionary_refresh_interval failed" +
                                   ", given parameter: " + value);
        }
        if (intervalSeconds > Integer.MAX_VALUE / 1000 || intervalSeconds < Integer.MIN_VALUE / 1000) {
            throw new DdlException("dictionary_refresh_interval is out of range" +
                                   ", should be within [" + Integer.MIN_VALUE / 1000 +
                                   ", " + Integer.MAX_VALUE / 1000 + "] seconds" +
                                   ", given parameter: " + value);
        }
        refreshInterval = (int) (intervalSeconds * 1000);
    }

    private void buildReadLatest(String value) throws DdlException {
        if (value.equalsIgnoreCase("TRUE")) {
            readLatest = true;
        } else if (value.equalsIgnoreCase("FALSE")) {
            readLatest = false;
        } else {
            throw new DdlException("parse dictionary_read_latest failed" +
                                   ", given parameter: " + value);
        }
    }

    private void buildIgnoreFailedRefresh(String value) throws DdlException {
        if (value.equalsIgnoreCase("TRUE")) {
            ignoreFailedRefresh = true;
        } else if (value.equalsIgnoreCase("FALSE")) {
            ignoreFailedRefresh = false;
        } else {
            throw new DdlException("parse dictionary_ignore_failed_refresh failed" +
                                   ", given parameter: " + value);
        }
    }

    public void buildDictionaryProperties() throws DdlException {
        if (properties == null || properties.size() == 0) {
            return;
        }

        for (Map.Entry<String, String> entry : properties.entrySet()) {
            String key = entry.getKey().toLowerCase();
            String value = entry.getValue();

            switch (key) {
                case PROPERTIES_DICTIONARY_WARM_UP:
                    buildWarmUp(value);
                    break;
                case PROPERTIES_DICTIONARY_MEMORY_LIMIT:
                    buildMemoryLimit(value);
                    break;
                case PROPERTIES_DICTIONARY_REFRESH_INTERVAL:
                    buildRefreshInterval(value);
                    break;
                case PROPERTIES_DICTIONARY_READ_LATEST:
                    buildReadLatest(value);
                    break;
                case PROPERTIES_DICTIONARY_IGNORE_FAILED_REFRESH:
                    buildIgnoreFailedRefresh(value);
                    break;
                default:
                    throw new DdlException("unknown property for dictionary: " + key);
            }
        }
    }

    public String buildQuery() {
        StringBuilder sb = new StringBuilder();
        sb.append("SELECT ");

        List<String> allColumns = new ArrayList<>();
        allColumns.addAll(dictionaryKeys);
        allColumns.addAll(dictionaryValues);

        for (int i = 0; i < allColumns.size(); ++i) {
            String value = allColumns.get(i);
            sb.append(value);
            if (i != allColumns.size() - 1) {
                sb.append(", ");
            }
        }
        sb.append(" FROM " + queryableObject + ";");
        return sb.toString();
    }

    public synchronized void resetState() {
        this.setErrorMsg("");
        this.state = DictionaryState.UNINITIALIZED;
        this.stateBeforeRefresh = null;
        this.lastSuccessRefreshTime = 0;
        this.lastSuccessFinishedTime = 0;
        this.lastSuccessVersion = 0;
        this.updateNextSchedulableTime(this.getRefreshInterval());
        this.setLastSuccessVersion(0);
    }

    public synchronized void setRefreshing(long ts) {
        this.stateBeforeRefresh = this.state;
        this.state = DictionaryState.REFRESHING;
        this.lastSuccessRefreshTime = ts;
        // Do not touch nextSchedulableTime when auto refresh is disabled (refreshInterval <= 0),
        // otherwise a manual refresh or warm up would re-enable the regular schedule.
        if (refreshInterval > 0) {
            this.nextSchedulableTime.set(ts + refreshInterval);
        }
        this.setErrorMsg("");
    }

    public synchronized void setCommitting() {
        this.state = DictionaryState.COMMITTING;
        this.stateBeforeRefresh = null;
    }

    public synchronized void setFinished(long ts, long version) {
        this.state = DictionaryState.FINISHED;
        this.lastSuccessFinishedTime = ts;
        this.stateBeforeRefresh = null;
        this.lastSuccessVersion = version;
    }

    public synchronized void setCancelled() {
        this.state = DictionaryState.CANCELLED;
        this.stateBeforeRefresh = null;
    }

    public DictionaryState getState() {
        return state;
    }

    public synchronized void setErrorMsg(String msg) {
        runtimeErrMsg = msg;
    }

    public void setLastSuccessVersion(long lastSuccessVersion) {
        this.lastSuccessVersion = lastSuccessVersion;
    }

    public long getLastSuccessVersion() {
        return this.lastSuccessVersion;
    }

    public boolean isRefreshing() {
        return this.state == DictionaryState.REFRESHING ||
                    this.state == DictionaryState.COMMITTING;
    }

    // Synchronized like the setters, so a thread that polls this sees the refresh or replay thread's update.
    public synchronized boolean isCommittingFromVersion(long version) {
        return this.state == DictionaryState.COMMITTING && this.lastSuccessVersion == version;
    }

    public synchronized boolean plansWithVersion(long version) {
        return this.lastSuccessVersion == version;
    }

    public synchronized void resetStateBeforeRefresh() {
        if (this.stateBeforeRefresh != null) {
            this.state = this.stateBeforeRefresh;
            this.stateBeforeRefresh = null;
        }
    }
    
    protected String getRuntimeErrMsg() {
        return runtimeErrMsg;
    }

    public List<String> getInfo() {
        List<String> info = new ArrayList<>();
        info.add(String.valueOf(dictionaryId));
        info.add(dictionaryName);
        info.add(catalogName);
        info.add(dbName);
        info.add(queryableObject);

        String keys = "";
        String values = "";
        for (int i = 0; i < dictionaryKeys.size(); ++i) {
            if (i == 0) {
                keys += "[";
            }

            keys += dictionaryKeys.get(i);
            if (i == dictionaryKeys.size() - 1) {
                keys += "]";
            } else {
                keys += ", ";
            }
        }

        for (int i = 0; i < dictionaryValues.size(); ++i) {
            if (i == 0) {
                values += "[";
            }

            values += dictionaryValues.get(i);
            if (i == dictionaryValues.size() - 1) {
                values += "]";
            } else {
                values += ", ";
            }
        }
        info.add(keys);
        info.add(values);
        info.add(state.name());
        info.add(TimeUtils.longToTimeString(lastSuccessRefreshTime));
        info.add(TimeUtils.longToTimeString(lastSuccessFinishedTime));
        if (refreshInterval > 0) {
            info.add(TimeUtils.longToTimeString(getNextSchedulableTime()));
        } else {
            info.add("disable auto schedule for refreshing");
        }
        info.add(runtimeErrMsg);
        return info;
    }

    public DictionaryPB toProto() {
        DictionaryPB.Builder builder = DictionaryPB.newBuilder();
        builder.setDictionaryId(dictionaryId);
        if (dictionaryName != null) {
            builder.setDictionaryName(dictionaryName);
        }
        if (catalogName != null) {
            builder.setCatalogName(catalogName);
        }
        if (dbName != null) {
            builder.setDbName(dbName);
        }
        if (queryableObject != null) {
            builder.setQueryableObject(queryableObject);
        }
        if (dictionaryKeys != null) {
            builder.setDictionaryKeys(ProtoLists.stringList(dictionaryKeys));
        }
        if (dictionaryValues != null) {
            builder.setDictionaryValues(ProtoLists.stringList(dictionaryValues));
        }
        if (nextSchedulableTime != null) {
            builder.setNextSchedulableTime(nextSchedulableTime.get());
        }
        builder.setLastSuccessRefreshTime(lastSuccessRefreshTime);
        builder.setLastSuccessFinishedTime(lastSuccessFinishedTime);
        if (state != null) {
            builder.setState(ProtoEnums.toProto(state, DictionaryPB.State.class));
        }
        if (stateBeforeRefresh != null) {
            builder.setStateBeforeRefresh(ProtoEnums.toProto(stateBeforeRefresh, DictionaryPB.State.class));
        }
        if (runtimeErrMsg != null) {
            builder.setRuntimeErrMsg(runtimeErrMsg);
        }
        builder.setLastSuccessVersion(lastSuccessVersion);
        builder.setMemoryLimit(memoryLimit);
        builder.setRefreshInterval(refreshInterval);
        builder.setReadLatest(readLatest);
        builder.setIgnoreFailedRefresh(ignoreFailedRefresh);
        return builder.build();
    }

    public static Dictionary fromProto(DictionaryPB pb) {
        Dictionary result = new Dictionary();
        result.dictionaryId = pb.getDictionaryId();
        result.dictionaryName = pb.getDictionaryName();
        if (pb.hasCatalogName()) {
            result.catalogName = pb.getCatalogName();
        }
        if (pb.hasDbName()) {
            result.dbName = pb.getDbName();
        }
        if (pb.hasQueryableObject()) {
            result.queryableObject = pb.getQueryableObject();
        }
        if (pb.hasDictionaryKeys()) {
            result.dictionaryKeys = new ArrayList<>(pb.getDictionaryKeys().getValuesList());
        }
        if (pb.hasDictionaryValues()) {
            result.dictionaryValues = new ArrayList<>(pb.getDictionaryValues().getValuesList());
        }
        if (pb.hasNextSchedulableTime()) {
            result.nextSchedulableTime.set(pb.getNextSchedulableTime());
        }
        if (pb.hasLastSuccessRefreshTime()) {
            result.lastSuccessRefreshTime = pb.getLastSuccessRefreshTime();
        }
        if (pb.hasLastSuccessFinishedTime()) {
            result.lastSuccessFinishedTime = pb.getLastSuccessFinishedTime();
        }
        if (pb.hasState()) {
            result.state = ProtoEnums.fromProto(pb.getState(), pb.getStateValue(),
                    DictionaryState.class, result.state);
        }
        if (pb.hasStateBeforeRefresh()) {
            result.stateBeforeRefresh = ProtoEnums.fromProto(pb.getStateBeforeRefresh(), pb.getStateBeforeRefreshValue(),
                    DictionaryState.class, result.stateBeforeRefresh);
        }
        if (pb.hasRuntimeErrMsg()) {
            result.runtimeErrMsg = pb.getRuntimeErrMsg();
        }
        if (pb.hasLastSuccessVersion()) {
            result.lastSuccessVersion = pb.getLastSuccessVersion();
        }
        if (pb.hasMemoryLimit()) {
            result.memoryLimit = pb.getMemoryLimit();
        }
        if (pb.hasRefreshInterval()) {
            result.refreshInterval = pb.getRefreshInterval();
        }
        if (pb.hasReadLatest()) {
            result.readLatest = pb.getReadLatest();
        }
        if (pb.hasIgnoreFailedRefresh()) {
            result.ignoreFailedRefresh = pb.getIgnoreFailedRefresh();
        }
        return result;
    }
}
