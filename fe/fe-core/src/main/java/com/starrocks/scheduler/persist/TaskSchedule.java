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


package com.starrocks.scheduler.persist;

import com.google.common.base.Preconditions;
import com.google.gson.annotations.SerializedName;
import com.starrocks.persist.image.ProtoEnums;
import com.starrocks.persist.proto.TaskSchedulePB;
import com.starrocks.sql.optimizer.Utils;

import java.util.concurrent.TimeUnit;

public class TaskSchedule {

    // Measured in seconds, between the start time and midnight, January 1, 1970 UTC.
    @SerializedName("startTime")
    private long startTime = 0;

    @SerializedName("period")
    private long period;

    @SerializedName("timeUnit")
    private TimeUnit timeUnit;

    // Keep a paused schedule readable if this FE checkpoints a unit introduced by a newer writer.
    private transient Integer unknownTimeUnit;

    public TaskSchedule() {
    }

    public TaskSchedule(long startTime, long period, TimeUnit timeUnit) {
        this.startTime = startTime;
        this.period = period;
        this.timeUnit = timeUnit;
    }

    public long getStartTime() {
        return startTime;
    }

    public void setStartTime(long startTime) {
        this.startTime = startTime;
    }

    public long getPeriod() {
        return period;
    }

    public void setPeriod(long period) {
        this.period = period;
    }

    public TimeUnit getTimeUnit() {
        return timeUnit;
    }

    public void setTimeUnit(TimeUnit timeUnit) {
        this.timeUnit = timeUnit;
        unknownTimeUnit = null;
    }

    public String toString() {
        if (startTime > 0) {
            return "START(" + Utils.getDatetimeFromLong(startTime)
                    + ") EVERY(" + period + " " + timeUnit + ")";
        }
        return "EVERY(" + period + " " + timeUnit + ")";
    }

    /** Image v3 form. */
    public TaskSchedulePB toProto() {
        TaskSchedulePB.Builder builder = TaskSchedulePB.newBuilder().setStartTime(startTime).setPeriod(period);
        if (timeUnit != null) {
            builder.setTimeUnit(ProtoEnums.toProto(timeUnit, TaskSchedulePB.TimeUnit.class));
        } else if (unknownTimeUnit != null) {
            builder.setTimeUnitValue(unknownTimeUnit);
        }
        return builder.build();
    }

    public static TaskSchedule fromProto(TaskSchedulePB pb) {
        TaskSchedule schedule = new TaskSchedule();
        if (pb.hasStartTime()) {
            schedule.startTime = pb.getStartTime();
        }
        if (pb.hasPeriod()) {
            schedule.period = pb.getPeriod();
        }
        Preconditions.checkArgument(pb.hasTimeUnit() && pb.getTimeUnit() != TaskSchedulePB.TimeUnit.UNSPECIFIED,
                "missing schedule time unit");
        schedule.timeUnit = ProtoEnums.fromProto(pb.getTimeUnit(), pb.getTimeUnitValue(), TimeUnit.class, null);
        if (pb.getTimeUnit() == TaskSchedulePB.TimeUnit.UNRECOGNIZED) {
            schedule.unknownTimeUnit = pb.getTimeUnitValue();
        }
        return schedule;
    }
}
