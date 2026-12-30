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


package com.starrocks.lake.compaction;

import com.google.gson.Gson;
import com.google.gson.annotations.SerializedName;
import com.starrocks.persist.proto.QuantilesPB;

import java.util.Collection;
import java.util.List;
import java.util.stream.Collectors;
import javax.validation.constraints.NotNull;

public class Quantiles implements Comparable<Quantiles> {
    @SerializedName(value = "avg")
    private final double avg;
    @SerializedName(value = "p50")
    private final double p50;
    @SerializedName(value = "max")
    private final double max;

    private static final double EMPTY_SCORE = 0.0;

    @NotNull
    public static Quantiles compute(@NotNull Collection<Double> values) {
        if (values.isEmpty()) {
            return new Quantiles(EMPTY_SCORE, EMPTY_SCORE, EMPTY_SCORE);
        }
        List<Double> sortedValues = values.stream().sorted().collect(Collectors.toList());
        int size = sortedValues.size();
        double avg = sortedValues.stream().mapToDouble(a -> a).average().orElse(0);
        double p50 = sortedValues.get(size / 2);
        double max = sortedValues.get(size - 1);
        return new Quantiles(avg, p50, max);
    }

    public Quantiles(double avg, double p50, double max) {
        this.avg = avg;
        this.p50 = p50;
        this.max = max;
    }

    public Quantiles(@NotNull Quantiles q) {
        this(q.getAvg(), q.getP50(), q.getMax());
    }

    public double getAvg() {
        return avg;
    }

    public double getP50() {
        return p50;
    }

    public double getMax() {
        return max;
    }

    @Override
    public int compareTo(@NotNull Quantiles o) {
        // Compare by max first: ScoreSorter uses this natural order to rank compaction
        // candidates, and ScoreSelector admits a partition based on its MAX tablet score. A
        // partition whose compaction debt is concentrated in a few tablets (high max, low avg)
        // must still sort ahead of partitions with a lower max, or it is admitted every round
        // yet never scheduled on a cluster whose compaction task slots stay saturated -- avg and
        // p50 only break ties between partitions with an equal max.
        // must use Double.compare to avoid float type precision issue
        if (Double.compare(max, o.max) != 0) {
            return Double.compare(max, o.max);
        }
        if (Double.compare(avg, o.avg) != 0) {
            return Double.compare(avg, o.avg);
        }
        if (Double.compare(p50, o.p50) != 0) {
            return Double.compare(p50, o.p50);
        }
        return 0;
    }

    @Override
    public String toString() {
        return new Gson().toJson(this);
    }

    public QuantilesPB toProto() {
        QuantilesPB.Builder builder = QuantilesPB.newBuilder();
        builder.setAvg(avg);
        builder.setP50(p50);
        builder.setMax(max);
        return builder.build();
    }

    public static Quantiles fromProto(QuantilesPB pb) {
        return new Quantiles(pb.hasAvg() ? pb.getAvg() : EMPTY_SCORE,
                pb.hasP50() ? pb.getP50() : EMPTY_SCORE, pb.hasMax() ? pb.getMax() : EMPTY_SCORE);
    }
}
