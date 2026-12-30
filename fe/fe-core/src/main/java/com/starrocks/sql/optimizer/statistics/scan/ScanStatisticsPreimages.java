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

package com.starrocks.sql.optimizer.statistics.scan;

import com.starrocks.sql.optimizer.operator.scalar.ScalarOperator;
import com.starrocks.sql.optimizer.rewrite.ExternalScanPredicates;

import java.util.List;
import java.util.function.Function;

/**
 * The preimages a connector prunes with, as the statistics of its scans take them (ScanStatisticsPredicates): all
 * those of some conjuncts split into conjuncts, and those that come from several conjuncts together with the
 * conjuncts they come from. A table returns its own from {@link com.starrocks.catalog.Table#statisticsPreimages()}.
 */
public interface ScanStatisticsPreimages {
    List<ScalarOperator> own(List<ScalarOperator> conjuncts);

    List<ExternalScanPredicates.JointPreimage> joint(List<ScalarOperator> conjuncts);

    static ScanStatisticsPreimages of(Function<List<ScalarOperator>, List<ScalarOperator>> own,
                                      Function<List<ScalarOperator>, List<ExternalScanPredicates.JointPreimage>> joint) {
        return new ScanStatisticsPreimages() {
            @Override
            public List<ScalarOperator> own(List<ScalarOperator> conjuncts) {
                return own.apply(conjuncts);
            }

            @Override
            public List<ExternalScanPredicates.JointPreimage> joint(List<ScalarOperator> conjuncts) {
                return joint.apply(conjuncts);
            }
        };
    }
}
