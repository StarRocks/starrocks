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

#pragma once

#include "common/statusor.h"
#include "exec/aggregate/aggregate_base_node.h"

// Distinct means this node handle distinct or group by no aggregate function query.
// Blocking means this node will consume all input and build hash set in open phase.
namespace starrocks {
namespace pipeline {
class RowDemand;
}
class DistinctBlockingNode final : public AggregateBaseNode {
public:
    DistinctBlockingNode(ObjectPool* pool, const TPlanNode& tnode, const DescriptorTbl& descs)
            : AggregateBaseNode(pool, tnode, descs) {}

    StatusOr<pipeline::OpFactories> decompose_to_pipeline(pipeline::PipelineBuilderContext* context) override;

private:
    template <class AggFactory, class SourceFactory, class SinkFactory>
    StatusOr<pipeline::OpFactories> _decompose_to_pipeline(pipeline::OpFactories& ops_with_sink,
                                                           pipeline::PipelineBuilderContext* context,
                                                           bool per_bucket_optimize);

    // Without HAVING, the sinks finish once they share LIMIT keys: the rows they still need, for the operators that
    // batch rows below. Null when this node needs all of its input.
    std::shared_ptr<pipeline::RowDemand> _row_demand;
};
} // namespace starrocks
