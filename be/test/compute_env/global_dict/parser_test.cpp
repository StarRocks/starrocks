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

#include "compute_env/global_dict/parser.h"

#include <gtest/gtest.h>

#include <atomic>
#include <memory>
#include <thread>
#include <vector>

#include "base/testutil/assert.h"
#include "column/global_dict/config.h"
#include "compute_env/global_dict/fragment_dict_state.h"
#include "runtime/descriptor_helper.h"
#include "runtime/descriptors.h"
#include "runtime/mem_pool.h"
#include "runtime/runtime_state.h"

namespace starrocks {

// The data sources of a scan, and a node's instances of a fragment, rewrite the slots of one tuple at once.
TEST(DictOptimizeParserTest, ConcurrentRewritesOfATupleShareOneDecodedSlot) {
    constexpr int kThreads = 8;
    constexpr int kRounds = 100;
    constexpr int kDictSlotId = 1;

    RuntimeState state;
    state._instance_mem_pool = std::make_unique<MemPool>();
    FragmentDictState dicts;
    TGlobalDict dict;
    dict.__set_columnId(kDictSlotId);
    dict.__set_ids({1, 2});
    dict.__set_strings({"a", "b"});
    ASSERT_OK(dicts.init_query_global_dict(&state, {dict}));
    state.set_fragment_dict_state(&dicts);

    for (int round = 0; round < kRounds; ++round) {
        TDescriptorTableBuilder table_builder;
        TTupleDescriptorBuilder tuple_builder;
        tuple_builder.add_slot(TSlotDescriptorBuilder().type(TYPE_BIGINT).column_name("k").column_pos(0).id(0).build());
        tuple_builder.add_slot(TSlotDescriptorBuilder()
                                       .type(LowCardDictType)
                                       .column_name("city")
                                       .column_pos(1)
                                       .id(kDictSlotId)
                                       .build());
        tuple_builder.build(&table_builder);
        DescriptorTbl* table = nullptr;
        ASSERT_OK(DescriptorTbl::create(&state, state.obj_pool(), table_builder.desc_tbl(), &table, 4096));
        TupleDescriptor* tuple = table->get_tuple_descriptor(0);

        std::atomic<int> waiting{kThreads};
        std::vector<SlotDescriptor*> seen(kThreads);
        std::vector<std::thread> threads;
        for (int i = 0; i < kThreads; ++i) {
            threads.emplace_back([&, i] {
                waiting.fetch_sub(1);
                while (waiting.load() > 0) {
                    std::this_thread::yield();
                }
                DictOptimizeParser::rewrite_descriptor(&state, tuple);
                seen[i] = tuple->decoded_slots()[1];
            });
        }
        for (auto& thread : threads) {
            thread.join();
        }

        for (SlotDescriptor* slot : seen) {
            ASSERT_EQ(seen[0], slot) << "round " << round;
            ASSERT_EQ(TYPE_VARCHAR, slot->type().type) << "round " << round;
        }
        ASSERT_EQ(LowCardDictType, tuple->slots()[1]->type().type);
        ASSERT_EQ(tuple->slots()[0], tuple->decoded_slots()[0]);
    }
    dicts.close(&state);
}

} // namespace starrocks
