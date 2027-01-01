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

#include "data_workflows/load/routine_load/data_consumer.h"

#include <chrono>
#include <map>
#include <thread>
#include <vector>

#include "gtest/gtest.h"

// Routine load dependencies.
#include "base/concurrency/stopwatch.hpp"
#include "base/testutil/assert.h"
#include "base/time/time.h"
#include "base/utility/defer_op.h"
#include "common/config_ingest_fwd.h"
#include "data_workflows/load/routine_load/data_consumer_group.h"
#include "exec/exec_env.h"
#include "librdkafka/rdkafka.h"
#include "librdkafka/rdkafka_mock.h"
#include "runtime/byte_buffer.h"

#ifndef __APPLE__
#include "pulsar/MessageBuilder.h"
#endif

namespace starrocks {

class KafkaDataConsumerTest : public testing::Test {};

// Exercise the public consumer API against librdkafka's in-process mock broker.
// A small receiving queue hands off message ownership to the test immediately.
class KafkaDataConsumerEofTest : public testing::Test {
protected:
    // Creates a producer together with the mock brokers it connects to.
    static void create_producer(const std::string& num_brokers, std::unique_ptr<RdKafka::Producer>* producer) {
        std::string error;
        std::unique_ptr<RdKafka::Conf> conf(RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));
        ASSERT_EQ(RdKafka::Conf::CONF_OK, conf->set("test.mock.num.brokers", num_brokers, error));
        ASSERT_EQ(RdKafka::Conf::CONF_OK, conf->set("log_level", "0", error));
        ASSERT_EQ(RdKafka::Conf::CONF_OK, conf->set("linger.ms", "0", error));
        ASSERT_EQ(RdKafka::Conf::CONF_OK, conf->set("batch.num.messages", "1", error));
        producer->reset(RdKafka::Producer::create(conf.get(), error));
        ASSERT_NE(nullptr, *producer) << error;
    }

    void SetUp() override {
        ASSERT_NO_FATAL_FAILURE(create_producer("1", &_producer));
        auto* cluster = rd_kafka_handle_mock_cluster(_producer->c_ptr());
        ASSERT_NE(nullptr, cluster);
        ASSERT_EQ(RD_KAFKA_RESP_ERR_NO_ERROR, rd_kafka_mock_topic_create(cluster, _topic.c_str(), 3, 1));

        TKafkaLoadInfo info;
        info.brokers = rd_kafka_mock_cluster_bootstraps(cluster);
        info.topic = _topic;
        info.properties = {{"group.id", "routine-load-eof-test"}, {"enable.auto.commit", "false"},
                           {"fetch.wait.max.ms", "10"},           {"fetch.message.max.bytes", "1024"},
                           {"queued.min.messages", "100000"},     {"queued.max.messages.kbytes", "64"},
                           {"fetch.queue.backoff.ms", "10"}};
        _context = std::make_unique<StreamLoadContext>(nullptr);
        _context->kafka_info = std::make_unique<KafkaLoadInfo>(info);
        _consumer = std::make_unique<KafkaDataConsumer>(_context.get());
        ASSERT_OK(_consumer->init(_context.get()));
    }

    RdKafka::ErrorCode produce(int32_t partition, int count) {
        std::string payload(1024, 'x');
        for (int i = 0; i < count; ++i) {
            auto error = _producer->produce(_topic, partition, RdKafka::Producer::RK_MSG_COPY, payload.data(),
                                            payload.size(), nullptr, 0, 0, nullptr);
            if (error != RdKafka::ERR_NO_ERROR) {
                return error;
            }
        }
        return _producer->flush(10000);
    }

    struct BatchResult {
        Status status;
        std::map<int32_t, int> data_rows;
        std::map<int32_t, int> eof_events;
        bool data_after_eof = false;
        RdKafka::ErrorCode produce_error = RdKafka::ERR_NO_ERROR;
    };

    BatchResult consume_batch(const std::map<int32_t, int64_t>& offsets, int records_after_first_eof = 0) {
        BatchResult result;
        result.status = _consumer->assign_topic_partitions(offsets, _topic, _context.get());
        if (!result.status.ok()) {
            return result;
        }
        TimedBlockingQueue<RdKafka::Message*> queue(1);
        std::thread worker([&] {
            result.status = _consumer->group_consume(&queue, 30000);
            queue.shutdown();
        });
        RdKafka::Message* raw_message;
        while (queue.blocking_get(&raw_message)) {
            std::unique_ptr<RdKafka::Message> message(raw_message);
            const int32_t partition = message->partition();
            if (message->err() == RdKafka::ERR_NO_ERROR) {
                ++result.data_rows[partition];
                if (partition == 0 && result.eof_events[0] > 0) {
                    result.data_after_eof = true;
                }
                // Keep the other partition backlogged while the caught-up
                // partition produces EOF -> data -> EOF through the real SDK.
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            } else if (message->err() == RdKafka::ERR__PARTITION_EOF) {
                ++result.eof_events[partition];
                if (records_after_first_eof > 0 && partition == 0 && result.eof_events[0] == 1) {
                    result.produce_error = produce(0, records_after_first_eof);
                    if (result.produce_error != RdKafka::ERR_NO_ERROR) {
                        queue.shutdown();
                    }
                }
            }
        }
        worker.join();
        return result;
    }

    const std::string _topic = "routine_load_eof_test";
    std::unique_ptr<RdKafka::Producer> _producer;
    std::unique_ptr<StreamLoadContext> _context;
    std::unique_ptr<KafkaDataConsumer> _consumer;
};

TEST_F(KafkaDataConsumerEofTest, repeated_eof_does_not_stop_another_partition) {
    constexpr int backlog = 2000;
    ASSERT_EQ(RdKafka::ERR_NO_ERROR, produce(1, backlog));
    auto result = consume_batch({{0, 0}, {1, 0}}, 1);
    ASSERT_OK(result.status);
    ASSERT_EQ(RdKafka::ERR_NO_ERROR, result.produce_error);
    ASSERT_TRUE(result.data_after_eof);
    ASSERT_GE(result.eof_events[0], 2);
    EXPECT_EQ(backlog, result.data_rows[1]);
    EXPECT_EQ(1, result.eof_events[1]);
}

TEST_F(KafkaDataConsumerEofTest, new_data_clears_a_partitions_previous_eof) {
    ASSERT_EQ(RdKafka::ERR_NO_ERROR, produce(1, 1000));
    auto result = consume_batch({{0, 0}, {1, 0}}, 2000);
    ASSERT_OK(result.status);
    ASSERT_EQ(RdKafka::ERR_NO_ERROR, result.produce_error);
    ASSERT_TRUE(result.data_after_eof);
    EXPECT_EQ(2000, result.data_rows[0]);
    EXPECT_EQ(1000, result.data_rows[1]);
    EXPECT_GE(result.eof_events[0], 2);
    EXPECT_EQ(1, result.eof_events[1]);
}

TEST_F(KafkaDataConsumerEofTest, reassign_starts_with_clean_eof_state) {
    auto first = consume_batch({{0, 0}});
    ASSERT_OK(first.status);
    ASSERT_EQ(1, first.eof_events[0]);

    ASSERT_EQ(RdKafka::ERR_NO_ERROR, produce(2, 2000));
    auto second = consume_batch({{1, 0}, {2, 0}});
    ASSERT_OK(second.status);
    EXPECT_EQ(2000, second.data_rows[2]);
    EXPECT_EQ(1, second.eof_events[1]);
    EXPECT_EQ(1, second.eof_events[2]);
}

TEST_F(KafkaDataConsumerEofTest, reset_allows_reuse_after_cancel_and_eof) {
    auto first = consume_batch({{0, 0}});
    ASSERT_OK(first.status);
    ASSERT_EQ(1, first.eof_events[0]);
    ASSERT_OK(_consumer->cancel(_context.get()));
    ASSERT_OK(_consumer->reset());

    ASSERT_EQ(RdKafka::ERR_NO_ERROR, produce(1, 10));
    auto second = consume_batch({{1, 0}});
    ASSERT_OK(second.status);
    EXPECT_EQ(10, second.data_rows[1]);
    EXPECT_EQ(1, second.eof_events[1]);
}

TEST_F(KafkaDataConsumerEofTest, cancelled_batch_does_not_enqueue_and_reset_resumes_consumption) {
    ASSERT_EQ(RdKafka::ERR_NO_ERROR, produce(0, 1));
    ASSERT_OK(_consumer->assign_topic_partitions({{0, 0}}, _topic, _context.get()));
    ASSERT_OK(_consumer->cancel(_context.get()));

    // Allow the data and EOF to fit if cancellation regresses, so the
    // assertion reports unexpected messages instead of blocking the test.
    TimedBlockingQueue<RdKafka::Message*> queue(2);
    auto status = _consumer->group_consume(&queue, 30000);
    queue.shutdown();
    int queued_messages = 0;
    RdKafka::Message* raw_message;
    while (queue.blocking_get(&raw_message)) {
        std::unique_ptr<RdKafka::Message> message(raw_message);
        ++queued_messages;
    }
    ASSERT_OK(status);
    EXPECT_EQ(0, queued_messages);

    ASSERT_OK(_consumer->reset());
    auto resumed = consume_batch({{0, 0}});
    ASSERT_OK(resumed.status);
    EXPECT_EQ(1, resumed.data_rows[0]);
    EXPECT_EQ(1, resumed.eof_events[0]);
}

TEST_F(KafkaDataConsumerEofTest, topic_authorization_failure_returns_error_without_eof) {
    ASSERT_EQ(RdKafka::ERR_NO_ERROR, produce(0, 1));
    auto* cluster = rd_kafka_handle_mock_cluster(_producer->c_ptr());
    ASSERT_NE(nullptr, cluster);
    // Inject before assign so the error cannot race the first Fetch request.
    rd_kafka_mock_push_request_errors(cluster, 1 /* Fetch */, 1, RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED);

    auto result = consume_batch({{0, 0}});
    ASSERT_FALSE(result.status.ok());
    EXPECT_NE(std::string::npos, result.status.to_string().find("READ permission"));
    EXPECT_TRUE(result.data_rows.empty());
    EXPECT_TRUE(result.eof_events.empty());
}

TEST_F(KafkaDataConsumerEofTest, closed_queue_keeps_message_ownership_with_consumer) {
    ASSERT_OK(_consumer->assign_topic_partitions({{0, 0}}, _topic, _context.get()));
    TimedBlockingQueue<RdKafka::Message*> queue(1);
    queue.shutdown();
    ASSERT_OK(_consumer->group_consume(&queue, 30000));
    RdKafka::Message* message = nullptr;
    EXPECT_FALSE(queue.blocking_get(&message));
    EXPECT_EQ(nullptr, message);
}

// A partition the consumer does not know makes it refresh the topic metadata once and query again, because a pooled
// consumer misses the partitions added since its last refresh. A partition the topic really lacks still fails, and
// fails fast rather than after the timeout.
TEST_F(KafkaDataConsumerEofTest, partition_offset_of_a_missing_partition_fails_after_a_metadata_refresh) {
    ASSERT_EQ(RdKafka::ERR_NO_ERROR, produce(0, 3));
    std::vector<int32_t> partitions{0, 7};
    std::vector<int64_t> beginning_offsets;
    std::vector<int64_t> latest_offsets;
    MonotonicStopWatch watch;
    watch.start();
    auto status = _consumer->get_partition_offset(&partitions, &beginning_offsets, &latest_offsets, 30000);
    ASSERT_FALSE(status.ok());
    EXPECT_NE(std::string::npos, status.to_string().find("failed to get offset of partition: 7")) << status;
    EXPECT_NE(std::string::npos, status.to_string().find("Unknown partition")) << status;
    EXPECT_LT(watch.elapsed_time() / 1000 / 1000, 10000);
    ASSERT_EQ(1, latest_offsets.size());
    EXPECT_EQ(0, beginning_offsets[0]);
    EXPECT_EQ(3, latest_offsets[0]);
}

// The case the refresh is for: a consumer answers "Unknown partition" from its metadata cache until librdkafka
// refreshes it, for example after partitions were added to the topic. The mock broker cannot add partitions, so here
// the consumer caches the topic as missing before the topic is created. The offset query must refresh the metadata
// once and find the partitions.
TEST_F(KafkaDataConsumerEofTest, partition_offset_is_found_after_refreshing_stale_metadata) {
    auto* cluster = rd_kafka_handle_mock_cluster(_producer->c_ptr());
    ASSERT_NE(nullptr, cluster);
    const std::string topic = "routine_load_late_topic";
    TKafkaLoadInfo info;
    info.brokers = rd_kafka_mock_cluster_bootstraps(cluster);
    info.topic = topic;
    info.properties = {{"group.id", "routine-load-late-topic-test"}, {"enable.auto.commit", "false"}};
    auto context = std::make_unique<StreamLoadContext>(nullptr);
    context->kafka_info = std::make_unique<KafkaLoadInfo>(info);
    auto consumer = std::make_unique<KafkaDataConsumer>(context.get());
    ASSERT_OK(consumer->init(context.get()));

    std::vector<int32_t> partitions{0};
    std::vector<int64_t> beginning_offsets;
    std::vector<int64_t> latest_offsets;
    ASSERT_FALSE(consumer->get_partition_offset(&partitions, &beginning_offsets, &latest_offsets, 10000).ok());

    ASSERT_EQ(RD_KAFKA_RESP_ERR_NO_ERROR, rd_kafka_mock_topic_create(cluster, topic.c_str(), 2, 1));
    partitions = {0, 1};
    beginning_offsets.clear();
    latest_offsets.clear();
    ASSERT_OK(consumer->get_partition_offset(&partitions, &beginning_offsets, &latest_offsets, 10000));
    EXPECT_EQ((std::vector<int64_t>{0, 0}), beginning_offsets);
    EXPECT_EQ((std::vector<int64_t>{0, 0}), latest_offsets);
}

// The query takes three round trips, one for the metadata and two for the offsets, however many partitions there are.
TEST_F(KafkaDataConsumerEofTest, offsets_of_many_partitions_take_three_round_trips) {
    std::unique_ptr<RdKafka::Producer> producer;
    ASSERT_NO_FATAL_FAILURE(create_producer("3", &producer));
    auto* cluster = rd_kafka_handle_mock_cluster(producer->c_ptr());
    ASSERT_NE(nullptr, cluster);
    const std::string topic = "routine_load_many_partitions";
    constexpr int32_t num_partitions = 200;
    ASSERT_EQ(RD_KAFKA_RESP_ERR_NO_ERROR, rd_kafka_mock_topic_create(cluster, topic.c_str(), num_partitions, 1));
    // Ask for the partitions in descending order: the offsets must come back in the order asked for.
    std::vector<int32_t> partitions;
    std::vector<int64_t> expected_beginning_offsets;
    std::vector<int64_t> expected_latest_offsets;
    for (int32_t partition = num_partitions - 1; partition >= 0; --partition) {
        // The mock broker keeps up to 5 MB of a partition. Every 50th partition gets more than the five messages of
        // 0.9 MB that fit, and has lost the oldest ones.
        const bool truncated = partition % 50 == 0;
        std::string payload(truncated ? 900 * 1000 : 1, 'x');
        const int num_messages = truncated ? 6 + partition / 50 : partition % 4;
        partitions.push_back(partition);
        expected_beginning_offsets.push_back(truncated ? num_messages - 5 : 0);
        expected_latest_offsets.push_back(num_messages);
        for (int i = 0; i < num_messages; ++i) {
            ASSERT_EQ(RdKafka::ERR_NO_ERROR, producer->produce(topic, partition, RdKafka::Producer::RK_MSG_COPY,
                                                               payload.data(), payload.size(), nullptr, 0, 0, nullptr));
        }
    }
    ASSERT_EQ(RdKafka::ERR_NO_ERROR, producer->flush(30000));
    // A partition may be asked for twice.
    partitions.push_back(partitions.front());
    expected_beginning_offsets.push_back(expected_beginning_offsets.front());
    expected_latest_offsets.push_back(expected_latest_offsets.front());

    TKafkaLoadInfo info;
    info.brokers = rd_kafka_mock_cluster_bootstraps(cluster);
    info.topic = topic;
    info.properties = {{"group.id", "routine-load-many-partitions-test"}, {"enable.auto.commit", "false"}};
    auto context = std::make_unique<StreamLoadContext>(nullptr);
    context->kafka_info = std::make_unique<KafkaLoadInfo>(info);
    auto consumer = std::make_unique<KafkaDataConsumer>(context.get());
    ASSERT_OK(consumer->init(context.get()));

    std::vector<int64_t> beginning_offsets;
    std::vector<int64_t> latest_offsets;
    // the consumer connects to the brokers
    ASSERT_OK(consumer->get_partition_offset(&partitions, &beginning_offsets, &latest_offsets, 10000));
    EXPECT_EQ(expected_beginning_offsets, beginning_offsets);
    EXPECT_EQ(expected_latest_offsets, latest_offsets);

    // The timeout is too short for a fourth round trip.
    ASSERT_EQ(RD_KAFKA_RESP_ERR_NO_ERROR, rd_kafka_mock_broker_set_rtt(cluster, -1 /* all brokers */, 1000));
    beginning_offsets.clear();
    latest_offsets.clear();
    ASSERT_OK(consumer->get_partition_offset(&partitions, &beginning_offsets, &latest_offsets, 4000));
    EXPECT_EQ(expected_beginning_offsets, beginning_offsets);
    EXPECT_EQ(expected_latest_offsets, latest_offsets);

    // no time left
    auto status = consumer->get_partition_offset(&partitions, &beginning_offsets, &latest_offsets, -1);
    EXPECT_TRUE(status.is_time_out()) << status;
}

// If the leaders change, the query for many partitions must find them, and at once: it must not wait for the retry
// back-off of the consumer, which is longer than the timeout here.
TEST_F(KafkaDataConsumerEofTest, offsets_of_many_partitions_are_found_after_leader_changes) {
    auto* cluster = rd_kafka_handle_mock_cluster(_producer->c_ptr());
    ASSERT_NE(nullptr, cluster);
    const std::string topic = "routine_load_leader_changes";
    constexpr int32_t num_partitions = 20;
    ASSERT_EQ(RD_KAFKA_RESP_ERR_NO_ERROR, rd_kafka_mock_topic_create(cluster, topic.c_str(), num_partitions, 1));
    std::vector<int32_t> partitions;
    for (int32_t partition = 0; partition < num_partitions; ++partition) {
        partitions.push_back(partition);
    }
    TKafkaLoadInfo info;
    info.brokers = rd_kafka_mock_cluster_bootstraps(cluster);
    info.topic = topic;
    info.properties = {{"group.id", "routine-load-leader-changes-test"},
                       {"enable.auto.commit", "false"},
                       {"retry.backoff.ms", "20000"},
                       {"retry.backoff.max.ms", "20000"}};
    auto context = std::make_unique<StreamLoadContext>(nullptr);
    context->kafka_info = std::make_unique<KafkaLoadInfo>(info);
    auto consumer = std::make_unique<KafkaDataConsumer>(context.get());
    ASSERT_OK(consumer->init(context.get()));
    std::vector<int64_t> beginning_offsets;
    std::vector<int64_t> latest_offsets;
    auto query = [&] {
        return consumer->get_partition_offset(&partitions, &beginning_offsets, &latest_offsets, 10000);
    };
    ASSERT_OK(query()); // the consumer caches the leaders and their epochs

    // The same broker is elected again, as after a restart of it: the leader epoch the consumer has is too old.
    ASSERT_EQ(RD_KAFKA_RESP_ERR_NO_ERROR, rd_kafka_mock_partition_set_leader(cluster, topic.c_str(), 1, 1));
    ASSERT_OK(query());

    // Another broker is elected after the refresh of the metadata: the old leader answers that it is not the leader.
    rd_kafka_mock_push_request_errors(cluster, 2 /* ListOffsets */, 1, RD_KAFKA_RESP_ERR_NOT_LEADER_FOR_PARTITION);
    ASSERT_OK(query());

    // Without a leader, the query fails and names the partition.
    ASSERT_EQ(RD_KAFKA_RESP_ERR_NO_ERROR, rd_kafka_mock_partition_set_leader(cluster, topic.c_str(), 1, -1));
    auto status = query();
    ASSERT_FALSE(status.ok());
    EXPECT_NE(std::string::npos, status.to_string().find("failed to get offset of partition: 1 in")) << status;
    EXPECT_NE(std::string::npos, status.to_string().find("Leader not available")) << status;

    ASSERT_EQ(RD_KAFKA_RESP_ERR_NO_ERROR, rd_kafka_mock_partition_set_leader(cluster, topic.c_str(), 1, 1));
    ASSERT_OK(query());
    EXPECT_EQ(std::vector<int64_t>(num_partitions, 0), beginning_offsets);
    EXPECT_EQ(std::vector<int64_t>(num_partitions, 0), latest_offsets);
}

// librdkafka asks any one of the brokers for the metadata. If that one does not answer, the query must still get the
// offsets from the others.
TEST_F(KafkaDataConsumerEofTest, offsets_of_many_partitions_do_not_depend_on_one_broker) {
    std::unique_ptr<RdKafka::Producer> producer;
    ASSERT_NO_FATAL_FAILURE(create_producer("3", &producer));
    auto* cluster = rd_kafka_handle_mock_cluster(producer->c_ptr());
    ASSERT_NE(nullptr, cluster);
    const std::string topic = "routine_load_silent_broker";
    constexpr int32_t num_partitions = 13;
    ASSERT_EQ(RD_KAFKA_RESP_ERR_NO_ERROR, rd_kafka_mock_topic_create(cluster, topic.c_str(), num_partitions, 1));
    std::vector<int32_t> partitions;
    for (int32_t partition = 0; partition < num_partitions; ++partition) {
        // broker 3 leads only the last partition
        const int32_t leader = partition == num_partitions - 1 ? 3 : 1 + partition % 2;
        ASSERT_EQ(RD_KAFKA_RESP_ERR_NO_ERROR,
                  rd_kafka_mock_partition_set_leader(cluster, topic.c_str(), partition, leader));
        partitions.push_back(partition);
    }
    std::string payload = "x";
    ASSERT_EQ(RdKafka::ERR_NO_ERROR, producer->produce(topic, 0, RdKafka::Producer::RK_MSG_COPY, payload.data(),
                                                       payload.size(), nullptr, 0, 0, nullptr));
    ASSERT_EQ(RdKafka::ERR_NO_ERROR, producer->flush(10000));
    TKafkaLoadInfo info;
    info.brokers = rd_kafka_mock_cluster_bootstraps(cluster);
    info.topic = topic;
    info.properties = {{"group.id", "routine-load-silent-broker-test"}, {"enable.auto.commit", "false"}};
    auto context = std::make_unique<StreamLoadContext>(nullptr);
    context->kafka_info = std::make_unique<KafkaLoadInfo>(info);
    auto consumer = std::make_unique<KafkaDataConsumer>(context.get());
    ASSERT_OK(consumer->init(context.get()));
    std::vector<int64_t> beginning_offsets;
    std::vector<int64_t> latest_offsets;
    // the consumer connects to all brokers
    ASSERT_OK(consumer->get_partition_offset(&partitions, &beginning_offsets, &latest_offsets, 10000));

    // Broker 3 keeps its connections, but does not answer any more.
    ASSERT_EQ(RD_KAFKA_RESP_ERR_NO_ERROR, rd_kafka_mock_broker_set_rtt(cluster, 3, 60000));
    partitions.pop_back();
    std::vector<int64_t> expected_latest_offsets(partitions.size(), 0);
    expected_latest_offsets[0] = 1;
    // librdkafka picks the broker at random. Ask until a query had to wait for broker 3, which takes half of the timeout.
    int64_t elapsed_ms = 0;
    for (int i = 0; i < 100 && elapsed_ms < 900; ++i) {
        latest_offsets.clear();
        const int64_t start_ms = MonotonicMillis();
        ASSERT_OK(consumer->get_partition_offset(&partitions, &beginning_offsets, &latest_offsets, 2000));
        elapsed_ms = MonotonicMillis() - start_ms;
        ASSERT_EQ(expected_latest_offsets, latest_offsets);
    }
    EXPECT_GE(elapsed_ms, 900);
}

// Querying the metadata creates the consumer's topic object, which consuming the topic then reuses. An offset out of
// range must still fail the consumption, as auto.offset.reset=error asks, rather than jump to the end of the partition
// and skip what is there.
TEST_F(KafkaDataConsumerEofTest, out_of_range_offset_fails_after_a_metadata_query) {
    ASSERT_EQ(RdKafka::ERR_NO_ERROR, produce(0, 3));
    std::vector<int32_t> partitions;
    ASSERT_OK(_consumer->get_partition_meta(&partitions, 10000));
    ASSERT_EQ(3, partitions.size());

    auto result = consume_batch({{0, 100}});
    ASSERT_FALSE(result.status.ok());
    EXPECT_NE(std::string::npos, result.status.to_string().find("out of range")) << result.status;
    EXPECT_TRUE(result.data_rows.empty());
    EXPECT_TRUE(result.eof_events.empty());
}

struct TimedRead {
    Status status;
    int rows = 0;
    int64_t elapsed_ms = 0;
};

// Reads a partition from its beginning to its end with a new consumer of the given job properties.
static TimedRead read_partition_to_end(const std::string& brokers, const std::string& topic, int32_t partition,
                                       const std::map<std::string, std::string>& properties) {
    TKafkaLoadInfo info;
    info.brokers = brokers;
    info.topic = topic;
    info.properties = properties;
    StreamLoadContext context(nullptr);
    context.kafka_info = std::make_unique<KafkaLoadInfo>(info);
    KafkaDataConsumer consumer(&context);
    TimedRead read;
    read.status = consumer.init(&context);
    if (!read.status.ok()) {
        return read;
    }
    const auto started = std::chrono::steady_clock::now();
    read.status = consumer.assign_topic_partitions({{partition, 0}}, topic, &context);
    if (!read.status.ok()) {
        return read;
    }
    TimedBlockingQueue<RdKafka::Message*> queue(1);
    std::thread worker([&] {
        read.status = consumer.group_consume(&queue, 30000);
        queue.shutdown();
    });
    RdKafka::Message* raw_message;
    while (queue.blocking_get(&raw_message)) {
        std::unique_ptr<RdKafka::Message> message(raw_message);
        if (message->err() == RdKafka::ERR_NO_ERROR) {
            ++read.rows;
        }
    }
    worker.join();
    read.elapsed_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - started).count();
    return read;
}

// One 1 KB message per fetch, after which the local queue is over queued.max.messages.kbytes, so librdkafka holds off
// the next fetch for fetch.queue.backoff.ms. With librdkafka's default of 1000 ms, reading 10 messages takes about 6 s;
// with 10 ms, about 0.1 s.
static const std::map<std::string, std::string> kQueueFullAfterEachFetch = {
        {"group.id", "routine-load-fetch-backoff-test"},
        {"enable.auto.commit", "false"},
        {"fetch.wait.max.ms", "10"},
        {"fetch.message.max.bytes", "1024"},
        {"queued.max.messages.kbytes", "1"}};

TEST_F(KafkaDataConsumerEofTest, full_local_queue_is_fetched_again_after_the_configured_backoff) {
    ASSERT_EQ(RdKafka::ERR_NO_ERROR, produce(1, 10));
    auto read = read_partition_to_end(_context->kafka_info->brokers, _topic, 1, kQueueFullAfterEachFetch);
    ASSERT_OK(read.status);
    EXPECT_EQ(10, read.rows);
    EXPECT_LT(read.elapsed_ms, 3000);
}

TEST_F(KafkaDataConsumerEofTest, job_fetch_queue_backoff_overrides_the_config) {
    ASSERT_EQ(RdKafka::ERR_NO_ERROR, produce(1, 10));
    const int32_t configured = config::routine_load_kafka_fetch_queue_backoff_ms;
    DeferOp restore([configured] { config::routine_load_kafka_fetch_queue_backoff_ms = configured; });
    config::routine_load_kafka_fetch_queue_backoff_ms = 1000;
    auto properties = kQueueFullAfterEachFetch;
    properties["fetch.queue.backoff.ms"] = "10";
    auto read = read_partition_to_end(_context->kafka_info->brokers, _topic, 1, properties);
    ASSERT_OK(read.status);
    EXPECT_EQ(10, read.rows);
    EXPECT_LT(read.elapsed_ms, 3000);
}

// A consumer keeps the backoff it was created with, so the pool hands the next tasks only consumers created after a
// change.
TEST_F(KafkaDataConsumerEofTest, consumer_created_with_another_fetch_queue_backoff_is_not_reused) {
    const int32_t configured = config::routine_load_kafka_fetch_queue_backoff_ms;
    DeferOp restore([configured] { config::routine_load_kafka_fetch_queue_backoff_ms = configured; });
    _context->load_src_type = TLoadSourceType::KAFKA;
    EXPECT_TRUE(_consumer->match(_context.get()));
    config::routine_load_kafka_fetch_queue_backoff_ms = configured + 1;
    EXPECT_FALSE(_consumer->match(_context.get()));
    config::routine_load_kafka_fetch_queue_backoff_ms = configured;
    EXPECT_TRUE(_consumer->match(_context.get()));
}

// The number of ops, mostly fetched messages, waiting in the queue that the consumer polls.
static size_t consumer_queue_length(RdKafka::KafkaConsumer* consumer) {
    rd_kafka_queue_t* queue = rd_kafka_queue_get_consumer(consumer->c_ptr());
    const size_t length = rd_kafka_queue_length(queue);
    rd_kafka_queue_destroy(queue);
    return length;
}

// Nobody polls a pooled consumer, so reset() has to drop what the fetchers left in its queue: librdkafka keeps the
// messages of an assignment that has ended until the next poll.
TEST_F(KafkaDataConsumerEofTest, reset_drops_the_messages_fetched_for_the_last_assignment) {
    ASSERT_EQ(RdKafka::ERR_NO_ERROR, produce(1, 200));
    ASSERT_OK(_consumer->assign_topic_partitions({{1, 0}}, _topic, _context.get()));
    // The task reads one message and stops, while the fetcher goes on filling the local queue.
    std::unique_ptr<RdKafka::Message> message(_consumer->_k_consumer->consume(10000));
    ASSERT_EQ(RdKafka::ERR_NO_ERROR, message->err());
    constexpr size_t prefetched = 32;
    for (int i = 0; i < 1000 && consumer_queue_length(_consumer->_k_consumer) < prefetched; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    ASSERT_GE(consumer_queue_length(_consumer->_k_consumer), prefetched);

    ASSERT_OK(_consumer->reset());
    // The barrier of the stopped fetcher and a fetch in flight may still arrive after the poll.
    EXPECT_LT(consumer_queue_length(_consumer->_k_consumer), prefetched / 2);
}

// A minimal RdKafka::Message stand-in for build_kafka_message_meta: only the fields the builder reads
// (partition/offset/timestamp/key/headers) are backed; the rest of the librdkafka interface returns
// harmless defaults. Lets the message->meta mapping be exercised without a live broker.
class MockKafkaMessage : public RdKafka::Message {
public:
    MockKafkaMessage(int32_t partition, int64_t offset) : _partition(partition), _offset(offset) {
        _ts.type = RdKafka::MessageTimestamp::MSG_TIMESTAMP_NOT_AVAILABLE;
        _ts.timestamp = -1;
    }
    ~MockKafkaMessage() override { delete _headers; }

    void set_timestamp(RdKafka::MessageTimestamp::MessageTimestampType type, int64_t ts) {
        _ts.type = type;
        _ts.timestamp = ts;
    }
    void set_key(const std::string& key) {
        _key = key;
        _has_key = true;
    }
    // Takes ownership of a Headers built via RdKafka::Headers::create({...}).
    void set_headers(RdKafka::Headers* headers) {
        delete _headers;
        _headers = headers;
    }

    int32_t partition() const override { return _partition; }
    int64_t offset() const override { return _offset; }
    RdKafka::MessageTimestamp timestamp() const override { return _ts; }
    const void* key_pointer() const override { return _has_key ? _key.data() : nullptr; }
    size_t key_len() const override { return _has_key ? _key.size() : 0; }
    RdKafka::Headers* headers() override { return _headers; }
    RdKafka::Headers* headers(RdKafka::ErrorCode* err) override {
        if (err != nullptr) {
            *err = RdKafka::ERR_NO_ERROR;
        }
        return _headers;
    }

    // Unused by the builder; return defaults.
    std::string errstr() const override { return ""; }
    RdKafka::ErrorCode err() const override { return RdKafka::ERR_NO_ERROR; }
    RdKafka::Topic* topic() const override { return nullptr; }
    std::string topic_name() const override { return ""; }
    void* payload() const override { return nullptr; }
    size_t len() const override { return 0; }
    const std::string* key() const override { return nullptr; }
    void* msg_opaque() const override { return nullptr; }
    int64_t latency() const override { return 0; }
    struct rd_kafka_message_s* c_ptr() override {
        return nullptr;
    }
    RdKafka::Message::Status status() const override { return RdKafka::Message::MSG_STATUS_PERSISTED; }
    int32_t broker_id() const override { return 0; }
    int32_t leader_epoch() const override { return 0; }
    RdKafka::Error* offset_store() override { return nullptr; }

private:
    int32_t _partition;
    int64_t _offset;
    RdKafka::MessageTimestamp _ts{};
    std::string _key;
    bool _has_key = false;
    RdKafka::Headers* _headers = nullptr;
};

// need_meta=false: only partition/offset are stamped (for error logs); topic/timestamp/key/headers stay
// at their sentinels even though the message carries a key.
TEST_F(KafkaDataConsumerTest, build_kafka_message_meta_no_metadata) {
    MockKafkaMessage msg(3, 100);
    msg.set_key("k");
    StreamMessageMeta meta(ByteBufferMetaType::KAFKA);
    build_kafka_message_meta(msg, "orders", /*need_meta=*/false, /*need_key=*/true, /*need_headers=*/true, &meta);
    EXPECT_EQ(3, meta.partition());
    EXPECT_EQ(100, meta.offset());
    EXPECT_TRUE(meta.topic().empty());
    EXPECT_EQ(-1, meta.timestamp());
    EXPECT_FALSE(meta.has_key());
    EXPECT_TRUE(meta.headers().empty());
}

// need_meta=true with a create-time timestamp, key, and headers (including a null-valued header that
// renders as an empty string).
TEST_F(KafkaDataConsumerTest, build_kafka_message_meta_full) {
    MockKafkaMessage msg(7, 200);
    msg.set_timestamp(RdKafka::MessageTimestamp::MSG_TIMESTAMP_CREATE_TIME, 1700000000000L);
    msg.set_key("mykey");
    msg.set_headers(RdKafka::Headers::create(
            {RdKafka::Headers::Header("h1", "v1", 2), RdKafka::Headers::Header("h2", nullptr, 0)}));
    StreamMessageMeta meta(ByteBufferMetaType::KAFKA);
    build_kafka_message_meta(msg, "orders", true, true, true, &meta);
    EXPECT_EQ(7, meta.partition());
    EXPECT_EQ(200, meta.offset());
    EXPECT_EQ("orders", meta.topic());
    EXPECT_EQ(1700000000000L, meta.timestamp());
    EXPECT_TRUE(meta.has_key());
    EXPECT_EQ("mykey", meta.key());
    ASSERT_EQ(2, meta.headers().size());
    EXPECT_EQ("h1", meta.headers()[0].first);
    EXPECT_EQ("v1", meta.headers()[0].second);
    EXPECT_EQ("h2", meta.headers()[1].first);
    EXPECT_EQ("", meta.headers()[1].second);
}

// need_meta=true but the KEY/HEADERS columns are not selected: the key/headers the message carries are
// not copied, and a not-available timestamp stays at the -1 sentinel.
TEST_F(KafkaDataConsumerTest, build_kafka_message_meta_gated) {
    MockKafkaMessage msg(1, 50);
    msg.set_key("secret");
    msg.set_headers(RdKafka::Headers::create({RdKafka::Headers::Header("h", "v", 1)}));
    StreamMessageMeta meta(ByteBufferMetaType::KAFKA);
    build_kafka_message_meta(msg, "t", true, /*need_key=*/false, /*need_headers=*/false, &meta);
    EXPECT_EQ("t", meta.topic());
    EXPECT_EQ(-1, meta.timestamp());
    EXPECT_FALSE(meta.has_key());
    EXPECT_TRUE(meta.headers().empty());
}

// need_meta=true with the columns selected but the message carries neither a key (key_pointer()==null)
// nor a headers wrapper (headers()==null).
TEST_F(KafkaDataConsumerTest, build_kafka_message_meta_absent_key_headers) {
    MockKafkaMessage msg(2, 9);
    StreamMessageMeta meta(ByteBufferMetaType::KAFKA);
    build_kafka_message_meta(msg, "t", true, true, true, &meta);
    EXPECT_EQ("t", meta.topic());
    EXPECT_FALSE(meta.has_key());
    EXPECT_TRUE(meta.headers().empty());
}

#ifndef __APPLE__
// build_pulsar_message_meta over a locally-built message: topic is the configured logical topic, the
// PARTITION index is parsed out of the per-message name, key/properties are surfaced, and to_string()
// exercises the PULSAR rendering branch. The message topic name is passed in rather than read via
// msg.getTopicName(), which dereferences a null impl on a MessageBuilder-built message.
TEST_F(KafkaDataConsumerTest, build_pulsar_message_meta_full) {
    pulsar::Message msg = pulsar::MessageBuilder()
                                  .setContent("payload")
                                  .setPartitionKey("pk")
                                  .setProperty("p1", "v1")
                                  .setEventTimestamp(1700000000000UL)
                                  .build();
    StreamMessageMeta meta(ByteBufferMetaType::PULSAR);
    build_pulsar_message_meta(msg, "my-topic", "persistent://public/default/my-topic-partition-3",
                              /*need_key=*/true, /*need_headers=*/true, &meta);
    EXPECT_EQ("my-topic", meta.topic());
    EXPECT_EQ(3, meta.partition());
    EXPECT_EQ(1700000000000L, meta.event_timestamp());
    EXPECT_TRUE(meta.has_key());
    EXPECT_EQ("pk", meta.key());
    ASSERT_EQ(1, meta.headers().size());
    EXPECT_EQ("p1", meta.headers()[0].first);
    EXPECT_EQ("v1", meta.headers()[0].second);
    EXPECT_NE(std::string::npos, meta.to_string().find("pulsar"));
}

// Pulsar KEY/HEADERS columns not selected: the partition key and properties are not copied. A
// non-partitioned message topic leaves PARTITION at its NULL sentinel.
TEST_F(KafkaDataConsumerTest, build_pulsar_message_meta_gated) {
    pulsar::Message msg = pulsar::MessageBuilder().setContent("x").setPartitionKey("pk").setProperty("p", "v").build();
    StreamMessageMeta meta(ByteBufferMetaType::PULSAR);
    build_pulsar_message_meta(msg, "my-topic", "my-topic", /*need_key=*/false, /*need_headers=*/false, &meta);
    EXPECT_EQ("my-topic", meta.topic());
    EXPECT_EQ(-1, meta.partition());
    EXPECT_FALSE(meta.has_key());
    EXPECT_TRUE(meta.headers().empty());
}
#endif

// PulsarLoadInfo maps the INCLUDE METADATA consumer gates out of the thrift struct.
TEST_F(KafkaDataConsumerTest, pulsar_load_info_metadata_flags) {
    TPulsarLoadInfo t;
    t.service_url = "pulsar://localhost:6650";
    t.topic = "my-topic";
    t.subscription = "sub";
    t.partitions = {"my-topic-partition-0"};
    t.__set_need_source_metadata(true);
    t.__set_need_message_key(true);
    t.__set_need_message_headers(true);
    PulsarLoadInfo info(t);
    EXPECT_EQ("my-topic", info.topic);
    EXPECT_TRUE(info.need_source_metadata);
    EXPECT_TRUE(info.need_message_key);
    EXPECT_TRUE(info.need_message_headers);

    // Unset flags default to false.
    TPulsarLoadInfo t2;
    t2.service_url = "pulsar://localhost:6650";
    t2.topic = "my-topic";
    t2.subscription = "sub";
    PulsarLoadInfo info2(t2);
    EXPECT_FALSE(info2.need_source_metadata);
    EXPECT_FALSE(info2.need_message_key);
    EXPECT_FALSE(info2.need_message_headers);
}

TEST(PulsarTopicTest, parse_partition_index_anchored_on_configured_topic) {
    // Partitioned topic: the "-partition-N" suffix sits right after the configured logical topic.
    EXPECT_EQ(3, parse_pulsar_partition_index("persistent://public/default/my-topic",
                                              "persistent://public/default/my-topic-partition-3"));

    // Partition 0 is a real partition, not "absent".
    EXPECT_EQ(0, parse_pulsar_partition_index("my-topic", "my-topic-partition-0"));

    // Configured topic in short form still anchors against the canonical per-partition name: the match
    // lands at the leading "/" boundary.
    EXPECT_EQ(7, parse_pulsar_partition_index("my-topic", "persistent://public/default/my-topic-partition-7"));

    // Non-partitioned topic: message name equals the configured topic, no suffix -> -1 (SQL NULL).
    EXPECT_EQ(-1, parse_pulsar_partition_index("persistent://public/default/my-topic",
                                               "persistent://public/default/my-topic"));
}

TEST(PulsarTopicTest, standalone_partition_suffix_topic_is_not_a_partition) {
    // A standalone non-partitioned topic literally named "<x>-partition-<n>" is configured as the
    // logical topic verbatim, so the trailing suffix must NOT be read as a partition index.
    EXPECT_EQ(-1, parse_pulsar_partition_index("my-topic-partition-5", "my-topic-partition-5"));
    EXPECT_EQ(-1, parse_pulsar_partition_index("persistent://public/default/my-topic-partition-5",
                                               "persistent://public/default/my-topic-partition-5"));

    // A real partition of such a (pathologically named) partitioned topic still resolves correctly:
    // its partitions are "<x>-partition-5-partition-N".
    EXPECT_EQ(2, parse_pulsar_partition_index("my-topic-partition-5", "my-topic-partition-5-partition-2"));
}

TEST(PulsarTopicTest, malformed_or_foreign_suffix_is_not_treated_as_partition) {
    // Empty index, non-numeric index, and a trailing-dash suffix all yield -1.
    EXPECT_EQ(-1, parse_pulsar_partition_index("my-topic", "my-topic-partition-"));
    EXPECT_EQ(-1, parse_pulsar_partition_index("my-topic", "my-topic-partition-x"));
    EXPECT_EQ(-1, parse_pulsar_partition_index("my-topic", "my-topic-partition-1a"));

    // A value past INT32_MAX is rejected (overflow guard) rather than wrapping.
    EXPECT_EQ(-1, parse_pulsar_partition_index("my-topic", "my-topic-partition-99999999999"));

    // The prefix before "-partition-N" must be exactly the configured topic, not merely end with it:
    // "other-my-topic" is a different topic and yields -1 rather than a fabricated partition.
    EXPECT_EQ(-1, parse_pulsar_partition_index("my-topic", "other-my-topic-partition-2"));

    // Only the last "-partition-N" is considered; an earlier occurrence belongs to the topic name.
    EXPECT_EQ(2, parse_pulsar_partition_index("a-partition-1-b", "a-partition-1-b-partition-2"));
}

TEST_F(KafkaDataConsumerTest, test_get_partition_offset_broker_down) {
    TKafkaLoadInfo tKafkaLoadInfo;
    tKafkaLoadInfo.brokers = "localhost:19092";
    tKafkaLoadInfo.topic = "test_topic";
    tKafkaLoadInfo.partition_begin_offset = {{0, 100}};
    auto kafka_info = std::make_unique<KafkaLoadInfo>(tKafkaLoadInfo);
    auto* exec_env = ExecEnv::GetInstance();
    StreamLoadContext context(exec_env->load_stream_mgr());
    context.kafka_info = std::move(kafka_info);

    KafkaDataConsumer consumer(&context);
    ASSERT_OK(consumer.init(&context));

    std::vector<int32_t> partition_ids{0};
    std::vector<int64_t> beginning_offsets;
    std::vector<int64_t> latest_offsets;
    int timeout = 10;
    auto st = consumer.get_partition_offset(&partition_ids, &beginning_offsets, &latest_offsets, timeout);
    std::cout << "get partition offset st: " << st << std::endl;
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(st.message().find("Local: All broker connections are down") != std::string::npos);
    ASSERT_OK(consumer.reset());
}

TEST_F(KafkaDataConsumerTest, test_get_partition_meta_broker_down) {
    TKafkaLoadInfo tKafkaLoadInfo;
    tKafkaLoadInfo.brokers = "localhost:19092";
    tKafkaLoadInfo.topic = "test_topic";
    tKafkaLoadInfo.partition_begin_offset = {{0, 100}};
    auto kafka_info = std::make_unique<KafkaLoadInfo>(tKafkaLoadInfo);
    auto* exec_env = ExecEnv::GetInstance();
    StreamLoadContext context(exec_env->load_stream_mgr());
    context.kafka_info = std::move(kafka_info);

    KafkaDataConsumer consumer(&context);
    ASSERT_OK(consumer.init(&context));

    std::vector<int32_t> partition_ids{0};
    int timeout = 10;
    auto st = consumer.get_partition_meta(&partition_ids, timeout);
    std::cout << "get partition meta st: " << st << std::endl;
    ASSERT_FALSE(st.ok());
    ASSERT_TRUE(st.message().find("Local: Broker transport failure") != std::string::npos);
    ASSERT_OK(consumer.reset());
}

} // namespace starrocks
