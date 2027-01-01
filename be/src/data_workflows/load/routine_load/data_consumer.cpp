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

// This file is based on code available under the Apache license here:
//   https://github.com/apache/incubator-doris/blob/master/be/src/runtime/routine_load/data_consumer.cpp

// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include "data_workflows/load/routine_load/data_consumer.h"

#include <algorithm>
#include <functional>
#include <string>
#include <vector>

#include "base/concurrency/stopwatch.hpp"
<<<<<<< HEAD
=======
#include "base/failpoint/fail_point.h"
#include "base/time/time.h"
>>>>>>> 0530bea24bb ([BugFix][RB-2928] Do not query the Kafka offsets of many partitions one by one (#74772))
#include "base/uid_util.h"
#include "base/utility/defer_op.h"
#include "common/config_ingest_fwd.h"
#include "common/config_path_fwd.h"
#include "common/status.h"
#include "common/system/backend_options.h"
#include "exec/exec_env.h"
#include "fmt/format.h"
#include "gutil/strings/split.h"
#include "librdkafka/rdkafka.h"
#include "platform/platform_env.h"
#include "platform/small_file_mgr.h"

namespace starrocks {

// the largest fetch.queue.backoff.ms librdkafka accepts
static constexpr int32_t MAX_KAFKA_FETCH_QUEUE_BACKOFF_MS = 300000;

KafkaDataConsumer::~KafkaDataConsumer() {
    VLOG(3) << "deconstruct consumer";
    // Nothing waits for the results of the commits still on their way any more; closing waits for the commits.
    for (rd_kafka_queue_t* queue : _commit_result_queues) {
        rd_kafka_queue_destroy(queue);
    }
    if (_k_consumer) {
        // consumer may be already closed when get partition meta failed
        if (!_k_consumer->closed()) {
            _k_consumer->close();
        }
        delete _k_consumer;
        _k_consumer = nullptr;
    }
}

// init kafka consumer will only set common configs such as
// brokers, groupid
Status KafkaDataConsumer::init(StreamLoadContext* ctx) {
    std::unique_lock<std::mutex> l(_lock);
    if (_init) {
        // this consumer has already been initialized.
        return Status::OK();
    }

    RdKafka::Conf* conf = RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL);

    // conf has to be deleted finally
    auto conf_deleter = [conf]() { delete conf; };
    DeferOp delete_conf([conf_deleter] { return conf_deleter(); });

    auto it = ctx->kafka_info->properties.find("group.id");
    if (it == ctx->kafka_info->properties.end()) {
        _group_id = BackendOptions::get_localhost() + "_" + UniqueId::gen_uid().to_string();
    } else {
        _group_id = it->second;
    }
    LOG(INFO) << "init kafka consumer with group id: " << _group_id;

    std::string errstr;
    auto set_conf = [&conf, &errstr](const std::string& conf_key, const std::string& conf_val) {
        RdKafka::Conf::ConfResult res = conf->set(conf_key, conf_val, errstr);
        if (res == RdKafka::Conf::CONF_UNKNOWN) {
            // ignore unknown config
            return Status::OK();
        } else if (errstr.find("not supported") != std::string::npos) {
            // some java-only properties may be passed to here, and librdkafak will return 'xxx' not supported
            // ignore it
            return Status::OK();
        } else if (res != RdKafka::Conf::CONF_OK) {
            std::stringstream ss;
            ss << "PAUSE: failed to set '" << conf_key << "', value: '" << conf_val << "', err: " << errstr;
            LOG(WARNING) << ss.str();
            return Status::InternalError(ss.str());
        }
        VLOG(3) << "set " << conf_key << ": " << conf_val;
        return Status::OK();
    };

    RETURN_IF_ERROR(set_conf("bootstrap.servers", ctx->kafka_info->brokers));
    RETURN_IF_ERROR(set_conf("group.id", _group_id));
    // For transaction producer, producer will append one control msg to the group of msgs,
    // but the control msg will not return to consumer,
    // so we can't to judge whether the consumption has been completed by offset comparison.
    // So we set enable.partition.eof=true,
    // if we find current partition is already reach end,
    // we will direct return instead of wait consume until timeout.
    // Another advantage of doing this is that for topics with little data,
    // there is no need to wait until the timeout and occupy a lot of consumer threads.
    RETURN_IF_ERROR(set_conf("enable.partition.eof", "true"));
    RETURN_IF_ERROR(set_conf("enable.auto.offset.store", "false"));
    // TODO: set it larger than 0 after we set rd_kafka_conf_set_stats_cb()
    RETURN_IF_ERROR(set_conf("statistics.interval.ms", "0"));
    RETURN_IF_ERROR(set_conf("auto.offset.reset", "error"));
    if (config::dependency_librdkafka_debug_enable) {
        RETURN_IF_ERROR(set_conf("debug", config::dependency_librdkafka_debug));
    }
    // Once the local queue is over queued.min.messages or queued.max.messages.kbytes, librdkafka holds off the next
    // fetch of a partition for fetch.queue.backoff.ms and does not fetch earlier when the load drains the queue: with
    // its default of 1000 ms, a consumer that reads faster waits for the rest of the second. The job's own
    // fetch.queue.backoff.ms, set below, overrides this one.
    _fetch_queue_backoff_ms = config::routine_load_kafka_fetch_queue_backoff_ms;
    if (_fetch_queue_backoff_ms >= 0) {
        RETURN_IF_ERROR(set_conf("fetch.queue.backoff.ms",
                                 std::to_string(std::min(_fetch_queue_backoff_ms, MAX_KAFKA_FETCH_QUEUE_BACKOFF_MS))));
    }

    for (auto& item : ctx->kafka_info->properties) {
        if (boost::algorithm::starts_with(item.second, "FILE:")) {
            // file property should has format: FILE:file_id:md5
            std::vector<std::string> parts = strings::Split(item.second, ":", strings::SkipWhitespace());
            if (parts.size() != 3) {
                return Status::InternalError("PAUSE: Invalid file property of kafka: " + item.second);
            }
            int64_t file_id = std::stol(parts[1]);
            std::string file_path;
            auto* small_file_mgr = PlatformEnv::GetInstance()->small_file_mgr();
            if (small_file_mgr == nullptr) {
                return Status::InternalError("PAUSE: PlatformEnv is not initialized");
            }
            Status st = small_file_mgr->get_file(file_id, parts[2], &file_path);
            if (!st.ok()) {
                std::stringstream ss;
                ss << "PAUSE: failed to get file for config: " << item.first << ", error: " << st.message();
                return Status::InternalError(ss.str());
            }
            RETURN_IF_ERROR(set_conf(item.first, file_path));
        } else {
            RETURN_IF_ERROR(set_conf(item.first, item.second));
        }
        _custom_properties.emplace(item.first, item.second);
    }

    if (conf->set("event_cb", &_k_event_cb, errstr) != RdKafka::Conf::CONF_OK) {
        std::stringstream ss;
        ss << "PAUSE: failed to set 'event_cb'";
        LOG(WARNING) << ss.str();
        return Status::InternalError(ss.str());
    }

    // create consumer
    _k_consumer = RdKafka::KafkaConsumer::create(conf, errstr);
    if (!_k_consumer) {
        LOG(WARNING) << "PAUSE: failed to create kafka consumer: " << errstr;
        return Status::InternalError("PAUSE: failed to create kafka consumer: " + errstr);
    }

    VLOG(3) << "finished to init kafka consumer. " << ctx->brief();

    _init = true;
    return Status::OK();
}

Status KafkaDataConsumer::assign_topic_partitions(const std::map<int32_t, int64_t>& begin_partition_offset,
                                                  const std::string& topic, StreamLoadContext* ctx) {
    DCHECK(_k_consumer && !_k_consumer->closed());
    // create TopicPartitions
    std::stringstream ss;
    std::vector<RdKafka::TopicPartition*> topic_partitions;
    for (auto& entry : begin_partition_offset) {
        RdKafka::TopicPartition* tp1 = RdKafka::TopicPartition::create(topic, entry.first, entry.second);
        topic_partitions.push_back(tp1);
        ss << "[" << entry.first << ": " << entry.second << "] ";
    }
    _assigned_partition_count = topic_partitions.size();
    _eof_partitions.clear();

    LOG(INFO) << "consumer: " << _id << ", grp: " << _grp_id << " assign topic partitions: " << topic << ", "
              << ss.str();

    // delete TopicPartition finally
    auto tp_deleter = [&topic_partitions]() {
        std::for_each(topic_partitions.begin(), topic_partitions.end(),
                      [](RdKafka::TopicPartition* tp1) { delete tp1; });
    };
    DeferOp delete_tp([tp_deleter] { return tp_deleter(); });

    // assign partition
    RdKafka::ErrorCode err = _k_consumer->assign(topic_partitions);
    if (err) {
        LOG(WARNING) << "failed to assign topic partitions: " << ctx->brief(true) << ", err: " << RdKafka::err2str(err);
        return Status::InternalError(fmt::format("failed to assign partitions of topic: {}, err: {}, {}", topic,
                                                 RdKafka::err2str(err), _k_event_cb.get_error_msg()));
    }

    return Status::OK();
}

// How long a consumer that does not stop at the end of its partitions waits for a message at a time, so that it sees
// the cancellation soon after the consumption it feeds has ended.
static constexpr int64_t CONSUME_POLL_MS_WITHOUT_STOP_AT_EOF = 100;

<<<<<<< HEAD
=======
// Kafka errors on the routine load consumer. Network rules can make the broker unreachable or slow, but not make
// it answer with an error code. Each point replaces what librdkafka returned with that error, and the code below
// handles it as it handles the real one:
// * routine_load_kafka_offset_out_of_range: consume() reports "Broker: Offset out of range" (the committed offset
//   was deleted by retention). The task fails and the FE pauses the job; it needs a RESUME.
// * routine_load_kafka_consume_error: consume() reports "Local: Broker transport failure". The task fails and the
//   FE reschedules it.
// * routine_load_kafka_get_meta_failed / routine_load_kafka_get_offset_failed: the topic metadata or the partition
//   offset query fails, as when the broker cannot be reached in time. The FE retries on other BEs, then
//   reschedules (or pauses a job that cannot list its partitions). For more than MAX_PARTITIONS_ONE_BY_ONE
//   partitions the BE queries again itself, so the FE only sees the error if the offset query fails twice in a row.
DEFINE_FAIL_POINT(routine_load_kafka_offset_out_of_range);
DEFINE_FAIL_POINT(routine_load_kafka_consume_error);
DEFINE_FAIL_POINT(routine_load_kafka_get_meta_failed);
DEFINE_FAIL_POINT(routine_load_kafka_get_offset_failed);

>>>>>>> 0530bea24bb ([BugFix][RB-2928] Do not query the Kafka offsets of many partitions one by one (#74772))
Status KafkaDataConsumer::group_consume(TimedBlockingQueue<RdKafka::Message*>* queue, int64_t max_running_time_ms,
                                        bool stop_at_eof) {
    DCHECK(!_k_consumer->closed());
    _last_visit_time = time(nullptr);
    int64_t left_time = max_running_time_ms;
    LOG(INFO) << "start kafka consumer: " << _id << ", grp: " << _grp_id << ", max running time(ms): " << left_time;

    int64_t received_rows = 0;
    int64_t put_rows = 0;
    Status st = Status::OK();
    const char* finish_reason = "time limit";
    MonotonicStopWatch consumer_watch;
    MonotonicStopWatch watch;
    watch.start();
    while (true) {
        {
            std::unique_lock<std::mutex> l(_lock);
            if (_cancelled) {
                finish_reason = "cancelled";
                break;
            }
        }

        if (left_time <= 0) {
            break;
        }

        bool done = false;
        // consume 1 message at a time
        consumer_watch.start();
        int64_t consume_timeout =
                std::min<int64_t>(left_time, stop_at_eof ? config::routine_load_kafka_timeout_second * 1000
                                                         : CONSUME_POLL_MS_WITHOUT_STOP_AT_EOF);
        std::unique_ptr<RdKafka::Message> msg(_k_consumer->consume(consume_timeout /* timeout, ms */));
        consumer_watch.stop();
        switch (msg->err()) {
        case RdKafka::ERR_NO_ERROR:
            _eof_partitions.erase(msg->partition());
            if (!queue->blocking_put(msg.get())) {
                // queue is shutdown
                finish_reason = "queue closed";
                done = true;
            } else {
                ++put_rows;
                msg.release(); // release the ownership, msg will be deleted after being processed
            }
            ++received_rows;
            break;
        case RdKafka::ERR__TIMED_OUT: {
            // leave the status as OK, because this may happened
            // if there is no data in kafka.
            // Without stopping at the end, the short polls of idle partitions time out all the time.
            if (stop_at_eof) {
                std::stringstream ss;
                ss << msg->errstr() << ", timeout " << consume_timeout;
                LOG(INFO) << "kafka consume timeout: " << _id << " msg " << ss.str();
            }
            break;
        }
        case RdKafka::ERR_OFFSET_OUT_OF_RANGE: {
            finish_reason = "error";
            done = true;
            std::stringstream ss;
            ss << msg->errstr() << ", this is no data in partition: " << msg->partition()
               << " at offset: " << msg->offset();
            LOG(WARNING) << "kafka consume failed: " << _id << ", msg: " << ss.str();
            auto alter_doc_url =
                    "https://docs.starrocks.io/docs/sql-reference/sql-statements/data-manipulation/ALTER_ROUTINE_LOAD";
            st = Status::InternalError(fmt::format(
                    "{}. you can modify kafka_offsets by alter routine load, then resume the job. refer to {}",
                    ss.str(), alter_doc_url));
            break;
        }
        case RdKafka::ERR__PARTITION_EOF: {
            // The receiving thread can delete the message as soon as it is
            // queued, so read its partition before handing over ownership.
            _eof_partitions.insert(msg->partition());
            const bool all_partitions_eof = _eof_partitions.size() == _assigned_partition_count;
            // For transaction producer, producer will append one control msg to the group of msgs,
            // but the control msg will not return to consumer,
            // so we use the offset of eof to compute the last offset.
            //
            // The last offset of partition = `offset of eof` - 1
            // The goal of put the EOF msg to queue is that:
            // we will calculate the last offset of the partition using offset of EOF msg
            if (!queue->blocking_put(msg.get())) {
                finish_reason = "queue closed";
                done = true;
            } else if (all_partitions_eof && stop_at_eof) {
                msg.release();
                finish_reason = "all partitions EOF";
                done = true;
            } else {
                msg.release();
            }
            break;
        }
        case RdKafka::ERR_TOPIC_AUTHORIZATION_FAILED: {
            finish_reason = "error";
            LOG(WARNING) << "kafka consume failed: " << _id << ", msg: " << msg->errstr();
            done = true;
            st = Status::InternalError(fmt::format(
                    "kafka consume failed, err: {}. You should add READ permission for this topic: {} in topic ACLs",
                    msg->errstr(), _topic));
            break;
        }
        case RdKafka::ERR_GROUP_AUTHORIZATION_FAILED: {
            finish_reason = "error";
            LOG(WARNING) << "kafka consume failed: " << _id << ", msg: " << msg->errstr();
            done = true;
            st = Status::InternalError(fmt::format(
                    "kafka consume failed, err: {}. You should add or modify the consumer group '{}' with READ "
                    "permission for this topic: {} in consumer group ACLs and set the routine load job with "
                    "`property.group.id` property",
                    msg->errstr(), _group_id, _topic));
            break;
        }
        default:
            finish_reason = "error";
            LOG(WARNING) << "kafka consume failed: " << _id << ", msg: " << msg->errstr();
            done = true;
            st = Status::InternalError(fmt::format("kafka consume failed, err: {}", msg->errstr()));
            break;
        }

        left_time = max_running_time_ms - watch.elapsed_time() / 1000 / 1000;
        if (done) {
            break;
        }
    }

    LOG(INFO) << "kafka consume done: " << _id << ", grp: " << _grp_id << ". cancelled: " << _cancelled
              << ", left time(ms): " << left_time << ", total cost(ms): " << watch.elapsed_time() / 1000 / 1000
              << ", consume cost(ms): " << consumer_watch.elapsed_time() / 1000 / 1000
              << ", received rows: " << received_rows << ", put rows: " << put_rows
              << ", finish reason: " << finish_reason << ", EOF partitions: " << _eof_partitions.size() << "/"
              << _assigned_partition_count;

    return st;
}

// The offsets of up to this many partitions are queried one after another, which takes a round trip for each. To query
// them at once waits up to three times for a broker that is much slower than the others, so it is only for more.
static constexpr size_t MAX_PARTITIONS_ONE_BY_ONE = 10;

Status KafkaDataConsumer::get_partition_offset(std::vector<int32_t>* partition_ids,
                                               std::vector<int64_t>* beginning_offsets,
                                               std::vector<int64_t>* latest_offsets, int timeout) {
    DCHECK(!_k_consumer->closed());
    _last_visit_time = time(nullptr);
    if (partition_ids->size() > MAX_PARTITIONS_ONE_BY_ONE) {
        return _get_partition_offset_at_once(*partition_ids, beginning_offsets, latest_offsets, timeout);
    }
    beginning_offsets->reserve(partition_ids->size());
    latest_offsets->reserve(partition_ids->size());
    MonotonicStopWatch watch;
    watch.start();
    bool metadata_refreshed = false;
    for (auto p_id : *partition_ids) {
        int64_t beginning_offset;
        int64_t latest_offset;
        // elapsed_time() is unsigned. Keep the difference signed, so running past the timeout makes it negative.
        int64_t left_ms = timeout - static_cast<int64_t>(watch.elapsed_time() / 1000 / 1000);
        if (left_ms <= 0) {
            return Status::TimedOut("get kafka partition offset timeout");
        }
        RdKafka::ErrorCode err =
                _k_consumer->query_watermark_offsets(_topic, p_id, &beginning_offset, &latest_offset, left_ms);
        if (err == RdKafka::ERR__UNKNOWN_PARTITION && !metadata_refreshed) {
            // A pooled consumer knows the partitions of the topic as of its last metadata refresh, which librdkafka
            // repeats only every topic.metadata.refresh.interval.ms, so a partition added since is unknown to it until
            // then. Refresh the metadata of the topic once and query again.
            metadata_refreshed = true;
            std::vector<int32_t> refreshed_partition_ids;
            RETURN_IF_ERROR(get_partition_meta(&refreshed_partition_ids, left_ms));
            left_ms = timeout - static_cast<int64_t>(watch.elapsed_time() / 1000 / 1000);
            if (left_ms <= 0) {
                return Status::TimedOut("get kafka partition offset timeout");
            }
            err = _k_consumer->query_watermark_offsets(_topic, p_id, &beginning_offset, &latest_offset, left_ms);
        }
        if (err != RdKafka::ERR_NO_ERROR) {
            LOG(WARNING) << "failed to get offset of partition: " << p_id << " in topic: " << _topic
                         << ", err: " << RdKafka::err2str(err);
            return Status::InternalError(fmt::format("failed to get offset of partition: {} in topic: {}, err: {}, {}",
                                                     p_id, _topic, RdKafka::err2str(err), _k_event_cb.get_error_msg()));
        }
        beginning_offsets->push_back(beginning_offset);
        latest_offsets->push_back(latest_offset);
    }

    return Status::OK();
}

Status KafkaDataConsumer::_get_partition_offset_at_once(const std::vector<int32_t>& partition_ids,
                                                        std::vector<int64_t>* beginning_offsets,
                                                        std::vector<int64_t>* latest_offsets, int timeout) {
    const int64_t deadline_ms = MonotonicMillis() + timeout;
    Status status = Status::TimedOut("get kafka partition offset timeout");
    // The second try is for what a refresh of the metadata cures: a broker that has just started and does not know the
    // topic yet, or a leader elected between the refresh and the query.
    for (bool last_try : {false, true}) {
        // Look at the clock once: librdkafka would wait forever if it got -1.
        const int64_t left_ms = deadline_ms - MonotonicMillis();
        if (left_ms <= 0) {
            break;
        }
        // The queries carry the leader epochs of the consumer's metadata. If these are outdated, the brokers refuse the
        // queries, and librdkafka repeats them as they are, after retry.backoff.ms. So always refresh the metadata first.
        // librdkafka asks any one of the brokers for it. In case that one does not answer, keep half of the time to query
        // with the metadata that the consumer has.
        std::vector<int32_t> refreshed_partition_ids;
        status = get_partition_meta(&refreshed_partition_ids, last_try ? left_ms : left_ms / 2,
                                    !last_try /* keep_open */);
        // The beginning first: it only moves forward, so it cannot be past the latest offset, which is queried after it.
        if (status.ok() || !last_try) {
            status = _query_offsets_at(RD_KAFKA_OFFSET_BEGINNING, partition_ids, deadline_ms, beginning_offsets);
        }
        if (status.ok()) {
            status = _query_offsets_at(RD_KAFKA_OFFSET_END, partition_ids, deadline_ms, latest_offsets);
        }
        if (status.ok()) {
            break;
        }
        LOG(WARNING) << status;
    }
    return status;
}

// rd_kafka_offsets_for_times() sends every leader broker one request for all of its partitions, to all brokers at the
// same time. It hands the timestamps to look for to the brokers as they are, so it also takes the two that the Kafka
// protocol reserves for the beginning and the end of a partition, which the watermark query sends too. rdkafka.h does
// not mention this use of it, so data_consumer_test checks it.
//
// rd_kafka_ListOffsets() could query both positions at the same time, but it is not safe (librdkafka 2.11.0 to 2.16.0):
// it looks up the leaders in the calling thread, and the main thread of librdkafka may free the lookup while the calling
// thread still uses it, which crashes the process.
Status KafkaDataConsumer::_query_offsets_at(int64_t position, const std::vector<int32_t>& partition_ids,
                                            int64_t deadline_ms, std::vector<int64_t>* offsets) {
    rd_kafka_topic_partition_list_t* partitions =
            rd_kafka_topic_partition_list_new(static_cast<int>(partition_ids.size()));
    DeferOp destroy_partitions([partitions] { rd_kafka_topic_partition_list_destroy(partitions); });
    for (int32_t partition_id : partition_ids) {
        rd_kafka_topic_partition_list_add(partitions, _topic.c_str(), partition_id)->offset = position;
    }
    rd_kafka_resp_err_t err = RD_KAFKA_RESP_ERR__TIMED_OUT;
    if (const int64_t left_ms = deadline_ms - MonotonicMillis(); left_ms > 0) {
        err = rd_kafka_offsets_for_times(_k_consumer->c_ptr(), partitions, static_cast<int>(left_ms));
    }
    FAIL_POINT_TRIGGER_EXECUTE(routine_load_kafka_get_offset_failed, { err = RD_KAFKA_RESP_ERR__TRANSPORT; });

    // If the query fails as a whole, librdkafka does not tell because of which partition.
    std::string failed = fmt::format("{} partitions", partition_ids.size());
    offsets->clear();
    offsets->reserve(partition_ids.size());
    for (int i = 0; i < partitions->cnt; ++i) {
        const rd_kafka_topic_partition_t& partition = partitions->elems[i];
        rd_kafka_resp_err_t partition_err = partition.err; // for example because it is unknown or has no leader
        if (err != RD_KAFKA_RESP_ERR_NO_ERROR && partition_err == RD_KAFKA_RESP_ERR__IN_PROGRESS) {
            continue; // librdkafka was still looking for its leader, err tells why it gave up
        }
        if (err == RD_KAFKA_RESP_ERR_NO_ERROR && partition_err == RD_KAFKA_RESP_ERR_NO_ERROR && partition.offset < 0) {
            partition_err = RD_KAFKA_RESP_ERR__BAD_MSG; // the broker did not return an offset for it
        }
        if (partition_err != RD_KAFKA_RESP_ERR_NO_ERROR) {
            err = partition_err;
            failed = fmt::format("partition: {}", partition.partition);
            break;
        }
        offsets->push_back(partition.offset);
    }
    if (err != RD_KAFKA_RESP_ERR_NO_ERROR) {
        const std::string msg = fmt::format("failed to get offset of {} in topic: {}, err: {}, {}", failed, _topic,
                                            rd_kafka_err2str(err), _k_event_cb.get_error_msg());
        return err == RD_KAFKA_RESP_ERR__TIMED_OUT ? Status::TimedOut(msg) : Status::InternalError(msg);
    }
    return Status::OK();
}

Status KafkaDataConsumer::get_partition_meta(std::vector<int32_t>* partition_ids, int timeout, bool keep_open) {
    DCHECK(!_k_consumer->closed());
    _last_visit_time = time(nullptr);
    // Create the topic with the consumer's default topic configuration, not a new one. librdkafka keeps one topic
    // object per name, configured by whoever creates it first, and consuming the topic later uses that object too. A
    // new configuration carries the default auto.offset.reset (largest) instead of the consumer's "error", so a pooled
    // consumer that queried the metadata before consuming would jump to the end of a partition whose offset is out of
    // range, skipping what is there, instead of failing.
    std::string errstr;
    RdKafka::Topic* topic = RdKafka::Topic::create(_k_consumer, _topic, nullptr, errstr);
    if (topic == nullptr) {
        std::stringstream ss;
        ss << "failed to create topic: " << errstr;
        LOG(WARNING) << ss.str();
        return Status::InternalError(ss.str());
    }
    auto topic_deleter = [topic]() { delete topic; };
    DeferOp delete_topic([topic_deleter] { return topic_deleter(); });

    // get topic metadata
    RdKafka::Metadata* metadata = nullptr;
    RdKafka::ErrorCode err = _k_consumer->metadata(false /* all_topics */, topic, &metadata, timeout);
    if (err != RdKafka::ERR_NO_ERROR) {
        if (!keep_open && _k_event_cb.get_error_msg().empty()) {
            // some authentication errors event can only be triggered when the consumer is closed.
            _k_consumer->close();
        }
        std::stringstream ss;
        ss << "failed to get kafka topic: " << _topic << " meta, err: " << RdKafka::err2str(err) << ", "
           << _k_event_cb.get_error_msg();
        LOG(WARNING) << ss.str();
        return Status::InternalError(ss.str());
    }
    auto meta_deleter = [metadata]() { delete metadata; };
    DeferOp delete_meta([meta_deleter] { return meta_deleter(); });

    // get partition ids
    RdKafka::Metadata::TopicMetadataIterator it;
    for (it = metadata->topics()->begin(); it != metadata->topics()->end(); ++it) {
        if ((*it)->topic() != _topic) {
            continue;
        }

        err = (*it)->err();
        if (err == RdKafka::ERR_UNKNOWN_TOPIC_OR_PART) {
            LOG(WARNING) << "unknown topic: " << _topic;
            return Status::InternalError(fmt::format("unknown topic: {}", _topic));
        } else if (err == RdKafka::ERR_TOPIC_AUTHORIZATION_FAILED) {
            std::stringstream ss;
            ss << "failed to get kafka topic meta, err: " << RdKafka::err2str(err)
               << ". You should add READ permission for this topic: " << _topic << " in topic ACLs";
            LOG(WARNING) << ss.str();
            return Status::InternalError(ss.str());
        } else if (err != RdKafka::ERR_NO_ERROR) {
            std::stringstream ss;
            ss << "err: " << err2str(err);
            if (err == RdKafka::ERR_LEADER_NOT_AVAILABLE) {
                ss << ", try again";
            }
            LOG(WARNING) << ss.str();
            return Status::InternalError(ss.str());
        }

        RdKafka::TopicMetadata::PartitionMetadataIterator ip;
        for (ip = (*it)->partitions()->begin(); ip != (*it)->partitions()->end(); ++ip) {
            partition_ids->push_back((*ip)->id());
        }
    }

    if (partition_ids->empty()) {
        return Status::InternalError(fmt::format("there is no partition in topic: {}", _topic));
    }

    return Status::OK();
}

Status KafkaDataConsumer::cancel(StreamLoadContext* ctx) {
    std::unique_lock<std::mutex> l(_lock);
    if (!_init) {
        return Status::InternalError("consumer is not initialized");
    }

    _cancelled = true;
    LOG(INFO) << "kafka consumer cancelled. " << _id;
    return Status::OK();
}

Status KafkaDataConsumer::reset() {
    std::unique_lock<std::mutex> l(_lock);
    _cancelled = false;
    DCHECK(!_k_consumer->closed());
    _k_consumer->unassign();
    // unassign() stops the fetchers but leaves the messages they have already fetched in the consumer queue, where
    // librdkafka drops them as outdated only when the queue is polled. Nobody polls a pooled consumer, so poll once
    // here: otherwise an idle consumer keeps up to queued.max.messages.kbytes (64 MB by default) of them.
    std::unique_ptr<RdKafka::Message> outdated(_k_consumer->consume(0 /* timeout, ms */));
    _assigned_partition_count = 0;
    _eof_partitions.clear();
    _k_event_cb.reset_error_msg();
    return Status::OK();
}

// The offsets is the last consumed message for every partition. We need to +1 when we commit offset.
Status KafkaDataConsumer::commit(const std::string& topic, const std::map<int32_t, int64_t>& offsets, int timeout_ms) {
    DCHECK(!_k_consumer->closed());
    if (timeout_ms > 0) {
        // commitSync() takes no timeout: the commit posts its result to a queue of its own instead, which is waited
        // for at most timeout_ms. A commit still on its way then completes or fails by itself, and its queue is kept
        // to tell when.
        const int partition_count = static_cast<int>(offsets.size());
        rd_kafka_topic_partition_list_t* partitions = rd_kafka_topic_partition_list_new(partition_count);
        DeferOp destroy_partitions([partitions] { rd_kafka_topic_partition_list_destroy(partitions); });
        for (const auto& [partition, offset] : offsets) {
            rd_kafka_topic_partition_list_add(partitions, topic.c_str(), partition)->offset = offset + 1;
        }
        rd_kafka_t* rk = _k_consumer->c_ptr();
        rd_kafka_queue_t* queue = rd_kafka_queue_new(rk);
        DeferOp destroy_queue([&queue] {
            if (queue != nullptr) {
                rd_kafka_queue_destroy(queue);
            }
        });
        rd_kafka_resp_err_t err = rd_kafka_commit_queue(rk, partitions, queue, nullptr, nullptr);
        if (err == RD_KAFKA_RESP_ERR_NO_ERROR) {
            rd_kafka_event_t* event = rd_kafka_queue_poll(queue, timeout_ms);
            if (event == nullptr) {
                std::unique_lock<std::mutex> l(_lock);
                _commit_result_queues.push_back(queue);
                queue = nullptr;
                return Status::TimedOut(fmt::format("kafka offset commit did not finish in {}ms", timeout_ms));
            }
            err = rd_kafka_event_error(event);
            rd_kafka_event_destroy(event);
        }
        if (err != RD_KAFKA_RESP_ERR_NO_ERROR) {
            std::stringstream ss;
            ss << "failed to commit kafka offset, topic: " << topic << ", group id: " << _group_id
               << ", err: " << rd_kafka_err2str(err);
            return Status::InternalError(ss.str());
        }
        return Status::OK();
    }
    std::vector<RdKafka::TopicPartition*> topic_partitions;
    // delete TopicPartition finally
    auto tp_deleter = [&topic_partitions]() {
        std::for_each(topic_partitions.begin(), topic_partitions.end(),
                      [](RdKafka::TopicPartition* tp1) { delete tp1; });
    };
    DeferOp delete_tp([tp_deleter] { return tp_deleter(); });

    for (auto& offset : offsets) {
        RdKafka::TopicPartition* tp1 = RdKafka::TopicPartition::create(topic, offset.first, offset.second + 1);
        topic_partitions.push_back(tp1);
    }

    RdKafka::ErrorCode err = _k_consumer->commitSync(topic_partitions);
    if (err != RdKafka::ERR_NO_ERROR) {
        std::stringstream ss;
        ss << "failed to commit kafka offset, topic: " << topic << ", group id: " << _group_id
           << ", err: " << RdKafka::err2str(err);
        return Status::InternalError(ss.str());
    }
    return Status::OK();
}

bool KafkaDataConsumer::has_commit_in_flight() {
    std::unique_lock<std::mutex> l(_lock);
    // A commit has completed once its result has come. librdkafka counts the commit out before it posts the result, so
    // the consumer fetches for a new assignment again by then.
    for (auto it = _commit_result_queues.begin(); it != _commit_result_queues.end();) {
        rd_kafka_event_t* event = rd_kafka_queue_poll(*it, 0);
        if (event == nullptr) {
            ++it;
            continue;
        }
        rd_kafka_event_destroy(event);
        rd_kafka_queue_destroy(*it);
        it = _commit_result_queues.erase(it);
    }
    return !_commit_result_queues.empty();
}

// if the kafka brokers and topic are same,
// we considered this consumer as matched, thus can be reused.
bool KafkaDataConsumer::match(StreamLoadContext* ctx) {
    if (ctx->load_src_type != TLoadSourceType::KAFKA) {
        return false;
    }
    if (_brokers != ctx->kafka_info->brokers || _topic != ctx->kafka_info->topic) {
        return false;
    }
    // once routine_load_kafka_fetch_queue_backoff_ms changes, the tasks get consumers created with the new value
    if (_fetch_queue_backoff_ms != config::routine_load_kafka_fetch_queue_backoff_ms) {
        return false;
    }
    // check properties
    if (_custom_properties.size() != ctx->kafka_info->properties.size()) {
        return false;
    }
    for (auto& item : ctx->kafka_info->properties) {
        auto it = _custom_properties.find(item.first);
        if (it == _custom_properties.end() || it->second != item.second) {
            return false;
        }
    }
    return true;
}

// init pulsar consumer will only set common configs
#ifndef __APPLE__
Status PulsarDataConsumer::init(StreamLoadContext* ctx) {
    std::unique_lock<std::mutex> l(_lock);
    if (_init) {
        // this consumer has already been initialized.
        return Status::OK();
    }

    pulsar::ClientConfiguration config;
    for (auto& item : ctx->pulsar_info->properties) {
        if (item.first == "auth.token") {
            config.setAuth(pulsar::AuthToken::createWithToken(item.second));
        } else {
            LOG(WARNING) << "Config " << item.first << " not supported for now.";
        }

        _custom_properties.emplace(item.first, item.second);
    }

    std::string log_file_path = config::sys_log_dir + "/pulsar-cpp-client.log";
    if (config::pulsar_client_log_level >= 0 && config::pulsar_client_log_level <= 3) {
        config.setLogger(new pulsar::FileLoggerFactory(
                static_cast<pulsar::Logger::Level>(config::pulsar_client_log_level), log_file_path));
    } else {
        config.setLogger(new pulsar::FileLoggerFactory(pulsar::Logger::Level::LEVEL_WARN, log_file_path));
    }

    _p_client = new pulsar::Client(_service_url, config);

    VLOG(3) << "finished to init pulsar consumer. " << ctx->brief();

    _init = true;
    return Status::OK();
}

Status PulsarDataConsumer::assign_partition(const std::string& partition, StreamLoadContext* ctx,
                                            int64_t initial_position) {
    DCHECK(_p_client);

    std::stringstream ss;
    ss << "consumer: " << _id << ", grp: " << _grp_id << " assign partition: " << _topic
       << ", subscription: " << _subscription << ", initial_position: " << initial_position;
    LOG(INFO) << ss.str();

    // do subscribe
    pulsar::Result result;
    result = _p_client->subscribe(partition, _subscription, _p_consumer);
    if (result != pulsar::ResultOk) {
        LOG(WARNING) << "PAUSE: failed to create pulsar consumer: " << ctx->brief(true) << ", err: " << result;
        return Status::InternalError("PAUSE: failed to create pulsar consumer: " +
                                     std::string(pulsar::strResult(result)));
    }

    if (initial_position == InitialPosition::LATEST || initial_position == InitialPosition::EARLIEST) {
        pulsar::MessageId p_initial_position = initial_position == InitialPosition::LATEST
                                                       ? pulsar::MessageId::latest()
                                                       : pulsar::MessageId::earliest();
        result = _p_consumer.seek(p_initial_position);
        if (result != pulsar::ResultOk) {
            LOG(WARNING) << "PAUSE: failed to reset the subscription: " << ctx->brief(true) << ", err: " << result;
            return Status::InternalError("PAUSE: failed to reset the subscription: " +
                                         std::string(pulsar::strResult(result)));
        }
    }

    return Status::OK();
}

Status PulsarDataConsumer::group_consume(TimedBlockingQueue<pulsar::Message*>* queue, int64_t max_running_time_ms) {
    _last_visit_time = time(nullptr);
    int64_t left_time = max_running_time_ms;
    LOG(INFO) << "start pulsar consumer: " << _id << ", grp: " << _grp_id << ", max running time(ms): " << left_time;

    int64_t received_rows = 0;
    int64_t put_rows = 0;
    Status st = Status::OK();
    MonotonicStopWatch consumer_watch;
    MonotonicStopWatch watch;
    watch.start();
    while (true) {
        {
            std::unique_lock<std::mutex> l(_lock);
            if (_cancelled) {
                break;
            }
        }

        if (left_time <= 0) {
            break;
        }

        bool done = false;
        auto msg = std::make_unique<pulsar::Message>();
        // consume 1 message at a time
        consumer_watch.start();
        pulsar::Result res = _p_consumer.receive(*(msg.get()), 1000 /* timeout, ms */);
        consumer_watch.stop();
        switch (res) {
        case pulsar::ResultOk:
            if (!queue->blocking_put(msg.get())) {
                // queue is shutdown
                done = true;
            } else {
                ++put_rows;
                msg.release(); // release the ownership, msg will be deleted after being processed
            }
            ++received_rows;
            break;
        case pulsar::ResultTimeout:
            // leave the status as OK, because this may happened
            // if there is no data in pulsar.
            LOG(INFO) << "pulsar consumer"
                      << "[" << _id << "]"
                      << " consume timeout.";
            break;
        default:
            LOG(WARNING) << "pulsar consumer"
                         << "[" << _id << "]"
                         << " consume failed: "
                         << ", errmsg: " << res;
            done = true;
            st = Status::InternalError(pulsar::strResult(res));
            break;
        }

        left_time = max_running_time_ms - watch.elapsed_time() / 1000 / 1000;
        if (done) {
            break;
        }
    }

    LOG(INFO) << "pulsar consume done: " << _id << ", grp: " << _grp_id << ". cancelled: " << _cancelled
              << ", left time(ms): " << left_time << ", total cost(ms): " << watch.elapsed_time() / 1000 / 1000
              << ", consume cost(ms): " << consumer_watch.elapsed_time() / 1000 / 1000
              << ", received rows: " << received_rows << ", put rows: " << put_rows;

    return st;
}

const std::string& PulsarDataConsumer::get_partition() {
    _last_visit_time = time(nullptr);
    return _p_consumer.getTopic();
}

Status PulsarDataConsumer::get_partition_backlog(int64_t* backlog) {
    _last_visit_time = time(nullptr);
    pulsar::BrokerConsumerStats broker_consumer_stats;
    pulsar::Result result = _p_consumer.getBrokerConsumerStats(broker_consumer_stats);
    if (result != pulsar::ResultOk) {
        LOG(WARNING) << "Failed to get broker consumer stats: "
                     << ", err: " << result;
        return Status::InternalError("Failed to get broker consumer stats: " + std::string(pulsar::strResult(result)));
    }
    *backlog = broker_consumer_stats.getMsgBacklog();

    return Status::OK();
}

Status PulsarDataConsumer::get_topic_partition(std::vector<std::string>* partitions) {
    _last_visit_time = time(nullptr);
    pulsar::Result result = _p_client->getPartitionsForTopic(_topic, *partitions);
    if (result != pulsar::ResultOk) {
        LOG(WARNING) << "Failed to get partitions for topic: " << _topic << ", err: " << result;
        return Status::InternalError("Failed to get partitions for topic: " + std::string(pulsar::strResult(result)));
    }

    return Status::OK();
}

Status PulsarDataConsumer::cancel(StreamLoadContext* ctx) {
    std::unique_lock<std::mutex> l(_lock);
    if (!_init) {
        return Status::InternalError("consumer is not initialized");
    }

    _cancelled = true;
    LOG(INFO) << "pulsar consumer cancelled. " << _id;
    return Status::OK();
}

Status PulsarDataConsumer::reset() {
    std::unique_lock<std::mutex> l(_lock);
    _cancelled = false;
    _p_consumer.close();
    return Status::OK();
}

Status PulsarDataConsumer::acknowledge_cumulative(pulsar::MessageId& message_id) {
    pulsar::Result res = _p_consumer.acknowledgeCumulative(message_id);
    if (res != pulsar::ResultOk) {
        std::stringstream ss;
        ss << "failed to acknowledge pulsar message : " << res;
        return Status::InternalError(ss.str());
    }
    return Status::OK();
}

bool PulsarDataConsumer::match(StreamLoadContext* ctx) {
    if (ctx->load_src_type != TLoadSourceType::PULSAR) {
        return false;
    }
    if (_service_url != ctx->pulsar_info->service_url || _topic != ctx->pulsar_info->topic ||
        _subscription != ctx->pulsar_info->subscription) {
        return false;
    }
    // check properties
    if (_custom_properties.size() != ctx->pulsar_info->properties.size()) {
        return false;
    }
    for (auto& item : ctx->pulsar_info->properties) {
        auto it = _custom_properties.find(item.first);
        if (it == _custom_properties.end() || it->second != item.second) {
            return false;
        }
    }

    return true;
}
#endif

} // end namespace starrocks
