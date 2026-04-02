#pragma once

#include <string>
#include <queue>
#include <mutex>
#include <thread>
#include <atomic>
#include <memory>
#include <librdkafka/rdkafkacpp.h>

class KafkaConsumer {
public:
    KafkaConsumer();
    ~KafkaConsumer();

    // Non-copyable, non-movable (owns a thread)
    KafkaConsumer(const KafkaConsumer&) = delete;
    KafkaConsumer& operator=(const KafkaConsumer&) = delete;

    bool start_consuming();
    void stop();
    bool is_valid() const { return consumer_ != nullptr; }

private:
    void consumer_thread();

    std::unique_ptr<RdKafka::Conf> conf_;
    std::unique_ptr<RdKafka::KafkaConsumer> consumer_;
    std::queue<std::string> message_queue_;
    std::mutex queue_mutex_;
    std::atomic<bool> kill_thread_;
    std::thread consumer_thread_handle_;
};
