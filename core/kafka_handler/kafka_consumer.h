#pragma once

#include <string>
#include <queue>
#include <mutex>
#include <thread>
#include <atomic>
#include <librdkafka/rdkafkacpp.h>

class KafkaConsumerHandler {
public:
    KafkaConsumerHandler();
    virtual ~KafkaConsumerHandler();

    bool consume_data();
    bool kill_consumer();
    bool is_valid() const { return consumer_ != nullptr; }

protected:
    RdKafka::Conf* conf_;
    RdKafka::KafkaConsumer* consumer_;
    std::queue<std::string> message_queue_;
    std::mutex queue_mutex_;
    std::atomic<bool> kill_thread_;
    std::thread consumer_thread_handle_;

private:
    void consumer_thread();
};
