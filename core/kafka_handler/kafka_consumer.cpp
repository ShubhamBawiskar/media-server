#include "kafka_consumer.h"
#include "kafka_base.h"
#include "config.h"
#include "core/logger/logger.h"

#include <nlohmann/json.hpp>

KafkaConsumer::KafkaConsumer()
    : kill_thread_(false)
{
    std::string errstr;
    auto* raw_conf = RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL);
    conf_.reset(raw_conf);

    if (!kafka::apply_config(conf_.get(), config, errstr)) {
        console_logger->error("Failed to apply Kafka consumer config");
        conf_.reset();
        return;
    }

    // Consumer-specific settings
    auto set = [&](const char* key, const std::string& val) -> bool {
        if (conf_->set(key, val, errstr) != RdKafka::Conf::CONF_OK) {
            console_logger->error("Failed to set {}: {}", key, errstr);
            return false;
        }
        return true;
    };

    if (!set("auto.offset.reset", config.KAFKA_AUTO_OFFSET_RESET)
        || !set("group.id", config.KAFKA_CONSUMER_GROUP)
        || !set("session.timeout.ms", "10000")
        || !set("enable.auto.commit", "false")) {
        conf_.reset();
        return;
    }

    auto* raw_consumer = RdKafka::KafkaConsumer::create(conf_.get(), errstr);
    if (!raw_consumer) {
        console_logger->error("Failed to create Kafka consumer: {}", errstr);
        return;
    }
    consumer_.reset(raw_consumer);
}

KafkaConsumer::~KafkaConsumer() {
    stop();
}

void KafkaConsumer::stop() {
    kill_thread_ = true;
    if (consumer_thread_handle_.joinable()) {
        consumer_thread_handle_.join();
    }
    // consumer_ unique_ptr handles cleanup automatically
}

bool KafkaConsumer::start_consuming() {
    if (!consumer_) {
        console_logger->error("Consumer not initialized");
        return false;
    }

    consumer_thread_handle_ = std::thread(&KafkaConsumer::consumer_thread, this);
    return true;
}

void KafkaConsumer::consumer_thread() {
    if (!consumer_) return;

    std::vector<std::string> topics = { config.SERVICE_NAME };
    RdKafka::ErrorCode err = consumer_->subscribe(topics);
    if (err != RdKafka::ERR_NO_ERROR) {
        console_logger->error("Failed to subscribe to topic: {}", RdKafka::err2str(err));
        return;
    }

    while (!kill_thread_) {
        std::unique_ptr<RdKafka::Message> msg(consumer_->consume(10));  // 10ms timeout

        if (!msg) continue;

        switch (msg->err()) {
            case RdKafka::ERR_NO_ERROR: {
                std::string payload(static_cast<const char*>(msg->payload()), msg->len());

                // Try to parse JSON for logging
                try {
                    auto data = nlohmann::json::parse(payload);
                    console_logger->debug("{}", data.dump());
                } catch (...) {
                    console_logger->debug("Non-JSON message: {}", payload);
                }

                // Add to queue (with size check)
                {
                    std::lock_guard<std::mutex> lock(queue_mutex_);
                    if (message_queue_.size() < 1000) {
                        message_queue_.push(std::move(payload));
                    } else {
                        console_logger->warn("Message queue full, dropping message");
                    }
                }
                break;
            }
            case RdKafka::ERR__PARTITION_EOF:
                // End of partition is not an error, just informational
                break;
            case RdKafka::ERR__TIMED_OUT:
                // Normal timeout, just continue
                break;
            default:
                console_logger->error("Consumer error: {}", msg->errstr());
                break;
        }
        // msg is automatically deleted by unique_ptr
    }

    consumer_->close();
}
