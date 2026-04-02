#include "kafka_consumer.h"
#include "config.h"
#include "core/logger/logger.h"

#include <nlohmann/json.hpp>

KafkaConsumerHandler::KafkaConsumerHandler()
    : consumer_(nullptr), kill_thread_(false)
{
    std::string errstr;
    conf_ = RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL);

    // Set configuration with error checking
    if (conf_->set("bootstrap.servers", config.KAFKA_SERVERS, errstr) != RdKafka::Conf::CONF_OK) {
        console_logger->error("Failed to set bootstrap.servers: {}", errstr);
        delete conf_;
        conf_ = nullptr;
        return;
    }
    
    if (conf_->set("security.protocol", config.KAFKA_SECURITY_PROTOCOL, errstr) != RdKafka::Conf::CONF_OK) {
        console_logger->error("Failed to set security.protocol: {}", errstr);
        delete conf_;
        conf_ = nullptr;
        return;
    }
    
    if (conf_->set("sasl.username", config.KAFKA_SASL_USERNAME, errstr) != RdKafka::Conf::CONF_OK) {
        console_logger->error("Failed to set sasl.username: {}", errstr);
        delete conf_;
        conf_ = nullptr;
        return;
    }
    
    if (conf_->set("sasl.password", config.KAFKA_SASL_PASSWORD, errstr) != RdKafka::Conf::CONF_OK) {
        console_logger->error("Failed to set sasl.password: {}", errstr);
        delete conf_;
        conf_ = nullptr;
        return;
    }
    
    if (conf_->set("sasl.mechanism", config.KAFKA_SASL_MECHANISM, errstr) != RdKafka::Conf::CONF_OK) {
        console_logger->error("Failed to set sasl.mechanism: {}", errstr);
        delete conf_;
        conf_ = nullptr;
        return;
    }
    
    if (conf_->set("auto.offset.reset", config.KAFKA_AUTO_OFFSET_RESET, errstr) != RdKafka::Conf::CONF_OK) {
        console_logger->error("Failed to set auto.offset.reset: {}", errstr);
        delete conf_;
        conf_ = nullptr;
        return;
    }
    
    if (conf_->set("group.id", config.KAFKA_CONSUMER_GROUP, errstr) != RdKafka::Conf::CONF_OK) {
        console_logger->error("Failed to set group.id: {}", errstr);
        delete conf_;
        conf_ = nullptr;
        return;
    }
    
    if (conf_->set("session.timeout.ms", "10000", errstr) != RdKafka::Conf::CONF_OK) {
        console_logger->error("Failed to set session.timeout.ms: {}", errstr);
        delete conf_;
        conf_ = nullptr;
        return;
    }
    
    if (conf_->set("enable.auto.commit", "false", errstr) != RdKafka::Conf::CONF_OK) {
        console_logger->error("Failed to set enable.auto.commit: {}", errstr);
        delete conf_;
        conf_ = nullptr;
        return;
    }

    consumer_ = RdKafka::KafkaConsumer::create(conf_, errstr);
    if (!consumer_) {
        console_logger->error("Failed to create Kafka consumer: {}", errstr);
    }
}

KafkaConsumerHandler::~KafkaConsumerHandler() {
    kill_thread_ = true;
    
    // Wait for thread to finish
    if (consumer_thread_handle_.joinable()) {
        consumer_thread_handle_.join();
    }
    
    // Now safe to delete consumer
    if (consumer_) {
        delete consumer_;
        consumer_ = nullptr;
    }
    
    if (conf_) {
        delete conf_;
        conf_ = nullptr;
    }
}

bool KafkaConsumerHandler::consume_data() {
    if (!consumer_) {
        console_logger->error("Consumer not initialized");
        return false;
    }
    
    consumer_thread_handle_ = std::thread(&KafkaConsumerHandler::consumer_thread, this);
    // DO NOT DETACH - we need to join it in destructor
    return true;
}

void KafkaConsumerHandler::consumer_thread() {
    if (!consumer_) return;

    std::vector<std::string> topics = { config.SERVICE_NAME };
    RdKafka::ErrorCode err = consumer_->subscribe(topics);
    if (err != RdKafka::ERR_NO_ERROR) {
        console_logger->error("Failed to subscribe to topic: {}", RdKafka::err2str(err));
        return;
    }

    while (!kill_thread_) {
        RdKafka::Message* msg = consumer_->consume(10);  // 10ms timeout

        if (!msg) continue;

        switch (msg->err()) {
            case RdKafka::ERR_NO_ERROR: {
                std::string payload(static_cast<const char*>(msg->payload()), msg->len());
                
                // Try to parse JSON for logging
                try {
                    auto data = nlohmann::json::parse(payload);
                    console_logger->debug("{}", data.dump());
                } catch (...) {
                    // Non-JSON or parse error, just log as string
                    console_logger->debug("Non-JSON message: {}", payload);
                }
                
                // Add to queue (with size check)
                {
                    std::lock_guard<std::mutex> lock(queue_mutex_);
                    if (message_queue_.size() < 1000) {
                        message_queue_.push(payload);
                    } else {
                        console_logger->warn("Message queue full, dropping message");
                    }
                }
                break;
            }
            case RdKafka::ERR__PARTITION_EOF:
                console_logger->error("Error occurred: End of partition");
                break;
            case RdKafka::ERR__TIMED_OUT:
                // Normal timeout, just continue
                break;
            default:
                console_logger->error("Error occurred: {}", msg->errstr());
                break;
        }

        delete msg;
    }

    // Close consumer (only called once, from this thread)
    consumer_->close();
}

void KafkaConsumerHandler::consumer_thread() {
    if (!consumer_) return;

    std::vector<std::string> topics = { config.SERVICE_NAME };
    consumer_->subscribe(topics);

    while (!kill_thread_) {
        RdKafka::Message* msg = consumer_->consume(10);  // 10ms timeout (mirrors Python 0.01)

        if (!msg) continue;

        switch (msg->err()) {
            case RdKafka::ERR_NO_ERROR: {
                std::string payload(static_cast<const char*>(msg->payload()), msg->len());
                try {
                    auto data = nlohmann::json::parse(payload);
                    console_logger->debug("{}", data.dump());
                    std::lock_guard<std::mutex> lock(queue_mutex_);
                    if (message_queue_.size() < 1000) {
                        message_queue_.push(payload);
                    }
                } catch (...) {
                    std::lock_guard<std::mutex> lock(queue_mutex_);
                    if (message_queue_.size() < 1000) {
                        message_queue_.push(payload);
                    }
                }
                break;
            }
            case RdKafka::ERR__PARTITION_EOF:
                console_logger->error("Error occurred: End of partition");
                break;
            case RdKafka::ERR__TIMED_OUT:
                break;
            default:
                console_logger->error("Error occurred: {}", msg->errstr());
                break;
        }

        delete msg;
    }

    consumer_->close();
}
