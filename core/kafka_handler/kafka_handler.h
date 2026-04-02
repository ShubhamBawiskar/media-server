#pragma once

#include "kafka_consumer.h"
#include "kafka_producer.h"
#include <memory>
#include <string>

// KafkaHandler uses composition: it HAS-A consumer and HAS-A producer.
// This replaces the old diamond inheritance chain.
class KafkaHandler {
public:
    KafkaHandler();
    ~KafkaHandler();

    // Non-copyable
    KafkaHandler(const KafkaHandler&) = delete;
    KafkaHandler& operator=(const KafkaHandler&) = delete;

    // Delegate to producer
    bool produce_data(
        const std::string& topic,
        const std::string& value,
        const std::string& key = "",
        const nlohmann::json& headers = nlohmann::json::object(),
        int partition = RdKafka::Topic::PARTITION_UA
    );

    // Delegate to consumer
    bool start_consuming();

    // Admin operations
    bool create_topic(const std::string& topic_name,
                      int num_partitions = 1,
                      int replication_factor = 1);
    bool delete_topic(const std::string& topic_name);

    // Poll the producer for delivery reports (non-blocking)
    void poll_producer(int timeout_ms = 0);

private:
    std::unique_ptr<KafkaConsumer> consumer_;
    std::unique_ptr<KafkaProducer> producer_;
};

extern std::unique_ptr<KafkaHandler> kafkaHandler;
void init_kafka_handler();
