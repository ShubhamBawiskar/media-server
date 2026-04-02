#pragma once

#include <string>
#include <memory>
#include <nlohmann/json.hpp>
#include <librdkafka/rdkafkacpp.h>

class KafkaProducer {
public:
    KafkaProducer();
    ~KafkaProducer();

    // Non-copyable, non-movable
    KafkaProducer(const KafkaProducer&) = delete;
    KafkaProducer& operator=(const KafkaProducer&) = delete;

    bool produce_data(
        const std::string& topic,
        const std::string& value,
        const std::string& key = "",
        const nlohmann::json& headers = nlohmann::json::object(),
        int partition = RdKafka::Topic::PARTITION_UA
    );

    // Service delivery report callbacks without blocking.
    // Call this periodically (e.g. once per frame or on a timer).
    void poll(int timeout_ms = 0);

    bool is_valid() const { return producer_ != nullptr; }

private:
    std::unique_ptr<RdKafka::Conf> conf_;
    std::unique_ptr<RdKafka::Producer> producer_;
};
