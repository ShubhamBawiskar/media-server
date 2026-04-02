#pragma once

#include "kafka_consumer.h"
#include <string>
#include <vector>
#include <nlohmann/json.hpp>
#include <librdkafka/rdkafkacpp.h>

class KafkaProducerHandler : public KafkaConsumerHandler {
public:
    KafkaProducerHandler();
    ~KafkaProducerHandler() override;

    bool produce_data(
        const std::string& topic,
        const std::string& value,
        const std::string& key = "",
        const nlohmann::json& headers = nlohmann::json::object(),
        int partition = RdKafka::Topic::PARTITION_UA
    );

protected:
    RdKafka::Conf* producer_conf_;
    RdKafka::Producer* producer_;
};
