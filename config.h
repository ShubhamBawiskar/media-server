#pragma once

#include <string>
#include <stdexcept>
#include <nlohmann/json.hpp>

struct Config {
    std::string SOURCE_ID;
    std::string SOURCE_NAME;
    nlohmann::json SOURCE_SETTINGS;

    std::string SERVICE_NAME;
    std::string SERVICE_CATEGORY;

    std::string KAFKA_SERVERS;
    std::string KAFKA_SECURITY_PROTOCOL;
    std::string KAFKA_SASL_USERNAME;
    std::string KAFKA_SASL_PASSWORD;
    std::string KAFKA_SASL_MECHANISM;
    std::string KAFKA_AUTO_OFFSET_RESET;
    std::string KAFKA_CONSUMER_GROUP;
    nlohmann::json PRODUCER_TOPIC_PARTITION_MAPPING;

    // Validate that required fields are present (fail fast)
    void validate() const;
};

Config load_config(const std::string& json_file_path);
void init_config(const std::string& json_file_path);

extern Config config;
