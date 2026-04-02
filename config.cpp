#include "config.h"

#include <cstdlib>
#include <fstream>
#include <filesystem>
#include <iostream>

Config load_config_from_json(const std::string& json_file_path) {
    // Read envs.json and set environment variables (mirrors Python logic)
    std::string envs_path = std::filesystem::current_path().string() + "/envs.json";

    if (std::filesystem::exists(envs_path)) {
        std::ifstream f(envs_path);
        nlohmann::json data = nlohmann::json::parse(f);

        for (auto& [key, val] : data.items()) {
            std::string str_val;
            if (val.is_string()) {
                str_val = val.get<std::string>();
            } else {
                str_val = val.dump();
            }
            setenv(key.c_str(), str_val.c_str(), 1);
        }
    }

    // Collect all VISION_* env vars, strip the prefix
    nlohmann::json envs = nlohmann::json::object();
    std::vector<std::string> keys_to_unset;

    extern char** environ;
    for (char** env = environ; *env != nullptr; ++env) {
        std::string entry(*env);
        auto pos = entry.find('=');
        if (pos == std::string::npos) continue;

        std::string key = entry.substr(0, pos);
        std::string val = entry.substr(pos + 1);

        if (key.find("VISION") == std::string::npos) continue;

        // Try to parse as JSON (mirrors Python json.loads)
        nlohmann::json parsed;
        try {
            parsed = nlohmann::json::parse(val);
            // If it parsed to a string, try again with quotes replaced
            if (parsed.is_string()) {
                std::string s = parsed.get<std::string>();
                // Replace single quotes with double quotes
                for (auto& c : s) {
                    if (c == '\'') c = '"';
                }
                try {
                    parsed = nlohmann::json::parse(s);
                } catch (...) {}
            }
        } catch (...) {
            parsed = val;
        }

        // Strip "VISION_" prefix
        std::string stripped_key = key;
        auto vpos = key.find("VISION_");
        if (vpos != std::string::npos) {
            stripped_key = key.substr(vpos + 7);
        }

        envs[stripped_key] = parsed;
        keys_to_unset.push_back(key);
    }

    // Unset the keys after iteration to avoid modifying environ while iterating
    for (const auto& key : keys_to_unset) {
        unsetenv(key.c_str());
    }

    // Default KAFKA_CONSUMER_GROUP to SERVICE_NAME
    if (!envs.contains("KAFKA_CONSUMER_GROUP") ||
        (envs["KAFKA_CONSUMER_GROUP"].is_string() && envs["KAFKA_CONSUMER_GROUP"].get<std::string>().empty())) {
        envs["KAFKA_CONSUMER_GROUP"] = envs["SERVICE_NAME"];
    }

    // Build Config struct
    Config cfg;
    cfg.SOURCE_ID                     = envs.value("SOURCE_ID", "");
    cfg.SOURCE_NAME                   = envs.value("SOURCE_NAME", "");
    cfg.SOURCE_SETTINGS               = envs.value("SOURCE_SETTINGS", nlohmann::json::object());
    cfg.SERVICE_NAME                  = envs.value("SERVICE_NAME", "");
    cfg.SERVICE_CATEGORY              = envs.value("SERVICE_CATEGORY", "");
    cfg.KAFKA_SERVERS                 = envs.value("KAFKA_SERVERS", "");
    cfg.KAFKA_SECURITY_PROTOCOL       = envs.value("KAFKA_SECURITY_PROTOCOL", "");
    cfg.KAFKA_SASL_USERNAME           = envs.value("KAFKA_SASL_USERNAME", "");
    cfg.KAFKA_SASL_PASSWORD           = envs.value("KAFKA_SASL_PASSWORD", "");
    cfg.KAFKA_SASL_MECHANISM          = envs.value("KAFKA_SASL_MECHANISM", "");
    cfg.KAFKA_AUTO_OFFSET_RESET       = envs.value("KAFKA_AUTO_OFFSET_RESET", "");
    cfg.KAFKA_CONSUMER_GROUP          = envs.value("KAFKA_CONSUMER_GROUP", "");
    cfg.PRODUCER_TOPIC_PARTITION_MAPPING = envs.value("PRODUCER_TOPIC_PARTITION_MAPPING", nlohmann::json::object());

    return cfg;
}

// Global config instance (initialized via init_config() in main)
Config config;

void init_config(const std::string& json_file_path) {
    config = load_config_from_json(json_file_path);
}
