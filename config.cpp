#include "config.h"

#include <cstdlib>
#include <fstream>
#include <filesystem>
#include <iostream>

static constexpr const char* DEFAULT_SERVICE_NAME = "media_server";

// Helper: try to parse a JSON value from a string, return the string as-is if it fails.
static nlohmann::json try_parse_json(const std::string& val) {
    try {
        auto parsed = nlohmann::json::parse(val);
        // If it parsed to a string, try again with single quotes replaced
        if (parsed.is_string()) {
            std::string s = parsed.get<std::string>();
            for (auto& c : s) {
                if (c == '\'') c = '"';
            }
            try {
                return nlohmann::json::parse(s);
            } catch (...) {}
        }
        return parsed;
    } catch (...) {
        return val;
    }
}

// Helper: strip "VISION_" prefix from a key
static std::string strip_vision_prefix(const std::string& key) {
    constexpr const char* PREFIX = "VISION_";
    constexpr size_t PREFIX_LEN = 7;
    auto pos = key.find(PREFIX);
    if (pos != std::string::npos) {
        return key.substr(pos + PREFIX_LEN);
    }
    return key;
}

Config load_config(const std::string& json_file_path) {
    nlohmann::json envs = nlohmann::json::object();

    // 1. Load from JSON file (if it exists)
    if (std::filesystem::exists(json_file_path)) {
        std::ifstream f(json_file_path);
        nlohmann::json file_data = nlohmann::json::parse(f);

        for (auto& [key, val] : file_data.items()) {
            std::string stripped = strip_vision_prefix(key);
            envs[stripped] = val;
        }
    }

    // 2. Override with actual VISION_* environment variables (from container orchestration)
    extern char** environ;
    for (char** env = environ; *env != nullptr; ++env) {
        std::string entry(*env);
        auto pos = entry.find('=');
        if (pos == std::string::npos) continue;

        std::string key = entry.substr(0, pos);
        if (key.find("VISION") == std::string::npos) continue;

        std::string val = entry.substr(pos + 1);
        std::string stripped = strip_vision_prefix(key);
        envs[stripped] = try_parse_json(val);
    }

    // Default SERVICE_NAME if not provided
    if (!envs.contains("SERVICE_NAME") ||
        (envs["SERVICE_NAME"].is_string() && envs["SERVICE_NAME"].get<std::string>().empty())) {
        envs["SERVICE_NAME"] = DEFAULT_SERVICE_NAME;
    }

    // Default KAFKA_CONSUMER_GROUP to SERVICE_NAME
    if (!envs.contains("KAFKA_CONSUMER_GROUP") ||
        (envs["KAFKA_CONSUMER_GROUP"].is_string() && envs["KAFKA_CONSUMER_GROUP"].get<std::string>().empty())) {
        envs["KAFKA_CONSUMER_GROUP"] = envs.value("SERVICE_NAME", DEFAULT_SERVICE_NAME);
    }

    // Build Config struct
    Config cfg;
    cfg.SOURCE_ID                        = envs.value("SOURCE_ID", "");
    cfg.SOURCE_NAME                      = envs.value("SOURCE_NAME", "");
    cfg.SOURCE_SETTINGS                  = envs.value("SOURCE_SETTINGS", nlohmann::json::object());
    cfg.SERVICE_NAME                     = envs.value("SERVICE_NAME", DEFAULT_SERVICE_NAME);
    cfg.SERVICE_CATEGORY                 = envs.value("SERVICE_CATEGORY", "");
    cfg.KAFKA_SERVERS                    = envs.value("KAFKA_SERVERS", "");
    cfg.KAFKA_SECURITY_PROTOCOL          = envs.value("KAFKA_SECURITY_PROTOCOL", "");
    cfg.KAFKA_SASL_USERNAME              = envs.value("KAFKA_SASL_USERNAME", "");
    cfg.KAFKA_SASL_PASSWORD              = envs.value("KAFKA_SASL_PASSWORD", "");
    cfg.KAFKA_SASL_MECHANISM             = envs.value("KAFKA_SASL_MECHANISM", "");
    cfg.KAFKA_AUTO_OFFSET_RESET          = envs.value("KAFKA_AUTO_OFFSET_RESET", "");
    cfg.KAFKA_CONSUMER_GROUP             = envs.value("KAFKA_CONSUMER_GROUP", "");
    cfg.PRODUCER_TOPIC_PARTITION_MAPPING = envs.value("PRODUCER_TOPIC_PARTITION_MAPPING", nlohmann::json::object());

    return cfg;
}

void Config::validate() const {
    auto require = [](const std::string& field, const std::string& name) {
        if (field.empty()) {
            throw std::runtime_error("Required config field is missing: " + name);
        }
    };

    auto warn_if_empty = [](const std::string& field, const std::string& name, const std::string& fallback) {
        if (field.empty()) {
            std::cerr << "[config] WARNING: " << name << " is not set, using default: " << fallback << std::endl;
        }
    };

    // SERVICE_NAME already defaults to "media_server" in load_config, just warn
    warn_if_empty(SERVICE_NAME, "SERVICE_NAME", DEFAULT_SERVICE_NAME);

    // These are truly required — can't function without them
    require(KAFKA_SERVERS, "KAFKA_SERVERS");
    require(SOURCE_ID, "SOURCE_ID");
    require(SOURCE_NAME, "SOURCE_NAME");

    if (PRODUCER_TOPIC_PARTITION_MAPPING.empty()) {
        throw std::runtime_error("Required config field is missing: PRODUCER_TOPIC_PARTITION_MAPPING");
    }
}

// Global config instance
Config config;

void init_config(const std::string& json_file_path) {
    config = load_config(json_file_path);
    config.validate();
}
