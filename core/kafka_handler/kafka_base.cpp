#include "kafka_base.h"
#include "config.h"
#include "core/logger/logger.h"

namespace kafka {

bool apply_config(RdKafka::Conf* conf, const Config& cfg, std::string& errstr) {
    auto set = [&](const char* key, const std::string& val) -> bool {
        if (conf->set(key, val, errstr) != RdKafka::Conf::CONF_OK) {
            console_logger->error("Failed to set {}: {}", key, errstr);
            return false;
        }
        return true;
    };

    return set("bootstrap.servers",  cfg.KAFKA_SERVERS)
        && set("security.protocol", cfg.KAFKA_SECURITY_PROTOCOL)
        && set("sasl.username",     cfg.KAFKA_SASL_USERNAME)
        && set("sasl.password",     cfg.KAFKA_SASL_PASSWORD)
        && set("sasl.mechanism",    cfg.KAFKA_SASL_MECHANISM);
}

bool apply_config_c(rd_kafka_conf_t* conf, const Config& cfg) {
    char errstr[512];
    auto set = [&](const char* key, const std::string& val) -> bool {
        if (rd_kafka_conf_set(conf, key, val.c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) {
            console_logger->error("Failed to set {}: {}", key, errstr);
            return false;
        }
        return true;
    };

    return set("bootstrap.servers",  cfg.KAFKA_SERVERS)
        && set("security.protocol", cfg.KAFKA_SECURITY_PROTOCOL)
        && set("sasl.username",     cfg.KAFKA_SASL_USERNAME)
        && set("sasl.password",     cfg.KAFKA_SASL_PASSWORD)
        && set("sasl.mechanism",    cfg.KAFKA_SASL_MECHANISM);
}

}  // namespace kafka
