#pragma once

#include <string>
#include <librdkafka/rdkafkacpp.h>
#include <librdkafka/rdkafka.h>

// Forward declaration
struct Config;

namespace kafka {

// Shared helper: apply common Kafka config (bootstrap, security, SASL)
// to a C++ Conf object. Returns true on success.
bool apply_config(RdKafka::Conf* conf, const Config& cfg, std::string& errstr);

// Shared helper: apply common Kafka config to a C API conf object.
// Returns true on success.
bool apply_config_c(rd_kafka_conf_t* conf, const Config& cfg);

}  // namespace kafka
