#include "kafka_producer.h"
#include "kafka_base.h"
#include "config.h"
#include "core/logger/logger.h"

KafkaProducer::KafkaProducer()
{
    std::string errstr;
    auto* raw_conf = RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL);
    conf_.reset(raw_conf);

    if (!kafka::apply_config(conf_.get(), config, errstr)) {
        console_logger->error("Failed to apply Kafka producer config");
        conf_.reset();
        return;
    }

    // Producer-specific settings
    auto set = [&](const char* key, const std::string& val) -> bool {
        if (conf_->set(key, val, errstr) != RdKafka::Conf::CONF_OK) {
            console_logger->error("Failed to set {}: {}", key, errstr);
            return false;
        }
        return true;
    };

    if (!set("message.timeout.ms", "10000")
        || !set("compression.type", "snappy")
        || !set("message.max.bytes", "10485760")
        || !set("batch.size", "10485760")
        || !set("partitioner", "murmur2")) {
        conf_.reset();
        return;
    }

    auto* raw_producer = RdKafka::Producer::create(conf_.get(), errstr);
    if (!raw_producer) {
        console_logger->error("Failed to create Kafka producer: {}", errstr);
        return;
    }
    producer_.reset(raw_producer);
}

KafkaProducer::~KafkaProducer() {
    if (producer_) {
        // Flush any remaining buffered messages on shutdown
        producer_->flush(5000);
    }
    // unique_ptr handles delete
}

void KafkaProducer::poll(int timeout_ms) {
    if (producer_) {
        producer_->poll(timeout_ms);
    }
}

bool KafkaProducer::produce_data(
    const std::string& topic,
    const std::string& value,
    const std::string& key,
    const nlohmann::json& headers,
    int partition)
{
    if (!producer_) {
        console_logger->error("Producer not initialized");
        return false;
    }

    // Build headers
    RdKafka::Headers* rd_headers = RdKafka::Headers::create();
    for (auto& [k, v] : headers.items()) {
        std::string header_val;
        if (v.is_string()) {
            header_val = v.get<std::string>();
        } else {
            header_val = v.dump();
        }
        rd_headers->add(k, header_val);
    }

    RdKafka::ErrorCode err = producer_->produce(
        topic,
        partition,
        RdKafka::Producer::RK_MSG_COPY,
        const_cast<char*>(value.data()),
        value.size(),
        key.empty() ? nullptr : key.data(),
        key.empty() ? 0 : key.size(),
        0,       // timestamp
        rd_headers,
        nullptr  // opaque
    );

    if (err != RdKafka::ERR_NO_ERROR) {
        console_logger->error("Produce failed: {}", RdKafka::err2str(err));
        delete rd_headers;  // Only delete on failure — librdkafka owns them on success
        return false;
    }

    // Non-blocking poll to service delivery callbacks
    producer_->poll(0);
    return true;
}
