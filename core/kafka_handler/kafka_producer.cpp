#include "kafka_producer.h"
#include "config.h"
#include "core/logger/logger.h"

KafkaProducerHandler::KafkaProducerHandler()
    : KafkaConsumerHandler(), producer_(nullptr)
{
    std::string errstr;
    producer_conf_ = RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL);

    producer_conf_->set("bootstrap.servers",    config.KAFKA_SERVERS, errstr);
    producer_conf_->set("security.protocol",    config.KAFKA_SECURITY_PROTOCOL, errstr);
    producer_conf_->set("sasl.username",        config.KAFKA_SASL_USERNAME, errstr);
    producer_conf_->set("sasl.password",        config.KAFKA_SASL_PASSWORD, errstr);
    producer_conf_->set("sasl.mechanism",       config.KAFKA_SASL_MECHANISM, errstr);
    producer_conf_->set("message.timeout.ms",   "10000", errstr);
    producer_conf_->set("compression.type",     "snappy", errstr);
    producer_conf_->set("message.max.bytes",    "10485760", errstr);
    producer_conf_->set("batch.size",           "10485760", errstr);
    producer_conf_->set("partitioner",          "murmur2", errstr);

    producer_ = RdKafka::Producer::create(producer_conf_, errstr);
    if (!producer_) {
        console_logger->error("Failed to create Kafka producer: {}", errstr);
    }
}

KafkaProducerHandler::~KafkaProducerHandler() {
    if (producer_) {
        producer_->flush(5000);
        delete producer_;
    }
    delete producer_conf_;
}

bool KafkaProducerHandler::produce_data(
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

    // Build headers (mirrors Python: for k, v in headers.items(): append (k, str(v) if not dict else json.dumps(v)))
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
        delete rd_headers;
        return false;
    }

    producer_->flush(10000);
    return true;
}
