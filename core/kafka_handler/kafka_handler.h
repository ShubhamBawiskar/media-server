#pragma once

#include "kafka_producer.h"
#include <rdkafkacpp.h>
#include <memory>

class KafkaHandler : public KafkaProducerHandler {
public:
    KafkaHandler();
    ~KafkaHandler() override;

    using KafkaProducerHandler::consume_data;
    using KafkaProducerHandler::produce_data;

    bool create_topic(const std::string& topic_name,
                      int num_partitions = 1,
                      int replication_factor = 1);
    bool delete_topic(const std::string& topic_name);

private:
     rd_kafka_t* admin_client_ = nullptr;   // used for admin operations via C API
};

extern KafkaHandler* kafkaHandler;
void init_kafka_handler();
