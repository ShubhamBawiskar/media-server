#include "kafka_handler.h"
#include "kafka_base.h"
#include "config.h"
#include "core/logger/logger.h"

#include <librdkafka/rdkafka.h>  // C API for admin operations

KafkaHandler::KafkaHandler()
    : consumer_(std::make_unique<KafkaConsumer>())
    , producer_(std::make_unique<KafkaProducer>())
{
    if (!producer_->is_valid()) {
        console_logger->error("KafkaHandler: producer initialization failed");
    }
    if (!consumer_->is_valid()) {
        console_logger->warn("KafkaHandler: consumer initialization failed (may be unused)");
    }
}

KafkaHandler::~KafkaHandler() = default;

bool KafkaHandler::produce_data(
    const std::string& topic,
    const std::string& value,
    const std::string& key,
    const nlohmann::json& headers,
    int partition)
{
    return producer_->produce_data(topic, value, key, headers, partition);
}

bool KafkaHandler::start_consuming() {
    return consumer_->start_consuming();
}

void KafkaHandler::poll_producer(int timeout_ms) {
    producer_->poll(timeout_ms);
}

bool KafkaHandler::create_topic(const std::string& topic_name,
                                 int num_partitions,
                                 int replication_factor)
{
    try {
        rd_kafka_t* rk = nullptr;
        char errstr[512];

        rd_kafka_conf_t* conf = rd_kafka_conf_new();

        if (!kafka::apply_config_c(conf, config)) {
            rd_kafka_conf_destroy(conf);
            return false;
        }

        rk = rd_kafka_new(RD_KAFKA_PRODUCER, conf, errstr, sizeof(errstr));
        if (!rk) {
            console_logger->error("Failed to create admin client: {}", errstr);
            // conf is NOT owned by rk on failure
            return false;
        }
        // Note: conf is now owned by rk

        // Create new topic request
        rd_kafka_NewTopic_t* new_topic = rd_kafka_NewTopic_new(
            topic_name.c_str(), num_partitions, replication_factor, errstr, sizeof(errstr));
        if (!new_topic) {
            console_logger->error("Failed to create NewTopic object: {}", errstr);
            rd_kafka_destroy(rk);
            return false;
        }
        rd_kafka_NewTopic_t* topics[] = { new_topic };

        rd_kafka_AdminOptions_t* options = rd_kafka_AdminOptions_new(rk, RD_KAFKA_ADMIN_OP_CREATETOPICS);
        rd_kafka_AdminOptions_set_operation_timeout(options, 10000, errstr, sizeof(errstr));

        rd_kafka_queue_t* queue = rd_kafka_queue_new(rk);
        rd_kafka_CreateTopics(rk, topics, 1, options, queue);

        rd_kafka_event_t* event = rd_kafka_queue_poll(queue, 15000);

        bool success = false;

        if (!event) {
            console_logger->error("Timeout waiting for create topic response");
        } else {
            if (rd_kafka_event_type(event) == RD_KAFKA_EVENT_CREATETOPICS_RESULT) {
                const rd_kafka_CreateTopics_result_t* result = rd_kafka_event_CreateTopics_result(event);
                size_t cnt;
                const rd_kafka_topic_result_t** topics_result = rd_kafka_CreateTopics_result_topics(result, &cnt);

                if (cnt > 0) {
                    rd_kafka_resp_err_t err = rd_kafka_topic_result_error(topics_result[0]);
                    if (err == RD_KAFKA_RESP_ERR_NO_ERROR) {
                        console_logger->info("Topic '{}' created successfully", topic_name);
                        success = true;
                    } else {
                        console_logger->error("Failed to create topic '{}': {}",
                                            topic_name, rd_kafka_err2str(err));
                    }
                }
            } else {
                console_logger->error("Unexpected event type: {}", rd_kafka_event_type(event));
            }
            rd_kafka_event_destroy(event);
        }

        rd_kafka_queue_destroy(queue);
        rd_kafka_AdminOptions_destroy(options);
        rd_kafka_NewTopic_destroy(new_topic);
        rd_kafka_destroy(rk);

        return success;

    } catch (const std::exception& e) {
        console_logger->error("create_topic error: {}", e.what());
        return false;
    }
}

bool KafkaHandler::delete_topic(const std::string& topic_name) {
    try {
        rd_kafka_t* rk = nullptr;
        char errstr[512];

        rd_kafka_conf_t* conf = rd_kafka_conf_new();

        if (!kafka::apply_config_c(conf, config)) {
            rd_kafka_conf_destroy(conf);
            return false;
        }

        rk = rd_kafka_new(RD_KAFKA_PRODUCER, conf, errstr, sizeof(errstr));
        if (!rk) {
            console_logger->error("Failed to create admin client: {}", errstr);
            return false;
        }

        rd_kafka_DeleteTopic_t* del_topic = rd_kafka_DeleteTopic_new(topic_name.c_str());
        rd_kafka_DeleteTopic_t* topics[] = { del_topic };

        rd_kafka_AdminOptions_t* options = rd_kafka_AdminOptions_new(rk, RD_KAFKA_ADMIN_OP_DELETETOPICS);
        rd_kafka_AdminOptions_set_operation_timeout(options, 10000, errstr, sizeof(errstr));

        rd_kafka_queue_t* queue = rd_kafka_queue_new(rk);
        rd_kafka_DeleteTopics(rk, topics, 1, options, queue);

        rd_kafka_event_t* event = rd_kafka_queue_poll(queue, 15000);

        bool success = false;

        if (!event) {
            console_logger->error("Timeout waiting for delete topic response");
        } else {
            if (rd_kafka_event_type(event) == RD_KAFKA_EVENT_DELETETOPICS_RESULT) {
                const rd_kafka_DeleteTopics_result_t* result = rd_kafka_event_DeleteTopics_result(event);
                size_t cnt;
                const rd_kafka_topic_result_t** topics_result = rd_kafka_DeleteTopics_result_topics(result, &cnt);

                if (cnt > 0) {
                    rd_kafka_resp_err_t err = rd_kafka_topic_result_error(topics_result[0]);
                    if (err == RD_KAFKA_RESP_ERR_NO_ERROR) {
                        console_logger->info("Topic '{}' deleted successfully", topic_name);
                        success = true;
                    } else {
                        console_logger->error("Failed to delete topic '{}': {}",
                                            topic_name, rd_kafka_err2str(err));
                    }
                }
            } else {
                console_logger->error("Unexpected event type: {}", rd_kafka_event_type(event));
            }
            rd_kafka_event_destroy(event);
        }

        rd_kafka_queue_destroy(queue);
        rd_kafka_AdminOptions_destroy(options);
        rd_kafka_DeleteTopic_destroy(del_topic);
        rd_kafka_destroy(rk);

        return success;

    } catch (const std::exception& e) {
        console_logger->error("delete_topic error: {}", e.what());
        return false;
    }
}

// Global instance
std::unique_ptr<KafkaHandler> kafkaHandler;

void init_kafka_handler() {
    kafkaHandler = std::make_unique<KafkaHandler>();
}
