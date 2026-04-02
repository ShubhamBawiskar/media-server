#include "kafka_handler.h"
#include "config.h"
#include "core/logger/logger.h"

#include <librdkafka/rdkafka.h>  // C API for admin operations

KafkaHandler::KafkaHandler()
    : KafkaProducerHandler(), admin_client_(nullptr)
{
}

KafkaHandler::~KafkaHandler() {
}

// Set configuration with error checking
        if (rd_kafka_conf_set(conf, "bootstrap.servers", config.KAFKA_SERVERS.c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) {
            console_logger->error("Failed to set bootstrap.servers: {}", errstr);
            rd_kafka_conf_destroy(conf);
            return false;
        }
        
        if (rd_kafka_conf_set(conf, "security.protocol", config.KAFKA_SECURITY_PROTOCOL.c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) {
            console_logger->error("Failed to set security.protocol: {}", errstr);
            rd_kafka_conf_destroy(conf);
            return false;
        }
        
        if (rd_kafka_conf_set(conf, "sasl.username", config.KAFKA_SASL_USERNAME.c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) {
            console_logger->error("Failed to set sasl.username: {}", errstr);
            rd_kafka_conf_destroy(conf);
            return false;
        }
        
        if (rd_kafka_conf_set(conf, "sasl.password", config.KAFKA_SASL_PASSWORD.c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) {
            console_logger->error("Failed to set sasl.password: {}", errstr);
            rd_kafka_conf_destroy(conf);
            return false;
        }
        
        if (rd_kafka_conf_set(conf, "sasl.mechanism", config.KAFKA_SASL_MECHANISM.c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) {
            console_logger->error("Failed to set sasl.mechanism: {}", errstr);
            rd_kafka_conf_destroy(conf);
            return false;
        }


bool KafkaHandler::delete_topic(const std::string& topic_name) {
    try {
        rd_kafka_t* rk = nullptr;
        char errstr[512];

        // Create configuration
        rd_kafka_conf_t* conf = rd_kafka_conf_new();
        
        // Set configuration with error checking
        if (rd_kafka_conf_set(conf, "bootstrap.servers", config.KAFKA_SERVERS.c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) {
            console_logger->error("Failed to set bootstrap.servers: {}", errstr);
            rd_kafka_conf_destroy(conf);
            return false;
        }
        
        if (rd_kafka_conf_set(conf, "security.protocol", config.KAFKA_SECURITY_PROTOCOL.c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) {
            console_logger->error("Failed to set security.protocol: {}", errstr);
            rd_kafka_conf_destroy(conf);
            return false;
        }
        
        if (rd_kafka_conf_set(conf, "sasl.username", config.KAFKA_SASL_USERNAME.c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) {
            console_logger->error("Failed to set sasl.username: {}", errstr);
            rd_kafka_conf_destroy(conf);
            return false;
        }
        
        if (rd_kafka_conf_set(conf, "sasl.password", config.KAFKA_SASL_PASSWORD.c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) {
            console_logger->error("Failed to set sasl.password: {}", errstr);
            rd_kafka_conf_destroy(conf);
            return false;
        }
        
        if (rd_kafka_conf_set(conf, "sasl.mechanism", config.KAFKA_SASL_MECHANISM.c_str(), errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) {
            console_logger->error("Failed to set sasl.mechanism: {}", errstr);
            rd_kafka_conf_destroy(conf);
            return false;
        }

        // Create Kafka handle
        rk = rd_kafka_new(RD_KAFKA_PRODUCER, conf, errstr, sizeof(errstr));
        if (!rk) {
            console_logger->error("Failed to create admin client: {}", errstr);
            rd_kafka_conf_destroy(conf);  // Clean up conf on failure
            return false;
        }
        // Note: conf is now owned by rk, don't destroy it

        // Create delete topic request
        rd_kafka_DeleteTopic_t* del_topic = rd_kafka_DeleteTopic_new(topic_name.c_str());
        rd_kafka_DeleteTopic_t* topics[] = { del_topic };

        // Create admin options
        rd_kafka_AdminOptions_t* options = rd_kafka_AdminOptions_new(rk, RD_KAFKA_ADMIN_OP_DELETETOPICS);
        rd_kafka_AdminOptions_set_operation_timeout(options, 10000, errstr, sizeof(errstr));

        // Create queue and submit request
        rd_kafka_queue_t* queue = rd_kafka_queue_new(rk);
        rd_kafka_DeleteTopics(rk, topics, 1, options, queue);

        // Wait for result
        rd_kafka_event_t* event = rd_kafka_queue_poll(queue, 15000);
        
        bool success = false;
        
        if (!event) {
            console_logger->error("Timeout waiting for delete topic response");
        } else {
            // Check event type and result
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

        // Cleanup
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

// Global instance (initialized via init_kafka_handler() in main)
KafkaHandler* kafkaHandler = nullptr;

void init_kafka_handler() {
    kafkaHandler = new KafkaHandler();
}
