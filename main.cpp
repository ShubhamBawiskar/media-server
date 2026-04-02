#include "config.h"
#include "core/logger/logger.h"
#include "core/kafka_handler/kafka_handler.h"
#include "core/media_source_handler/media_source_handler.h"
#include "core/server_handler/server_handler.h"

#include <gst/gst.h>
#include <csignal>

// Global flag for signal handling
static volatile sig_atomic_t g_shutdown_requested = 0;

static void signal_handler(int /*signum*/) {
    g_shutdown_requested = 1;
}

int main(int argc, char* argv[]) {
    // Register signal handlers for graceful shutdown (Kubernetes sends SIGTERM)
    std::signal(SIGTERM, signal_handler);
    std::signal(SIGINT, signal_handler);

    // gst_init handles static plugin registration for gst-full builds
    gst_init(&argc, &argv);

    // Initialize in order: config → logger → kafka
    init_config("envs.json");
    init_logger(config.SERVICE_NAME);
    init_kafka_handler();

    console_logger->info("Media server starting for source: {}", config.SOURCE_NAME);

    MediaSourceHandler mediaSourceHandler;
    mediaSourceHandler.fetch_source_details();
    console_logger->debug("{}", mediaSourceHandler.source_details.dump());

    ServerHandler serverHandler(mediaSourceHandler.source_details);
    serverHandler.run_pipeline();

    // Graceful cleanup — kafkaHandler destructor flushes pending messages
    console_logger->info("Media server shutting down gracefully");
    kafkaHandler.reset();

    gst_deinit();
    return 0;
}
