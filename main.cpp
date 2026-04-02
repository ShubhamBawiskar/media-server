#include "config.h"
#include "core/logger/logger.h"
#include "core/kafka_handler/kafka_handler.h"
#include "core/media_source_handler/media_source_handler.h"
#include "core/server_handler/server_handler.h"

#include <gst/gst.h>

int main(int argc, char* argv[]) {
    // gst_init handles static plugin registration for gst-full builds
    gst_init(&argc, &argv);

    // Initialize in order: config → logger → kafka
    init_config("envs.json");
    init_logger(config.SERVICE_NAME);
    init_kafka_handler();

    MediaSourceHandler mediaSourceHandler;
    mediaSourceHandler.fetch_source_details();
    console_logger->debug("{}", mediaSourceHandler.source_details.dump());

    ServerHandler serverHandler(mediaSourceHandler.source_details);
    serverHandler.run_pipeline();

    return 0;
}
