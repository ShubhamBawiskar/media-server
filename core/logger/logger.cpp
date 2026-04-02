#include "logger.h"
#include "config.h"

#include <spdlog/sinks/stdout_color_sinks.h>

std::shared_ptr<spdlog::logger> console_logger;

void init_logger(const std::string& service_name) {
    // Format mirrors Python: "%(asctime)s,%(msecs)d %(levelname)-8s [SERVICE: %(pathname)s:%(filename)s:%(lineno)d] %(message)s"
    auto sink = std::make_shared<spdlog::sinks::stdout_color_sink_mt>();
    sink->set_pattern("%Y-%m-%d %H:%M:%S,%e %-8l [" + service_name + ": %s:%#] %v");

    console_logger = std::make_shared<spdlog::logger>(service_name + "_console_logger", sink);
    console_logger->set_level(spdlog::level::debug);
    console_logger->flush_on(spdlog::level::debug);
    spdlog::set_default_logger(console_logger);
}

std::shared_ptr<spdlog::logger> get_logger() {
    return console_logger;
}
