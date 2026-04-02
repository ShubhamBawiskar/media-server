#pragma once

#include <memory>
#include <string>
#include <spdlog/spdlog.h>

void init_logger(const std::string& service_name);
std::shared_ptr<spdlog::logger> get_logger();

// Global console logger (mirrors Python's console_logger)
extern std::shared_ptr<spdlog::logger> console_logger;
