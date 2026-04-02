cmake_minimum_required(VERSION 3.20)
project(media_server LANGUAGES CXX C)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# ── Fetch header-only / small dependencies ──────────────────────────────
include(FetchContent)

FetchContent_Declare(
    json
    GIT_REPOSITORY https://github.com/nlohmann/json.git
    GIT_TAG        v3.11.3
    GIT_SHALLOW    TRUE
)

FetchContent_Declare(
    spdlog
    GIT_REPOSITORY https://github.com/gabime/spdlog.git
    GIT_TAG        v1.13.0
    GIT_SHALLOW    TRUE
)

FetchContent_MakeAvailable(json spdlog)

# ── System dependencies via pkg-config ──────────────────────────────────
find_package(PkgConfig REQUIRED)

pkg_check_modules(GST       REQUIRED IMPORTED_TARGET gstreamer-1.0)
pkg_check_modules(GST_APP   REQUIRED IMPORTED_TARGET gstreamer-app-1.0)
pkg_check_modules(AVFORMAT  REQUIRED IMPORTED_TARGET libavformat)
pkg_check_modules(AVCODEC   REQUIRED IMPORTED_TARGET libavcodec)
pkg_check_modules(AVUTIL    REQUIRED IMPORTED_TARGET libavutil)

# ── Find librdkafka (prefer static .a) ──────────────────────────────────
find_library(RDKAFKAPP_LIB NAMES librdkafka++.a rdkafka++ PATHS /usr/local/lib REQUIRED)
find_library(RDKAFKA_LIB NAMES librdkafka.a rdkafka PATHS /usr/local/lib REQUIRED)
find_path(RDKAFKA_INCLUDE NAMES librdkafka/rdkafkacpp.h PATHS /usr/local/include REQUIRED)

# ── Executable (matching Python folder structure) ───────────────────────
add_executable(media_server
    main.cpp
    config.cpp
    core/logger/logger.cpp
    core/kafka_handler/kafka_base.cpp
    core/kafka_handler/kafka_consumer.cpp
    core/kafka_handler/kafka_producer.cpp
    core/kafka_handler/kafka_handler.cpp
    core/media_source_handler/media_source_handler.cpp
    core/server_handler/server_handler.cpp
)

target_include_directories(media_server PRIVATE
    ${CMAKE_SOURCE_DIR}
    ${RDKAFKA_INCLUDE}
)

target_link_libraries(media_server PRIVATE
    nlohmann_json::nlohmann_json
    spdlog::spdlog
    PkgConfig::GST
    PkgConfig::GST_APP
    PkgConfig::AVFORMAT
    PkgConfig::AVCODEC
    PkgConfig::AVUTIL
    ${RDKAFKAPP_LIB}
    ${RDKAFKA_LIB}
    ssl crypto z pthread dl
)
