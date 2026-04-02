#include "server_handler.h"
#include "config.h"
#include "core/logger/logger.h"
#include "core/kafka_handler/kafka_handler.h"

#include <gst/app/gstappsink.h>
#include <chrono>
#include <cstring>
#include <cstdlib>
#include <sstream>
#include <iomanip>

// Helper: current time in seconds (like Python's time.time())
static double now_seconds() {
    using namespace std::chrono;
    return duration<double>(steady_clock::now().time_since_epoch()).count();
}

// Helper: formatted UTC timestamp
// Uses a stack buffer instead of ostringstream for performance in hot path
static std::string utc_timestamp() {
    using namespace std::chrono;
    auto now = system_clock::now();
    auto us = duration_cast<microseconds>(now.time_since_epoch()) % 1000000;
    std::time_t t = system_clock::to_time_t(now);
    std::tm tm{};
    gmtime_r(&t, &tm);

    char buf[32];
    int len = std::snprintf(buf, sizeof(buf), "%02d-%02d-%04d %02d:%02d:%02d.%06ld",
        tm.tm_mday, tm.tm_mon + 1, tm.tm_year + 1900,
        tm.tm_hour, tm.tm_min, tm.tm_sec, static_cast<long>(us.count()));
    return std::string(buf, len);
}

// Helper: title-case a string (like Python's str.title())
static std::string title_case(const std::string& s) {
    std::string result = s;
    bool capitalize_next = true;
    for (auto& c : result) {
        if (c == '_' || c == '-' || c == ' ') {
            capitalize_next = true;
        } else if (capitalize_next) {
            c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
            capitalize_next = false;
        }
    }
    return result;
}

ServerHandler::ServerHandler(nlohmann::json source_details)
    : source_details_(std::move(source_details))
    , loop_(nullptr)
    , pipeline_(nullptr)
    , frame_counter_(0)
    , aggregate_count_(0)
    , exit_code_(0)
{
    // Pre-cache strings that never change (avoids recomputation per frame)
    service_title_ = title_case(config.SERVICE_NAME);
    source_details_serialized_ = source_details_.dump();

    // Extract topic and partition from PRODUCER_TOPIC_PARTITION_MAPPING
    auto& mapping = config.PRODUCER_TOPIC_PARTITION_MAPPING;
    auto it = mapping.begin();
    topic_ = it.key();
    auto& partitions = it.value();
    auto pit = partitions.begin();
    partition_ = std::stoi(pit.key());

    start_time_ = now_seconds();
    last_image_saved_on_ = now_seconds();
    interval_ = now_seconds();
    last_frame_time_ = now_seconds();

    // Parse fps: could be "30" or "30/1"
    std::string fps_str = source_details_.value("fps", "5");
    auto slash_pos = fps_str.find('/');
    if (slash_pos != std::string::npos) {
        fps_ = std::stoi(fps_str.substr(0, slash_pos));
    } else {
        fps_ = std::stoi(fps_str);
    }
}

ServerHandler::~ServerHandler() {
    // Cleanup is handled in run_pipeline() after g_main_loop_run returns
}

void ServerHandler::send_deactivation_message() {
    nlohmann::json deactivate_msg = {
        {"source", config.SERVICE_NAME},
        {"destination", "camera_management"},
        {"data", {
            {"task_name", "deactivate_source_on_healthcheck"},
            {"func_kwargs", {
                {"type", "deactivate_source"},
                {"source_id", config.SOURCE_ID},
                {"source_name", config.SOURCE_NAME}
            }}
        }}
    };

    kafkaHandler->produce_data(
        "camera_management",
        deactivate_msg.dump(),
        config.SOURCE_NAME,
        source_details_
    );
}

void ServerHandler::request_shutdown(int exit_code) {
    exit_code_ = exit_code;
    if (loop_) {
        g_main_loop_quit(loop_);
    }
}

void ServerHandler::perform_source_healthcheck() {
    if (now_seconds() - last_frame_time_ > 60.0) {
        console_logger->error("RTMP healthcheck failed: no frames in 60 seconds");
        request_shutdown(1);
    }
}

gboolean ServerHandler::healthcheck_callback(gpointer user_data) {
    auto* self = static_cast<ServerHandler*>(user_data);
    self->perform_source_healthcheck();
    return TRUE;
}

std::string ServerHandler::create_gstreamer_pipeline() const {
    std::string link = source_details_.value("sourceLink", "");
    std::string trimmed = link;
    trimmed.erase(0, trimmed.find_first_not_of(" \t\n\r"));

    std::string codec = source_details_.value("codec", "h264");
    std::string fps = source_details_.value("fps", "5");
    std::string width = source_details_.contains("sourceParameters")
                        ? source_details_["sourceParameters"].value("width", "1920") : "1920";
    std::string height = source_details_.contains("sourceParameters")
                        ? source_details_["sourceParameters"].value("height", "1080") : "1080";

    if (trimmed.rfind("rtsp", 0) == 0) {
        return "rtspsrc location=" + link + " latency=10 ! queue "
               "! rtp" + codec + "depay ! " + codec + "parse ! avdec_" + codec + " "
               "! videoconvert ! videoscale ! videorate "
               "! video/x-raw,width=" + width + ",height=" + height + ",format=I420,framerate=" + fps + "/1 "
               "! jpegenc ! appsink name=sink emit-signals=true max-buffers=1 drop=true";
    } else if (trimmed.rfind("rtmp", 0) == 0) {
        return "rtmpsrc location=" + link + " ! "
               "flvdemux name=demux ! "
               "h264parse ! "
               "decodebin ! "
               "videorate ! "
               "video/x-raw,framerate=" + fps + "/1 ! "
               "videoconvert ! "
               "videoscale ! "
               "video/x-raw,width=" + width + ",height=" + height + " ! "
               "jpegenc ! "
               "appsink name=sink emit-signals=true max-buffers=1 drop=true";
    }

    throw std::runtime_error("Unsupported source type");
}

gboolean ServerHandler::on_message(GstBus* /*bus*/, GstMessage* message, gpointer user_data) {
    auto* self = static_cast<ServerHandler*>(user_data);

    switch (GST_MESSAGE_TYPE(message)) {
        case GST_MESSAGE_ERROR: {
            GError* err = nullptr;
            gchar* debug = nullptr;
            gst_message_parse_error(message, &err, &debug);

            console_logger->error("Error from {}: {}",
                GST_OBJECT_NAME(message->src),
                err ? err->message : "Unknown error");

            self->send_deactivation_message();

            if (err) g_error_free(err);
            if (debug) g_free(debug);

            // Graceful shutdown — let destructors run
            self->request_shutdown(1);
            break;
        }
        case GST_MESSAGE_EOS: {
            console_logger->error("End-Of-Stream reached from {}",
                GST_OBJECT_NAME(message->src));

            self->send_deactivation_message();

            // Graceful shutdown
            self->request_shutdown(1);
            break;
        }
        default:
            break;
    }

    return TRUE;
}

GstFlowReturn ServerHandler::new_sample(GstElement* appsink, gpointer user_data) {
    auto* self = static_cast<ServerHandler*>(user_data);

    GstSample* sample = gst_app_sink_pull_sample(GST_APP_SINK(appsink));
    if (!sample) return GST_FLOW_OK;

    self->last_frame_time_ = now_seconds();

    // Take a single timestamp for this frame (instead of calling utc_timestamp() 3 times)
    std::string ts = utc_timestamp();

    GstBuffer* buf = gst_sample_get_buffer(sample);
    GstMapInfo mapinfo;

    if (gst_buffer_map(buf, &mapinfo, GST_MAP_READ)) {
        double current_time = now_seconds();

        if (current_time - self->interval_ <= 1.25 &&
            self->frame_counter_ <= self->fps_) {

            // Pass JPEG data directly as string_view-like reference
            // (RK_MSG_COPY means librdkafka copies it, so our reference is safe)
            std::string value(reinterpret_cast<const char*>(mapinfo.data), mapinfo.size);

            nlohmann::json internal_ts = {
                {self->service_title_ + "In", ts},
                {self->service_title_ + "Out", ts}
            };

            nlohmann::json timestamp = {
                {"mediaServerOut", ts}
            };

            nlohmann::json headers = {
                {"sourceDetails", self->source_details_},
                {"internalProcessTimeStamp", internal_ts.dump()},
                {"timeStamp", timestamp.dump()}
            };

            kafkaHandler->produce_data(
                self->topic_,
                value,
                config.SERVICE_NAME,
                headers,
                self->partition_
            );

            self->frame_counter_++;

        } else if (current_time - self->interval_ > 1.0) {
            self->interval_ = current_time;
            self->aggregate_count_ += self->frame_counter_;
            self->frame_counter_ = 0;
        }

        if (current_time - self->start_time_ > 5.0) {
            console_logger->debug("{} frames uploaded in last 5 seconds",
                self->aggregate_count_);
            self->start_time_ = current_time;
            self->aggregate_count_ = 0;
        }

        gst_buffer_unmap(buf, &mapinfo);
    }

    gst_sample_unref(sample);
    return GST_FLOW_OK;
}

void ServerHandler::run_pipeline() {
    std::string pipeline_cmd = create_gstreamer_pipeline();
    console_logger->debug("{}", pipeline_cmd);

    // Healthcheck timer (every 60s, mirrors Python APScheduler)
    g_timeout_add_seconds(60, ServerHandler::healthcheck_callback, this);

    GError* error = nullptr;
    pipeline_ = gst_parse_launch(pipeline_cmd.c_str(), &error);
    if (!pipeline_ || error) {
        console_logger->error("Failed to create pipeline: {}",
            error ? error->message : "unknown error");
        if (error) g_error_free(error);
        return;
    }

    GstElement* appsink = gst_bin_get_by_name(GST_BIN(pipeline_), "sink");
    if (appsink) {
        g_signal_connect(appsink, "new-sample",
            G_CALLBACK(ServerHandler::new_sample), this);
        gst_object_unref(appsink);
    }

    gst_element_set_state(pipeline_, GST_STATE_PLAYING);

    loop_ = g_main_loop_new(nullptr, FALSE);
    GstBus* bus = gst_element_get_bus(pipeline_);
    gst_bus_add_watch(bus, ServerHandler::on_message, this);
    gst_object_unref(bus);

    g_main_loop_run(loop_);

    // Graceful cleanup — destructors will run, Kafka will flush
    console_logger->info("Pipeline shutting down...");
    gst_element_set_state(pipeline_, GST_STATE_NULL);
    gst_object_unref(pipeline_);
    pipeline_ = nullptr;
    g_main_loop_unref(loop_);
    loop_ = nullptr;

    if (exit_code_ != 0) {
        // Let main() return and destructors run before exiting
        // The caller (main) should check the exit code
        console_logger->error("Exiting with code {}", exit_code_);
    }
}
