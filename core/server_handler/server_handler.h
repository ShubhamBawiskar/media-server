#pragma once

#include <string>
#include <ctime>
#include <csignal>
#include <nlohmann/json.hpp>
#include <gst/gst.h>

class ServerHandler {
public:
    explicit ServerHandler(nlohmann::json source_details);
    ~ServerHandler();

    // Non-copyable
    ServerHandler(const ServerHandler&) = delete;
    ServerHandler& operator=(const ServerHandler&) = delete;

    std::string create_gstreamer_pipeline() const;
    void run_pipeline();

    // Static GStreamer callbacks (need access to instance via user_data)
    static gboolean on_message(GstBus* bus, GstMessage* message, gpointer user_data);
    static GstFlowReturn new_sample(GstElement* appsink, gpointer user_data);
    static gboolean healthcheck_callback(gpointer user_data);

private:
    void perform_source_healthcheck();
    void send_deactivation_message();
    void request_shutdown(int exit_code);

    nlohmann::json source_details_;
    std::string source_details_serialized_;  // Pre-serialized (never changes)
    std::string service_title_;              // Cached title_case(SERVICE_NAME)
    std::string topic_;
    int partition_;

    double start_time_;
    double last_image_saved_on_;
    int frame_counter_;
    int fps_;
    double interval_;
    int aggregate_count_;
    double last_frame_time_;

    GMainLoop* loop_;
    GstElement* pipeline_;  // Track for cleanup
    int exit_code_;         // For graceful shutdown
};
