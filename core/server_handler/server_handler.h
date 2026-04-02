#pragma once

#include <string>
#include <ctime>
#include <nlohmann/json.hpp>
#include <gst/gst.h>

class ServerHandler {
public:
    explicit ServerHandler(nlohmann::json source_details);

    std::string create_gstreamer_pipeline();
    void run_pipeline();

    // Static GStreamer callbacks (need access to instance via user_data)
    static gboolean on_message(GstBus* bus, GstMessage* message, gpointer user_data);
    static GstFlowReturn new_sample(GstElement* appsink, gpointer user_data);
    static gboolean healthcheck_callback(gpointer user_data);

private:
    void perform_source_healthcheck();

    nlohmann::json source_details_;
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
};
