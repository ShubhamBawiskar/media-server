#include "media_source_handler.h"
#include "config.h"
#include "core/logger/logger.h"

extern "C" {
#include <libavformat/avformat.h>
#include <libavcodec/avcodec.h>
}

#include <sstream>
#include <iomanip>
#include <stdexcept>
#include <algorithm>

// URL-encode a string (mirrors Python's urllib.parse.quote with safe="")
static std::string url_encode(const std::string& value) {
    std::ostringstream encoded;
    encoded.fill('0');
    encoded << std::hex;

    for (unsigned char c : value) {
        if (std::isalnum(c) || c == '-' || c == '_' || c == '.' || c == '~') {
            encoded << c;
        } else {
            encoded << '%' << std::setw(2) << std::uppercase << static_cast<int>(c);
        }
    }
    return encoded.str();
}

// Safe string extraction from JSON
static std::string safe_string(const nlohmann::json& val) {
    if (val.is_string()) return val.get<std::string>();
    if (val.is_number_integer()) return std::to_string(val.get<int64_t>());
    if (val.is_number_float()) return std::to_string(val.get<double>());
    if (val.is_null()) return "";
    return val.dump();
}

MediaSourceHandler::MediaSourceHandler() {
    source_details = {
        {"sourceId",   config.SOURCE_ID},
        {"sourceName", config.SOURCE_NAME},
        {"sourceLink", parse_source_link(
            safe_string(config.SOURCE_SETTINGS.value("SOURCE_USERNAME", nlohmann::json(""))),
            safe_string(config.SOURCE_SETTINGS.value("SOURCE_PASSWORD", nlohmann::json(""))),
            safe_string(config.SOURCE_SETTINGS.value("SOURCE_URL", nlohmann::json("")))
        )},
        {"sourceType", [&]() {
            std::string t = safe_string(config.SOURCE_SETTINGS.value("SOURCE_TYPE", nlohmann::json("")));
            std::transform(t.begin(), t.end(), t.begin(), ::toupper);
            return t;
        }()},
        {"fps",        safe_string(config.SOURCE_SETTINGS.value("SOURCE_FPS", nlohmann::json("5")))},
        {"sourceParameters", {
            {"width",  safe_string(config.SOURCE_SETTINGS.value("SOURCE_FRAME_WIDTH", nlohmann::json("1920")))},
            {"height", safe_string(config.SOURCE_SETTINGS.value("SOURCE_FRAME_HEIGHT", nlohmann::json("1080")))}
        }},
        {"location",   safe_string(config.SOURCE_SETTINGS.value("SOURCE_LOCATION_NAME", nlohmann::json("")))}
    };
}

void MediaSourceHandler::fetch_source_details() {
    std::string link = source_details.value("sourceLink", "");
    std::string trimmed = link;
    trimmed.erase(0, trimmed.find_first_not_of(" \t\n\r"));

    // Use libavformat directly instead of shelling out to ffprobe
    AVFormatContext* fmt_ctx = nullptr;
    AVDictionary* opts = nullptr;

    // Set RTSP transport to TCP for RTSP streams (mirrors ffprobe -rtsp_transport tcp)
    if (trimmed.rfind("rtsp", 0) == 0) {
        av_dict_set(&opts, "rtsp_transport", "tcp", 0);
    }

    // Set a timeout (in microseconds) to avoid hanging
    av_dict_set(&opts, "analyzeduration", "5000000", 0);
    av_dict_set(&opts, "probesize", "5000000", 0);

    int ret = avformat_open_input(&fmt_ctx, link.c_str(), nullptr, &opts);
    if (opts) av_dict_free(&opts);

    if (ret < 0) {
        char errbuf[256];
        av_strerror(ret, errbuf, sizeof(errbuf));
        console_logger->error("Failed to open input: {}", errbuf);
        return;
    }

    ret = avformat_find_stream_info(fmt_ctx, nullptr);
    if (ret < 0) {
        char errbuf[256];
        av_strerror(ret, errbuf, sizeof(errbuf));
        console_logger->error("Failed to find stream info: {}", errbuf);
        avformat_close_input(&fmt_ctx);
        return;
    }

    // Find the first video stream
    std::string codec_name;
    for (unsigned int i = 0; i < fmt_ctx->nb_streams; i++) {
        if (fmt_ctx->streams[i]->codecpar->codec_type == AVMEDIA_TYPE_VIDEO) {
            const AVCodecDescriptor* desc = avcodec_descriptor_get(
                fmt_ctx->streams[i]->codecpar->codec_id);
            if (desc) {
                codec_name = desc->name;
            }
            break;
        }
    }

    avformat_close_input(&fmt_ctx);

    if (!codec_name.empty()) {
        std::string codec = validate_codec(codec_name);
        source_details["codec"] = codec;
    } else {
        console_logger->error("No video stream found in source");
    }
}

std::string MediaSourceHandler::validate_codec(const std::string& codec) {
    if (codec == "avc" || codec == "h264") {
        return "h264";
    }
    return "h265";
}

std::string MediaSourceHandler::parse_source_link(const std::string& username,
                                                    const std::string& password,
                                                    const std::string& link) {
    std::string trimmed = link;
    trimmed.erase(0, trimmed.find_first_not_of(" \t\n\r"));

    if (trimmed.rfind("rtsp", 0) == 0) {
        std::string after_scheme = link.substr(link.find("//") + 2);
        std::string cleaned = after_scheme;
        for (auto& c : cleaned) {
            if (c == '&') c = '/';
        }
        return "rtsp://" + url_encode(username) + ":" + url_encode(password) + "@" + cleaned;
    } else if (trimmed.rfind("rtmp", 0) == 0) {
        std::string result = link;
        for (auto& c : result) {
            if (c == '&') c = '/';
        }
        return result;
    }

    throw std::runtime_error("method not found");
}
