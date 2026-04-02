#pragma once

#include <string>
#include <nlohmann/json.hpp>

class MediaSourceHandler {
public:
    MediaSourceHandler();

    void fetch_source_details();
    std::string validate_codec(const std::string& codec);
    std::string parse_source_link(const std::string& username,
                                   const std::string& password,
                                   const std::string& link);

    nlohmann::json source_details;
};
