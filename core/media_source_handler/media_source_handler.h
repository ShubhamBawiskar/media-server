#pragma once

#include <string>
#include <nlohmann/json.hpp>

class MediaSourceHandler {
public:
    MediaSourceHandler();

    void fetch_source_details();

    nlohmann::json source_details;

private:
    static std::string validate_codec(const std::string& codec);
    static std::string parse_source_link(const std::string& username,
                                          const std::string& password,
                                          const std::string& link);
};
