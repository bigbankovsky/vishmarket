#pragma once

#include <chrono>
#include <cstdlib>
#include <random>
#include <sstream>
#include <string>

namespace vyshmarket {

inline std::string get_env(const char* key, const std::string& fallback) {
    const char* val = std::getenv(key);
    return (val && *val) ? std::string(val) : fallback;
}

inline std::string generate_uuid_v4() {
    static thread_local std::mt19937_64 rng{std::random_device{}()};
    std::uniform_int_distribution<uint64_t> dist;
    uint64_t a = dist(rng);
    uint64_t b = dist(rng);

    a = (a & 0xFFFFFFFFFFFF0FFFULL) | 0x0000000000004000ULL;
    b = (b & 0x3FFFFFFFFFFFFFFFULL) | 0x8000000000000000ULL;

    std::ostringstream oss;
    oss << std::hex;
    oss.width(8); oss.fill('0'); oss << ((a >> 32) & 0xFFFFFFFFULL) << "-";
    oss.width(4); oss.fill('0'); oss << ((a >> 16) & 0xFFFFULL) << "-";
    oss.width(4); oss.fill('0'); oss << (a & 0xFFFFULL) << "-";
    oss.width(4); oss.fill('0'); oss << ((b >> 48) & 0xFFFFULL) << "-";
    oss.width(12); oss.fill('0'); oss << (b & 0xFFFFFFFFFFFFULL);
    return oss.str();
}

} 
