#include "config.hpp"

#include <charconv>
#include <cstdlib>
#include <optional>

#include "protocol.hpp"

namespace gs {
namespace {

constexpr std::string_view kDefaultOrigins =
    "http://localhost:5173,http://127.0.0.1:5173,http://localhost:5199,http://127.0.0.1:5199";

std::optional<std::string_view> env(const char* name) {
  const char* v = std::getenv(name);
  if (v == nullptr || *v == '\0') return std::nullopt;
  return std::string_view{v};
}

template <typename Int>
Int envInt(const char* name, Int fallback, Int minValue, Int maxValue) {
  const auto raw = env(name);
  if (!raw) return fallback;
  Int out{};
  const auto [ptr, ec] = std::from_chars(raw->data(), raw->data() + raw->size(), out);
  if (ec != std::errc{} || ptr != raw->data() + raw->size() || out < minValue || out > maxValue) return fallback;
  return out;
}

}  // namespace

std::unordered_set<std::string> parseOrigins(std::string_view raw) {
  std::unordered_set<std::string> out;
  while (!raw.empty()) {
    const auto comma = raw.find(',');
    const auto part = raw.substr(0, comma);
    if (auto norm = protocol::normalizeOrigin(part); !norm.empty()) out.insert(std::move(norm));
    if (comma == std::string_view::npos) break;
    raw.remove_prefix(comma + 1);
  }
  return out;
}

Config loadConfigFromEnv() {
  Config c;
  c.port = envInt<std::uint16_t>("GS_RT_PORT", 8788, 1, 65535);
  if (auto v = env("GS_RT_REDIS_URL")) c.redisUrl = std::string{*v};
  if (auto v = env("GS_RT_CHANNEL_PREFIX")) c.channelPrefix = std::string{*v};
  c.allowedOrigins = parseOrigins(env("GS_ALLOWED_ORIGINS").value_or(kDefaultOrigins));
  c.maxConns = envInt<std::size_t>("GS_RT_MAX_CONNS", 10000, 1, 1'000'000);
  c.maxPerUser = envInt<std::size_t>("GS_RT_MAX_PER_USER", 5, 1, 64);
  c.revalidateEvery = std::chrono::seconds{envInt<long>("GS_RT_REVALIDATE_SEC", 300, 5, 86400)};
  return c;
}

}  // namespace gs
