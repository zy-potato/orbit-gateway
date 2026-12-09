// 【文件导读】config.cpp —— 环境变量读取与校验。
// 原则：任何非法值都回落到安全默认值而不是让进程崩溃；不读 .env 文件，配置全部由容器编排注入。
// 阅读顺序：env → envInt → parseOrigins → loadConfigFromEnv。
#include "config.hpp"

#include <charconv>
#include <cstdlib>
#include <optional>

#include "protocol.hpp"

namespace gs {
namespace {

// 未配置 GS_ALLOWED_ORIGINS 时的默认白名单：只放行本机前端开发端口（5173 为 Vite 开发服务器，5199 为 Playwright E2E 独占的开发服务器端口）
constexpr std::string_view kDefaultOrigins =
    "http://localhost:5173,http://127.0.0.1:5173,http://localhost:5199,http://127.0.0.1:5199";

// 读取环境变量；未设置或为空字符串时返回 nullopt。
// 返回的 string_view 指向进程环境区内存，在进程内不修改环境变量的前提下一直有效。
std::optional<std::string_view> env(const char* name) {
  const char* v = std::getenv(name);
  if (v == nullptr || *v == '\0') return std::nullopt;
  return std::string_view{v};
}

// 读取整数型环境变量并做严格校验：必须整串都是数字、无前后缀、且在 [minValue, maxValue] 内，否则返回 fallback。
// std::from_chars（C++17）：不依赖 locale、不分配内存、不抛异常的数字解析；ec 为错误码，ptr 指向解析停止的位置。
template <typename Int>
Int envInt(const char* name, Int fallback, Int minValue, Int maxValue) {
  const auto raw = env(name);
  if (!raw) return fallback;
  Int out{};
  const auto [ptr, ec] = std::from_chars(raw->data(), raw->data() + raw->size(), out);
  // ptr 没走到末尾说明有多余字符（如 "80abc"），一并视为非法
  if (ec != std::errc{} || ptr != raw->data() + raw->size() || out < minValue || out > maxValue) return fallback;
  return out;
}

}  // namespace

// 以 ',' 为分隔逐段切分（string_view 窗口滑动，不分配），每段规范化后放入集合；空段（如 ",,"）被丢弃。
std::unordered_set<std::string> parseOrigins(std::string_view raw) {
  std::unordered_set<std::string> out;
  while (!raw.empty()) {
    const auto comma = raw.find(',');
    // comma 为 npos 时 substr 取到末尾
    const auto part = raw.substr(0, comma);
    if (auto norm = protocol::normalizeOrigin(part); !norm.empty()) out.insert(std::move(norm));
    if (comma == std::string_view::npos) break;
    raw.remove_prefix(comma + 1);
  }
  return out;
}

// 逐项读取环境变量。各项的取值范围即安全边界，例如单用户连接数最多 64、复验周期 5s–1 天。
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
