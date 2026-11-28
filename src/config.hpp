// 网关运行配置（docs/data/v1.2-5-realtime.md §3.2）：只读进程环境变量，不读任何 .env 文件。
#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <unordered_set>

namespace gs {

struct Config {
  std::uint16_t port = 8788;
  std::string redisUrl = "redis://redis:6379/0";
  std::string channelPrefix = "gs:rt";
  // 已规范化（去尾斜杠、转小写）的 Origin 白名单
  std::unordered_set<std::string> allowedOrigins;
  std::size_t maxConns = 10000;
  std::size_t maxPerUser = 5;
  // 会话批量复验周期：契约固定 5 分钟；GS_RT_REVALIDATE_SEC 仅供本机 ASan/集成测试缩短
  std::chrono::seconds revalidateEvery{300};

  [[nodiscard]] std::string eventChannel() const { return channelPrefix + ":evt"; }
  [[nodiscard]] std::string kickChannel() const { return channelPrefix + ":kick"; }
};

// 解析逗号分隔的 Origin 列表（与 TS 主服务 GS_ALLOWED_ORIGINS 同口径）
std::unordered_set<std::string> parseOrigins(std::string_view raw);

Config loadConfigFromEnv();

}  // namespace gs
