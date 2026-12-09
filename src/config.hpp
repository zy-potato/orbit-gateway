// 网关运行配置（docs/data/v1.2-5-realtime.md §3.2）：只读进程环境变量，不读任何 .env 文件。
//
// 【文件导读】Config 是启动时一次性读入、之后只读的配置结构；loadConfigFromEnv 负责从环境变量填充并做范围校验，
// parseOrigins 把逗号分隔的 Origin 列表解析成规范化集合（单测直接覆盖它）。
// 在链路中的位置：main.cpp 读配置 → 传给 Gateway（握手 Origin 白名单、容量、频道名、复验周期）与健康探针（端口）。
#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <unordered_set>

namespace gs {

// 全部字段都有安全默认值；环境变量非法或越界时回落默认值（见 config.cpp 的 envInt）。
// 线程：构造完成后只读，可被任意线程安全读取。
struct Config {
  // 监听端口（GS_RT_PORT）
  std::uint16_t port = 8788;
  // Redis 地址（GS_RT_REDIS_URL），默认指向 docker compose 内的 redis 服务
  std::string redisUrl = "redis://redis:6379/0";
  // Pub/Sub 频道前缀（GS_RT_CHANNEL_PREFIX），须与 TS 主服务一致
  std::string channelPrefix = "gs:rt";
  // 已规范化（去尾斜杠、转小写）的 Origin 白名单
  std::unordered_set<std::string> allowedOrigins;
  // 全进程连接上限（含正在握手的）与单用户连接上限
  std::size_t maxConns = 10000;
  std::size_t maxPerUser = 5;
  // 会话批量复验周期：契约固定 5 分钟；GS_RT_REVALIDATE_SEC 仅供本机 ASan/集成测试缩短
  std::chrono::seconds revalidateEvery{300};

  // 事件频道与踢线频道的完整名字，如 gs:rt:evt / gs:rt:kick
  [[nodiscard]] std::string eventChannel() const { return channelPrefix + ":evt"; }
  [[nodiscard]] std::string kickChannel() const { return channelPrefix + ":kick"; }
};

// 解析逗号分隔的 Origin 列表（与 TS 主服务 GS_ALLOWED_ORIGINS 同口径）
// 每段经 protocol::normalizeOrigin 规范化，空段丢弃；返回去重后的集合。
std::unordered_set<std::string> parseOrigins(std::string_view raw);

// 从进程环境变量构造 Config（主线程启动时调用一次）。
Config loadConfigFromEnv();

}  // namespace gs
