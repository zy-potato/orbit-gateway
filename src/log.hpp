// 极简结构化日志：单行写 stderr（容器日志由 Docker 收集）。
//
// 零敏感日志红线（§1.2）：调用方只允许传入连接数、关闭码、错误类别等聚合信息；
// 票据、会话哈希、userId 及任何业务 ID 一律不得进入日志。
#pragma once

#include <chrono>
#include <cstdio>
#include <ctime>
#include <mutex>
#include <string_view>

namespace gs::log {

inline std::mutex& sinkMutex() {
  static std::mutex m;
  return m;
}

inline void write(std::string_view level, std::string_view msg) {
  const auto now = std::chrono::system_clock::now();
  const auto secs = std::chrono::system_clock::to_time_t(now);
  std::tm tm{};
  gmtime_r(&secs, &tm);
  char ts[32];
  std::strftime(ts, sizeof ts, "%Y-%m-%dT%H:%M:%SZ", &tm);
  // 多线程（事件循环 / 订阅 / Redis 工作线程）共用 stderr：加锁保证整行原子输出不交错
  std::lock_guard lock{sinkMutex()};
  std::fprintf(stderr, "%s %.*s gs-realtime %.*s\n", ts, static_cast<int>(level.size()), level.data(),
               static_cast<int>(msg.size()), msg.data());
}

inline void info(std::string_view msg) { write("INFO", msg); }
inline void warn(std::string_view msg) { write("WARN", msg); }
inline void error(std::string_view msg) { write("ERROR", msg); }

}  // namespace gs::log
