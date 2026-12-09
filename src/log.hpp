// 极简结构化日志：单行写 stderr（容器日志由 Docker 收集）。
//
// 零敏感日志红线（§1.2）：调用方只允许传入连接数、关闭码、错误类别等聚合信息；
// 票据、会话哈希、userId 及任何业务 ID 一律不得进入日志。
//
// 【文件导读】格式：`<UTC 时间> <级别> gs-realtime <消息>`。header-only（全部 inline 函数），任何线程都可调用。
#pragma once

#include <chrono>
#include <cstdio>
#include <ctime>
#include <mutex>
#include <string_view>

namespace gs::log {

// 进程内唯一的输出锁。函数内 static 变量（Meyers 单例）：首次调用时构造，C++11 起保证构造线程安全；
// inline 函数里的 static 在所有翻译单元中是同一个对象。
inline std::mutex& sinkMutex() {
  static std::mutex m;
  return m;
}

// 写一行日志。线程安全；时间格式化在锁外完成，锁只保护一次 fprintf。
// gmtime_r：可重入（线程安全）的 UTC 时间转换，非 _r 版本使用全局缓冲区，多线程下不安全。
inline void write(std::string_view level, std::string_view msg) {
  const auto now = std::chrono::system_clock::now();
  const auto secs = std::chrono::system_clock::to_time_t(now);
  std::tm tm{};
  gmtime_r(&secs, &tm);
  char ts[32];
  std::strftime(ts, sizeof ts, "%Y-%m-%dT%H:%M:%SZ", &tm);
  // 多线程（事件循环 / 订阅 / Redis 工作线程）共用 stderr：加锁保证整行原子输出不交错
  // "%.*s"：按给定长度打印，string_view 不保证以 '\0' 结尾，不能直接用 "%s"
  std::lock_guard lock{sinkMutex()};
  std::fprintf(stderr, "%s %.*s gs-realtime %.*s\n", ts, static_cast<int>(level.size()), level.data(),
               static_cast<int>(msg.size()), msg.data());
}

// 三个级别的便捷入口
inline void info(std::string_view msg) { write("INFO", msg); }
inline void warn(std::string_view msg) { write("WARN", msg); }
inline void error(std::string_view msg) { write("ERROR", msg); }

}  // namespace gs::log
