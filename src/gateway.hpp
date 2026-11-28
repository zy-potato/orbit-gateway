// C++20 实时网关主体（docs/data/v1.2-5-realtime.md §3）。
//
// 线程边界（面试高频）：
//   1. 事件循环线程（main）：uWS/uSockets Reactor，epoll_wait/kevent 驱动全部非阻塞 socket；
//      连接表、所有 send/end/upgrade 只在这里发生 → 连接表无锁。
//   2. Redis 工作线程（RedisWorker）：握手 GETDEL/EXISTS、5 分钟批量复验。
//   3. 订阅线程（EventSubscriber）：SUBSCRIBE 阻塞读 + 载荷解析。
//   2、3 产生的结果一律经 uWS::Loop::defer（加锁入队 + 唤醒 eventfd/kqueue user event）回到 1。
#pragma once

#include <memory>

#include "config.hpp"

namespace gs {

// Pimpl 编译防火墙：uWS 是 header-only 且 v20.81.0 的 HttpCache.h 含非 inline 函数定义（time_ms），
// 多个翻译单元包含 <App.h> 会触发 ODR 重复符号。把全部 uWS 类型收进 gateway.cpp 这唯一的 TU，
// 同时让 main.cpp 等调用方与 uWS/Redis 头文件彻底解耦、加快增量编译。
class Gateway {
 public:
  explicit Gateway(Config config);
  ~Gateway();
  Gateway(const Gateway&) = delete;
  Gateway& operator=(const Gateway&) = delete;

  // 监听并阻塞运行事件循环，直到优雅停机完成；监听失败返回 false
  bool run();

  // 由信号处理函数置位（async-signal-safe：只写 lock-free atomic），事件循环里的定时器轮询它
  static void requestStopFromSignal() noexcept;

  // 显式释放主线程 uWS Loop（须在 Gateway 析构之后调用），让 LeakSanitizer 在退出前看到干净的堆
  static void releaseEventLoop();

 private:
  class Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace gs
