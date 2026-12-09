// C++20 实时网关主体（docs/data/v1.2-5-realtime.md §3）。
//
// 【文件导读】
// 解决什么问题：浏览器想「实时」知道有新私信 / 通知 / 接头 / 信号变化，但不能让每个浏览器都去轮询 TS 主服务。
// 本网关维持大量 WebSocket 长连接，把 TS 主服务发出的「瘦事件」（只含类型与不透明 ID）按 userId 推给在线连接。
//
// 整体链路（从左到右）：
//   TS 主服务 ──① 签发一次性票据：SET gs:rt:ticket:<sha256(票据)> {u,s} EX 30──▶ Redis
//   浏览器    ──② new WebSocket(url, ["gs.v1", "tk.<票据>"])────────────────▶ 本网关 /rt
//   本网关    ──③ GETDEL 票据键 + EXISTS 会话键 校验身份 ─────────────────────▶ Redis
//   TS 主服务 ──④ PUBLISH gs:rt:evt / gs:rt:kick ──▶ Redis ──SUBSCRIBE──▶ 本网关订阅线程
//   本网关    ──⑤ 按 to 列表查连接表，把白名单重拼的下行帧扇出给浏览器
//
// 本头文件只暴露一个极薄的 Gateway 外壳（Pimpl），真正逻辑全部在 gateway.cpp 的 Gateway::Impl。
// 建议阅读顺序：main.cpp → 本文件 → gateway.cpp（Impl 构造 → installRoutes 的 upgrade/open/message/close
// → completeUpgrade → fanout / kick → revalidateSessions → onTick / beginShutdown → run）
// → registry.hpp → redis_bridge.* → event.* / protocol.* → sha256.* / health_probe.*。
//
// 线程边界（面试高频）：
//   1. 事件循环线程（main）：uWS/uSockets Reactor，epoll_wait/kevent 驱动全部非阻塞 socket；
//      连接表、所有 send/end/upgrade 只在这里发生 → 连接表无锁。
//   2. Redis 工作线程（RedisWorker）：握手 GETDEL/EXISTS、5 分钟批量复验。
//   3. 订阅线程（EventSubscriber）：SUBSCRIBE 阻塞读 + 载荷解析。
//   2、3 产生的结果一律经 uWS::Loop::defer（加锁入队 + 唤醒 eventfd/kqueue user event）回到 1。
//
// 名词速览（首次出现）：
//   - Reactor / 事件循环：一个线程在 while 循环里调用 epoll_wait（Linux）/ kevent（macOS）等待「哪些 socket 可读可写」，
//     就绪后逐个调用对应回调；所有回调都在这同一个线程里串行执行，所以回调里绝不能做阻塞操作。
//   - uSockets：uWS 底层的 C 库，封装了 epoll/kqueue、非阻塞 socket、定时器；uWebSockets（uWS）在它之上实现 HTTP 与 WebSocket。
#pragma once

#include <memory>

#include "config.hpp"

namespace gs {

// Pimpl 编译防火墙：uWS 是 header-only 且 v20.81.0 的 HttpCache.h 含非 inline 函数定义（time_ms），
// 多个翻译单元包含 <App.h> 会触发 ODR 重复符号。把全部 uWS 类型收进 gateway.cpp 这唯一的 TU，
// 同时让 main.cpp 等调用方与 uWS/Redis 头文件彻底解耦、加快增量编译。
//
// 概念补充：
//   - Pimpl（pointer to implementation）：公开类只持有一个指向「不完整类型 Impl」的指针，Impl 的定义藏在 .cpp 里；
//     调用方看不到也不需要包含 Impl 依赖的任何头文件。
//   - ODR（One Definition Rule）：同一个非 inline 函数在整个程序里只能有一个定义；头文件里写了非 inline 函数体，
//     被两个 .cpp 包含就会在链接期报「重复定义」。
//   - TU（翻译单元）：一个 .cpp 连同它 #include 展开后的全部内容，编译器一次编译一个 TU。
//
// 所有权与线程：Gateway 由 main() 在栈上创建，只在主线程（即事件循环线程）构造、run、析构；不可拷贝。
class Gateway {
 public:
  // 构造：读入配置，创建 uWS App、Redis 工作线程池与订阅线程，并注册全部路由（此时还未监听端口）。
  // 注意：订阅线程在构造期间就已启动，事件可能早于 run() 到达，它们会先排进事件循环的 defer 队列。
  explicit Gateway(Config config);
  // 析构：定义在 gateway.cpp（此处 Impl 还是不完整类型，unique_ptr<Impl> 的析构必须在能看到 Impl 定义的地方生成）。
  ~Gateway();
  Gateway(const Gateway&) = delete;
  Gateway& operator=(const Gateway&) = delete;

  // 监听并阻塞运行事件循环，直到优雅停机完成；监听失败返回 false
  // 运行线程：调用者线程（main），该线程即成为事件循环线程。
  bool run();

  // 由信号处理函数置位（async-signal-safe：只写 lock-free atomic），事件循环里的定时器轮询它
  // async-signal-safe：信号可能在任意指令处打断主线程，处理函数里只能做「不会与被打断代码冲突」的操作，
  // 例如写 lock-free 原子变量；不能加锁、不能 malloc、不能写日志。
  static void requestStopFromSignal() noexcept;

  // 显式释放主线程 uWS Loop（须在 Gateway 析构之后调用），让 LeakSanitizer 在退出前看到干净的堆
  static void releaseEventLoop();

 private:
  // 前向声明：完整定义在 gateway.cpp
  class Impl;
  // 唯一所有者：Gateway 析构时 Impl 随之析构（先停线程，再释放 uWS App）
  std::unique_ptr<Impl> impl_;
};

}  // namespace gs
