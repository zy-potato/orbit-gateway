// Redis 桥接层：把所有「可能阻塞」的 Redis I/O 挪出事件循环线程。
//
// Reactor 模型约束：uWS/uSockets 是单线程 epoll(Linux)/kqueue(macOS) 事件循环，
// 循环线程里任何一次同步网络往返都会卡住全部连接的读写与心跳。因此：
//   - RedisWorker：jthread 工作线程池 + 有界任务队列，承接握手期 GETDEL/EXISTS 与 5 分钟批量复验；
//   - EventSubscriber：独立 jthread 持有 redis-plus-plus Subscriber 做 SUBSCRIBE 阻塞读。
// 两者都不碰任何 socket，结果统一经调用方注入的回调（生产里是 uWS::Loop::defer）投递回循环线程。
#pragma once

#include <condition_variable>
#include <cstddef>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <stop_token>
#include <string>
#include <thread>
#include <vector>

#include <sw/redis++/redis++.h>

#include "event.hpp"

namespace gs {

class RedisWorker {
 public:
  using Job = std::function<void(sw::redis::Redis&)>;

  RedisWorker(const std::string& redisUrl, std::size_t threads, std::size_t maxQueue);
  ~RedisWorker();
  RedisWorker(const RedisWorker&) = delete;
  RedisWorker& operator=(const RedisWorker&) = delete;

  // 非阻塞投递；队列满（Redis 变慢导致积压）或已停机时返回 false，由调用方降级为 503，防止内存无限堆积
  [[nodiscard]] bool post(Job job);
  // 只发停止信号、不等待（可在事件循环线程调用，不阻塞 Reactor）
  void requestStop() noexcept;
  // 通知全部工作线程退出并 join；未执行的任务随队列析构释放
  void stop();

 private:
  void run(std::stop_token st);

  sw::redis::Redis redis_;  // redis-plus-plus 自带线程安全连接池，多个工作线程共享
  std::size_t maxQueue_;
  std::mutex mu_;
  std::condition_variable_any cv_;  // _any 版本才能配合 stop_token 被 request_stop() 唤醒
  std::deque<Job> queue_;
  std::vector<std::jthread> threads_;  // 析构顺序：最后声明 → 最先析构 → 先 join 线程，再销毁它们引用的队列与连接池
};

class EventSubscriber {
 public:
  struct Handlers {
    std::function<void(Event&&)> onEvent;
    std::function<void(Kick&&)> onKick;
    std::function<void(bool connected)> onState;
  };

  EventSubscriber(std::string redisUrl, std::string eventChannel, std::string kickChannel, Handlers handlers);
  ~EventSubscriber();
  EventSubscriber(const EventSubscriber&) = delete;
  EventSubscriber& operator=(const EventSubscriber&) = delete;

  void requestStop() noexcept;
  void stop();

 private:
  void run(std::stop_token st);

  std::string redisUrl_;
  std::string eventChannel_;
  std::string kickChannel_;
  Handlers handlers_;
  std::jthread thread_;  // 最后声明：析构时先 request_stop + join，再销毁上面的成员
};

}  // namespace gs
