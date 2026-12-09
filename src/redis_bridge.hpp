// Redis 桥接层：把所有「可能阻塞」的 Redis I/O 挪出事件循环线程。
//
// Reactor 模型约束：uWS/uSockets 是单线程 epoll(Linux)/kqueue(macOS) 事件循环，
// 循环线程里任何一次同步网络往返都会卡住全部连接的读写与心跳。因此：
//   - RedisWorker：jthread 工作线程池 + 有界任务队列，承接握手期 GETDEL/EXISTS 与 5 分钟批量复验；
//   - EventSubscriber：独立 jthread 持有 redis-plus-plus Subscriber 做 SUBSCRIBE 阻塞读。
// 两者都不碰任何 socket，结果统一经调用方注入的回调（生产里是 uWS::Loop::defer）投递回循环线程。
//
// 【文件导读】
// 在链路中的位置：gateway.cpp ──post(任务)──▶ RedisWorker ──▶ Redis；Redis ──PUBLISH──▶ EventSubscriber ──回调──▶ gateway.cpp。
// 主要类型：RedisWorker（生产者-消费者线程池）、EventSubscriber（单订阅线程 + 断线重连）。
// 建议阅读顺序：RedisWorker 接口 → redis_bridge.cpp 的 post / run → EventSubscriber::run。
//
// 概念速览（首次出现）：
//   - redis-plus-plus（sw::redis）：基于 hiredis 的 C++ Redis 客户端；sw::redis::Redis 对象内部带连接池，
//     多线程同时调用时各自从池里借连接，因此一个对象可被多个线程共享。
//   - std::jthread（C++20）：析构时自动 request_stop() + join() 的线程；并自带一个 std::stop_source。
//   - std::stop_token：线程函数拿到的「是否被请求停止」只读令牌，可配合 condition_variable_any 在等待中被唤醒。
//   - std::condition_variable_any：条件变量，可与任意锁类型配合，并支持带 stop_token 的 wait 重载。
//   - SUBSCRIBE：Redis Pub/Sub 订阅命令；执行后该连接只能接收推送消息，不能再发普通命令，所以订阅要用专用连接。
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

// Redis 工作线程池：多个线程从同一个有界 FIFO 队列取任务执行（经典生产者-消费者）。
// 生产者：事件循环线程（post）；消费者：threads 个 jthread（run）。
// 所有权：由 Gateway::Impl 通过 unique_ptr 独占；析构时 stop() 并 join 全部线程。
// 线程安全：post / requestStop 可从任意线程调用；任务本身在工作线程执行，只能访问 Redis 与按值捕获的数据。
class RedisWorker {
 public:
  // 任务类型：拿到共享的 Redis 客户端引用执行 I/O；结果须由任务自己投递回循环线程
  using Job = std::function<void(sw::redis::Redis&)>;

  // redisUrl：如 redis://redis:6379/0；threads：工作线程数（连接池大小与之相同，至少 1）；maxQueue：队列长度上限
  RedisWorker(const std::string& redisUrl, std::size_t threads, std::size_t maxQueue);
  ~RedisWorker();
  RedisWorker(const RedisWorker&) = delete;
  RedisWorker& operator=(const RedisWorker&) = delete;

  // 非阻塞投递；队列满（Redis 变慢导致积压）或已停机时返回 false，由调用方降级为 503，防止内存无限堆积
  [[nodiscard]] bool post(Job job);
  // 只发停止信号、不等待（可在事件循环线程调用，不阻塞 Reactor）
  void requestStop() noexcept;
  // 通知全部工作线程退出并 join；线程退出前会先执行完已入队的任务，join 之后仍残留的任务由 clear() 释放
  // 注意：带 stop_token 的 wait 在队列非空时仍返回 true，所以工作线程会先把已入队任务执行完才退出，
  // 实际被 clear 掉的只有与停机竞态、在线程退出后才入队的极少数任务（详见 redis_bridge.cpp 的 run）。
  void stop();

 private:
  // 工作线程主循环（每个 jthread 执行一份）
  void run(std::stop_token st);

  sw::redis::Redis redis_;  // redis-plus-plus 自带线程安全连接池，多个工作线程共享
  // 队列长度上限
  std::size_t maxQueue_;
  // 保护 queue_ 的互斥锁
  std::mutex mu_;
  std::condition_variable_any cv_;  // _any 版本才能配合 stop_token 被 request_stop() 唤醒
  // 待执行任务的 FIFO 队列（受 mu_ 保护）
  std::deque<Job> queue_;
  std::vector<std::jthread> threads_;  // 析构顺序：最后声明 → 最先析构 → 先 join 线程，再销毁它们引用的队列与连接池
};

// Redis Pub/Sub 订阅者：独占一个 jthread，SUBSCRIBE 事件频道与踢线频道，断线后指数退避重连。
// 收到消息后在订阅线程里完成解析与白名单校验（parseEvent / parseKick），只把合法结果交给 Handlers。
// 所有权：由 Gateway::Impl 通过 unique_ptr 独占。构造即启动线程，析构 / stop() 时请求停止并 join。
// 线程：Handlers 的三个回调全部运行在订阅线程，调用方需自行把工作转交到循环线程。
class EventSubscriber {
 public:
  // 回调集合：onEvent 收到合法事件；onKick 收到合法踢线；onState 订阅连接建立(true) / 断开(false)，可为空
  struct Handlers {
    std::function<void(Event&&)> onEvent;
    std::function<void(Kick&&)> onKick;
    std::function<void(bool connected)> onState;
  };

  // eventChannel / kickChannel：如 gs:rt:evt / gs:rt:kick（见 Config）
  EventSubscriber(std::string redisUrl, std::string eventChannel, std::string kickChannel, Handlers handlers);
  ~EventSubscriber();
  EventSubscriber(const EventSubscriber&) = delete;
  EventSubscriber& operator=(const EventSubscriber&) = delete;

  // 只发停止信号，不等待（线程会在下一次 1s 读超时或退避睡眠被打断时退出）
  void requestStop() noexcept;
  // 请求停止并 join
  void stop();

 private:
  // 订阅线程主循环：建连 → 订阅 → 消费 → 出错退避重连
  void run(std::stop_token st);

  std::string redisUrl_;
  std::string eventChannel_;
  std::string kickChannel_;
  Handlers handlers_;
  std::jthread thread_;  // 最后声明：析构时先 request_stop + join，再销毁上面的成员
};

}  // namespace gs
