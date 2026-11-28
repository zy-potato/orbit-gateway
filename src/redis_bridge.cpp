#include "redis_bridge.hpp"

#include <algorithm>
#include <chrono>
#include <utility>

#include "log.hpp"

namespace gs {
namespace {

using namespace std::chrono_literals;

struct RedisOptions {
  sw::redis::ConnectionOptions conn;
  sw::redis::ConnectionPoolOptions pool;
};

RedisOptions makeOptions(const std::string& url, std::chrono::milliseconds socketTimeout, std::size_t poolSize) {
  const sw::redis::Uri uri{url};
  RedisOptions o{uri.connection_options(), uri.connection_pool_options()};
  o.conn.connect_timeout = 1000ms;
  // 读超时让阻塞调用定期返回：工作线程不会被半死连接永久卡住；订阅线程借此轮询 stop_token
  o.conn.socket_timeout = socketTimeout;
  o.conn.keep_alive = true;
  o.pool.size = poolSize;
  o.pool.wait_timeout = 1000ms;
  return o;
}

sw::redis::Redis makeRedis(const std::string& url, std::chrono::milliseconds socketTimeout, std::size_t poolSize) {
  auto o = makeOptions(url, socketTimeout, poolSize);
  return sw::redis::Redis{o.conn, o.pool};  // 惰性建连：Redis 暂时不可用也不影响网关启动
}

// 可被 request_stop() 打断的睡眠：停机时不必等满退避时长
void interruptibleSleep(std::stop_token st, std::chrono::milliseconds d) {
  std::mutex m;
  std::condition_variable_any cv;
  std::unique_lock lock{m};
  cv.wait_for(lock, st, d, [] { return false; });
}

}  // namespace

// ---------------- RedisWorker ----------------

RedisWorker::RedisWorker(const std::string& redisUrl, std::size_t threads, std::size_t maxQueue)
    : redis_(makeRedis(redisUrl, 2000ms, std::max<std::size_t>(threads, 1))), maxQueue_(maxQueue) {
  threads_.reserve(threads);
  for (std::size_t i = 0; i < threads; ++i) {
    // jthread 自动把自己的 stop_token 作为首参传入；析构时自动 request_stop() + join()，不会遗留野线程
    threads_.emplace_back([this](std::stop_token st) { run(st); });
  }
}

RedisWorker::~RedisWorker() { stop(); }

bool RedisWorker::post(Job job) {
  {
    std::lock_guard lock{mu_};
    if (queue_.size() >= maxQueue_ || threads_.empty() || threads_.front().get_stop_token().stop_requested()) {
      return false;
    }
    queue_.push_back(std::move(job));
  }
  cv_.notify_one();
  return true;
}

void RedisWorker::requestStop() noexcept {
  for (auto& t : threads_) t.request_stop();
}

void RedisWorker::stop() {
  requestStop();
  for (auto& t : threads_) {
    if (t.joinable()) t.join();
  }
  std::lock_guard lock{mu_};
  queue_.clear();
}

void RedisWorker::run(std::stop_token st) {
  while (true) {
    Job job;
    {
      std::unique_lock lock{mu_};
      // 带 stop_token 的 wait：request_stop() 会唤醒并让谓词之外的返回值为 false → 线程有序退出
      if (!cv_.wait(lock, st, [this] { return !queue_.empty(); })) return;
      job = std::move(queue_.front());
      queue_.pop_front();
    }
    try {
      job(redis_);
    } catch (const std::exception&) {
      // 任务内部已处理 Redis 错误并回投结果；兜底只记类别，不打印异常消息（可能含键名/参数）
      log::warn("redis worker job failed category=exception");
    }
  }
}

// ---------------- EventSubscriber ----------------

EventSubscriber::EventSubscriber(std::string redisUrl, std::string eventChannel, std::string kickChannel,
                                 Handlers handlers)
    : redisUrl_(std::move(redisUrl)),
      eventChannel_(std::move(eventChannel)),
      kickChannel_(std::move(kickChannel)),
      handlers_(std::move(handlers)),
      thread_([this](std::stop_token st) { run(st); }) {}

EventSubscriber::~EventSubscriber() { stop(); }

void EventSubscriber::requestStop() noexcept { thread_.request_stop(); }

void EventSubscriber::stop() {
  requestStop();
  if (thread_.joinable()) thread_.join();
}

void EventSubscriber::run(std::stop_token st) {
  auto backoff = 200ms;
  while (!st.stop_requested()) {
    try {
      // 每轮新建专用连接：Subscriber 一旦抛出 TimeoutError 以外的异常即不可复用（redis-plus-plus 约定）
      auto redis = makeRedis(redisUrl_, 1000ms, 1);
      auto sub = redis.subscriber();
      sub.on_message([this](std::string channel, std::string msg) {
        // 本回调运行在订阅线程：只做解析与校验，非法载荷直接丢弃；合法事件交给 onEvent（defer 回循环线程）
        if (channel == eventChannel_) {
          if (auto ev = parseEvent(msg)) handlers_.onEvent(std::move(*ev));
        } else if (channel == kickChannel_) {
          if (auto k = parseKick(msg)) handlers_.onKick(std::move(*k));
        }
      });
      sub.subscribe({eventChannel_, kickChannel_});
      bool announced = false;
      while (!st.stop_requested()) {
        try {
          sub.consume();
          if (!announced) {
            announced = true;
            backoff = 200ms;
            log::info("subscriber connected");
            if (handlers_.onState) handlers_.onState(true);
          }
        } catch (const sw::redis::TimeoutError&) {
          // 1s 读超时：正常的空闲轮询点，借机检查 stop_token
          continue;
        }
      }
      return;
    } catch (const sw::redis::Error&) {
      if (handlers_.onState) handlers_.onState(false);
      log::warn("subscriber disconnected category=redis_error, retrying with backoff");
    } catch (const std::exception&) {
      if (handlers_.onState) handlers_.onState(false);
      log::warn("subscriber disconnected category=exception, retrying with backoff");
    }
    // 指数退避重订阅（200ms → 10s 封顶）：Redis 重启期间不打满 CPU 与日志；断线空窗由前端轮询兜底补齐
    interruptibleSleep(st, backoff);
    backoff = std::min<std::chrono::milliseconds>(backoff * 2, 10s);
  }
}

}  // namespace gs
