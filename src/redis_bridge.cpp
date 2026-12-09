// 【文件导读】redis_bridge.cpp —— RedisWorker（工作线程池）与 EventSubscriber（订阅线程）的实现。
//
// 两条主线：
//   1. RedisWorker：post 在事件循环线程把任务压进有界队列并 notify_one；run 在工作线程里
//      「加锁 → 等待（队列非空或停止）→ 取一个任务 → 解锁 → 执行」循环。执行任务时不持锁，多个线程可并发访问 Redis。
//   2. EventSubscriber：run 在订阅线程里「新建连接 → SUBSCRIBE 两个频道 → 循环 consume()」；
//      出错就通知 onState(false)，按 200ms → 400ms → … → 10s 封顶的指数退避后重建连接。
// 阅读顺序：makeOptions / makeRedis → RedisWorker::post → RedisWorker::run → EventSubscriber::run。
#include "redis_bridge.hpp"

#include <algorithm>
#include <chrono>
#include <utility>

#include "log.hpp"

namespace gs {
namespace {

using namespace std::chrono_literals;

// redis-plus-plus 的两组选项：单连接参数（超时、keepalive）与连接池参数（池大小、借连接等待时间）
struct RedisOptions {
  sw::redis::ConnectionOptions conn;
  sw::redis::ConnectionPoolOptions pool;
};

// 从 redis:// URL 解析出主机、端口、库号、密码等，再覆盖本网关需要的超时与池参数。
// socketTimeout：单次读写超时；poolSize：连接池大小。
RedisOptions makeOptions(const std::string& url, std::chrono::milliseconds socketTimeout, std::size_t poolSize) {
  const sw::redis::Uri uri{url};
  RedisOptions o{uri.connection_options(), uri.connection_pool_options()};
  // 建连超时 1s：Redis 不可达时快速失败，而不是卡住线程
  o.conn.connect_timeout = 1000ms;
  // 读超时让阻塞调用定期返回：工作线程不会被半死连接永久卡住；订阅线程借此轮询 stop_token
  o.conn.socket_timeout = socketTimeout;
  // TCP keepalive：让内核定期探测长时间空闲的连接，及时发现对端已消失
  o.conn.keep_alive = true;
  o.pool.size = poolSize;
  // 池里连接都被借走时，最多等 1s，超时抛错（由调用方按 Redis 故障处理）
  o.pool.wait_timeout = 1000ms;
  return o;
}

// 构造一个 Redis 客户端对象（带连接池）。
sw::redis::Redis makeRedis(const std::string& url, std::chrono::milliseconds socketTimeout, std::size_t poolSize) {
  auto o = makeOptions(url, socketTimeout, poolSize);
  return sw::redis::Redis{o.conn, o.pool};  // 惰性建连：Redis 暂时不可用也不影响网关启动
}

// 可被 request_stop() 打断的睡眠：停机时不必等满退避时长
// 实现：一个局部条件变量 + 永远为 false 的谓词 → 只会因「超时」或「stop_token 被请求停止」而返回。
void interruptibleSleep(std::stop_token st, std::chrono::milliseconds d) {
  std::mutex m;
  std::condition_variable_any cv;
  std::unique_lock lock{m};
  cv.wait_for(lock, st, d, [] { return false; });
}

}  // namespace

// ---------------- RedisWorker ----------------

// 构造（主线程）：创建共享 Redis 客户端（连接池大小 = 线程数，至少 1），再启动 threads 个工作线程。
// 注意成员初始化顺序：redis_、maxQueue_ 先于 threads_ 初始化，所以线程启动时它们已就绪。
RedisWorker::RedisWorker(const std::string& redisUrl, std::size_t threads, std::size_t maxQueue)
    : redis_(makeRedis(redisUrl, 2000ms, std::max<std::size_t>(threads, 1))), maxQueue_(maxQueue) {
  threads_.reserve(threads);
  for (std::size_t i = 0; i < threads; ++i) {
    // jthread 自动把自己的 stop_token 作为首参传入；析构时自动 request_stop() + join()，不会遗留野线程
    threads_.emplace_back([this](std::stop_token st) { run(st); });
  }
}

// 析构：确保线程全部退出后再销毁队列与连接池
RedisWorker::~RedisWorker() { stop(); }

// 投递任务（通常在事件循环线程调用，任意线程皆可）。
// 失败条件（返回 false）：队列已满 / 没有工作线程 / 已请求停止（任一线程的 stop_token 都代表整体状态，取第一个即可）。
// 成功后在锁外 notify_one 唤醒一个空闲工作线程（锁外通知可避免被唤醒线程立刻又阻塞在 mu_ 上）。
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

// 对每个 jthread 调用 request_stop()：会唤醒正在 cv_.wait(…, st, …) 上等待的线程（condition_variable_any 约定）。
void RedisWorker::requestStop() noexcept {
  for (auto& t : threads_) t.request_stop();
}

// 请求停止 → 逐个 join → 清空残留任务。只能在非工作线程调用（否则 join 自己会死锁）。
void RedisWorker::stop() {
  requestStop();
  for (auto& t : threads_) {
    if (t.joinable()) t.join();
  }
  std::lock_guard lock{mu_};
  queue_.clear();
}

// 工作线程主循环（工作线程）。
// ① 加锁等待「队列非空」或「请求停止」；② 取出队首任务后立刻解锁（花括号作用域结束）；③ 不持锁执行任务。
// 任务若抛异常只记类别日志，线程继续服务后续任务。
void RedisWorker::run(std::stop_token st) {
  while (true) {
    Job job;
    {
      std::unique_lock lock{mu_};
      // 带 stop_token 的 wait：request_stop() 会唤醒等待中的线程；只有「已请求停止且队列为空」时才返回 false → 线程有序退出
      // 精确语义（标准规定）：等价于 while (!st.stop_requested()) { if (pred()) return true; wait(lock); } return pred();
      // 即「已请求停止」时返回的是谓词本身的值：队列非空仍返回 true 继续取任务，队列空才返回 false 退出。
      // 所以停机时工作线程会先把已入队的任务执行完（每个任务至多受 2s 读超时约束），再退出。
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

// 构造（主线程）：保存参数后启动订阅线程。thread_ 最后声明、最后初始化，确保线程开跑时其他成员都已就绪。
EventSubscriber::EventSubscriber(std::string redisUrl, std::string eventChannel, std::string kickChannel,
                                 Handlers handlers)
    : redisUrl_(std::move(redisUrl)),
      eventChannel_(std::move(eventChannel)),
      kickChannel_(std::move(kickChannel)),
      handlers_(std::move(handlers)),
      thread_([this](std::stop_token st) { run(st); }) {}

EventSubscriber::~EventSubscriber() { stop(); }

// 只发停止信号（可在事件循环线程调用，不阻塞）
void EventSubscriber::requestStop() noexcept { thread_.request_stop(); }

// 请求停止并等待线程退出（最长约一次 1s 读超时）
void EventSubscriber::stop() {
  requestStop();
  if (thread_.joinable()) thread_.join();
}

// 订阅线程主循环（订阅线程）。
// 外层 while：每一轮 = 一条新的订阅连接；内层 while：在这条连接上反复 consume()。
// ① 新建只含 1 条连接的客户端，取得 Subscriber；② 注册 on_message 回调；③ SUBSCRIBE 两个频道；
// ④ 循环 consume()：每次读取并分发一条回复（订阅确认或消息），1s 无数据抛 TimeoutError 作为检查停止的机会；
// ⑤ 首次 consume 成功时记「已连接」并把退避重置为 200ms；
// ⑥ 任何其他异常 → onState(false) + 告警日志 → 可打断地睡 backoff → backoff 翻倍（封顶 10s）→ 回到 ①。
// 正常退出：stop_token 被请求后内层循环结束，直接 return。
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
      // 是否已经报告过「连接成功」（每条新连接只报告一次）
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
      // 连接被拒、断线、协议错误等：本条连接作废，进入退避重连
      if (handlers_.onState) handlers_.onState(false);
      log::warn("subscriber disconnected category=redis_error, retrying with backoff");
    } catch (const std::exception&) {
      // 其他异常（如回调里的 bad_alloc）同样按断线处理
      if (handlers_.onState) handlers_.onState(false);
      log::warn("subscriber disconnected category=exception, retrying with backoff");
    }
    // 指数退避重订阅（200ms → 10s 封顶）：Redis 重启期间不打满 CPU 与日志；断线空窗由前端轮询兜底补齐
    interruptibleSleep(st, backoff);
    backoff = std::min<std::chrono::milliseconds>(backoff * 2, 10s);
  }
}

}  // namespace gs
