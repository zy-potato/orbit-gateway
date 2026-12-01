#include "gateway.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <App.h>
#include <nlohmann/json.hpp>

#include "event.hpp"
#include "log.hpp"
#include "protocol.hpp"
#include "redis_bridge.hpp"
#include "registry.hpp"
#include "sha256.hpp"

namespace gs {

struct SocketData;
using WebSocket = uWS::WebSocket<false, true, SocketData>;
using Conn = Connection<WebSocket>;
using ConnPtr = std::shared_ptr<Conn>;

// uWS 每连接 UserData：持有连接的第二个强引用；uWS 在 close 回调后调用其析构函数
struct SocketData {
  ConnPtr conn;
};

// 握手期 Redis 校验结果
struct Identity {
  std::string userId;
  std::string sessionHash;
};
enum class TicketOutcome { Ok, Invalid, Unavailable };

namespace {

using namespace std::chrono_literals;

// 信号处理函数只允许做 async-signal-safe 的事：写一个 lock-free 原子量。
// 真正的停机（关监听、踢连接、停线程）由事件循环里的定时器轮询到后在循环线程执行。
std::atomic<bool> g_stopRequested{false};
static_assert(std::atomic<bool>::is_always_lock_free, "signal flag must be lock-free");

constexpr std::size_t kMaxPendingUpgrades = 1024;   // 同时在 Redis 校验中的握手上限，防慢 Redis 时握手堆积
constexpr std::size_t kMaxInflightDefers = 10'000;  // 订阅线程 → 循环线程待执行事件上限
constexpr std::size_t kMaxRecentRevocations = 4096; // 握手期踢线墓碑上限（60s TTL），消除 EXISTS→completeUpgrade 竞态窗口
constexpr auto kRevocationTtl = 60s;                // 覆盖 30s 票据 TTL + Redis 往返余量
constexpr unsigned kSlowConsumerBytes = 64 * 1024;  // §3.4：发送缓冲超过 64KB 判为慢消费者
constexpr int kTickMs = 250;
constexpr std::size_t kRevalidateBatch = 256;  // 每条 pipeline 的 EXISTS 数，避免单次往返报文过大

constexpr std::string_view kTicketKeyPrefix = "gs:rt:ticket:";
constexpr std::string_view kSessionKeyPrefix = "gs:sess:";

using Res = uWS::HttpResponse<false>;

void reject(Res* res, std::string_view status, std::string_view body) {
  res->writeStatus(status)->writeHeader("Cache-Control", "no-store")->end(body, /*closeConnection=*/true);
}

// 运行在 Redis 工作线程：一次性票据核销 + 会话存在性校验
std::pair<TicketOutcome, Identity> verifyTicket(sw::redis::Redis& redis, const std::string& key) {
  try {
    // GETDEL 原子「读并删」：同一票据被并发重放两次握手，只有一个能读到值 —— 票据天然一次性，无 TOCTOU 窗口
    const auto raw = redis.command<sw::redis::OptionalString>("GETDEL", key);
    if (!raw) return {TicketOutcome::Invalid, {}};
    const auto j = nlohmann::json::parse(*raw, nullptr, /*allow_exceptions=*/false);
    if (!j.is_object()) return {TicketOutcome::Invalid, {}};
    const auto u = j.find("u");
    const auto s = j.find("s");
    if (u == j.end() || s == j.end() || !u->is_string() || !s->is_string()) return {TicketOutcome::Invalid, {}};
    Identity id{u->get<std::string>(), s->get<std::string>()};
    if (!protocol::isUuidLike(id.userId) || !protocol::isHex64(id.sessionHash)) return {TicketOutcome::Invalid, {}};
    // 票据签发后到握手之间（≤30s）用户可能已退出登录：再确认一次会话仍存在
    std::string sessKey{kSessionKeyPrefix};
    sessKey += id.sessionHash;
    if (redis.exists(sessKey) == 0) return {TicketOutcome::Invalid, {}};
    return {TicketOutcome::Ok, std::move(id)};
  } catch (const sw::redis::Error&) {
    return {TicketOutcome::Unavailable, {}};
  } catch (const std::exception&) {
    return {TicketOutcome::Invalid, {}};
  }
}

bool isServerCloseCode(int code) {
  return code == protocol::kClosePolicy || code == protocol::kCloseSessionInvalid ||
         code == protocol::kCloseSlowConsumer || code == protocol::kCloseReplaced;
}

}  // namespace

class Gateway::Impl {
 public:
  explicit Impl(Config config);
  ~Impl();
  Impl(const Impl&) = delete;
  Impl& operator=(const Impl&) = delete;

  bool run();

 private:
  struct PendingUpgrade;
  struct RevokedUser {
    std::uint64_t seq = 0;
    std::chrono::steady_clock::time_point expiresAt{};
  };
  struct TimerCloser {
    void operator()(us_timer_t* t) const noexcept;
  };
  struct ListenSocketCloser {
    void operator()(us_listen_socket_t* s) const noexcept;
  };

  void installRoutes();
  void onTick();
  void beginShutdown();
  void completeUpgrade(const std::shared_ptr<PendingUpgrade>& st, TicketOutcome outcome, Identity identity);
  void onOpen(WebSocket* ws);
  void onClose(WebSocket* ws, int code);
  void fanout(const Event& ev);
  void kick(const Kick& k);
  void pruneRevocations(std::chrono::steady_clock::time_point now);
  [[nodiscard]] bool isUpgradeRevoked(const Identity& id, std::uint64_t startSeq,
                                      std::chrono::steady_clock::time_point now) const;
  void revalidateSessions();
  void closeConn(const ConnPtr& conn, int code, std::string_view reason);
  void deferToLoop(uWS::MoveOnlyFunction<void()>&& fn);

  Config config_;
  uWS::Loop* loop_;
  std::unique_ptr<uWS::App> app_;
  ConnectionRegistry<WebSocket> registry_;
  std::unordered_set<std::shared_ptr<PendingUpgrade>> pending_;
  // 仅在事件循环线程读写的短时踢线墓碑表（无锁）：堵住「Worker EXISTS 刚通过 → 用户退出/被封踢线先到 → completeUpgrade 后到」微秒级竞态
  std::unordered_map<std::string, std::chrono::steady_clock::time_point, TransparentStringHash, std::equal_to<>>
      revokedSessions_;
  std::unordered_map<std::string, RevokedUser, TransparentStringHash, std::equal_to<>> revokedUsers_;
  std::unique_ptr<us_listen_socket_t, ListenSocketCloser> listenSocket_;
  std::unique_ptr<us_timer_t, TimerCloser> tickTimer_;
  std::chrono::steady_clock::time_point nextRevalidate_;
  std::uint64_t nextSeq_ = 1;
  std::uint64_t upgradeSeq_ = 0;
  bool shuttingDown_ = false;
  bool revalidating_ = false;

  // 指标（仅聚合计数，不含任何 ID）
  std::uint64_t eventsTotal_ = 0;
  std::uint64_t fanoutTotal_ = 0;
  std::uint64_t kicksTotal_ = 0;
  std::atomic<std::uint64_t> eventsDropped_{0};
  // 跨线程待执行的 defer 数：超过上限直接丢事件（前端轮询兜底），防止循环线程卡顿时 defer 队列无限膨胀
  std::atomic<std::size_t> inflightDefers_{0};

  // 线程成员最后声明 → 最先析构：先 join 掉会调用 deferToLoop 的线程，再销毁 app_/loop 相关成员
  std::unique_ptr<RedisWorker> worker_;
  std::unique_ptr<EventSubscriber> subscriber_;
};

// 握手挂起状态：在 upgrade 回调里创建，跨越「循环线程 → Redis 线程 → 循环线程」一次往返。
// res 是 uWS 拥有的裸指针：一旦 onAborted 触发它就失效，所以只能在循环线程、且 aborted==false 时解引用。
struct Gateway::Impl::PendingUpgrade {
  Res* res = nullptr;
  us_socket_context_t* context = nullptr;
  std::string secKey;         // upgrade 回调返回后请求头内存即失效，必须先拷贝
  std::string secExtensions;
  std::uint64_t startSeq = 0; // 升级发起时的本地单调序号：只拦截本次升级期间到达的用户级踢线，绝不误伤重登后的新连接
  bool aborted = false;
  bool done = false;
};

void Gateway::Impl::TimerCloser::operator()(us_timer_t* t) const noexcept { us_timer_close(t); }
void Gateway::Impl::ListenSocketCloser::operator()(us_listen_socket_t* s) const noexcept { us_listen_socket_close(0, s); }

void Gateway::requestStopFromSignal() noexcept { g_stopRequested.store(true, std::memory_order_relaxed); }

Gateway::Impl::Impl(Config config)
    : config_(std::move(config)),
      loop_(uWS::Loop::get()),  // 当前（主）线程的事件循环；其他线程只通过它的 defer 与之交互
      app_(std::make_unique<uWS::App>()),
      registry_(config_.maxPerUser) {
  g_stopRequested.store(false, std::memory_order_relaxed);
  worker_ = std::make_unique<RedisWorker>(config_.redisUrl, /*threads=*/2, /*maxQueue=*/4096);
  subscriber_ = std::make_unique<EventSubscriber>(
      config_.redisUrl, config_.eventChannel(), config_.kickChannel(),
      EventSubscriber::Handlers{
          .onEvent =
              [this](Event&& ev) {
                // 背压：循环线程处理不过来时宁可丢事件（前端 60s 轮询安全网兜底），也不让 defer 队列吃光内存
                if (inflightDefers_.fetch_add(1, std::memory_order_relaxed) >= kMaxInflightDefers) {
                  inflightDefers_.fetch_sub(1, std::memory_order_relaxed);
                  eventsDropped_.fetch_add(1, std::memory_order_relaxed);
                  return;
                }
                deferToLoop([this, ev = std::move(ev)] {
                  inflightDefers_.fetch_sub(1, std::memory_order_relaxed);
                  fanout(ev);
                });
              },
          .onKick = [this](Kick&& k) { deferToLoop([this, k = std::move(k)] { kick(k); }); },
          .onState = nullptr,
      });
  installRoutes();
}

Gateway::Impl::~Impl() {
  // 先停并 join 所有会调用 deferToLoop 的线程，之后才轮到 app_ 与事件循环相关成员析构
  if (subscriber_) subscriber_->stop();
  if (worker_) worker_->stop();
}

void Gateway::Impl::deferToLoop(uWS::MoveOnlyFunction<void()>&& fn) {
  // Loop::defer：加锁追加到循环的 defer 队列，再 us_wakeup_loop（Linux eventfd / macOS kqueue EVFILT_USER）唤醒 epoll_wait/kevent
  loop_->defer(std::move(fn));
}

void Gateway::Impl::installRoutes() {
  app_->get("/healthz", [](Res* res, uWS::HttpRequest*) {
    res->writeHeader("Cache-Control", "no-store")->end("ok");
  });

  app_->get("/metrics", [this](Res* res, uWS::HttpRequest*) {
    std::string body;
    body.reserve(256);
    const auto line = [&body](std::string_view name, std::uint64_t v) {
      body += name;
      body += ' ';
      body += std::to_string(v);
      body += '\n';
    };
    line("gs_rt_connections", registry_.size());
    line("gs_rt_users", registry_.userCount());
    line("gs_rt_pending_upgrades", pending_.size());
    line("gs_rt_events_total", eventsTotal_);
    line("gs_rt_fanout_total", fanoutTotal_);
    line("gs_rt_kicks_total", kicksTotal_);
    line("gs_rt_events_dropped_total", eventsDropped_.load(std::memory_order_relaxed));
    res->writeHeader("Content-Type", "text/plain; version=0.0.4")->writeHeader("Cache-Control", "no-store")->end(body);
  });

  app_->ws<SocketData>(
      "/rt",
      {
          .compression = uWS::DISABLED,
          // 上行只允许 ≤64B 的 ping；512B 是帧解析层硬上限，超出由 uWS 直接断开，杜绝大帧占内存
          .maxPayloadLength = 512,
          // 60s 无任何流量判僵尸连接；sendPingsAutomatically 在空闲期自动发协议层 Ping，浏览器自动回 Pong
          .idleTimeout = 60,
          // uWS 自身丢帧阈值放到 128KB；我们在 64KB 处主动 4008 断开，保证关闭帧还能写进缓冲
          .maxBackpressure = 128 * 1024,
          .closeOnBackpressureLimit = false,
          .resetIdleTimeoutOnSend = false,
          .sendPingsAutomatically = true,
          .maxLifetime = 0,
          .upgrade =
              [this](Res* res, uWS::HttpRequest* req, us_socket_context_t* context) {
                if (shuttingDown_) return reject(res, "503 Service Unavailable", "unavailable");
                const auto origin = protocol::normalizeOrigin(req->getHeader("origin"));
                if (origin.empty() || !config_.allowedOrigins.contains(origin)) {
                  return reject(res, "403 Forbidden", "forbidden");
                }
                const auto ticket = protocol::extractTicket(req->getHeader("sec-websocket-protocol"));
                if (!ticket) return reject(res, "401 Unauthorized", "unauthorized");
                if (registry_.size() + pending_.size() >= config_.maxConns || pending_.size() >= kMaxPendingUpgrades) {
                  return reject(res, "503 Service Unavailable", "unavailable");
                }

                auto st = std::make_shared<PendingUpgrade>();
                st->res = res;
                st->context = context;
                st->secKey = std::string{req->getHeader("sec-websocket-key")};
                st->secExtensions = std::string{req->getHeader("sec-websocket-extensions")};
                st->startSeq = ++upgradeSeq_;

                // 票据明文只活在这一帧栈上：立刻哈希成键名，跨线程只带走哈希
                std::string key{kTicketKeyPrefix};
                key += sha256Hex(*ticket);

                pending_.insert(st);
                // 客户端在 Redis 往返期间断开：uWS 触发 onAborted，此后 res 失效。
                // 捕获 weak_ptr 而非 shared_ptr，避免 res 内部持有的回调与 st 形成引用环导致泄漏。
                res->onAborted([this, weak = std::weak_ptr<PendingUpgrade>(st)] {
                  if (auto s = weak.lock()) {
                    s->aborted = true;
                    pending_.erase(s);
                  }
                });

                const bool queued = worker_->post([this, st, key = std::move(key)](sw::redis::Redis& redis) {
                  auto [verdict, who] = verifyTicket(redis, key);
                  deferToLoop([this, st, outcome = verdict, identity = std::move(who)]() mutable {
                    completeUpgrade(st, outcome, std::move(identity));
                  });
                });
                if (!queued) {
                  pending_.erase(st);
                  st->done = true;
                  reject(res, "503 Service Unavailable", "unavailable");
                }
              },
          .open = [this](WebSocket* ws) { onOpen(ws); },
          .message =
              [this](WebSocket* ws, std::string_view message, uWS::OpCode opCode) {
                // 拷贝一份 shared_ptr：end() 会同步析构 SocketData，保证本帧内 conn 仍然存活
                const ConnPtr conn = ws->getUserData()->conn;
                if (protocol::classifyUpstream(message, opCode == uWS::OpCode::TEXT) == protocol::Upstream::Ping) {
                  ws->send(protocol::kPongFrame, uWS::OpCode::TEXT);
                  if (ws->getBufferedAmount() > kSlowConsumerBytes) {
                    registry_.remove(conn.get());
                    closeConn(conn, protocol::kCloseSlowConsumer, "slow consumer");
                  }
                  return;
                }
                registry_.remove(conn.get());
                closeConn(conn, protocol::kClosePolicy, "policy violation");
              },
          .dropped = nullptr,
          .drain = nullptr,
          .ping = nullptr,
          .pong = nullptr,
          .subscription = nullptr,
          .close = [this](WebSocket* ws, int code, std::string_view) { onClose(ws, code); },
      });

  app_->any("/*", [](Res* res, uWS::HttpRequest*) { res->writeStatus("404 Not Found")->end("not found"); });
}

void Gateway::Impl::completeUpgrade(const std::shared_ptr<PendingUpgrade>& st, TicketOutcome outcome, Identity identity) {
  // aborted：客户端早已断开，res 是悬空指针，任何访问都是 use-after-free —— 这正是必须先判这个标志的原因
  if (st->aborted || st->done) return;
  st->done = true;
  pending_.erase(st);
  Res* res = st->res;

  // 从别的线程回来的 HttpResponse 不在 uWS 的自动 cork 区间内，手动 cork 把状态行与头部合并成一次 write
  if (shuttingDown_ || outcome == TicketOutcome::Unavailable || registry_.size() >= config_.maxConns) {
    res->cork([res] { reject(res, "503 Service Unavailable", "unavailable"); });
    return;
  }
  if (outcome != TicketOutcome::Ok ||
      isUpgradeRevoked(identity, st->startSeq, std::chrono::steady_clock::now())) {
    res->cork([res] { reject(res, "401 Unauthorized", "unauthorized"); });
    return;
  }

  auto conn = std::make_shared<Conn>();
  conn->userId = std::move(identity.userId);
  conn->sessionHash = std::move(identity.sessionHash);
  conn->seq = nextSeq_++;
  res->cork([&] {
    // 只回选中的 gs.v1，绝不回显 tk.<ticket>（§3.3.4）；upgrade 内部会同步触发 open 回调
    res->template upgrade<SocketData>(SocketData{std::move(conn)}, st->secKey, protocol::kSubprotocol,
                                      st->secExtensions, st->context);
  });
}

void Gateway::Impl::onOpen(WebSocket* ws) {
  const auto& conn = ws->getUserData()->conn;
  conn->socket = ws;
  for (const auto& old : registry_.add(conn)) closeConn(old, protocol::kCloseReplaced, "too many connections");
  ws->send(protocol::kHelloFrame, uWS::OpCode::TEXT);
}

void Gateway::Impl::onClose(WebSocket* ws, int code) {
  // uWS 在此回调返回后立即析构 SocketData：这里是最后一次安全访问 conn 的机会
  if (const auto& conn = ws->getUserData()->conn) {
    registry_.remove(conn.get());  // 幂等：挤出/踢线路径已提前摘表
    conn->socket = nullptr;        // 仍被 weak_ptr 观察者（复验任务）锁住时，也不会再碰已关闭的 socket
  }
  if (isServerCloseCode(code)) {
    log::info("close code=" + std::to_string(code) + " conns=" + std::to_string(registry_.size()));
  }
}

void Gateway::Impl::closeConn(const ConnPtr& conn, int code, std::string_view reason) {
  // std::exchange 先置空再 end()：end() 会同步回调 onClose，置空保证同一连接绝不被二次 end
  if (auto* ws = std::exchange(conn->socket, nullptr)) ws->end(code, reason);
}

void Gateway::Impl::fanout(const Event& ev) {
  ++eventsTotal_;
  for (const auto& userId : ev.to) {
    // forUser 返回快照：send 后若触发 4008 摘表，不影响本轮迭代
    for (const auto& conn : registry_.forUser(userId)) {
      auto* ws = conn->socket;
      if (ws == nullptr) continue;
      ws->send(ev.frame, uWS::OpCode::TEXT);
      ++fanoutTotal_;
      // 慢消费者：内核发送缓冲满后数据堆在用户态缓冲区，放任会让单个弱网客户端拖垮整个进程内存
      if (ws->getBufferedAmount() > kSlowConsumerBytes) {
        registry_.remove(conn.get());
        closeConn(conn, protocol::kCloseSlowConsumer, "slow consumer");
      }
    }
  }
}

void Gateway::Impl::kick(const Kick& k) {
  const auto now = std::chrono::steady_clock::now();
  if (revokedSessions_.size() + revokedUsers_.size() >= kMaxRecentRevocations) {
    pruneRevocations(now);
  }
  if (k.sessionHash && revokedSessions_.size() < kMaxRecentRevocations) {
    revokedSessions_[*k.sessionHash] = now + kRevocationTtl;
  }
  if (k.userId && revokedUsers_.size() < kMaxRecentRevocations) {
    revokedUsers_[*k.userId] = RevokedUser{.seq = upgradeSeq_, .expiresAt = now + kRevocationTtl};
  }
  // s 精确到单个会话（退出登录 / 改密时保留当前端）；只有 u 时踢该用户全部连接（注销 / 封禁）
  auto victims = k.sessionHash ? registry_.takeSession(*k.sessionHash)
                               : (k.userId ? registry_.takeUser(*k.userId) : ConnectionRegistry<WebSocket>::ConnList{});
  for (const auto& conn : victims) {
    ++kicksTotal_;
    closeConn(conn, protocol::kCloseSessionInvalid, "session revoked");
  }
}

void Gateway::Impl::pruneRevocations(std::chrono::steady_clock::time_point now) {
  std::erase_if(revokedSessions_, [now](const auto& kv) { return kv.second <= now; });
  std::erase_if(revokedUsers_, [now](const auto& kv) { return kv.second.expiresAt <= now; });
}

bool Gateway::Impl::isUpgradeRevoked(const Identity& id, std::uint64_t startSeq,
                                     std::chrono::steady_clock::time_point now) const {
  if (const auto it = revokedSessions_.find(std::string_view{id.sessionHash});
      it != revokedSessions_.end() && it->second > now) {
    return true;
  }
  if (const auto it = revokedUsers_.find(std::string_view{id.userId});
      it != revokedUsers_.end() && it->second.expiresAt > now && it->second.seq >= startSeq) {
    return true;
  }
  return false;
}

void Gateway::Impl::revalidateSessions() {
  if (revalidating_ || registry_.size() == 0) return;
  auto snapshot = registry_.snapshotWeak();
  std::vector<std::string> hashes;
  {
    std::unordered_set<std::string_view> seen;
    for (const auto& w : snapshot) {
      if (auto c = w.lock(); c && seen.insert(c->sessionHash).second) hashes.push_back(c->sessionHash);
    }
  }
  revalidating_ = true;
  const bool queued = worker_->post([this, snapshot = std::move(snapshot), hashes = std::move(hashes)](
                                        sw::redis::Redis& redis) mutable {
    std::unordered_set<std::string> dead;
    bool ok = true;
    try {
      // pipeline 批量 EXISTS：N 个会话只需 ⌈N/256⌉ 次 RTT，而不是 N 次
      for (std::size_t off = 0; off < hashes.size(); off += kRevalidateBatch) {
        const auto end = std::min(hashes.size(), off + kRevalidateBatch);
        auto pipe = redis.pipeline(false);
        for (auto i = off; i < end; ++i) pipe.exists(std::string{kSessionKeyPrefix} + hashes[i]);
        auto replies = pipe.exec();
        for (auto i = off; i < end; ++i) {
          if (replies.get<long long>(i - off) == 0) dead.insert(hashes[i]);
        }
      }
    } catch (const sw::redis::Error&) {
      ok = false;  // Redis 故障时「失败放行」：不因基础设施抖动批量踢人，踢线频道仍能实时生效
    }
    deferToLoop([this, snapshot = std::move(snapshot), dead = std::move(dead), ok] {
      revalidating_ = false;
      if (!ok) {
        log::warn("session revalidation skipped category=redis_error");
        return;
      }
      std::size_t closed = 0;
      for (const auto& w : snapshot) {
        // weak_ptr::lock 失败 = 连接已在 Redis 往返期间关闭，安全跳过
        if (auto c = w.lock(); c && c->socket != nullptr && dead.contains(c->sessionHash)) {
          registry_.remove(c.get());
          closeConn(c, protocol::kCloseSessionInvalid, "session expired");
          ++closed;
        }
      }
      if (closed > 0) log::info("session revalidation closed=" + std::to_string(closed));
    });
  });
  if (!queued) revalidating_ = false;
}

void Gateway::Impl::onTick() {
  if (g_stopRequested.load(std::memory_order_relaxed)) {
    // 不在定时器自己的回调里关闭它：推迟到下一轮循环执行停机流程
    if (!shuttingDown_) deferToLoop([this] { beginShutdown(); });
    return;
  }
  const auto now = std::chrono::steady_clock::now();
  if (!revokedSessions_.empty() || !revokedUsers_.empty()) {
    pruneRevocations(now);
  }
  if (now >= nextRevalidate_) {
    nextRevalidate_ = now + config_.revalidateEvery;
    revalidateSessions();
  }
}

void Gateway::Impl::beginShutdown() {
  if (shuttingDown_) return;
  shuttingDown_ = true;
  log::info("shutdown begin conns=" + std::to_string(registry_.size()));

  // 1. stop_token 通知订阅线程与 Redis 工作线程退出（非阻塞；join 放到析构里，避免卡住事件循环）
  subscriber_->requestStop();
  worker_->requestStop();
  // 2. 关闭监听与定时器：不再接新连接；它们是 uSockets 里仅剩的「保活」句柄
  listenSocket_.reset();
  tickTimer_.reset();
  // 3. 仍在等待 Redis 的握手直接 503
  for (const auto& st : pending_) {
    if (st->aborted || st->done) continue;
    st->done = true;
    Res* res = st->res;
    res->cork([res] { reject(res, "503 Service Unavailable", "unavailable"); });
  }
  pending_.clear();
  // 4. 全部在线连接以 1001（Going Away）关闭，客户端据此退避重连到新实例
  for (const auto& conn : registry_.drain()) closeConn(conn, protocol::kCloseGoingAway, "server shutdown");
  // 5. 关闭剩余 HTTP keep-alive 等 socket；没有活跃句柄后 run() 自然返回
  app_->close();
}

bool Gateway::Impl::run() {
  app_->listen(static_cast<int>(config_.port), [this](us_listen_socket_t* ls) {
    if (ls != nullptr) listenSocket_.reset(ls);
  });
  if (!listenSocket_) {
    log::error("listen failed port=" + std::to_string(config_.port));
    return false;
  }

  // RAII 定时器：unique_ptr + 自定义 deleter（us_timer_close），任何提前返回路径都不会泄漏
  tickTimer_.reset(us_create_timer(reinterpret_cast<us_loop_t*>(loop_), /*fallthrough=*/0, sizeof(Impl*)));
  *static_cast<Impl**>(us_timer_ext(tickTimer_.get())) = this;
  us_timer_set(
      tickTimer_.get(), [](us_timer_t* t) { (*static_cast<Impl**>(us_timer_ext(t)))->onTick(); }, kTickMs, kTickMs);
  nextRevalidate_ = std::chrono::steady_clock::now() + config_.revalidateEvery;

  log::info("listening port=" + std::to_string(config_.port) + " maxConns=" + std::to_string(config_.maxConns) +
            " maxPerUser=" + std::to_string(config_.maxPerUser) +
            " origins=" + std::to_string(config_.allowedOrigins.size()));
  app_->run();  // 阻塞：us_loop_run → epoll_wait / kevent 主循环
  log::info("event loop exited");
  return true;
}

// ---------------- Gateway（Pimpl 外壳） ----------------

Gateway::Gateway(Config config) : impl_(std::make_unique<Impl>(std::move(config))) {}
Gateway::~Gateway() = default;
bool Gateway::run() { return impl_->run(); }
void Gateway::releaseEventLoop() { uWS::Loop::get()->free(); }

}  // namespace gs
