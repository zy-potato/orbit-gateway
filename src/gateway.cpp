// 【文件导读】gateway.cpp —— 实时网关的全部「编排」逻辑（Gateway::Impl），也是唯一包含 <App.h>（uWS）的翻译单元。
//
// 在链路中的位置：浏览器 ⇄（WebSocket）⇄ 本文件 ⇄（经 redis_bridge 的两类线程）⇄ Redis ⇄ TS 主服务。
//
// 主要内容（按阅读顺序）：
//   1. 顶部类型：SocketData（uWS 每连接附带数据）、Identity / TicketOutcome（握手校验结果）。
//   2. 匿名命名空间：常量阈值、g_stopRequested（信号标志）、reject（HTTP 拒绝）、verifyTicket（Redis 线程上的票据核销）。
//   3. Gateway::Impl 声明：成员变量即「全部运行时状态」，注意成员声明顺序决定析构顺序。
//   4. PendingUpgrade：握手跨线程往返期间的挂起状态。
//   5. 构造 / 析构 / deferToLoop：线程如何启动、结果如何回到事件循环线程。
//   6. installRoutes：/healthz、/metrics、/rt（upgrade → open → message → close 四个回调）。
//   7. completeUpgrade：Redis 校验结果回到循环线程后真正完成 101 升级。
//   8. onOpen / onClose / closeConn：连接入表、出表、主动关闭。
//   9. fanout：事件扇出 + 慢消费者断开。
//  10. kick / pruneRevocations / isUpgradeRevoked：踢线与「墓碑表」堵握手竞态。
//  11. revalidateSessions：5 分钟一次的会话批量复验（pipeline + weak_ptr 快照）。
//  12. onTick / beginShutdown / run：250ms 定时器、优雅停机五步、启动监听与事件循环。
//
// 线程铁律：除了明确标注「运行在 Redis 工作线程 / 订阅线程」的 lambda，本文件所有函数都只在事件循环线程执行，
// 因此 registry_、pending_、墓碑表等成员不需要任何锁。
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

// 先前向声明 SocketData，才能在下一行把它作为 uWS::WebSocket 的模板参数。
struct SocketData;
// uWS::WebSocket<SSL, isServer, UserData>：false = 不走 TLS（TLS 由前置 Caddy 终结），true = 服务端一侧，
// SocketData = uWS 为每条连接额外分配并管理的用户数据类型（通过 ws->getUserData() 取到）。
using WebSocket = uWS::WebSocket<false, true, SocketData>;
// 连接表里的元素类型：registry.hpp 的 Connection 以 WebSocket 实例化。
using Conn = Connection<WebSocket>;
// 连接对象由 shared_ptr 共享所有权（两个强引用持有者见 SocketData 与 registry.hpp 的说明）。
using ConnPtr = std::shared_ptr<Conn>;

// uWS 每连接 UserData：持有连接的第二个强引用；uWS 在 close 回调后调用其析构函数
//
// 所有权图（面试常问「谁持有谁」）：
//   强引用① registry_ 里的 ConnList —— 在线期间存在；挤出 / 踢线 / 关闭时摘掉。
//   强引用② 这里的 SocketData::conn —— 从 upgrade 成功到 close 回调返回为止；uWS 析构 SocketData 时释放。
//   弱引用   revalidateSessions 的快照 —— 只观察，不延长寿命。
// 两个强引用都放掉后 Connection 被 delete。Connection::socket 是裸指针，只在 onOpen ~ onClose 之间有效。
// 线程：只在事件循环线程创建、访问、析构。
struct SocketData {
  ConnPtr conn;
};

// 握手期 Redis 校验结果
// 由 Redis 工作线程里的 verifyTicket 填充，再按值搬运（move）回事件循环线程；不含票据明文。
struct Identity {
  // 票据载荷里的 u：用户 UUID，用于扇出路由
  std::string userId;
  // 票据载荷里的 s：会话令牌的 SHA-256 十六进制，用于复验与按会话踢线（严禁写日志）
  std::string sessionHash;
};
// 票据校验的三种结论：
//   Ok          —— 票据有效且会话仍存在，可以升级；
//   Invalid     —— 票据不存在 / 已用过 / 格式错误 / 会话已失效 → 回 401；
//   Unavailable —— Redis 故障（连不上、超时）→ 回 503，客户端稍后重试，不应当成鉴权失败。
enum class TicketOutcome { Ok, Invalid, Unavailable };

namespace {

using namespace std::chrono_literals;

// 信号处理函数只允许做 async-signal-safe 的事：写一个 lock-free 原子量。
// 真正的停机（关监听、踢连接、停线程）由事件循环里的定时器轮询到后在循环线程执行。
// async-signal-safe：信号可能在任意时刻打断主线程（甚至打断 malloc 内部），处理函数里加锁或分配内存可能死锁或破坏堆，
// 因此只能写「无锁原子变量」这类不依赖任何共享状态的操作。
std::atomic<bool> g_stopRequested{false};
// 编译期断言：若某平台 atomic<bool> 需要内部锁实现，直接编译失败，避免在信号处理函数里隐式加锁。
static_assert(std::atomic<bool>::is_always_lock_free, "signal flag must be lock-free");

constexpr std::size_t kMaxPendingUpgrades = 1024;   // 同时在 Redis 校验中的握手上限，防慢 Redis 时握手堆积
constexpr std::size_t kMaxInflightDefers = 10'000;  // 订阅线程 → 循环线程待执行事件上限
constexpr std::size_t kMaxRecentRevocations = 4096; // 握手期踢线墓碑上限（60s TTL），消除 EXISTS→completeUpgrade 竞态窗口
constexpr auto kRevocationTtl = 60s;                // 覆盖 30s 票据 TTL + Redis 往返余量
constexpr unsigned kSlowConsumerBytes = 64 * 1024;  // §3.4：发送缓冲超过 64KB 判为慢消费者
// 循环线程定时器周期：250ms 轮询一次停机标志、清理过期墓碑、检查是否到了复验时间
constexpr int kTickMs = 250;
constexpr std::size_t kRevalidateBatch = 256;  // 每条 pipeline 的 EXISTS 数，避免单次往返报文过大

// 与 TS 主服务约定的 Redis 键名前缀：票据键 = 前缀 + sha256hex(票据)，会话键 = 前缀 + 会话哈希
constexpr std::string_view kTicketKeyPrefix = "gs:rt:ticket:";
constexpr std::string_view kSessionKeyPrefix = "gs:sess:";

// uWS 的 HTTP 响应对象（false = 非 TLS）。它由 uWS 拥有，我们只拿到裸指针。
using Res = uWS::HttpResponse<false>;

// 以给定状态码拒绝一次 HTTP（含 WebSocket 升级）请求，并要求关闭底层 TCP 连接。
// 参数：res 必须仍然有效（未 aborted、未 end 过）；status 如 "401 Unauthorized"；body 为短文本。
// 线程：事件循环线程。Cache-Control: no-store 防止任何中间层缓存鉴权结果。
void reject(Res* res, std::string_view status, std::string_view body) {
  res->writeStatus(status)->writeHeader("Cache-Control", "no-store")->end(body, /*closeConnection=*/true);
}

// 运行在 Redis 工作线程：一次性票据核销 + 会话存在性校验
//
// 参数：redis —— 工作线程共享的 redis-plus-plus 客户端（内部连接池，线程安全）；
//       key   —— 已拼好的 "gs:rt:ticket:<sha256hex>"，票据明文从未离开事件循环线程。
// 返回：{结论, 身份}；只有 Ok 时身份字段有意义。
// 流程：① GETDEL 原子取出并删除票据 → ② 解析 JSON {u,s} → ③ 白名单校验 u 是 UUID、s 是 64 位 hex
//       → ④ EXISTS gs:sess:<s> 确认会话还在 → Ok。
// 失败路径：任一步不满足 → Invalid（401）；Redis 网络/协议异常 → Unavailable（503）。
// 本函数绝不抛异常（全部 catch），调用方据此可以无条件 deferToLoop 回传结果。
std::pair<TicketOutcome, Identity> verifyTicket(sw::redis::Redis& redis, const std::string& key) {
  try {
    // GETDEL 原子「读并删」：同一票据被并发重放两次握手，只有一个能读到值 —— 票据天然一次性，无 TOCTOU 窗口
    // （TOCTOU = time-of-check to time-of-use：若用 GET 再 DEL 两条命令，两次并发握手都可能在 DEL 之前 GET 成功。）
    // redis.command<OptionalString>：发送任意命令并把回复解析成「可能为空的字符串」，键不存在时为空。
    const auto raw = redis.command<sw::redis::OptionalString>("GETDEL", key);
    // ① 键不存在：票据过期（30s TTL）、已被用过，或根本是伪造的
    if (!raw) return {TicketOutcome::Invalid, {}};
    // ② 解析载荷；allow_exceptions=false 时非法 JSON 得到 discarded 值，is_object() 为 false
    const auto j = nlohmann::json::parse(*raw, nullptr, /*allow_exceptions=*/false);
    if (!j.is_object()) return {TicketOutcome::Invalid, {}};
    const auto u = j.find("u");
    const auto s = j.find("s");
    if (u == j.end() || s == j.end() || !u->is_string() || !s->is_string()) return {TicketOutcome::Invalid, {}};
    Identity id{u->get<std::string>(), s->get<std::string>()};
    // ③ 字符集白名单：保证后续拼进 Redis 键名、做路由比较的值都是干净的
    if (!protocol::isUuidLike(id.userId) || !protocol::isHex64(id.sessionHash)) return {TicketOutcome::Invalid, {}};
    // 票据签发后到握手之间（≤30s）用户可能已退出登录：再确认一次会话仍存在
    // ④ EXISTS 返回存在的键个数，0 表示会话已被删除（退出登录 / 改密 / 封禁）
    std::string sessKey{kSessionKeyPrefix};
    sessKey += id.sessionHash;
    if (redis.exists(sessKey) == 0) return {TicketOutcome::Invalid, {}};
    return {TicketOutcome::Ok, std::move(id)};
  } catch (const sw::redis::Error&) {
    // redis-plus-plus 的全部错误（IoError / TimeoutError / ClosedError / ReplyError ...）都派生自 sw::redis::Error
    return {TicketOutcome::Unavailable, {}};
  } catch (const std::exception&) {
    // 兜底（如 json get 的类型异常）：按无效票据处理
    return {TicketOutcome::Invalid, {}};
  }
}

// 判断关闭码是否由「服务端主动关闭」产生（1008/4001/4008/4009），仅用于决定是否写一条聚合日志；
// 1000/1001/1006 等正常或客户端侧关闭不记日志，避免日志被正常下线刷屏。
bool isServerCloseCode(int code) {
  return code == protocol::kClosePolicy || code == protocol::kCloseSessionInvalid ||
         code == protocol::kCloseSlowConsumer || code == protocol::kCloseReplaced;
}

}  // namespace

// Gateway 的真正实现（Pimpl 的 Impl）。
// 生命周期：由 Gateway 构造时创建、析构时销毁，均在主线程；run() 期间主线程就是事件循环线程。
// 线程归属：除原子成员 eventsDropped_ / inflightDefers_ 以及 worker_ / subscriber_ 的线程内部状态外，
// 所有成员只允许在事件循环线程访问（无锁设计的前提）。
class Gateway::Impl {
 public:
  explicit Impl(Config config);
  ~Impl();
  Impl(const Impl&) = delete;
  Impl& operator=(const Impl&) = delete;

  bool run();

 private:
  // 握手挂起状态，定义见下方
  struct PendingUpgrade;
  // 用户级踢线墓碑：seq = 踢线到达时的 upgradeSeq_，expiresAt = 墓碑过期时间（steady_clock 单调时钟，不受改系统时间影响）
  struct RevokedUser {
    std::uint64_t seq = 0;
    std::chrono::steady_clock::time_point expiresAt{};
  };
  // unique_ptr 的自定义删除器：让 uSockets 的 C 句柄也享受 RAII（离开作用域 / reset 时自动调用对应的 C 关闭函数）
  struct TimerCloser {
    void operator()(us_timer_t* t) const noexcept;
  };
  struct ListenSocketCloser {
    void operator()(us_listen_socket_t* s) const noexcept;
  };

  // 注册 HTTP 与 WebSocket 路由（构造函数末尾调用一次）
  void installRoutes();
  // 250ms 定时器回调：停机轮询、墓碑清理、触发复验
  void onTick();
  // 优雅停机五步（只执行一次）
  void beginShutdown();
  // Redis 校验结果回到循环线程后，完成或拒绝 WebSocket 升级
  void completeUpgrade(const std::shared_ptr<PendingUpgrade>& st, TicketOutcome outcome, Identity identity);
  // uWS open 回调：连接入表、挤出超限旧连接、发 hello
  void onOpen(WebSocket* ws);
  // uWS close 回调：连接出表、socket 指针置空
  void onClose(WebSocket* ws, int code);
  // 把一条事件推给 ev.to 中每个用户的全部在线连接
  void fanout(const Event& ev);
  // 处理一条踢线：记墓碑 + 关闭匹配的在线连接
  void kick(const Kick& k);
  // 删除已过期的墓碑
  void pruneRevocations(std::chrono::steady_clock::time_point now);
  // 某次握手（startSeq）在 Redis 往返期间是否被踢线命中
  [[nodiscard]] bool isUpgradeRevoked(const Identity& id, std::uint64_t startSeq,
                                      std::chrono::steady_clock::time_point now) const;
  // 发起一轮会话批量复验（异步）
  void revalidateSessions();
  // 以指定关闭码关闭一条连接（幂等）
  void closeConn(const ConnPtr& conn, int code, std::string_view reason);
  // 从任意线程把一个任务投递到事件循环线程执行
  void deferToLoop(uWS::MoveOnlyFunction<void()>&& fn);

  // 启动时一次性读入的配置（只读）
  Config config_;
  // 主线程的 uWS 事件循环（不拥有：由 uWS 的 thread_local 管理，进程末尾 releaseEventLoop 释放）
  uWS::Loop* loop_;
  // uWS 应用：持有路由表与监听上下文
  std::unique_ptr<uWS::App> app_;
  // 在线连接表：userId → 连接列表
  ConnectionRegistry<WebSocket> registry_;
  // 正在等待 Redis 校验的握手；用 shared_ptr 作键，同一个对象同时被 Redis 任务 lambda 持有
  std::unordered_set<std::shared_ptr<PendingUpgrade>> pending_;
  // 仅在事件循环线程读写的短时踢线墓碑表（无锁）：堵住「Worker EXISTS 刚通过 → 用户退出/被封踢线先到 → completeUpgrade 后到」微秒级竞态
  // 会话墓碑：sessionHash → 过期时间。透明哈希 + std::equal_to<> 让 find 可以直接用 string_view 查，不构造临时 string。
  std::unordered_map<std::string, std::chrono::steady_clock::time_point, TransparentStringHash, std::equal_to<>>
      revokedSessions_;
  // 用户墓碑：userId → {踢线时的升级序号, 过期时间}
  std::unordered_map<std::string, RevokedUser, TransparentStringHash, std::equal_to<>> revokedUsers_;
  // 监听 socket（run 成功后非空；beginShutdown 里 reset 即关闭监听）
  std::unique_ptr<us_listen_socket_t, ListenSocketCloser> listenSocket_;
  // 250ms 周期定时器（run 里创建；beginShutdown 里 reset 即关闭）
  std::unique_ptr<us_timer_t, TimerCloser> tickTimer_;
  // 下一次会话复验的时间点
  std::chrono::steady_clock::time_point nextRevalidate_;
  // 连接接入序号（单调递增），写入 Connection::seq，用于同用户超限时挤出最旧连接
  std::uint64_t nextSeq_ = 1;
  // 升级发起序号（单调递增），写入 PendingUpgrade::startSeq，与用户墓碑的 seq 比较
  std::uint64_t upgradeSeq_ = 0;
  // 已进入停机流程：拒绝新握手、拒绝挂起握手
  bool shuttingDown_ = false;
  // 是否有一轮复验正在 Redis 往返中（防止重叠发起）
  bool revalidating_ = false;

  // 指标（仅聚合计数，不含任何 ID）
  // 以下三个只在循环线程自增与读取（/metrics 也在循环线程），无需原子
  std::uint64_t eventsTotal_ = 0;
  std::uint64_t fanoutTotal_ = 0;
  std::uint64_t kicksTotal_ = 0;
  // 订阅线程写、循环线程读 → 必须原子；relaxed 足够（纯计数，不用于同步其他数据）
  std::atomic<std::uint64_t> eventsDropped_{0};
  // 跨线程待执行的 defer 数：超过上限直接丢事件（前端轮询兜底），防止循环线程卡顿时 defer 队列无限膨胀
  std::atomic<std::size_t> inflightDefers_{0};

  // 线程成员最后声明 → 最先析构：先 join 掉会调用 deferToLoop 的线程，再销毁 app_/loop 相关成员
  // （C++ 规则：成员按声明顺序构造、按逆序析构。另外 ~Impl 函数体里还显式 stop() 了一次，双保险。）
  std::unique_ptr<RedisWorker> worker_;
  std::unique_ptr<EventSubscriber> subscriber_;
};

// 握手挂起状态：在 upgrade 回调里创建，跨越「循环线程 → Redis 线程 → 循环线程」一次往返。
// res 是 uWS 拥有的裸指针：一旦 onAborted 触发它就失效，所以只能在循环线程、且 aborted==false 时解引用。
//
// 所有权：shared_ptr，同时被三处持有 —— pending_ 集合、投递给 Redis 工作线程的任务 lambda、
// 以及该任务回投循环线程的 defer lambda；onAborted 回调里只持有 weak_ptr（避免引用环）。
// 线程：字段只在循环线程读写；Redis 工作线程只是「搬运」这个 shared_ptr，不读写字段。
// 状态机：创建(aborted=false, done=false) → [客户端断开 → aborted=true] 或 [完成/拒绝 → done=true]；
// 两个标志任一为 true 后，任何路径都不得再碰 res。
struct Gateway::Impl::PendingUpgrade {
  // uWS 的 HTTP 响应对象；完成升级、reject 或 onAborted 之后都不再有效
  Res* res = nullptr;
  // 升级所属的 uWS socket 上下文（upgrade() 需要原样传回）
  us_socket_context_t* context = nullptr;
  std::string secKey;         // upgrade 回调返回后请求头内存即失效，必须先拷贝
  // 客户端声明支持的 WebSocket 扩展（如 permessage-deflate）；compression 已禁用，uWS 会据此协商为「不启用」
  std::string secExtensions;
  std::uint64_t startSeq = 0; // 升级发起时的本地单调序号：只拦截本次升级期间到达的用户级踢线，绝不误伤重登后的新连接
  // 客户端在 Redis 往返期间断开（onAborted 已触发）
  bool aborted = false;
  // 已经回过响应（升级成功或拒绝），防止重复处理
  bool done = false;
};

// 删除器实现：关闭 uSockets 定时器 / 监听 socket。us_listen_socket_close 的首参 0 表示非 TLS。
void Gateway::Impl::TimerCloser::operator()(us_timer_t* t) const noexcept { us_timer_close(t); }
void Gateway::Impl::ListenSocketCloser::operator()(us_listen_socket_t* s) const noexcept { us_listen_socket_close(0, s); }

// 运行在信号处理上下文：只写原子标志。relaxed 即可 —— 读方（onTick）只关心「迟早看到 true」，不依赖其他内存的可见性。
void Gateway::requestStopFromSignal() noexcept { g_stopRequested.store(true, std::memory_order_relaxed); }

// Impl 构造（主线程）。
// ① 初始化列表：保存配置、取得本线程的 uWS Loop、创建 App、按单用户上限建连接表。
// ② 清零停机标志（同进程内多次构造时不残留上次的请求）。
// ③ 启动 2 个 Redis 工作线程（队列上限 4096）。
// ④ 启动订阅线程，注入两个回调：onEvent / onKick 都运行在订阅线程，只负责把任务 defer 回循环线程。
// ⑤ 注册路由。注意此时还没有 listen，真正对外服务从 run() 开始。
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
          // onEvent：运行在订阅线程，ev 已经过 parseEvent 白名单校验
          .onEvent =
              [this](Event&& ev) {
                // 背压：循环线程处理不过来时宁可丢事件（前端 60s 轮询安全网兜底），也不让 defer 队列吃光内存
                // fetch_add 返回自增前的旧值：旧值已达上限说明队列满，回滚计数并记一次丢弃
                if (inflightDefers_.fetch_add(1, std::memory_order_relaxed) >= kMaxInflightDefers) {
                  inflightDefers_.fetch_sub(1, std::memory_order_relaxed);
                  eventsDropped_.fetch_add(1, std::memory_order_relaxed);
                  return;
                }
                // 把事件按值移进 lambda，交给循环线程；执行时先把在途计数减一，再扇出
                deferToLoop([this, ev = std::move(ev)] {
                  inflightDefers_.fetch_sub(1, std::memory_order_relaxed);
                  fanout(ev);
                });
              },
          // onKick：运行在订阅线程；踢线频率极低，不计入 inflightDefers_ 上限
          .onKick = [this](Kick&& k) { deferToLoop([this, k = std::move(k)] { kick(k); }); },
          // 连接状态回调暂未使用（订阅线程自己会写 connected / disconnected 日志）
          .onState = nullptr,
      });
  installRoutes();
}

// Impl 析构（主线程，run() 已返回后）。
Gateway::Impl::~Impl() {
  // 先停并 join 所有会调用 deferToLoop 的线程，之后才轮到 app_ 与事件循环相关成员析构
  // stop() = request_stop + join：订阅线程最多等一次 1s 读超时；工作线程会先把队列里剩余任务执行完再退出
  // （见 redis_bridge.cpp RedisWorker::run 的说明），这些任务的 defer 只会排进已停转的循环、不会再被执行。
  if (subscriber_) subscriber_->stop();
  if (worker_) worker_->stop();
}

// 跨线程投递：任何线程都可调用；fn 之后会在事件循环线程执行。
// MoveOnlyFunction：uWS 自带的「只能移动的 std::function」，允许 lambda 捕获 move-only 对象。
void Gateway::Impl::deferToLoop(uWS::MoveOnlyFunction<void()>&& fn) {
  // Loop::defer：加锁追加到循环的 defer 队列，再 us_wakeup_loop（Linux eventfd / macOS kqueue EVFILT_USER）唤醒 epoll_wait/kevent
  // eventfd：内核提供的「计数器文件描述符」，写入它会让正在 epoll_wait 的循环线程立刻醒来，进而执行 defer 队列里的任务。
  // 这是「其他线程 → Reactor 线程」通信的标准做法：只有循环线程碰 socket，其他线程只投递任务。
  loop_->defer(std::move(fn));
}

// 注册全部路由（构造期调用一次，主线程）。uWS 按注册顺序匹配，最后的 "/*" 兜底 404。
void Gateway::Impl::installRoutes() {
  // 存活探针：只要事件循环能处理请求就回 "ok"（health_probe.cpp 据此判断健康）
  app_->get("/healthz", [](Res* res, uWS::HttpRequest*) {
    res->writeHeader("Cache-Control", "no-store")->end("ok");
  });

  // Prometheus 文本格式指标：每行「指标名 空格 数值」。只暴露聚合计数，不含任何用户 ID。
  // 运行在循环线程，读取非原子计数是安全的。
  app_->get("/metrics", [this](Res* res, uWS::HttpRequest*) {
    std::string body;
    body.reserve(256);
    // 小工具：追加一行 "name value\n"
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

  // WebSocket 端点 /rt。
  // WebSocket 升级握手（首次出现）：浏览器先发一个普通 HTTP GET，带 Upgrade: websocket、
  // Sec-WebSocket-Key（随机值，服务端据此算出 Sec-WebSocket-Accept 证明自己懂协议）、
  // Sec-WebSocket-Protocol（子协议候选列表，服务端必须从中「选一个」回显）、Sec-WebSocket-Extensions（如压缩扩展）。
  // 服务端回 101 Switching Protocols 后，同一条 TCP 连接改为按 WebSocket 帧收发。
  // 本项目把一次性票据塞进子协议列表（"gs.v1, tk.<票据>"），因为浏览器 WebSocket API 不能自定义请求头。
  app_->ws<SocketData>(
      "/rt",
      {
          // 不启用 permessage-deflate 压缩（事件帧 < 200B，压缩收益为负）
          .compression = uWS::DISABLED,
          // 上行只允许 ≤64B 的 ping；512B 是帧解析层硬上限，超出由 uWS 直接断开，杜绝大帧占内存
          .maxPayloadLength = 512,
          // 60s 无任何流量判僵尸连接；sendPingsAutomatically 在空闲期自动发协议层 Ping，浏览器自动回 Pong
          // Ping/Pong：WebSocket 协议内置的控制帧，浏览器收到 Ping 会自动回 Pong（JS 层看不到），用来探测连接是否还活着。
          .idleTimeout = 60,
          // uWS 自身丢帧阈值放到 128KB；我们在 64KB 处主动 4008 断开，保证关闭帧还能写进缓冲
          // 背压（backpressure）：对端读得慢时，内核发送缓冲写满，uWS 把剩余数据暂存在用户态缓冲区；
          // ws->getBufferedAmount() 就是这块缓冲的字节数。
          .maxBackpressure = 128 * 1024,
          // 超过 maxBackpressure 时不让 uWS 自动关连接，由我们按 64KB 阈值主动以 4008 关闭（关闭码可被前端识别）
          .closeOnBackpressureLimit = false,
          // 服务端发送不重置空闲计时：只有「收到」客户端数据（含 Pong）才算活着，防止单向推送让死连接永不超时（uWS 约定）
          .resetIdleTimeoutOnSend = false,
          .sendPingsAutomatically = true,
          // 不限制连接最长寿命（0 = 关闭该功能）
          .maxLifetime = 0,
          // upgrade 回调：收到升级请求时触发（循环线程）。它不立即升级，而是异步去 Redis 校验票据。
          // 主流程：
          //   ① 停机中 → 503；② Origin 白名单 → 403；③ 子协议里取票据 → 401；④ 容量（总连接 + 挂起握手）→ 503；
          //   ⑤ 拷贝升级所需的请求头，生成 startSeq；⑥ 票据立即哈希成 Redis 键名；⑦ 登记 pending_ 与 onAborted；
          //   ⑧ 投递到 Redis 工作线程 verifyTicket，结果再 defer 回循环线程调用 completeUpgrade；
          //   ⑨ 队列满投递失败 → 503。
          // 本回调返回时既没有 upgrade 也没有 end：uWS 要求此时必须已注册 onAborted，否则视为错误（uWS 约定）。
          .upgrade =
              [this](Res* res, uWS::HttpRequest* req, us_socket_context_t* context) {
                // ① 已进入停机：不接新连接
                if (shuttingDown_) return reject(res, "503 Service Unavailable", "unavailable");
                // ② Origin 校验：浏览器会自动带上页面来源，防止任意第三方网页用用户身份连过来（跨站 WebSocket 劫持）
                const auto origin = protocol::normalizeOrigin(req->getHeader("origin"));
                if (origin.empty() || !config_.allowedOrigins.contains(origin)) {
                  return reject(res, "403 Forbidden", "forbidden");
                }
                // ③ 从 Sec-WebSocket-Protocol 取票据（只做格式校验，真伪留给 Redis）；返回的 string_view 指向请求头内存
                const auto ticket = protocol::extractTicket(req->getHeader("sec-websocket-protocol"));
                if (!ticket) return reject(res, "401 Unauthorized", "unauthorized");
                // ④ 容量：已建立连接 + 正在校验的握手 不得超过 maxConns；挂起握手本身另有 1024 上限
                if (registry_.size() + pending_.size() >= config_.maxConns || pending_.size() >= kMaxPendingUpgrades) {
                  return reject(res, "503 Service Unavailable", "unavailable");
                }

                // ⑤ 创建挂起状态。req 只在本回调内有效，后面异步完成升级需要的头必须拷贝成 std::string
                auto st = std::make_shared<PendingUpgrade>();
                st->res = res;
                st->context = context;
                st->secKey = std::string{req->getHeader("sec-websocket-key")};
                st->secExtensions = std::string{req->getHeader("sec-websocket-extensions")};
                st->startSeq = ++upgradeSeq_;

                // 票据明文只活在这一帧栈上：立刻哈希成键名，跨线程只带走哈希
                // ⑥ Redis 里存的也是 sha256(票据) 作键，即便 Redis 数据泄露也拿不到可用票据
                std::string key{kTicketKeyPrefix};
                key += sha256Hex(*ticket);

                // ⑦ 登记挂起，并注册「客户端中途断开」回调
                pending_.insert(st);
                // 客户端在 Redis 往返期间断开：uWS 触发 onAborted，此后 res 失效。
                // 捕获 weak_ptr 而非 shared_ptr，避免 res 内部持有的回调与 st 形成引用环导致泄漏。
                // weak_ptr::lock()：若对象还活着返回一个有效 shared_ptr（临时增加引用），否则返回空。
                // 此回调运行在循环线程。
                res->onAborted([this, weak = std::weak_ptr<PendingUpgrade>(st)] {
                  if (auto s = weak.lock()) {
                    s->aborted = true;
                    pending_.erase(s);
                  }
                });

                // ⑧ 投递 Redis 任务。外层 lambda 运行在 Redis 工作线程：只做 I/O，不碰任何 uWS 对象；
                // 内层 lambda 经 defer 回到循环线程，再调用 completeUpgrade。st 的 shared_ptr 随两层 lambda 传递，保证对象存活。
                const bool queued = worker_->post([this, st, key = std::move(key)](sw::redis::Redis& redis) {
                  auto [verdict, who] = verifyTicket(redis, key);
                  // 初始化捕获（name = expr）：把 who 移动进 lambda 而不是拷贝；结构化绑定在 C++17 不能被直接捕获，C++20 才放开
                  deferToLoop([this, st, outcome = verdict, identity = std::move(who)]() mutable {
                    completeUpgrade(st, outcome, std::move(identity));
                  });
                });
                // ⑨ 队列满或已停机：撤销挂起并立即 503（此时仍在 upgrade 回调内，res 有效）
                if (!queued) {
                  pending_.erase(st);
                  st->done = true;
                  reject(res, "503 Service Unavailable", "unavailable");
                }
              },
          // open 回调：completeUpgrade 里 res->upgrade() 成功后由 uWS 同步触发（循环线程）
          .open = [this](WebSocket* ws) { onOpen(ws); },
          // message 回调：收到客户端一个完整的数据帧（循环线程）。
          // 协议只允许上行 {"t":"ping"}（应用层心跳）：是 → 回 pong 并顺带检查背压；其他任何内容 → 1008 断开。
          .message =
              [this](WebSocket* ws, std::string_view message, uWS::OpCode opCode) {
                // 拷贝一份 shared_ptr：end() 会同步析构 SocketData，保证本帧内 conn 仍然存活
                const ConnPtr conn = ws->getUserData()->conn;
                if (protocol::classifyUpstream(message, opCode == uWS::OpCode::TEXT) == protocol::Upstream::Ping) {
                  ws->send(protocol::kPongFrame, uWS::OpCode::TEXT);
                  // 连 pong 都积压超过 64KB，说明客户端几乎不读数据 → 判慢消费者
                  if (ws->getBufferedAmount() > kSlowConsumerBytes) {
                    registry_.remove(conn.get());
                    closeConn(conn, protocol::kCloseSlowConsumer, "slow consumer");
                  }
                  return;
                }
                // 协议违规：先摘表再关闭（closeConn 内部的 end 会同步触发 onClose，摘表是幂等的）
                registry_.remove(conn.get());
                closeConn(conn, protocol::kClosePolicy, "policy violation");
              },
          // 以下回调本网关不需要：dropped（发送因背压被丢弃）、drain（背压缓冲排空）、
          // ping/pong（协议层控制帧通知）、subscription（uWS 内置 pub/sub，我们自己管路由不用它）
          .dropped = nullptr,
          .drain = nullptr,
          .ping = nullptr,
          .pong = nullptr,
          .subscription = nullptr,
          // close 回调：连接关闭（无论哪一方发起、正常或异常）时触发（循环线程）
          .close = [this](WebSocket* ws, int code, std::string_view) { onClose(ws, code); },
      });

  // 兜底：其他任何路径与方法都回 404
  app_->any("/*", [](Res* res, uWS::HttpRequest*) { res->writeStatus("404 Not Found")->end("not found"); });
}

// 完成（或拒绝）一次挂起的升级。运行在循环线程，由 upgrade 回调 ⑧ 中的 defer 触发。
// 参数：st —— 挂起状态；outcome / identity —— verifyTicket 的结果。
// 前置条件：只有 aborted==false 且 done==false 时 res 才有效。
// 主流程：① 过滤已断开 / 已处理 → ② 标记完成并移出 pending_ → ③ 停机 / Redis 故障 / 满载 → 503
//        → ④ 票据无效或被墓碑命中 → 401 → ⑤ 构造 Connection，调用 res->upgrade 回 101（同步触发 onOpen）。
void Gateway::Impl::completeUpgrade(const std::shared_ptr<PendingUpgrade>& st, TicketOutcome outcome, Identity identity) {
  // aborted：客户端早已断开，res 是悬空指针，任何访问都是 use-after-free —— 这正是必须先判这个标志的原因
  // done：停机流程（beginShutdown ③）已经替它回过 503
  if (st->aborted || st->done) return;
  st->done = true;
  pending_.erase(st);
  Res* res = st->res;

  // 从别的线程回来的 HttpResponse 不在 uWS 的自动 cork 区间内，手动 cork 把状态行与头部合并成一次 write
  // cork（首次出现）：先把多次小写入攒进同一个缓冲，回调结束时一次性 send 系统调用发出，减少系统调用与 TCP 小包。
  // uWS 在它自己触发的回调里会自动 cork；defer 回来的代码不在其中，所以要手动包一层。
  if (shuttingDown_ || outcome == TicketOutcome::Unavailable || registry_.size() >= config_.maxConns) {
    res->cork([res] { reject(res, "503 Service Unavailable", "unavailable"); });
    return;
  }
  // 墓碑检查：堵住「Redis 里 EXISTS 刚通过，踢线消息先于本 defer 到达循环线程」的竞态（详见 kick 的说明）
  if (outcome != TicketOutcome::Ok ||
      isUpgradeRevoked(identity, st->startSeq, std::chrono::steady_clock::now())) {
    res->cork([res] { reject(res, "401 Unauthorized", "unauthorized"); });
    return;
  }

  // ⑤ 新连接对象；socket 字段要等 onOpen 才填上
  auto conn = std::make_shared<Conn>();
  conn->userId = std::move(identity.userId);
  conn->sessionHash = std::move(identity.sessionHash);
  conn->seq = nextSeq_++;
  res->cork([&] {
    // 只回选中的 gs.v1，绝不回显 tk.<ticket>（§3.3.4）；upgrade 内部会同步触发 open 回调
    // 子协议（首次出现）：客户端在 Sec-WebSocket-Protocol 里列出候选，服务端在 101 响应里回显其中一个表示选中。
    // 这里 SocketData{conn} 被移交给 uWS，成为该连接的 UserData（强引用②）。
    // "res->template upgrade<...>"：res 依赖模板参数时调用成员模板需要 template 关键字消歧（语法要求）。
    res->template upgrade<SocketData>(SocketData{std::move(conn)}, st->secKey, protocol::kSubprotocol,
                                      st->secExtensions, st->context);
  });
}

// uWS open 回调（循环线程）：升级成功，连接正式在线。
// ① 回填 socket 裸指针（从此刻到 onClose 之间有效）；② 入表，若同用户超过上限，关闭被挤出的最旧连接（4009）；
// ③ 发送 hello 帧（告知协议版本与建议心跳间隔 25s）。
void Gateway::Impl::onOpen(WebSocket* ws) {
  const auto& conn = ws->getUserData()->conn;
  conn->socket = ws;
  // add 已先把被挤出者摘出表，再在这里逐个关闭 —— 关闭会同步触发它们的 onClose，此时表已不在遍历中
  for (const auto& old : registry_.add(conn)) closeConn(old, protocol::kCloseReplaced, "too many connections");
  ws->send(protocol::kHelloFrame, uWS::OpCode::TEXT);
}

// uWS close 回调（循环线程）：连接已关闭，code 为关闭码。
// 关闭码（首次出现）：WebSocket 关闭帧里带的 2 字节数字，1000 正常、1001 服务端下线、1008 违反策略，
// 4000–4999 留给应用自定义（本项目 4001 会话失效 / 4008 慢消费者 / 4009 被新连接顶替）。
void Gateway::Impl::onClose(WebSocket* ws, int code) {
  // uWS 在此回调返回后立即析构 SocketData：这里是最后一次安全访问 conn 的机会
  // 若 conn 为空（理论上不会），跳过表操作
  if (const auto& conn = ws->getUserData()->conn) {
    registry_.remove(conn.get());  // 幂等：挤出/踢线路径已提前摘表
    conn->socket = nullptr;        // 仍被 weak_ptr 观察者（复验任务）锁住时，也不会再碰已关闭的 socket
  }
  // 只记服务端主动关闭的聚合日志（关闭码 + 当前连接数），不含任何 ID
  if (isServerCloseCode(code)) {
    log::info("close code=" + std::to_string(code) + " conns=" + std::to_string(registry_.size()));
  }
}

// 主动关闭一条连接（循环线程）。幂等：第二次调用时 socket 已为空，直接跳过。
// 前置条件：调用方通常已先把 conn 从 registry_ 摘掉（摘表在前、关闭在后，避免 onClose 回调里改动正在遍历的容器）。
// end(code, reason)：发送 WebSocket 关闭帧并关闭连接（uWS 约定），会同步触发 onClose。
void Gateway::Impl::closeConn(const ConnPtr& conn, int code, std::string_view reason) {
  // std::exchange 先置空再 end()：end() 会同步回调 onClose，置空保证同一连接绝不被二次 end
  if (auto* ws = std::exchange(conn->socket, nullptr)) ws->end(code, reason);
}

// 事件扇出（循环线程，由订阅线程 onEvent 经 defer 触发）。
// 对 ev.to 里每个 userId：取该用户连接快照 → 逐个 send 预拼好的帧 → 发送后检查背压，超 64KB 以 4008 断开。
// 复杂度：O(接收者数 × 每用户连接数)，两者上限分别为 64 和 maxPerUser（默认 5）；帧只序列化过一次（在订阅线程）。
void Gateway::Impl::fanout(const Event& ev) {
  ++eventsTotal_;
  for (const auto& userId : ev.to) {
    // forUser 返回快照：send 后若触发 4008 摘表，不影响本轮迭代
    for (const auto& conn : registry_.forUser(userId)) {
      auto* ws = conn->socket;
      // 本轮中已被关闭的连接（socket 已置空）跳过
      if (ws == nullptr) continue;
      // send：写入 uWS 发送缓冲；能直接写进内核就立刻写，写不完的部分留在用户态缓冲（即背压）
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

// 处理一条踢线（循环线程，由订阅线程 onKick 经 defer 触发）。
//
// 为什么需要「墓碑表」：握手是异步的 ——
//   t0 循环线程投递 verifyTicket；t1 工作线程 EXISTS 会话 → 存在；
//   t2 用户退出登录，TS 发布 kick，订阅线程 defer 到循环线程，kick 执行时该连接还没入表，takeSession 什么也摘不到；
//   t3 verifyTicket 的结果 defer 回来，completeUpgrade 若不检查就会让一个已失效会话的连接上线。
// 墓碑表记住「最近 60s 内被踢的会话 / 用户」，completeUpgrade 时再查一次即可堵住这个窗口。
//
// 会话墓碑：该会话已永久失效，60s 内任何用它完成的升级都拒绝。
// 用户墓碑：记录踢线时刻的 upgradeSeq_；只有 startSeq <= seq（即在踢线之前就已发起）的升级会被拒，
// 踢线之后用户重新登录、重新发起的升级 startSeq 更大，不受影响 —— 这就是 startSeq 的意义。
//
// 主流程：① 表满时先清过期；② 记会话 / 用户墓碑（仍满则放弃记录，在线连接照样会被踢）；
//        ③ 有 s 按会话摘、否则按用户摘；④ 逐个以 4001 关闭。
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
  // 注意：若一条消息同时带 u 与 s，在线连接只按 s 摘，但上面仍会记下用户墓碑（TS 侧目前只发其中一个字段）。
  auto victims = k.sessionHash ? registry_.takeSession(*k.sessionHash)
                               : (k.userId ? registry_.takeUser(*k.userId) : ConnectionRegistry<WebSocket>::ConnList{});
  for (const auto& conn : victims) {
    ++kicksTotal_;
    closeConn(conn, protocol::kCloseSessionInvalid, "session revoked");
  }
}

// 删除所有已过期的墓碑（循环线程）。std::erase_if（C++20）对关联容器按谓词批量删除，O(表大小)。
void Gateway::Impl::pruneRevocations(std::chrono::steady_clock::time_point now) {
  std::erase_if(revokedSessions_, [now](const auto& kv) { return kv.second <= now; });
  std::erase_if(revokedUsers_, [now](const auto& kv) { return kv.second.expiresAt <= now; });
}

// 判断一次升级是否被墓碑命中（循环线程，completeUpgrade 调用）。
// 返回 true 的两种情况：该会话 60s 内被踢过；或该用户 60s 内被整体踢过、且本次升级在踢线之前就已发起（seq >= startSeq）。
// 查表用 string_view（透明哈希），不分配内存。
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

// 会话批量复验（循环线程，onTick 每 revalidateEvery 触发一次）。
// 目的：兜底「踢线消息丢失」（例如网关重启期间错过的 kick）或会话自然过期——在线连接的会话已不存在就以 4001 关闭。
// 主流程：
//   ① 已有一轮在途或没有连接 → 直接返回；
//   ② 取 weak_ptr 快照，并去重收集会话哈希（同一会话多个标签页只查一次）；
//   ③ 投递到 Redis 工作线程：按 256 个一批用 pipeline 发 EXISTS，收集已失效的哈希；
//   ④ defer 回循环线程：逐个 lock 快照，仍在线且会话已失效的连接摘表 + 4001 关闭。
// 失败路径：Redis 出错 → 本轮放弃（失败放行）；队列满投递失败 → 清 revalidating_，下个周期再试。
// 为什么用 weak_ptr：Redis 往返期间连接可能已正常关闭，weak_ptr 既不会让已关闭连接「续命」，也不会悬空。
void Gateway::Impl::revalidateSessions() {
  if (revalidating_ || registry_.size() == 0) return;
  auto snapshot = registry_.snapshotWeak();
  std::vector<std::string> hashes;
  {
    // seen 里的 string_view 指向连接对象内的 sessionHash；本作用域内连接表不变、对象都由表强持有，所以视图有效
    std::unordered_set<std::string_view> seen;
    for (const auto& w : snapshot) {
      if (auto c = w.lock(); c && seen.insert(c->sessionHash).second) hashes.push_back(c->sessionHash);
    }
  }
  revalidating_ = true;
  // 以下外层 lambda 运行在 Redis 工作线程：只用到按值搬过来的 snapshot / hashes，不访问任何 Impl 的非原子成员
  const bool queued = worker_->post([this, snapshot = std::move(snapshot), hashes = std::move(hashes)](
                                        sw::redis::Redis& redis) mutable {
    std::unordered_set<std::string> dead;
    bool ok = true;
    try {
      // pipeline 批量 EXISTS：N 个会话只需 ⌈N/256⌉ 次 RTT，而不是 N 次
      // pipeline（首次出现）：把多条命令一次性写给 Redis，再一次性读回全部回复；省掉每条命令各一次的网络往返。
      // redis.pipeline(false)：false 表示不为本 pipeline 新建独立连接，而是从连接池借一条（redis-plus-plus 约定）。
      for (std::size_t off = 0; off < hashes.size(); off += kRevalidateBatch) {
        const auto end = std::min(hashes.size(), off + kRevalidateBatch);
        auto pipe = redis.pipeline(false);
        for (auto i = off; i < end; ++i) pipe.exists(std::string{kSessionKeyPrefix} + hashes[i]);
        // exec 真正发送并收齐回复；replies.get<long long>(k) 取第 k 条命令的整数回复（EXISTS 返回 0/1）
        auto replies = pipe.exec();
        for (auto i = off; i < end; ++i) {
          if (replies.get<long long>(i - off) == 0) dead.insert(hashes[i]);
        }
      }
    } catch (const sw::redis::Error&) {
      ok = false;  // Redis 故障时「失败放行」：不因基础设施抖动批量踢人，踢线频道仍能实时生效
    }
    // 回到循环线程执行收尾
    deferToLoop([this, snapshot = std::move(snapshot), dead = std::move(dead), ok] {
      revalidating_ = false;
      if (!ok) {
        log::warn("session revalidation skipped category=redis_error");
        return;
      }
      std::size_t closed = 0;
      for (const auto& w : snapshot) {
        // weak_ptr::lock 失败 = 连接已在 Redis 往返期间关闭，安全跳过
        // socket != nullptr 再确认一次：对象可能还被别处短暂持有但连接已关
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

// 250ms 定时器回调（循环线程，由 uSockets 定时器触发，见 run()）。
// ① 收到停机信号 → defer 执行 beginShutdown（只投递一次的效果由 shuttingDown_ 与 beginShutdown 自身幂等保证）；
// ② 有墓碑就清理过期项；③ 到点则发起会话复验，并排定下一次时间。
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

// 优雅停机（循环线程，幂等）。五步走完后事件循环里没有任何活跃句柄，app_->run() 自然返回，run() 随之返回。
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
  //    标记 done 后，即便它们的 Redis 结果稍后 defer 回来，completeUpgrade 也会直接忽略。
  for (const auto& st : pending_) {
    if (st->aborted || st->done) continue;
    st->done = true;
    Res* res = st->res;
    res->cork([res] { reject(res, "503 Service Unavailable", "unavailable"); });
  }
  pending_.clear();
  // 4. 全部在线连接以 1001（Going Away）关闭，客户端据此退避重连到新实例
  //    drain 先一次性清空连接表，再逐个关闭，onClose 里的幂等 remove 都是空操作。
  for (const auto& conn : registry_.drain()) closeConn(conn, protocol::kCloseGoingAway, "server shutdown");
  // 5. 关闭剩余 HTTP keep-alive 等 socket；没有活跃句柄后 run() 自然返回
  app_->close();
}

// 启动（主线程，阻塞直到停机完成）。
// ① listen 端口：uWS 同步调用回调，成功时 ls 非空，交给 listenSocket_ 托管；失败直接返回 false。
// ② 创建 250ms 周期定时器。uSockets 定时器回调是纯 C 函数指针，不能捕获 this，
//    所以创建时申请 sizeof(Impl*) 字节的「扩展区」（us_timer_ext），把 this 存进去，回调里再取出来调用 onTick。
// ③ 排定首次复验时间。④ app_->run() 进入事件循环，直到 beginShutdown 关掉所有句柄后返回。
bool Gateway::Impl::run() {
  app_->listen(static_cast<int>(config_.port), [this](us_listen_socket_t* ls) {
    if (ls != nullptr) listenSocket_.reset(ls);
  });
  if (!listenSocket_) {
    log::error("listen failed port=" + std::to_string(config_.port));
    return false;
  }

  // RAII 定时器：unique_ptr + 自定义 deleter（us_timer_close），任何提前返回路径都不会泄漏
  // fallthrough=0：该定时器算作「活跃句柄」，会让事件循环保持运行（停机时必须显式关闭它，见 beginShutdown 第 2 步）
  tickTimer_.reset(us_create_timer(reinterpret_cast<us_loop_t*>(loop_), /*fallthrough=*/0, sizeof(Impl*)));
  *static_cast<Impl**>(us_timer_ext(tickTimer_.get())) = this;
  // us_timer_set(定时器, 回调, 首次触发毫秒, 重复间隔毫秒)；回调是无捕获 lambda，可隐式转换为 C 函数指针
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
// 外壳的每个函数都只是转发给 impl_；析构 = default 写在这里（此处 Impl 已是完整类型）。

Gateway::Gateway(Config config) : impl_(std::make_unique<Impl>(std::move(config))) {}
Gateway::~Gateway() = default;
bool Gateway::run() { return impl_->run(); }
// 释放当前（主）线程的 uWS Loop。必须在 Gateway 析构后调用：Impl 里的 App 与线程都依赖这个 Loop。
void Gateway::releaseEventLoop() { uWS::Loop::get()->free(); }

}  // namespace gs
