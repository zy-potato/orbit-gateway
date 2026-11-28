// 在线连接表（docs/data/v1.2-5-realtime.md §3.6）：unordered_map<userId, 小向量<连接>>。
//
// 线程模型：只在事件循环线程读写，因此不加锁——跨线程的订阅/Redis 结果一律经 Loop::defer 回到本线程再碰它。
// 生命周期：表持有 shared_ptr<Connection>（唯一强引用来源之一，另一个在 uWS 每连接 UserData 里），
// 异步任务（5 分钟会话复验）只拿 weak_ptr：连接在 Redis 往返期间关掉时 lock() 失败即跳过，既不悬空也不续命。
// 模板参数 Socket 让单测用假 socket 类型覆盖增删、挤出逻辑，生产里是 uWS::WebSocket<...>。
#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

namespace gs {

template <typename Socket>
struct Connection {
  Socket* socket = nullptr;  // 非拥有：uWS 管理 socket 内存；close 回调里置空，之后绝不解引用
  std::string userId;
  std::string sessionHash;  // 只用于复验与踢线匹配，严禁写日志
  std::uint64_t seq = 0;    // 单调递增接入序号：同用户超限时挤出最小者（最旧）
};

// 透明哈希：用 string_view 直接查 unordered_map<std::string,...>，扇出热路径不为查表临时构造 std::string
struct TransparentStringHash {
  using is_transparent = void;
  std::size_t operator()(std::string_view s) const noexcept { return std::hash<std::string_view>{}(s); }
};

template <typename Socket>
class ConnectionRegistry {
 public:
  using Conn = Connection<Socket>;
  using ConnPtr = std::shared_ptr<Conn>;
  // 单用户上限只有 5：连续内存的 vector 线性扫描比任何节点式容器都快（cache 友好），这就是「小向量」
  using ConnList = std::vector<ConnPtr>;

  explicit ConnectionRegistry(std::size_t maxPerUser) : maxPerUser_(std::max<std::size_t>(1, maxPerUser)) {}

  // 新连接入表。若该用户超出上限，按接入顺序挤出最旧连接并「先从表里摘掉」再返回给调用方关闭——
  // uWS 的 end() 会同步触发 close 回调，先摘表再关闭可避免回调里二次修改正在遍历的容器。
  [[nodiscard]] std::vector<ConnPtr> add(ConnPtr conn) {
    auto& list = byUser_[conn->userId];
    list.push_back(std::move(conn));
    ++total_;
    std::vector<ConnPtr> evicted;
    while (list.size() > maxPerUser_) {
      auto oldest = std::min_element(list.begin(), list.end(),
                                     [](const ConnPtr& a, const ConnPtr& b) { return a->seq < b->seq; });
      evicted.push_back(std::move(*oldest));
      list.erase(oldest);
      --total_;
    }
    return evicted;
  }

  // 幂等删除：close 回调与主动挤出/踢线都会调用，第二次找不到直接返回 false
  bool remove(const Conn* conn) {
    if (conn == nullptr) return false;
    const auto it = byUser_.find(std::string_view{conn->userId});
    if (it == byUser_.end()) return false;
    auto& list = it->second;
    const auto pos = std::find_if(list.begin(), list.end(), [conn](const ConnPtr& p) { return p.get() == conn; });
    if (pos == list.end()) return false;
    list.erase(pos);
    --total_;
    if (list.empty()) byUser_.erase(it);  // 防止下线用户的空 vector 永久驻留（内存只随在线人数增长）
    return true;
  }

  // 扇出查询：返回快照拷贝（≤5 个 shared_ptr），调用方逐个 send 期间即使触发挤出/关闭也不会迭代器失效
  [[nodiscard]] ConnList forUser(std::string_view userId) const {
    const auto it = byUser_.find(userId);
    return it == byUser_.end() ? ConnList{} : it->second;
  }

  // 踢线：摘出该用户全部连接
  [[nodiscard]] ConnList takeUser(std::string_view userId) {
    const auto it = byUser_.find(userId);
    if (it == byUser_.end()) return {};
    ConnList out = std::move(it->second);
    total_ -= out.size();
    byUser_.erase(it);
    return out;
  }

  // 踢线：摘出持有某会话哈希的全部连接（低频操作，线性扫描即可）
  [[nodiscard]] ConnList takeSession(std::string_view sessionHash) {
    ConnList out;
    for (auto it = byUser_.begin(); it != byUser_.end();) {
      auto& list = it->second;
      for (auto p = list.begin(); p != list.end();) {
        if ((*p)->sessionHash == sessionHash) {
          out.push_back(std::move(*p));
          p = list.erase(p);
          --total_;
        } else {
          ++p;
        }
      }
      it = list.empty() ? byUser_.erase(it) : std::next(it);
    }
    return out;
  }

  // 停机：一次性摘出全部连接
  [[nodiscard]] ConnList drain() {
    ConnList out;
    out.reserve(total_);
    for (auto& [_, list] : byUser_) {
      for (auto& p : list) out.push_back(std::move(p));
    }
    byUser_.clear();
    total_ = 0;
    return out;
  }

  // 会话复验快照：只给 weak_ptr，不延长任何连接寿命
  [[nodiscard]] std::vector<std::weak_ptr<Conn>> snapshotWeak() const {
    std::vector<std::weak_ptr<Conn>> out;
    out.reserve(total_);
    for (const auto& [_, list] : byUser_) {
      for (const auto& p : list) out.emplace_back(p);
    }
    return out;
  }

  [[nodiscard]] std::size_t size() const noexcept { return total_; }
  [[nodiscard]] std::size_t userCount() const noexcept { return byUser_.size(); }

 private:
  std::size_t maxPerUser_;
  std::size_t total_ = 0;
  std::unordered_map<std::string, ConnList, TransparentStringHash, std::equal_to<>> byUser_;
};

}  // namespace gs
