// 在线连接表（docs/data/v1.2-5-realtime.md §3.6）：unordered_map<userId, 小向量<连接>>。
//
// 【文件导读】
// 解决什么问题：扇出时要按 userId 快速找到该用户的全部在线 WebSocket；踢线时要按用户或按会话批量摘除；
// 停机时要一次清空；复验时要拿到所有连接的「弱引用快照」。
// 在链路中的位置：gateway.cpp 的 onOpen 入表、onClose / 挤出 / 踢线 / 复验 出表、fanout 查表。
// 主要类型：Connection（一条在线连接的元数据）、TransparentStringHash（零分配查表）、ConnectionRegistry（表本身）。
// 建议阅读顺序：Connection → ConnectionRegistry::add / remove → forUser → takeUser / takeSession → drain / snapshotWeak。
//
// 线程模型：只在事件循环线程读写，因此不加锁——跨线程的订阅/Redis 结果一律经 Loop::defer 回到本线程再碰它。
// 生命周期：表持有 shared_ptr<Connection>（唯一强引用来源之一，另一个在 uWS 每连接 UserData 里），
// 异步任务（5 分钟会话复验）只拿 weak_ptr：连接在 Redis 往返期间关掉时 lock() 失败即跳过，既不悬空也不续命。
// 模板参数 Socket 让单测用假 socket 类型覆盖增删、挤出逻辑，生产里是 uWS::WebSocket<...>。
//
// 智能指针速览（首次出现）：
//   - std::shared_ptr<T>：引用计数的共享所有权，最后一个 shared_ptr 销毁时 delete 对象；计数增减是原子的。
//   - std::weak_ptr<T>：只「观察」不拥有，不增加强引用计数；用 lock() 尝试换成 shared_ptr，对象已销毁则得到空指针。
// 迭代器失效（本文件反复提到）：vector::erase 会让被删位置及其后的迭代器失效；unordered_map::erase 只让被删元素的迭代器失效。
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

// 一条在线连接的元数据。
// 所有权：由 shared_ptr 共享（连接表 + uWS UserData 两个强引用），复验快照只持 weak_ptr。
// 线程：只在事件循环线程访问。
template <typename Socket>
struct Connection {
  Socket* socket = nullptr;  // 非拥有：uWS 管理 socket 内存；close 回调里置空，之后绝不解引用
  // 所属用户 UUID（扇出路由键）
  std::string userId;
  std::string sessionHash;  // 只用于复验与踢线匹配，严禁写日志
  std::uint64_t seq = 0;    // 单调递增接入序号：同用户超限时挤出最小者（最旧）
};

// 透明哈希：用 string_view 直接查 unordered_map<std::string,...>，扇出热路径不为查表临时构造 std::string
// 原理（C++20 异构查找）：哈希器声明 is_transparent，且相等比较器用 std::equal_to<>（也是透明的），
// unordered_map::find 就接受任何可哈希、可与 key 比较的类型（这里是 string_view），不必先构造 std::string 临时对象。
// 前提：对同一段字符，hash(string_view) 必须等于 hash(string) —— 这里统一用 std::hash<string_view> 保证。
struct TransparentStringHash {
  using is_transparent = void;
  std::size_t operator()(std::string_view s) const noexcept { return std::hash<std::string_view>{}(s); }
};

// 连接表。total_ 维护全部连接数（size() O(1)），byUser_ 的 value 永不为空 vector（空了立即删键）。
// 下文复杂度记号：U = 在线用户数，N = 在线连接总数，k = 单用户连接数（≤ maxPerUser，默认 5）。
template <typename Socket>
class ConnectionRegistry {
 public:
  using Conn = Connection<Socket>;
  using ConnPtr = std::shared_ptr<Conn>;
  // 单用户上限只有 5：连续内存的 vector 线性扫描比任何节点式容器都快（cache 友好），这就是「小向量」
  using ConnList = std::vector<ConnPtr>;

  // maxPerUser 至少为 1（配置为 0 时按 1 处理，避免 add 里死循环挤出刚加入的连接）
  explicit ConnectionRegistry(std::size_t maxPerUser) : maxPerUser_(std::max<std::size_t>(1, maxPerUser)) {}

  // 新连接入表。若该用户超出上限，按接入顺序挤出最旧连接并「先从表里摘掉」再返回给调用方关闭——
  // uWS 的 end() 会同步触发 close 回调，先摘表再关闭可避免回调里二次修改正在遍历的容器。
  // 复杂度：均摊 O(1) 查表 + O(k) 挤出扫描。返回值是被挤出的连接（通常为空）。
  // 注意：operator[] 对不存在的 userId 会插入空 vector，随后立即 push_back，因此不会留下空列表。
  [[nodiscard]] std::vector<ConnPtr> add(ConnPtr conn) {
    auto& list = byUser_[conn->userId];
    list.push_back(std::move(conn));
    ++total_;
    std::vector<ConnPtr> evicted;
    // 超限：反复找 seq 最小（最早接入）的连接，移出列表放进 evicted
    while (list.size() > maxPerUser_) {
      auto oldest = std::min_element(list.begin(), list.end(),
                                     [](const ConnPtr& a, const ConnPtr& b) { return a->seq < b->seq; });
      // 先 move 出 shared_ptr，再 erase 那个（已为空的）槽位；oldest 在 erase 后失效，之后不再使用
      evicted.push_back(std::move(*oldest));
      list.erase(oldest);
      --total_;
    }
    return evicted;
  }

  // 幂等删除：close 回调与主动挤出/踢线都会调用，第二次找不到直接返回 false
  // 参数用裸指针比较身份（不需要所有权）；复杂度 O(1) 查表 + O(k) 线性查找。返回是否真的删除了。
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
  // 复杂度 O(1) 查表 + O(k) 拷贝。用户不在线时返回空列表。
  [[nodiscard]] ConnList forUser(std::string_view userId) const {
    const auto it = byUser_.find(userId);
    return it == byUser_.end() ? ConnList{} : it->second;
  }

  // 踢线：摘出该用户全部连接
  // 整个 vector 被 move 出来（O(1)，不拷贝元素），随后删除该键。调用方负责逐个关闭返回的连接。
  [[nodiscard]] ConnList takeUser(std::string_view userId) {
    const auto it = byUser_.find(userId);
    if (it == byUser_.end()) return {};
    ConnList out = std::move(it->second);
    total_ -= out.size();
    byUser_.erase(it);
    return out;
  }

  // 踢线：摘出持有某会话哈希的全部连接（低频操作，线性扫描即可）
  // 复杂度 O(N)。迭代器安全写法：vector::erase 返回下一个有效迭代器赋回 p；
  // unordered_map::erase 返回下一个有效迭代器赋回 it，不删时用 std::next 前进。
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
      // 该用户的连接全被摘光就删键，保持「value 永不为空」的不变式
      it = list.empty() ? byUser_.erase(it) : std::next(it);
    }
    return out;
  }

  // 停机：一次性摘出全部连接
  // 复杂度 O(N)。先把所有 shared_ptr move 进 out，再 clear 整张表（此时表里只剩空指针，clear 不会触发任何连接析构）。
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
  // 复杂度 O(N)。快照可以安全地带去 Redis 工作线程：weak_ptr 的拷贝 / 析构只操作原子引用计数，是线程安全的；
  // 但 lock() 之后访问 Connection 字段只能回到循环线程做。
  [[nodiscard]] std::vector<std::weak_ptr<Conn>> snapshotWeak() const {
    std::vector<std::weak_ptr<Conn>> out;
    out.reserve(total_);
    for (const auto& [_, list] : byUser_) {
      for (const auto& p : list) out.emplace_back(p);
    }
    return out;
  }

  // 在线连接总数 / 在线用户数，均 O(1)
  [[nodiscard]] std::size_t size() const noexcept { return total_; }
  [[nodiscard]] std::size_t userCount() const noexcept { return byUser_.size(); }

 private:
  // 单用户连接上限（≥1）
  std::size_t maxPerUser_;
  // 全部连接数，随每次增删同步维护
  std::size_t total_ = 0;
  // userId → 该用户的连接列表；透明哈希 + equal_to<> 支持 string_view 查找
  std::unordered_map<std::string, ConnList, TransparentStringHash, std::equal_to<>> byUser_;
};

}  // namespace gs
