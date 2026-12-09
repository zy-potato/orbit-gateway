// 【文件导读】event.cpp —— Pub/Sub 载荷的白名单解析（运行在订阅线程）。
// 核心思想：上游 JSON 只被「读取」，下行帧由本文件用已校验过的值重新拼出来，未知字段天然被丢弃。
// 阅读顺序：parseObject（公共信封校验）→ parseEvent → parseKick。
#include "event.hpp"

#include <algorithm>
#include <array>

#include <nlohmann/json.hpp>

#include "protocol.hpp"

namespace gs {
namespace {

using nlohmann::json;

// 事件类型白名单：私信 / 通知 / 接头房间 / 信号
constexpr std::array<std::string_view, 4> kEventTypes = {"dm", "notify", "meet", "signal"};
// ref 字段白名单：会话 ID / 接头房间 ID / 信号 ID（拼帧时也按此固定顺序输出）
constexpr std::array<std::string_view, 3> kRefKeys = {"convId", "roomId", "signalId"};

// 公共信封校验：非空、≤4KB、是 JSON 对象、且含整数字段 v==1（协议版本）。任一不满足返回 nullopt。
// allow_exceptions=false：非法 JSON 返回 discarded 值而不抛异常。
std::optional<json> parseObject(std::string_view payload) {
  if (payload.empty() || payload.size() > kMaxEventBytes) return std::nullopt;
  auto j = json::parse(payload, nullptr, /*allow_exceptions=*/false);
  if (!j.is_object()) return std::nullopt;
  const auto v = j.find("v");
  if (v == j.end() || !v->is_number_integer() || v->get<long long>() != 1) return std::nullopt;
  return j;
}

}  // namespace

// 事件解析主流程：
//   ① 信封校验；② type 必须是字符串且在白名单内；③ to 必须是 1–64 个元素的数组，元素都是 UUID 字符串，顺序去重；
//   ④ 手工拼下行帧：{"t":"evt","type":"<type>","ref":{<白名单键>:"<uuid>",...}}；⑤ 返回 Event。
// 整体包在 try 里：nlohmann 的 get_ref 等在类型不符时会抛异常，统一兜底成 nullopt。
std::optional<Event> parseEvent(std::string_view payload) {
  try {
    const auto j = parseObject(payload);
    if (!j) return std::nullopt;

    // ② 事件类型白名单
    const auto type = j->find("type");
    if (type == j->end() || !type->is_string()) return std::nullopt;
    const auto& typeStr = type->get_ref<const std::string&>();
    if (std::find(kEventTypes.begin(), kEventTypes.end(), typeStr) == kEventTypes.end()) return std::nullopt;

    // ③ 接收者列表：任何一个元素非法就整条丢弃（宁可不推，也不推错人）
    const auto to = j->find("to");
    if (to == j->end() || !to->is_array() || to->empty() || to->size() > kMaxRecipients) return std::nullopt;
    Event ev;
    ev.to.reserve(to->size());
    for (const auto& item : *to) {
      if (!item.is_string()) return std::nullopt;
      const auto& id = item.get_ref<const std::string&>();
      if (!protocol::isUuidLike(id)) return std::nullopt;
      // 线性查重：n ≤ 64，O(n²) 也只有几千次比较，比建哈希集合更省
      if (std::find(ev.to.begin(), ev.to.end(), id) == ev.to.end()) ev.to.push_back(id);
    }

    // 下行帧手工拼装：所有值都已通过枚举/UUID 字符集白名单，不需要任何转义，也不会夹带未知字段
    // ④ R"(...)" 是原始字符串字面量，里面的双引号不需要反斜杠转义
    std::string frame;
    frame.reserve(160);
    frame += R"({"t":"evt","type":")";
    frame += typeStr;
    frame += R"(","ref":{)";
    // first：控制 ref 内键值对之间的逗号
    bool first = true;
    if (const auto ref = j->find("ref"); ref != j->end() && ref->is_object()) {
      // 只遍历白名单键，上游 ref 里的其他键（如 text、name、lat）根本不会被读到
      for (const auto key : kRefKeys) {
        const auto it = ref->find(std::string{key});
        if (it == ref->end() || !it->is_string()) continue;
        const auto& id = it->get_ref<const std::string&>();
        if (!protocol::isUuidLike(id)) continue;  // 非法 ID 静默丢弃该字段，前端按空 ref 全量拉取
        if (!first) frame += ',';
        first = false;
        frame += '"';
        frame += key;
        frame += R"(":")";
        frame += id;
        frame += '"';
      }
    }
    frame += "}}";
    ev.frame = std::move(frame);
    return ev;
  } catch (...) {
    return std::nullopt;
  }
}

// 踢线解析：① 信封校验；② 若有 u，必须是 UUID 字符串；③ 若有 s，必须是 64 位 hex 字符串；
// ④ u、s 都没有则无意义，拒绝。字段「存在但非法」直接整条拒绝，避免误踢。
std::optional<Kick> parseKick(std::string_view payload) {
  try {
    const auto j = parseObject(payload);
    if (!j) return std::nullopt;
    Kick k;
    if (const auto u = j->find("u"); u != j->end()) {
      if (!u->is_string() || !protocol::isUuidLike(u->get_ref<const std::string&>())) return std::nullopt;
      k.userId = u->get<std::string>();
    }
    if (const auto s = j->find("s"); s != j->end()) {
      if (!s->is_string() || !protocol::isHex64(s->get_ref<const std::string&>())) return std::nullopt;
      k.sessionHash = s->get<std::string>();
    }
    if (!k.userId && !k.sessionHash) return std::nullopt;
    return k;
  } catch (...) {
    return std::nullopt;
  }
}

}  // namespace gs
