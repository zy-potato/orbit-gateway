// Redis Pub/Sub 载荷解析（docs/data/v1.2-5-realtime.md §2.2）：在订阅线程上完成，事件循环线程只做查表扇出。
//
// 隐私防线：下行帧由「白名单字段 + 字符集校验」重新拼装，而不是把上游 JSON 原样转发——
// 即使 TS 主服务某处误把正文/昵称塞进载荷，也绝不会被扇出给客户端；`to` 只用于本地路由、永不下发。
#pragma once

#include <cstddef>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace gs {

inline constexpr std::size_t kMaxEventBytes = 4096;
inline constexpr std::size_t kMaxRecipients = 64;

struct Event {
  std::vector<std::string> to;  // 接收者 userId（已去重）
  std::string frame;            // 预序列化的下行帧 {"t":"evt","type":..,"ref":{..}}，扇出时零重复序列化
};

struct Kick {
  std::optional<std::string> userId;       // 踢该用户全部连接
  std::optional<std::string> sessionHash;  // 只踢该会话的连接
};

[[nodiscard]] std::optional<Event> parseEvent(std::string_view payload);
[[nodiscard]] std::optional<Kick> parseKick(std::string_view payload);

}  // namespace gs
