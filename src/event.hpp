// Redis Pub/Sub 载荷解析（docs/data/v1.2-5-realtime.md §2.2）：在订阅线程上完成，事件循环线程只做查表扇出。
//
// 隐私防线：下行帧由「白名单字段 + 字符集校验」重新拼装，而不是把上游 JSON 原样转发——
// 即使 TS 主服务某处误把正文/昵称塞进载荷，也绝不会被扇出给客户端；`to` 只用于本地路由、永不下发。
//
// 【文件导读】
// 上游载荷格式（TS 主服务 PUBLISH）：
//   事件频道 gs:rt:evt ：{"v":1,"to":["<uuid>",...],"type":"dm|notify|meet|signal","ref":{"convId|roomId|signalId":"<uuid>"}}
//   踢线频道 gs:rt:kick：{"v":1,"u":"<uuid>"} 或 {"v":1,"s":"<64位hex会话哈希>"}
// 主要接口：parseEvent（得到 Event：接收者列表 + 预拼好的下行帧）、parseKick（得到 Kick）。非法载荷一律返回 nullopt。
#pragma once

#include <cstddef>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace gs {

// 单条事件载荷最大字节数（超出直接丢弃，防大包攻击与解析耗时）
inline constexpr std::size_t kMaxEventBytes = 4096;
// 单条事件最多接收者数（TS 侧按 64 分片发布）
inline constexpr std::size_t kMaxRecipients = 64;

// 解析后的事件。由订阅线程创建，按值 move 到事件循环线程扇出。
struct Event {
  std::vector<std::string> to;  // 接收者 userId（已去重）
  std::string frame;            // 预序列化的下行帧 {"t":"evt","type":..,"ref":{..}}，扇出时零重复序列化
};

// 解析后的踢线指令；两个字段至少有一个（解析阶段保证）。
struct Kick {
  std::optional<std::string> userId;       // 踢该用户全部连接
  std::optional<std::string> sessionHash;  // 只踢该会话的连接
};

// 解析事件载荷：信封校验（v==1、大小）→ type 枚举白名单 → to 为 1–64 个 UUID（去重）→ ref 只保留已知键且值为 UUID。
// 不抛异常；任一必填项非法返回 nullopt，可选的 ref 字段非法则静默丢弃该字段。
[[nodiscard]] std::optional<Event> parseEvent(std::string_view payload);
// 解析踢线载荷：u 必须是 UUID、s 必须是 64 位 hex；出现了但格式不对即整条拒绝；两者都缺也拒绝。不抛异常。
[[nodiscard]] std::optional<Kick> parseKick(std::string_view payload);

}  // namespace gs
