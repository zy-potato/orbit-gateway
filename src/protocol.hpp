// 握手与上行帧协议（docs/data/v1.2-5-realtime.md §3.3–§3.4）：纯函数、零 I/O，便于单测。
//
// 全部入参是 std::string_view：uWS 的请求头 / 帧载荷本身就指向 uSockets 的接收缓冲区（recv 读入的用户态内存），
// 解析阶段零拷贝，只有「确认合法、需要跨线程带走」的数据才物化成 std::string（票据本身不拷贝，
// 而是在 upgrade 回调里直接哈希成 Redis 键名；Sec-WebSocket-Key / Extensions 头则拷进 PendingUpgrade）。
//
// 【文件导读】
// 本文件定义网关与浏览器之间的「线上协议」常量与校验函数：
//   - 握手：子协议 gs.v1 + 票据 tk.<base64url>（extractTicket / isValidTicket）、Origin 规范化（normalizeOrigin）；
//   - 下行固定帧：hello、pong；关闭码常量；
//   - 上行帧判定：只允许 {"t":"ping"}（classifyUpstream）；
//   - 不透明 ID 白名单：UUID 与 64 位 hex（isUuidLike / isHex64），供 event.cpp 与 gateway.cpp 复用。
// std::string_view（首次出现）：只含「指针 + 长度」的只读字符串视图，不拥有内存；被指向的内存必须比视图活得久。
#pragma once

#include <cstddef>
#include <optional>
#include <string>
#include <string_view>

namespace gs::protocol {

// 协议版本子协议名；也是升级成功后 101 响应里回显的唯一子协议
inline constexpr std::string_view kSubprotocol = "gs.v1";
// 票据在子协议列表里的前缀（"tk.<票据>"）
inline constexpr std::string_view kTicketPrefix = "tk.";
// 票据长度范围（TS 侧生成 32 字节随机数的 base64url，长度 43；留出余量）
inline constexpr std::size_t kTicketMinLen = 40;
inline constexpr std::size_t kTicketMaxLen = 64;
// 上行帧只允许 {"t":"ping"}，硬上限 64 字节
inline constexpr std::size_t kMaxUpstreamBytes = 64;

// 连接建立后服务端发的第一帧：协议版本 1，建议客户端每 25s 发一次应用层 ping
inline constexpr std::string_view kHelloFrame = R"({"t":"hello","v":1,"hb":25})";
// 对客户端应用层 ping 的回复
inline constexpr std::string_view kPongFrame = R"({"t":"pong"})";

// 关闭码（§3.5）
// 1000 正常关闭 / 1001 服务端下线（停机）/ 1008 违反协议策略（上行非法帧）
inline constexpr int kCloseNormal = 1000;
inline constexpr int kCloseGoingAway = 1001;
inline constexpr int kClosePolicy = 1008;
// 4xxx 为应用自定义：4001 会话失效（踢线 / 复验失败）/ 4008 慢消费者 / 4009 被同用户更新的连接顶替
inline constexpr int kCloseSessionInvalid = 4001;
inline constexpr int kCloseSlowConsumer = 4008;
inline constexpr int kCloseReplaced = 4009;

// base64url 字符集且长度 40–64
// base64url：用 '-' '_' 代替标准 base64 的 '+' '/'，且不带 '=' 填充，可安全放进 URL 与 HTTP 头。
[[nodiscard]] bool isValidTicket(std::string_view ticket) noexcept;

// 从 Sec-WebSocket-Protocol 头中取出票据：必须同时含 gs.v1 与恰好一个 tk.<ticket>，否则 nullopt。
// 返回的 string_view 指向入参内存，调用方须在请求生命周期内拷贝。
[[nodiscard]] std::optional<std::string_view> extractTicket(std::string_view header) noexcept;

// Origin 规范化：去首尾空白与尾部 '/'，整体转小写（scheme/host 大小写不敏感）
[[nodiscard]] std::string normalizeOrigin(std::string_view origin);

// 上行帧判定：只有 ≤64 字节文本帧且内容恰为 {"t":"ping"} 才放行，其余一律协议违规（1008）
enum class Upstream { Ping, Violation };
[[nodiscard]] Upstream classifyUpstream(std::string_view payload, bool isText) noexcept;

// 不透明 ID 的字符白名单校验（防止任何转义/注入进入下行帧）
// isUuidLike：36 字符，第 8/13/18/23 位是 '-'，其余是十六进制（大小写均可；不校验版本位）
[[nodiscard]] bool isUuidLike(std::string_view s) noexcept;
// isHex64：恰好 64 个十六进制字符（SHA-256 的十六进制表示）
[[nodiscard]] bool isHex64(std::string_view s) noexcept;

}  // namespace gs::protocol
