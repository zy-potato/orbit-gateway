// 握手与上行帧协议（docs/data/v1.2-5-realtime.md §3.3–§3.4）：纯函数、零 I/O，便于单测。
//
// 全部入参是 std::string_view：uWS 的请求头 / 帧载荷本身就指向内核读缓冲区，
// 解析阶段零拷贝，只有「确认合法、需要跨线程带走」的票据才物化成 std::string。
#pragma once

#include <cstddef>
#include <optional>
#include <string>
#include <string_view>

namespace gs::protocol {

inline constexpr std::string_view kSubprotocol = "gs.v1";
inline constexpr std::string_view kTicketPrefix = "tk.";
inline constexpr std::size_t kTicketMinLen = 40;
inline constexpr std::size_t kTicketMaxLen = 64;
// 上行帧只允许 {"t":"ping"}，硬上限 64 字节
inline constexpr std::size_t kMaxUpstreamBytes = 64;

inline constexpr std::string_view kHelloFrame = R"({"t":"hello","v":1,"hb":25})";
inline constexpr std::string_view kPongFrame = R"({"t":"pong"})";

// 关闭码（§3.5）
inline constexpr int kCloseNormal = 1000;
inline constexpr int kCloseGoingAway = 1001;
inline constexpr int kClosePolicy = 1008;
inline constexpr int kCloseSessionInvalid = 4001;
inline constexpr int kCloseSlowConsumer = 4008;
inline constexpr int kCloseReplaced = 4009;

// base64url 字符集且长度 40–64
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
[[nodiscard]] bool isUuidLike(std::string_view s) noexcept;
[[nodiscard]] bool isHex64(std::string_view s) noexcept;

}  // namespace gs::protocol
