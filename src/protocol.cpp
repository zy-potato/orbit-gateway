// 【文件导读】protocol.cpp —— 握手与上行帧的纯函数实现（无 I/O、无全局状态，可在任意线程调用）。
// 安全思路是「白名单」：只接受明确允许的字符集与格式，其余一律拒绝，而不是去黑名单过滤危险字符。
// 阅读顺序：字符分类小工具 → isValidTicket → extractTicket → normalizeOrigin → classifyUpstream → isUuidLike / isHex64。
#include "protocol.hpp"

#include <algorithm>
#include <cctype>

#include <nlohmann/json.hpp>

namespace gs::protocol {
namespace {

// HTTP 头里常见的空白：空格与制表符
constexpr bool isSpace(char c) noexcept { return c == ' ' || c == '\t'; }

// 去掉首尾空白，返回同一块内存上的更窄视图（零分配）
constexpr std::string_view trim(std::string_view s) noexcept {
  while (!s.empty() && isSpace(s.front())) s.remove_prefix(1);
  while (!s.empty() && isSpace(s.back())) s.remove_suffix(1);
  return s;
}

// base64url 字符集：A–Z a–z 0–9 - _
constexpr bool isBase64Url(char c) noexcept {
  return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_';
}

// 十六进制字符（大小写均可）
constexpr bool isHexDigit(char c) noexcept {
  return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
}

}  // namespace

// 长度在 [40, 64] 且每个字符都是 base64url。O(n)。
bool isValidTicket(std::string_view ticket) noexcept {
  return ticket.size() >= kTicketMinLen && ticket.size() <= kTicketMaxLen &&
         std::all_of(ticket.begin(), ticket.end(), isBase64Url);
}

// 解析形如 "gs.v1, tk.<票据>"（顺序任意、允许空白）的子协议头。
// ① 按逗号逐段切；② 段等于 gs.v1 → 记下版本；段以 tk. 开头 → 记下票据（出现第二张立即失败）；其他段忽略；
// ③ 必须同时有版本与一张格式合法的票据。返回的视图指向 header 的内存。
std::optional<std::string_view> extractTicket(std::string_view header) noexcept {
  bool hasVersion = false;
  std::optional<std::string_view> ticket;
  // 逐段切分 "gs.v1, tk.xxx"：全程 string_view 窗口滑动，零分配
  while (true) {
    const auto comma = header.find(',');
    const auto token = trim(header.substr(0, comma));
    if (token == kSubprotocol) {
      hasVersion = true;
    } else if (token.starts_with(kTicketPrefix)) {
      if (ticket) return std::nullopt;  // 多张票据视为格式错误，防止歧义
      ticket = token.substr(kTicketPrefix.size());
    }
    if (comma == std::string_view::npos) break;
    header.remove_prefix(comma + 1);
  }
  if (!hasVersion || !ticket || !isValidTicket(*ticket)) return std::nullopt;
  return ticket;
}

// 去首尾空白 → 去掉所有尾部 '/' → 拷贝并整体转小写。
// 浏览器发出的 Origin 本就不带路径，这里的宽松处理主要是为了兼容配置文件里手写的白名单。
std::string normalizeOrigin(std::string_view origin) {
  origin = trim(origin);
  while (!origin.empty() && origin.back() == '/') origin.remove_suffix(1);
  std::string out{origin};
  // tolower 要求参数可表示为 unsigned char，先转 unsigned char 避免负值 char 的未定义行为
  std::transform(out.begin(), out.end(), out.begin(),
                 [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
  return out;
}

// 上行帧判定：① 必须是非空文本帧且 ≤64B；② 能解析为 JSON 对象且只有一个键；③ 该键是 "t" 且值为字符串 "ping"。
// 允许 JSON 内部空白（如 { "t" : "ping" }），但任何多余字段都算违规。
Upstream classifyUpstream(std::string_view payload, bool isText) noexcept {
  if (!isText || payload.empty() || payload.size() > kMaxUpstreamBytes) return Upstream::Violation;
  try {
    // allow_exceptions=false：非法 JSON 返回 discarded 值而不是抛异常，保持热路径无异常开销
    const auto j = nlohmann::json::parse(payload, nullptr, /*allow_exceptions=*/false);
    if (!j.is_object() || j.size() != 1) return Upstream::Violation;
    const auto it = j.find("t");
    if (it == j.end() || !it->is_string() || it->get_ref<const std::string&>() != "ping") return Upstream::Violation;
    return Upstream::Ping;
  } catch (...) {
    // 函数声明为 noexcept：任何意外异常（如内存分配失败）都必须在这里吞掉，否则会直接 std::terminate
    return Upstream::Violation;
  }
}

// UUID 形状校验：8-4-4-4-12 个十六进制字符，'-' 位置固定。O(36)。
bool isUuidLike(std::string_view s) noexcept {
  if (s.size() != 36) return false;
  for (std::size_t i = 0; i < s.size(); ++i) {
    const bool dashSlot = i == 8 || i == 13 || i == 18 || i == 23;
    if (dashSlot ? s[i] != '-' : !isHexDigit(s[i])) return false;
  }
  return true;
}

// 恰好 64 个十六进制字符
bool isHex64(std::string_view s) noexcept {
  return s.size() == 64 && std::all_of(s.begin(), s.end(), isHexDigit);
}

}  // namespace gs::protocol
