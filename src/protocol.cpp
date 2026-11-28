#include "protocol.hpp"

#include <algorithm>
#include <cctype>

#include <nlohmann/json.hpp>

namespace gs::protocol {
namespace {

constexpr bool isSpace(char c) noexcept { return c == ' ' || c == '\t'; }

constexpr std::string_view trim(std::string_view s) noexcept {
  while (!s.empty() && isSpace(s.front())) s.remove_prefix(1);
  while (!s.empty() && isSpace(s.back())) s.remove_suffix(1);
  return s;
}

constexpr bool isBase64Url(char c) noexcept {
  return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' || c == '_';
}

constexpr bool isHexDigit(char c) noexcept {
  return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
}

}  // namespace

bool isValidTicket(std::string_view ticket) noexcept {
  return ticket.size() >= kTicketMinLen && ticket.size() <= kTicketMaxLen &&
         std::all_of(ticket.begin(), ticket.end(), isBase64Url);
}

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

std::string normalizeOrigin(std::string_view origin) {
  origin = trim(origin);
  while (!origin.empty() && origin.back() == '/') origin.remove_suffix(1);
  std::string out{origin};
  std::transform(out.begin(), out.end(), out.begin(),
                 [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
  return out;
}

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
    return Upstream::Violation;
  }
}

bool isUuidLike(std::string_view s) noexcept {
  if (s.size() != 36) return false;
  for (std::size_t i = 0; i < s.size(); ++i) {
    const bool dashSlot = i == 8 || i == 13 || i == 18 || i == 23;
    if (dashSlot ? s[i] != '-' : !isHexDigit(s[i])) return false;
  }
  return true;
}

bool isHex64(std::string_view s) noexcept {
  return s.size() == 64 && std::all_of(s.begin(), s.end(), isHexDigit);
}

}  // namespace gs::protocol
