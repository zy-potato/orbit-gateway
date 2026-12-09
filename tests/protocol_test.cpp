// 子协议 / 票据格式 / Origin / 上行帧判定单测（契约 §3.3–§3.4）
//
// 【文件导读】覆盖 protocol.cpp 与 config.cpp::parseOrigins 的纯函数：票据字符集与长度边界、
// 从 Sec-WebSocket-Protocol 提取票据（顺序、空白、缺项、多票据）、Origin 规范化与白名单解析、
// 上行帧只放行小文本 ping、UUID / hex64 白名单。运行：ctest --test-dir build -R protocol_test
#include "check.hpp"
#include "config.hpp"
#include "protocol.hpp"

using namespace gs::protocol;

// 构造一张 43 字符的合法票据（TS 侧 32 字节随机数的 base64url 长度）
namespace {
const std::string kTicket43 = "AbCdEfGhIjKlMnOpQrStUvWxYz0123456789-_abcd";  // 42
const std::string kTicket = kTicket43 + "e";                                   // 43 = 32 字节 base64url
}  // namespace

// 长度边界 39/40/64/65 与字符集：标准 base64 的 '+' 与填充 '=' 都不允许
TEST_CASE("ticket charset and length") {
  CHECK(kTicket.size() == 43);
  CHECK(isValidTicket(kTicket));
  CHECK(!isValidTicket(std::string(39, 'a')));
  CHECK(isValidTicket(std::string(40, 'a')));
  CHECK(isValidTicket(std::string(64, 'a')));
  CHECK(!isValidTicket(std::string(65, 'a')));
  CHECK(!isValidTicket(std::string(42, 'a') + "+"));  // 标准 base64 字符不合法
  CHECK(!isValidTicket(std::string(42, 'a') + "="));
}

// 提取票据：顺序无关、容忍空白；缺版本、缺票据、版本不符、票据过短、出现两张票据都失败
TEST_CASE("extract ticket from Sec-WebSocket-Protocol") {
  // 返回值是指向入参的 string_view：头部字符串必须比结果活得久（与 uWS 请求头生命周期同理）
  const std::string header = "gs.v1, tk." + kTicket;
  const auto ok = extractTicket(header);
  CHECK(ok.has_value() && *ok == kTicket);
  const std::string header2 = "tk." + kTicket + ",gs.v1";
  const auto reordered = extractTicket(header2);
  CHECK(reordered.has_value() && *reordered == kTicket);
  CHECK(!extractTicket("tk." + kTicket).has_value());                      // 缺 gs.v1
  CHECK(!extractTicket("gs.v1").has_value());                              // 缺票据
  CHECK(!extractTicket("gs.v2, tk." + kTicket).has_value());               // 版本不符
  CHECK(!extractTicket("gs.v1, tk.short").has_value());                    // 票据过短
  CHECK(!extractTicket("gs.v1, tk." + kTicket + ", tk." + kTicket).has_value());  // 多票据
  CHECK(!extractTicket("").has_value());
  CHECK(extractTicket("  gs.v1 ,\ttk." + kTicket + "  ").has_value());    // 容忍空白
}

// Origin：大小写、首尾空白、尾斜杠都被规范化；白名单解析丢弃空段并去重
TEST_CASE("origin normalization and allow-list parsing") {
  CHECK(normalizeOrigin(" HTTP://LocalHost:5173/ ") == "http://localhost:5173");
  const auto set = gs::parseOrigins("http://localhost:5173, http://127.0.0.1:5173/,,");
  CHECK(set.size() == 2);
  CHECK(set.contains("http://localhost:5173"));
  CHECK(set.contains("http://127.0.0.1:5173"));
  CHECK(!set.contains("http://evil.example"));
}

// 上行帧：只放行文本帧 {"t":"ping"}（允许 JSON 空白）；二进制帧、其他类型、多余字段、非 JSON、空、超 64B 都违规
TEST_CASE("upstream frames: only small text ping allowed") {
  CHECK(classifyUpstream(R"({"t":"ping"})", true) == Upstream::Ping);
  CHECK(classifyUpstream(R"( { "t" : "ping" } )", true) == Upstream::Ping);
  CHECK(classifyUpstream(R"({"t":"ping"})", false) == Upstream::Violation);  // 二进制帧
  CHECK(classifyUpstream(R"({"t":"pong"})", true) == Upstream::Violation);
  CHECK(classifyUpstream(R"({"t":"ping","x":1})", true) == Upstream::Violation);
  CHECK(classifyUpstream("not json", true) == Upstream::Violation);
  CHECK(classifyUpstream("", true) == Upstream::Violation);
  std::string big = R"({"t":"ping"})";
  big.append(60, ' ');
  CHECK(big.size() > kMaxUpstreamBytes);
  CHECK(classifyUpstream(big, true) == Upstream::Violation);
}

// 不透明 ID：UUID 必须带连字符且不能含引号；hex64 必须恰好 64 位且只含十六进制字符
TEST_CASE("opaque id validators") {
  CHECK(isUuidLike("123e4567-e89b-12d3-a456-426614174000"));
  CHECK(!isUuidLike("123e4567e89b12d3a456426614174000"));
  CHECK(!isUuidLike("123e4567-e89b-12d3-a456-42661417400\""));
  CHECK(isHex64(std::string(64, 'a')));
  CHECK(!isHex64(std::string(63, 'a')));
  CHECK(!isHex64(std::string(64, 'g')));
}

TEST_MAIN()
