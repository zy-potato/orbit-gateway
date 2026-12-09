// Pub/Sub 载荷解析与 `to` 过滤单测（契约 §2.2、§3.4）
//
// 【文件导读】覆盖 event.cpp 的白名单解析：合法事件的下行帧拼装、接收者去重、未知字段与泄露内容被剥离、
// 非法 ref ID 被丢弃、各种非法信封被拒绝，以及踢线载荷的 u / s 校验。运行：ctest --test-dir build -R event_test
#include <string>

#include "check.hpp"
#include "event.hpp"

// 三个合法的 UUID 形状 ID，当作用户 / 会话 / 房间等不透明 ID 使用
namespace {
const std::string A = "11111111-1111-4111-8111-111111111111";
const std::string B = "22222222-2222-4222-8222-222222222222";
const std::string C = "33333333-3333-4333-8333-333333333333";
}  // namespace

// 合法事件：帧里只有 t / type / ref，接收者列表 to 绝不出现在下行帧中
TEST_CASE("valid event builds whitelisted frame without `to`") {
  const auto ev = gs::parseEvent(R"({"v":1,"to":[")" + A + R"(",")" + B + R"("],"type":"dm","ref":{"convId":")" + C + R"("}})");
  CHECK(ev.has_value());
  if (!ev) return;
  CHECK(ev->to.size() == 2);
  CHECK(ev->frame == R"({"t":"evt","type":"dm","ref":{"convId":")" + C + R"("}})");
  CHECK(ev->frame.find(A) == std::string::npos);  // 接收者列表绝不下发
}

// 重复接收者只保留一个（否则同一用户会收到两次推送）；空 ref 拼成 "ref":{}
TEST_CASE("duplicate recipients are de-duplicated") {
  const auto ev = gs::parseEvent(R"({"v":1,"to":[")" + A + R"(",")" + A + R"("],"type":"notify","ref":{}})");
  CHECK(ev.has_value() && ev->to.size() == 1);
  CHECK(ev && ev->frame == R"({"t":"evt","type":"notify","ref":{}})");
}

// 隐私防线：ref 里的未知键（text / name / lat）和顶层多余字段全部被剥离，不会出现在下行帧中
TEST_CASE("unknown ref fields and leaked content are dropped") {
  const auto ev = gs::parseEvent(R"({"v":1,"to":[")" + A +
                                 R"("],"type":"meet","ref":{"roomId":")" + B +
                                 R"(","text":"secret","name":"nick","lat":31.2},"text":"secret"})");
  CHECK(ev.has_value());
  CHECK(ev && ev->frame == R"({"t":"evt","type":"meet","ref":{"roomId":")" + B + R"("}})");
  CHECK(ev && ev->frame.find("secret") == std::string::npos);
}

// 注入防线：带引号的伪 ID 试图闭合 JSON 字符串，被字符集白名单拦下，只丢弃该字段
TEST_CASE("invalid ref ids are dropped, not forwarded") {
  const auto ev = gs::parseEvent(R"({"v":1,"to":[")" + A + R"("],"type":"signal","ref":{"signalId":"x\"}"}})");
  CHECK(ev && ev->frame == R"({"t":"evt","type":"signal","ref":{}})");
}

// 信封级拒绝：空串、非 JSON、版本不符、空接收者、非 UUID 接收者、未知类型、超 4KB、超 64 个接收者
TEST_CASE("rejects bad envelopes") {
  CHECK(!gs::parseEvent("").has_value());
  CHECK(!gs::parseEvent("nope").has_value());
  CHECK(!gs::parseEvent(R"({"v":2,"to":[")" + A + R"("],"type":"dm"})").has_value());
  CHECK(!gs::parseEvent(R"({"v":1,"to":[],"type":"dm"})").has_value());
  CHECK(!gs::parseEvent(R"({"v":1,"to":["not-a-uuid"],"type":"dm"})").has_value());
  CHECK(!gs::parseEvent(R"({"v":1,"to":[")" + A + R"("],"type":"chat"})").has_value());
  std::string big = R"({"v":1,"to":[")" + A + R"("],"type":"dm","pad":")" + std::string(5000, 'x') + R"("})";
  CHECK(!gs::parseEvent(big).has_value());  // > 4KB
  std::string many = R"({"v":1,"type":"dm","to":[)";
  for (int i = 0; i < 65; ++i) many += (i ? ",\"" : "\"") + A + "\"";
  many += "]}";
  CHECK(!gs::parseEvent(many).has_value());  // > 64 接收者
}

// 踢线：只带 u 或只带 s 都合法；两者都缺、s 不是 64 位 hex、u 不是 UUID 都被拒绝
TEST_CASE("kick payloads") {
  const auto byUser = gs::parseKick(R"({"v":1,"u":")" + A + R"("})");
  CHECK(byUser && byUser->userId == A && !byUser->sessionHash);
  const std::string hash(64, 'f');
  const auto bySession = gs::parseKick(R"({"v":1,"s":")" + hash + R"("})");
  CHECK(bySession && bySession->sessionHash == hash && !bySession->userId);
  CHECK(!gs::parseKick(R"({"v":1})").has_value());
  CHECK(!gs::parseKick(R"({"v":1,"s":"abc"})").has_value());
  CHECK(!gs::parseKick(R"({"v":1,"u":"bad"})").has_value());
}

TEST_MAIN()
