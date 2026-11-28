// Pub/Sub 载荷解析与 `to` 过滤单测（契约 §2.2、§3.4）
#include <string>

#include "check.hpp"
#include "event.hpp"

namespace {
const std::string A = "11111111-1111-4111-8111-111111111111";
const std::string B = "22222222-2222-4222-8222-222222222222";
const std::string C = "33333333-3333-4333-8333-333333333333";
}  // namespace

TEST_CASE("valid event builds whitelisted frame without `to`") {
  const auto ev = gs::parseEvent(R"({"v":1,"to":[")" + A + R"(",")" + B + R"("],"type":"dm","ref":{"convId":")" + C + R"("}})");
  CHECK(ev.has_value());
  if (!ev) return;
  CHECK(ev->to.size() == 2);
  CHECK(ev->frame == R"({"t":"evt","type":"dm","ref":{"convId":")" + C + R"("}})");
  CHECK(ev->frame.find(A) == std::string::npos);  // 接收者列表绝不下发
}

TEST_CASE("duplicate recipients are de-duplicated") {
  const auto ev = gs::parseEvent(R"({"v":1,"to":[")" + A + R"(",")" + A + R"("],"type":"notify","ref":{}})");
  CHECK(ev.has_value() && ev->to.size() == 1);
  CHECK(ev && ev->frame == R"({"t":"evt","type":"notify","ref":{}})");
}

TEST_CASE("unknown ref fields and leaked content are dropped") {
  const auto ev = gs::parseEvent(R"({"v":1,"to":[")" + A +
                                 R"("],"type":"meet","ref":{"roomId":")" + B +
                                 R"(","text":"secret","name":"nick","lat":31.2},"text":"secret"})");
  CHECK(ev.has_value());
  CHECK(ev && ev->frame == R"({"t":"evt","type":"meet","ref":{"roomId":")" + B + R"("}})");
  CHECK(ev && ev->frame.find("secret") == std::string::npos);
}

TEST_CASE("invalid ref ids are dropped, not forwarded") {
  const auto ev = gs::parseEvent(R"({"v":1,"to":[")" + A + R"("],"type":"signal","ref":{"signalId":"x\"}"}})");
  CHECK(ev && ev->frame == R"({"t":"evt","type":"signal","ref":{}})");
}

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
