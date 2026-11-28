// 连接表增删、单用户上限挤出、踢线与 weak_ptr 快照单测（契约 §3.2、§3.6）
#include <memory>
#include <string>

#include "check.hpp"
#include "registry.hpp"

namespace {
struct FakeSocket {
  int id = 0;
};
using Registry = gs::ConnectionRegistry<FakeSocket>;
using Conn = Registry::Conn;

std::uint64_t g_seq = 0;
std::shared_ptr<Conn> make(FakeSocket* s, std::string user, std::string session) {
  auto c = std::make_shared<Conn>();
  c->socket = s;
  c->userId = std::move(user);
  c->sessionHash = std::move(session);
  c->seq = ++g_seq;
  return c;
}
}  // namespace

TEST_CASE("add / remove is idempotent and cleans empty users") {
  Registry r{5};
  FakeSocket s1{1}, s2{2};
  auto a = make(&s1, "u1", "h1");
  auto b = make(&s2, "u2", "h2");
  CHECK(r.add(a).empty());
  CHECK(r.add(b).empty());
  CHECK(r.size() == 2 && r.userCount() == 2);
  CHECK(r.remove(a.get()));
  CHECK(!r.remove(a.get()));  // 二次删除无副作用
  CHECK(r.size() == 1 && r.userCount() == 1);
  CHECK(r.forUser("u1").empty());
  CHECK(r.forUser("u2").size() == 1);
}

TEST_CASE("per-user cap evicts the oldest connection") {
  Registry r{2};
  FakeSocket s[3]{{1}, {2}, {3}};
  auto c1 = make(&s[0], "u", "h1");
  auto c2 = make(&s[1], "u", "h2");
  auto c3 = make(&s[2], "u", "h3");
  CHECK(r.add(c1).empty());
  CHECK(r.add(c2).empty());
  const auto evicted = r.add(c3);
  CHECK(evicted.size() == 1 && evicted[0] == c1);
  CHECK(r.size() == 2);
  const auto live = r.forUser("u");
  CHECK(live.size() == 2);
  CHECK(!r.remove(c1.get()));  // 已被摘表，close 回调再删是空操作
}

TEST_CASE("forUser returns a snapshot that survives mutation") {
  Registry r{5};
  FakeSocket s1{1}, s2{2};
  auto a = make(&s1, "u", "h1");
  auto b = make(&s2, "u", "h2");
  (void)r.add(a);
  (void)r.add(b);
  const auto snap = r.forUser("u");
  CHECK(r.remove(a.get()));
  CHECK(snap.size() == 2);  // 扇出循环中途摘表不影响快照迭代
}

TEST_CASE("kick by user and by session") {
  Registry r{5};
  FakeSocket s[4]{{1}, {2}, {3}, {4}};
  auto a1 = make(&s[0], "a", "ha1");
  auto a2 = make(&s[1], "a", "ha2");
  auto b1 = make(&s[2], "b", "hb1");
  auto b2 = make(&s[3], "b", "hb1");  // 同一会话两个标签页
  for (auto& c : {a1, a2, b1, b2}) (void)r.add(c);
  const auto bySession = r.takeSession("hb1");
  CHECK(bySession.size() == 2);
  CHECK(r.userCount() == 1 && r.size() == 2);
  const auto byUser = r.takeUser("a");
  CHECK(byUser.size() == 2);
  CHECK(r.size() == 0 && r.userCount() == 0);
  CHECK(r.takeUser("missing").empty());
}

TEST_CASE("weak snapshot does not extend lifetime") {
  Registry r{5};
  FakeSocket s1{1};
  auto a = make(&s1, "u", "h");
  (void)r.add(a);
  const auto weak = r.snapshotWeak();
  CHECK(weak.size() == 1 && !weak[0].expired());
  CHECK(r.remove(a.get()));
  a.reset();
  CHECK(weak[0].expired());  // 连接关闭后复验任务 lock() 失败，安全跳过
}

TEST_CASE("drain empties the table") {
  Registry r{5};
  FakeSocket s1{1}, s2{2};
  (void)r.add(make(&s1, "u1", "h1"));
  (void)r.add(make(&s2, "u2", "h2"));
  CHECK(r.drain().size() == 2);
  CHECK(r.size() == 0 && r.userCount() == 0);
}

TEST_MAIN()
