// 零依赖迷你断言：每个测试可执行文件 = 一个 ctest 用例；失败计数非零即返回 1。
#pragma once

#include <cstdio>
#include <functional>
#include <string_view>
#include <utility>
#include <vector>

namespace gs::test {

inline int& failures() {
  static int n = 0;
  return n;
}

inline std::vector<std::pair<std::string_view, std::function<void()>>>& registry() {
  static std::vector<std::pair<std::string_view, std::function<void()>>> r;
  return r;
}

struct Register {
  Register(std::string_view name, std::function<void()> fn) { registry().emplace_back(name, std::move(fn)); }
};

inline int runAll() {
  for (auto& [name, fn] : registry()) {
    const int before = failures();
    fn();
    std::printf("[%s] %.*s\n", failures() == before ? "PASS" : "FAIL", static_cast<int>(name.size()), name.data());
  }
  std::printf("%zu cases, %d failed checks\n", registry().size(), failures());
  return failures() == 0 ? 0 : 1;
}

}  // namespace gs::test

#define GS_CONCAT_INNER(a, b) a##b
#define GS_CONCAT(a, b) GS_CONCAT_INNER(a, b)
#define TEST_CASE(name)                                                                      \
  static void GS_CONCAT(gs_test_fn_, __LINE__)();                                            \
  static const ::gs::test::Register GS_CONCAT(gs_test_reg_, __LINE__){name, &GS_CONCAT(gs_test_fn_, __LINE__)}; \
  static void GS_CONCAT(gs_test_fn_, __LINE__)()
#define CHECK(expr)                                                                \
  do {                                                                             \
    if (!(expr)) {                                                                 \
      ++::gs::test::failures();                                                    \
      std::printf("  CHECK failed: %s (%s:%d)\n", #expr, __FILE__, __LINE__);      \
    }                                                                              \
  } while (0)
#define TEST_MAIN() \
  int main() { return ::gs::test::runAll(); }
