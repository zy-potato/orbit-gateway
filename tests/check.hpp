// 零依赖迷你断言：每个测试可执行文件 = 一个 ctest 用例；失败计数非零即返回 1。
//
// 【文件导读】为什么不用 GoogleTest / Catch2：网关单测只有几十条断言，自己写 50 行就够，还少一个需要锁版本的依赖。
// 用法：
//   TEST_CASE("名字") { CHECK(表达式); ... }   —— 定义并自动注册一个用例（可写多个）
//   TEST_MAIN()                                  —— 在文件末尾生成 main()，依次运行全部用例
// CHECK 失败不会中止用例，只累加失败计数并打印表达式与行号；全部跑完后失败数非零则进程返回 1，ctest 判为失败。
// 运行：cmake --build build && ctest --test-dir build --output-on-failure（Dockerfile 的 build / asan 阶段会自动执行）。
#pragma once

#include <cstdio>
#include <functional>
#include <string_view>
#include <utility>
#include <vector>

namespace gs::test {

// 全局失败计数（函数内 static：首次调用时初始化，避免静态初始化顺序问题）
inline int& failures() {
  static int n = 0;
  return n;
}

// 全部已注册用例：{名字, 函数}，按定义顺序排列
inline std::vector<std::pair<std::string_view, std::function<void()>>>& registry() {
  static std::vector<std::pair<std::string_view, std::function<void()>>> r;
  return r;
}

// 注册器：TEST_CASE 宏会为每个用例定义一个该类型的静态对象，其构造函数在 main() 之前执行，从而完成「自动注册」
struct Register {
  Register(std::string_view name, std::function<void()> fn) { registry().emplace_back(name, std::move(fn)); }
};

// 依次运行所有用例，打印 PASS/FAIL 与汇总，返回进程退出码（0 全部通过）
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

// 两层宏拼接：先让 __LINE__ 展开成行号数字，再与前缀拼接，生成每个用例唯一的函数名 / 注册器名
#define GS_CONCAT_INNER(a, b) a##b
#define GS_CONCAT(a, b) GS_CONCAT_INNER(a, b)
// TEST_CASE 展开为三部分：① 声明一个 static 函数；② 定义一个静态注册器对象把它登记进 registry()；
// ③ 以宏后面紧跟的 { ... } 作为该函数的函数体。
#define TEST_CASE(name)                                                                      \
  static void GS_CONCAT(gs_test_fn_, __LINE__)();                                            \
  static const ::gs::test::Register GS_CONCAT(gs_test_reg_, __LINE__){name, &GS_CONCAT(gs_test_fn_, __LINE__)}; \
  static void GS_CONCAT(gs_test_fn_, __LINE__)()
// CHECK：失败时累加计数并打印表达式原文（#expr 字符串化）与位置；do { } while (0) 让宏在 if/else 中表现得像一条语句
#define CHECK(expr)                                                                \
  do {                                                                             \
    if (!(expr)) {                                                                 \
      ++::gs::test::failures();                                                    \
      std::printf("  CHECK failed: %s (%s:%d)\n", #expr, __FILE__, __LINE__);      \
    }                                                                              \
  } while (0)
// TEST_MAIN：生成 main，返回 runAll() 的结果
#define TEST_MAIN() \
  int main() { return ::gs::test::runAll(); }
