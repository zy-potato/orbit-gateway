// 引力切片 C++20 实时长连接网关入口（docs/data/v1.2-5-realtime.md §3）。
//
// 【文件导读】进程入口，只做三件事：
//   1. 读配置；若命令行是 `--healthcheck`，走健康探针分支（Docker HEALTHCHECK 用），探完即退出；
//   2. 安装信号处理（SIGTERM/SIGINT 触发优雅停机，忽略 SIGPIPE）；
//   3. 创建 Gateway 并阻塞运行，返回后按「先析构 Gateway、再释放事件循环」的顺序收尾。
// 下一步阅读：gateway.hpp → gateway.cpp。
#include <csignal>
#include <cstring>
#include <string_view>

#include "config.hpp"
#include "gateway.hpp"
#include "health_probe.hpp"
#include "log.hpp"

namespace {

// 信号处理函数（运行在「信号上下文」：内核打断主线程当前执行的任意指令后插入调用）。
// extern "C"：使用 C 链接约定，与 sigaction 期望的 C 函数指针类型严格一致。
extern "C" void onTerminateSignal(int /*signo*/) {
  // 信号上下文里只置位原子标志（async-signal-safe）；停机流程在事件循环线程完成
  gs::Gateway::requestStopFromSignal();
}

// 安装信号处理。
// sigaction 比 signal() 更可控：可以指定处理期间要屏蔽的信号（sa_mask）与行为标志（sa_flags），且语义跨平台一致。
// SIGTERM：docker stop / 编排系统发出的「请退出」；SIGINT：终端 Ctrl+C。
void installSignalHandlers() {
  struct sigaction sa {};
  sa.sa_handler = onTerminateSignal;
  // 处理函数执行期间不额外屏蔽其他信号
  sigemptyset(&sa.sa_mask);
  // SA_RESTART 让 Redis 工作/订阅线程中被信号打断的阻塞 read/write 自动重启；
  // 注意 Linux signal(7) 规定 epoll_wait 遇信号恒返回 EINTR（不受 SA_RESTART 影响），由 uSockets 主循环自行重试
  sa.sa_flags = SA_RESTART;
  sigaction(SIGTERM, &sa, nullptr);
  sigaction(SIGINT, &sa, nullptr);
  // 对端已关闭时 write 不再触发 SIGPIPE 杀进程，而是返回 EPIPE 交给 uSockets 处理
  // SIGPIPE 默认动作是终止进程；网络服务必须忽略它，否则任何一个客户端突然断线都可能把整个网关带走。
  std::signal(SIGPIPE, SIG_IGN);
}

}  // namespace

// 进程入口（主线程）。返回 0 表示正常停机，1 表示监听失败等启动错误；健康检查分支返回探针结果。
int main(int argc, char** argv) {
  auto config = gs::loadConfigFromEnv();
  // 健康检查分支：Docker 每隔几秒以 `gs-realtime --healthcheck` 启动一个短命进程探测本机端口
  if (argc > 1 && std::string_view{argv[1]} == "--healthcheck") {
    return gs::runHealthProbe(config.port);
  }

  installSignalHandlers();
  int rc = 0;
  {
    // 作用域收口：Gateway 析构时先 join 订阅/工作线程，再释放 uWS App；之后才释放事件循环本身
    gs::Gateway gateway{std::move(config)};
    // run() 阻塞直到收到 SIGTERM/SIGINT 并完成优雅停机
    rc = gateway.run() ? 0 : 1;
  }
  // 显式释放主线程 Loop（否则交给 thread_local 清理器），让 LeakSanitizer 在退出前看到干净的堆
  gs::Gateway::releaseEventLoop();
  gs::log::info(rc == 0 ? "stopped gracefully" : "stopped with error");
  return rc;
}
