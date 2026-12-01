// 引力切片 C++20 实时长连接网关入口（docs/data/v1.2-5-realtime.md §3）。
#include <csignal>
#include <cstring>
#include <string_view>

#include "config.hpp"
#include "gateway.hpp"
#include "health_probe.hpp"
#include "log.hpp"

namespace {

extern "C" void onTerminateSignal(int /*signo*/) {
  // 信号上下文里只置位原子标志（async-signal-safe）；停机流程在事件循环线程完成
  gs::Gateway::requestStopFromSignal();
}

void installSignalHandlers() {
  struct sigaction sa {};
  sa.sa_handler = onTerminateSignal;
  sigemptyset(&sa.sa_mask);
  // SA_RESTART 让 Redis 工作/订阅线程中被信号打断的阻塞 read/write 自动重启；
  // 注意 Linux signal(7) 规定 epoll_wait 遇信号恒返回 EINTR（不受 SA_RESTART 影响），由 uSockets 主循环自行重试
  sa.sa_flags = SA_RESTART;
  sigaction(SIGTERM, &sa, nullptr);
  sigaction(SIGINT, &sa, nullptr);
  // 对端已关闭时 write 不再触发 SIGPIPE 杀进程，而是返回 EPIPE 交给 uSockets 处理
  std::signal(SIGPIPE, SIG_IGN);
}

}  // namespace

int main(int argc, char** argv) {
  auto config = gs::loadConfigFromEnv();
  if (argc > 1 && std::string_view{argv[1]} == "--healthcheck") {
    return gs::runHealthProbe(config.port);
  }

  installSignalHandlers();
  int rc = 0;
  {
    // 作用域收口：Gateway 析构时先 join 订阅/工作线程，再释放 uWS App；之后才释放事件循环本身
    gs::Gateway gateway{std::move(config)};
    rc = gateway.run() ? 0 : 1;
  }
  // 显式释放主线程 Loop（否则交给 thread_local 清理器），让 LeakSanitizer 在退出前看到干净的堆
  gs::Gateway::releaseEventLoop();
  gs::log::info(rc == 0 ? "stopped gracefully" : "stopped with error");
  return rc;
}
