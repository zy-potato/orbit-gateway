// 【文件导读】health_probe.cpp —— 用最原始的 POSIX socket API 实现一个「一次性 HTTP GET」。
// 这是一份很好的 Linux 网络编程入门样例，流程即 TCP 客户端的标准五步：
//   socket() 创建套接字 → setsockopt() 设超时 → connect() 三次握手连到 127.0.0.1:port
//   → send() 循环写完请求 → recv() 循环读到对端关闭 / 缓冲满 / 超时 → close()（由 RAII 自动完成）。
// 每个系统调用都可能被信号打断返回 -1 且 errno==EINTR，此时应重试而不是当作失败。
#include "health_probe.hpp"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <csignal>
#include <string_view>
#include <utility>

namespace gs {
namespace {

// 文件描述符 RAII：析构必 close，任何提前 return 都不会泄漏 fd
// 文件描述符（fd）：内核给进程打开的文件 / socket 分配的小整数编号，用完必须 close，否则会耗尽进程的 fd 配额。
// 只可移动、不可拷贝（同一个 fd 不能被 close 两次）；本文件只用到构造与析构。
class UniqueFd {
 public:
  explicit UniqueFd(int fd) noexcept : fd_(fd) {}
  ~UniqueFd() {
    if (fd_ >= 0) ::close(fd_);
  }
  // 移动构造：接管对方的 fd，并把对方置为 -1（无效），保证只有一方负责 close
  UniqueFd(UniqueFd&& other) noexcept : fd_(std::exchange(other.fd_, -1)) {}
  UniqueFd& operator=(UniqueFd&&) = delete;
  UniqueFd(const UniqueFd&) = delete;
  UniqueFd& operator=(const UniqueFd&) = delete;
  [[nodiscard]] int get() const noexcept { return fd_; }
  [[nodiscard]] bool valid() const noexcept { return fd_ >= 0; }

 private:
  int fd_;
};

}  // namespace

// 探针主流程（短命进程的主线程）。任何一步失败都返回 1。
int runHealthProbe(std::uint16_t port) noexcept {
  // 探针分支在 installSignalHandlers 之前直接执行，单独屏蔽 SIGPIPE 防止对端半关闭触发默认杀进程
  std::signal(SIGPIPE, SIG_IGN);

  // ① 创建 IPv4（AF_INET）TCP（SOCK_STREAM）套接字
  UniqueFd fd{::socket(AF_INET, SOCK_STREAM, 0)};
  if (!fd.valid()) return 1;

  // 阻塞 socket + 2s 收发超时：探针是一次性短命进程，不需要非阻塞 I/O，超时保证不会卡死 Docker healthcheck
  // 阻塞 vs 非阻塞（首次出现）：阻塞 socket 的 recv 会一直等到有数据；非阻塞 socket 没数据时立即返回 EAGAIN，
  // 需要配合 epoll 等就绪通知使用 —— 网关本体（uSockets）用的是后者，探针用前者更简单。
  // SO_RCVTIMEO / SO_SNDTIMEO：阻塞读 / 写的超时，到时返回 -1（errno 为 EAGAIN/EWOULDBLOCK）。
  timeval tv{.tv_sec = 2, .tv_usec = 0};
  ::setsockopt(fd.get(), SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
  ::setsockopt(fd.get(), SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);

  // ② 目标地址 127.0.0.1:port。htons / htonl：把主机字节序转成网络字节序（大端）
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  // ③ connect：被信号打断（EINTR）就重试，其他错误（如 ECONNREFUSED 网关没在监听）判不健康
  while (::connect(fd.get(), reinterpret_cast<const sockaddr*>(&addr), sizeof addr) != 0) {
    if (errno == EINTR) continue;
    return 1;
  }

  // ④ 发送最小 HTTP/1.1 请求；Connection: close 让服务端回完响应就关连接，recv 便能读到 EOF
  constexpr std::string_view req = "GET /healthz HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n";
  std::size_t sent = 0;
  // send 可能只写出一部分（部分写），所以要循环直到全部写完
  while (sent < req.size()) {
    const auto n = ::send(fd.get(), req.data() + sent, req.size() - sent, 0);
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) return 1;
    sent += static_cast<std::size_t>(n);
  }

  // ⑤ 循环接收：recv 返回 0 表示对端关闭（EOF），<0 表示出错或超时；两者都结束读取，用已收到的内容判定
  std::array<char, 512> buf{};
  std::size_t got = 0;
  while (got < buf.size()) {
    const auto n = ::recv(fd.get(), buf.data() + got, buf.size() - got, 0);
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) break;
    got += static_cast<std::size_t>(n);
  }
  // ⑥ 判定：状态行是 200，且响应体恰好以 "ok" 结尾（"\r\n\r\n" 是头部与正文的分隔）
  const std::string_view resp{buf.data(), got};
  const bool statusOk = resp.starts_with("HTTP/1.1 200");
  const bool bodyOk = resp.ends_with("\r\n\r\nok");
  return statusOk && bodyOk ? 0 : 1;
}

}  // namespace gs
