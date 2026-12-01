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
class UniqueFd {
 public:
  explicit UniqueFd(int fd) noexcept : fd_(fd) {}
  ~UniqueFd() {
    if (fd_ >= 0) ::close(fd_);
  }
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

int runHealthProbe(std::uint16_t port) noexcept {
  // 探针分支在 installSignalHandlers 之前直接执行，单独屏蔽 SIGPIPE 防止对端半关闭触发默认杀进程
  std::signal(SIGPIPE, SIG_IGN);

  UniqueFd fd{::socket(AF_INET, SOCK_STREAM, 0)};
  if (!fd.valid()) return 1;

  // 阻塞 socket + 2s 收发超时：探针是一次性短命进程，不需要非阻塞 I/O，超时保证不会卡死 Docker healthcheck
  timeval tv{.tv_sec = 2, .tv_usec = 0};
  ::setsockopt(fd.get(), SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
  ::setsockopt(fd.get(), SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);

  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  while (::connect(fd.get(), reinterpret_cast<const sockaddr*>(&addr), sizeof addr) != 0) {
    if (errno == EINTR) continue;
    return 1;
  }

  constexpr std::string_view req = "GET /healthz HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n";
  std::size_t sent = 0;
  while (sent < req.size()) {
    const auto n = ::send(fd.get(), req.data() + sent, req.size() - sent, 0);
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) return 1;
    sent += static_cast<std::size_t>(n);
  }

  std::array<char, 512> buf{};
  std::size_t got = 0;
  while (got < buf.size()) {
    const auto n = ::recv(fd.get(), buf.data() + got, buf.size() - got, 0);
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) break;
    got += static_cast<std::size_t>(n);
  }
  const std::string_view resp{buf.data(), got};
  const bool statusOk = resp.starts_with("HTTP/1.1 200");
  const bool bodyOk = resp.ends_with("\r\n\r\nok");
  return statusOk && bodyOk ? 0 : 1;
}

}  // namespace gs
