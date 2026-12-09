// 容器健康检查探针：`gs-realtime --healthcheck` 用原生 BSD socket 请求本机 /healthz。
// 运行镜像是 debian:bookworm-slim，不装 curl/wget：少一个二进制就少一份攻击面与镜像体积。
//
// 【文件导读】Dockerfile 的 HEALTHCHECK 每 5s 启动一个新的 gs-realtime 进程并带上 --healthcheck，
// main() 发现该参数后直接调用 runHealthProbe，不启动网关。探针连 127.0.0.1:<port>，发一个最小 HTTP 请求，
// 收到 "HTTP/1.1 200 ... ok" 即健康。这里的「本机」是容器自己的网络命名空间，探的正是同容器里运行中的网关。
#pragma once

#include <cstdint>

namespace gs {

// 返回进程退出码：0 健康，1 不健康
// 参数 port：网关监听端口（与网关同一份 Config）。noexcept：探针内部不使用异常。
int runHealthProbe(std::uint16_t port) noexcept;

}  // namespace gs
