// 容器健康检查探针：`gs-realtime --healthcheck` 用原生 BSD socket 请求本机 /healthz。
// 运行镜像是 debian:bookworm-slim，不装 curl/wget：少一个二进制就少一份攻击面与镜像体积。
#pragma once

#include <cstdint>

namespace gs {

// 返回进程退出码：0 健康，1 不健康
int runHealthProbe(std::uint16_t port) noexcept;

}  // namespace gs
