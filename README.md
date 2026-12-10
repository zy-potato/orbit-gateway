# orbit-gateway

C++20 单 Reactor WebSocket 长连接推送网关：Redis Pub/Sub 扇出、一次性票据鉴权、精准踢线、慢消费者保护、优雅停机。

本项目原是同城社交产品「引力切片 GravitySlice」的实时通道子系统（原目录 `server/realtime-gateway`），现拆成独立仓库维护，提交历史完整保留。它和业务主服务之间**只通过 Redis 通信**，可以单独构建、测试和部署。

## 架构

```mermaid
flowchart LR
  C["浏览器 / App"] -- "WebSocket /rt<br/>Sec-WebSocket-Protocol 携带一次性票据" --> GW
  subgraph GW["orbit-gateway（单进程）"]
    L["uWS 事件循环线程<br/>（唯一读写连接的线程）"]
    P["有界 Redis 线程池<br/>GETDEL 票据 / EXISTS 会话"]
    S["订阅线程<br/>SUBSCRIBE / PSUBSCRIBE"]
    P -- "defer 队列 + eventfd 唤醒" --> L
    S -- "defer 队列 + eventfd 唤醒" --> L
  end
  API["业务主服务"] -- "PUBLISH 瘦事件 / 踢线指令" --> R[("Redis")]
  R --> S
  P <--> R
```

- **线程模型**：所有连接只在事件循环线程中读写，因此不需要加锁。Redis 的阻塞调用放进有界线程池，订阅放在独立线程；两者的结果都通过 `loop->defer()` 投回循环线程，思路与 muduo 的 `runInLoop + wakeupFd` 一致。
- **鉴权**：业务服务签发 30 秒有效的一次性票据，网关握手时用 `GETDEL` 原子核销，防止重放；还会定期用 `EXISTS` 复验会话，登出或封禁后断开连接。
- **生命周期**：异步握手期间客户端可能已经断开。回调里捕获 `weak_ptr` 并检查 `aborted`，避免 use-after-free。
- **背压**：单个连接在用户态的待发送字节超过 64 KB 时，网关主动以 4008 关闭，防止慢消费者拖垮进程内存。
- **瘦事件**：推送帧只携带「去拉取什么」的提示，不带业务数据本身，减少隐私暴露面。
- **停机**：收到 SIGTERM 后，先向全部连接发送 1001 关闭帧，再退出事件循环。

## 目录

| 路径 | 内容 |
| --- | --- |
| `src/gateway.*` | 网关主体：握手、鉴权、连接注册、扇出、踢线、停机 |
| `src/registry.hpp` | 用户 → 连接集合索引（仅在循环线程中访问） |
| `src/redis_bridge.*` | Redis 线程池 + 订阅线程，结果投回事件循环 |
| `src/protocol.*` / `src/event.*` | 帧协议与 Pub/Sub 事件解析 |
| `src/config.*` | 环境变量配置 |
| `src/sha256.*` | 票据摘要（自实现，无 OpenSSL 依赖） |
| `src/health_probe.*` | 容器健康检查 |
| `tests/*_test.cpp` | 单元测试（ctest） |
| `tests/rt-load.mjs` | 端到端压测与断连码核验脚本（依赖原业务服务的 API，仅供参考） |

## 构建与测试

依赖（uWebSockets / uSockets / hiredis / redis-plus-plus / nlohmann-json）全部由 CMake FetchContent 按 `deps.lock` 中的 SHA-256 锁定版本拉取，不需要系统包管理器。

```bash
# 本机构建 + 单测（CMake ≥ 3.24，GCC 12+/Clang 15+）
cmake -S . -B build -G Ninja && cmake --build build && ctest --test-dir build --output-on-failure

# ASan + UBSan
cmake -S . -B build-asan -G Ninja -DCMAKE_BUILD_TYPE=Debug -DGS_SANITIZE=address && cmake --build build-asan && ctest --test-dir build-asan

# Docker 多阶段构建：编译 → ctest（不过则构建失败）→ 非 root 精简运行镜像
docker build -t orbit-gateway .
docker build --target asan -t orbit-gateway:asan .   # ASan/LSan 调试镜像
```

## 运行配置

| 环境变量 | 说明 |
| --- | --- |
| `GS_RT_PORT` | 监听端口 |
| `GS_RT_REDIS_URL` | Redis 地址 |
| `GS_RT_CHANNEL_PREFIX` | Pub/Sub 频道前缀 |
| `GS_RT_MAX_CONNS` / `GS_RT_MAX_PER_USER` | 全局与单用户连接上限 |
| `GS_RT_REVALIDATE_SEC` | 会话复验周期（秒） |

默认值见 `src/config.cpp`。

## 实测数据

测试环境：本机 Docker Desktop（macOS，linux/arm64 容器）。

| 指标 | 结果 |
| --- | --- |
| 200 个并发连接时的进程内存 | < 8 MiB |
| 扇出 P95 | < 0.2 ms |
| 封禁踢线 | < 12 ms |
| SIGTERM 优雅停机 | 199/199 连接收到 1001 |

## 诚实边界

epoll 循环、`accept` 与 WebSocket 帧编解码由 uWebSockets/uSockets 提供。本项目自行设计和实现的部分是：线程模型、跨线程回投、对象生命周期、背压、鉴权、踢线与停机。手写 epoll Reactor 的部分见姊妹项目 [reelforge](https://github.com/zy-potato/reelforge)。

## 后续计划

- 万级空闲连接压测（RSS、每连接内存、广播 P99）
- 与 reelforge 共用的 SHA-256 等工具抽成公共库

## License

[MIT](LICENSE)
