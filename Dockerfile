# syntax=docker/dockerfile:1
# 引力切片 C++20 实时网关多阶段构建（docs/data/v1.2-5-realtime.md §3.1）
#   build   ：编译 Release 二进制并跑 ctest（单测不过则镜像构建失败）
#   asan    ：ASan + UBSan + LeakSanitizer 调试镜像（docker build --target asan），本机验证零泄漏
#   runtime ：debian:bookworm-slim + 非 root 用户，只含一个二进制（默认目标；服务器只拉镜像不编译）
# 国内网络慢时可传 --build-arg APT_MIRROR=http://mirrors.aliyun.com（基础镜像尚无 ca-certificates，镜像源用 http，apt 自带签名校验）

#
# 【文件导读】多阶段构建（multi-stage build）：前面的阶段装编译器、下载依赖、编译、跑单测；
# 最终运行镜像只从 build 阶段 COPY 出一个二进制，编译器与源码都不会进入线上镜像。
# 基础镜像用 @sha256 摘要锁定，与 deps.lock 一样保证每次构建输入完全一致。

# ---- 阶段 build-base：编译环境 + 依赖预下载 + 拷入源码（build 与 asan 两个阶段共用这一层缓存）----
FROM debian:bookworm@sha256:1d04200c2ece1d4d75a2a6f8e11ebce7d86a2ae28b34bb2c9cbb3ee9f4953e75 AS build-base
ARG APT_MIRROR=
# BuildKit 缓存挂载 apt 下载目录 + 外层重试循环：弱网下每次重试都在已下载的 .deb 基础上续传
RUN --mount=type=cache,target=/var/cache/apt,sharing=locked \
    --mount=type=cache,target=/var/lib/apt,sharing=locked \
    set -eux; \
    rm -f /etc/apt/apt.conf.d/docker-clean; \
    if [ -n "${APT_MIRROR}" ]; then sed -i "s#http://deb.debian.org#${APT_MIRROR}#g" /etc/apt/sources.list.d/debian.sources; fi; \
    for i in 1 2 3 4 5 6 7 8; do \
      if apt-get -o Acquire::Retries=5 -o Acquire::http::Timeout=30 update \
         && apt-get -o Acquire::Retries=5 -o Acquire::http::Timeout=30 install -y --no-install-recommends \
              g++ cmake ninja-build ca-certificates curl; then break; fi; \
      [ "$i" = 8 ] && exit 1; sleep 3; \
    done
# 后续指令的工作目录
WORKDIR /src
# 依赖按 deps.lock 预下载（curl 自带重试）并逐个 sha256 校验，CMake 再从本地目录取用
COPY deps.lock ./
RUN set -eu; mkdir -p /opt/gs-deps; \
    grep -E '^[a-z_]+ ' deps.lock | while read -r name file sha url; do \
      curl -fsSL --retry 10 --retry-all-errors --retry-delay 2 --connect-timeout 20 -o "/opt/gs-deps/${file}" "${url}"; \
      echo "${sha}  /opt/gs-deps/${file}" | sha256sum -c -; \
    done
# 先 COPY deps.lock 单独下载依赖、再 COPY 源码：源码变动不会让依赖下载这层缓存失效
COPY CMakeLists.txt ./
COPY src ./src
COPY tests ./tests

# ---- 阶段 build：Release 编译 → 跑全部 ctest（失败则整个镜像构建失败）→ strip 去掉符号表缩小二进制 ----
FROM build-base AS build
RUN cmake -S . -B /build -G Ninja -DCMAKE_BUILD_TYPE=Release -DGS_DEPS_DIR=/opt/gs-deps \
 && cmake --build /build \
 && ctest --test-dir /build --output-on-failure \
 && strip /build/gs-realtime

# ---- 阶段 asan：Debug + ASan/UBSan 编译并跑单测；产物可直接作为调试镜像运行（docker build --target asan）----
FROM build-base AS asan
RUN cmake -S . -B /build-asan -G Ninja -DCMAKE_BUILD_TYPE=Debug -DGS_SANITIZE=address -DGS_DEPS_DIR=/opt/gs-deps \
 && cmake --build /build-asan \
 && ctest --test-dir /build-asan --output-on-failure
# 非 root 运行：创建无登录 shell、无家目录的系统用户 10001
RUN useradd --system --uid 10001 --no-create-home --shell /usr/sbin/nologin gsrt
# detect_leaks=1：进程退出时 LeakSanitizer 扫描堆，有任何泄漏即以非零码退出
# 不开 detect_stack_use_after_return：其 fake stack 让订阅线程每条消息慢到 ~9ms，背压/慢消费者场景无法在 ASan 下复现
ENV ASAN_OPTIONS=detect_leaks=1:halt_on_error=1:strict_string_checks=1 \
    UBSAN_OPTIONS=print_stacktrace=1:halt_on_error=1
USER 10001:10001
EXPOSE 8788
ENTRYPOINT ["/build-asan/gs-realtime"]

# ---- 阶段 runtime（默认最终镜像）：精简 Debian + 非 root 用户 + 单个二进制 ----
FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e AS runtime
RUN useradd --system --uid 10001 --no-create-home --shell /usr/sbin/nologin gsrt
# 只从 build 阶段拷出已 strip 的二进制；以 UID 10001 运行，即使被攻破也没有 root 权限
COPY --from=build /build/gs-realtime /usr/local/bin/gs-realtime
USER 10001:10001
EXPOSE 8788
# 健康检查用二进制自带探针（原生 socket 请求 /healthz），运行镜像不装 curl/wget
HEALTHCHECK --interval=5s --timeout=3s --retries=20 CMD ["/usr/local/bin/gs-realtime", "--healthcheck"]
ENTRYPOINT ["/usr/local/bin/gs-realtime"]
