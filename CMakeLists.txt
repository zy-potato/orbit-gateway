# 引力切片 V1.2-5 · C++20 实时长连接网关（docs/data/v1.2-5-realtime.md §3）
#
# 依赖全部以 FetchContent + URL_HASH(SHA256) 锁定精确版本（比 GIT_TAG 更严：tag 被强推也会校验失败），
# 服务器只拉镜像不编译；本机与容器内构建结果一致。
cmake_minimum_required(VERSION 3.24)
project(gs_realtime_gateway LANGUAGES C CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_C_STANDARD 11)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE RelWithDebInfo CACHE STRING "" FORCE)
endif()

# -DGS_SANITIZE=address → ASan + UBSan（Linux 下 ASan 自带 LeakSanitizer；macOS Apple clang 不支持 LSan）
set(GS_SANITIZE "" CACHE STRING "Sanitizer to enable: '' or 'address'")
option(GS_BUILD_TESTS "Build gateway unit tests (ctest)" ON)

if(GS_SANITIZE STREQUAL "address")
  message(STATUS "gs-realtime: AddressSanitizer + UndefinedBehaviorSanitizer enabled")
  add_compile_options(-fsanitize=address,undefined -fno-omit-frame-pointer -fno-sanitize-recover=undefined -g)
  add_link_options(-fsanitize=address,undefined)
elseif(NOT GS_SANITIZE STREQUAL "")
  message(FATAL_ERROR "Unsupported GS_SANITIZE='${GS_SANITIZE}', only 'address' is supported")
endif()

include(FetchContent)
set(FETCHCONTENT_QUIET ON)
# hiredis / redis-plus-plus 的 cmake_minimum_required 低于 3.5，CMake 4.x 起需显式声明兼容下限
set(CMAKE_POLICY_VERSION_MINIMUM 3.5)

# ---------- 依赖锁定（deps.lock：tag / commit + SHA256，唯一事实来源） ----------
# uWebSockets v20.81.0（header-only）；其 git 子模块 uSockets 固定在 86097c49（= v0.8.8-17，即该 tag 记录的子模块提交）
# hiredis v1.2.0 / redis-plus-plus 1.3.15 / nlohmann-json v3.11.3（官方精简发布包）
# GS_DEPS_DIR：可选的预下载目录（Docker 弱网构建用 curl 重试拉好后指向这里），缺文件时回落到远端 URL
set(GS_DEPS_DIR "" CACHE PATH "Optional directory with pre-downloaded dependency tarballs")
file(STRINGS "${CMAKE_CURRENT_SOURCE_DIR}/deps.lock" GS_DEP_LINES REGEX "^[a-z_]+ ")
foreach(line IN LISTS GS_DEP_LINES)
  string(REPLACE " " ";" fields "${line}")
  list(GET fields 0 dep_name)
  list(GET fields 1 dep_file)
  list(GET fields 2 dep_sha)
  list(GET fields 3 dep_url)
  if(GS_DEPS_DIR AND EXISTS "${GS_DEPS_DIR}/${dep_file}")
    set(dep_url "${GS_DEPS_DIR}/${dep_file}")
  endif()
  set(dep_extra "")
  if(dep_name STREQUAL "hiredis")
    # OVERRIDE_FIND_PACKAGE：让 redis-plus-plus 的 find_package(hiredis) 直接命中本次拉取的目标
    set(dep_extra OVERRIDE_FIND_PACKAGE)
  endif()
  FetchContent_Declare(${dep_name}
    URL "${dep_url}"
    URL_HASH SHA256=${dep_sha}
    DOWNLOAD_EXTRACT_TIMESTAMP TRUE
    ${dep_extra})
endforeach()

# hiredis：只要静态库，不要它的测试与示例
set(BUILD_SHARED_LIBS OFF CACHE BOOL "" FORCE)
set(DISABLE_TESTS ON CACHE BOOL "" FORCE)
set(ENABLE_SSL OFF CACHE BOOL "" FORCE)
set(ENABLE_EXAMPLES OFF CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(hiredis)

# redis-plus-plus 以 <hiredis/hiredis.h> 引用头文件，而 hiredis 源码树头文件在根目录：
# 复制一份到 <build>/gs_hiredis_include/hiredis/，再把 hiredis_INCLUDE_DIRS 指过去
file(GLOB GS_HIREDIS_HEADERS "${hiredis_SOURCE_DIR}/*.h")
file(COPY ${GS_HIREDIS_HEADERS} DESTINATION "${CMAKE_BINARY_DIR}/gs_hiredis_include/hiredis")
set(hiredis_INCLUDE_DIRS "${CMAKE_BINARY_DIR}/gs_hiredis_include")

set(REDIS_PLUS_PLUS_CXX_STANDARD 20 CACHE STRING "" FORCE)
set(REDIS_PLUS_PLUS_BUILD_TEST OFF CACHE BOOL "" FORCE)
set(REDIS_PLUS_PLUS_BUILD_SHARED OFF CACHE BOOL "" FORCE)
set(REDIS_PLUS_PLUS_BUILD_STATIC ON CACHE BOOL "" FORCE)
set(REDIS_PLUS_PLUS_USE_TLS OFF CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(redis_plus_plus)

set(JSON_BuildTests OFF CACHE INTERNAL "")
set(JSON_Install OFF CACHE INTERNAL "")
FetchContent_MakeAvailable(nlohmann_json)

FetchContent_MakeAvailable(uwebsockets usockets)

# ---------- uSockets：C 事件循环（Linux epoll / macOS kqueue），不启用 TLS（TLS 由前置反代 Caddy 终结） ----------
file(GLOB GS_USOCKETS_SOURCES
  "${usockets_SOURCE_DIR}/src/*.c"
  "${usockets_SOURCE_DIR}/src/eventing/*.c"
  "${usockets_SOURCE_DIR}/src/crypto/*.c"
  "${usockets_SOURCE_DIR}/src/io_uring/*.c")
add_library(gs_usockets STATIC ${GS_USOCKETS_SOURCES})
target_include_directories(gs_usockets SYSTEM PUBLIC "${usockets_SOURCE_DIR}/src")
target_compile_definitions(gs_usockets PUBLIC LIBUS_NO_SSL)
set_target_properties(gs_usockets PROPERTIES C_STANDARD 11 POSITION_INDEPENDENT_CODE ON)

# uWebSockets 头文件库；UWS_NO_ZLIB：不做 permessage-deflate（瘦事件 < 200B，压缩得不偿失且省掉 zlib 依赖）
add_library(gs_uwebsockets INTERFACE)
target_include_directories(gs_uwebsockets SYSTEM INTERFACE "${uwebsockets_SOURCE_DIR}/src")
target_compile_definitions(gs_uwebsockets INTERFACE UWS_NO_ZLIB)
target_link_libraries(gs_uwebsockets INTERFACE gs_usockets)

find_package(Threads REQUIRED)

# ---------- 纯逻辑核心（零 uWS / 零 Redis 依赖，单测直接链接） ----------
add_library(gs_rt_core STATIC
  src/config.cpp
  src/event.cpp
  src/protocol.cpp
  src/sha256.cpp)
target_include_directories(gs_rt_core PUBLIC src)
target_link_libraries(gs_rt_core PUBLIC nlohmann_json::nlohmann_json)
target_compile_options(gs_rt_core PRIVATE -Wall -Wextra -Wpedantic -Wshadow -Wconversion -Wno-sign-conversion)

# ---------- 网关可执行文件 ----------
add_executable(gs-realtime
  src/main.cpp
  src/gateway.cpp
  src/health_probe.cpp
  src/redis_bridge.cpp)
target_link_libraries(gs-realtime PRIVATE gs_rt_core gs_uwebsockets redis++::redis++_static hiredis::hiredis Threads::Threads)
target_compile_options(gs-realtime PRIVATE -Wall -Wextra -Wshadow)

if(GS_BUILD_TESTS)
  enable_testing()
  foreach(t protocol_test event_test registry_test sha256_test)
    add_executable(${t} tests/${t}.cpp)
    target_link_libraries(${t} PRIVATE gs_rt_core)
    target_compile_options(${t} PRIVATE -Wall -Wextra)
    add_test(NAME ${t} COMMAND ${t})
  endforeach()
endif()

install(TARGETS gs-realtime RUNTIME DESTINATION bin)
