// 自包含 SHA-256（FIPS 180-4）：只用于计算 gs:rt:ticket:<sha256hex(ticket)> 的键名。
// 网关不启用 TLS（由 Caddy 终结），为一个哈希函数引入整套 OpenSSL 不划算；实现以官方测试向量单测兜底。
//
// 【文件导读】
// 为什么要对票据做哈希：Redis 里只存 sha256(票据) 作为键名，即使 Redis 数据或键名泄露，也无法反推出能用于握手的票据明文。
// SHA-256 速览：把任意长度输入切成 64 字节（512 位）的块，依次送入「压缩函数」更新 8 个 32 位状态字，
// 最后把 8 个状态字按大端拼接成 32 字节摘要。实现细节见 sha256.cpp。
#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>

namespace gs {

// 32 字节（256 位）摘要
using Sha256Digest = std::array<std::uint8_t, 32>;

// 计算任意字节序列的摘要。std::span（C++20）：指向连续内存的「指针 + 长度」视图，不拥有数据。
[[nodiscard]] Sha256Digest sha256(std::span<const std::uint8_t> data) noexcept;
// 计算摘要并转成 64 个小写十六进制字符
[[nodiscard]] std::string sha256Hex(std::string_view data);

}  // namespace gs
