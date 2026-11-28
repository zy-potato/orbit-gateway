// 自包含 SHA-256（FIPS 180-4）：只用于计算 gs:rt:ticket:<sha256hex(ticket)> 的键名。
// 网关不启用 TLS（由 Caddy 终结），为一个哈希函数引入整套 OpenSSL 不划算；实现以官方测试向量单测兜底。
#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>

namespace gs {

using Sha256Digest = std::array<std::uint8_t, 32>;

[[nodiscard]] Sha256Digest sha256(std::span<const std::uint8_t> data) noexcept;
[[nodiscard]] std::string sha256Hex(std::string_view data);

}  // namespace gs
