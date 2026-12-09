// 【文件导读】sha256.cpp —— FIPS 180-4 SHA-256 的直译实现。
// 阅读顺序：kK 常量 → compress（处理一个 64 字节块）→ sha256（分块 + 消息填充 + 输出）→ sha256Hex。
// 记号：rotr(x, n) 为 32 位循环右移；所有加法都是 mod 2^32（uint32_t 自然溢出回绕，在 C++ 里对无符号数是良定义的）。
#include "sha256.hpp"

#include <bit>

namespace gs {
namespace {

// 64 个轮常量 K[0..63]：前 64 个质数立方根小数部分的前 32 位（标准规定，不可改动）
constexpr std::array<std::uint32_t, 64> kK = {
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2};

// 压缩函数：用一个 64 字节块更新 8 个状态字 h[0..7]。
// span<const uint8_t, 64>：编译期固定长度的视图，类型本身保证「恰好 64 字节」。
void compress(std::array<std::uint32_t, 8>& h, std::span<const std::uint8_t, 64> block) noexcept {
  // ① 消息调度：前 16 个字 W[0..15] 直接取自块（每 4 字节按大端拼成一个 32 位字）
  std::array<std::uint32_t, 64> w{};
  for (std::size_t i = 0; i < 16; ++i) {
    w[i] = (std::uint32_t{block[i * 4]} << 24) | (std::uint32_t{block[i * 4 + 1]} << 16) |
           (std::uint32_t{block[i * 4 + 2]} << 8) | std::uint32_t{block[i * 4 + 3]};
  }
  // ② 消息扩展：W[16..63] = W[i-16] + σ0(W[i-15]) + W[i-7] + σ1(W[i-2])
  for (std::size_t i = 16; i < 64; ++i) {
    const auto s0 = std::rotr(w[i - 15], 7) ^ std::rotr(w[i - 15], 18) ^ (w[i - 15] >> 3);
    const auto s1 = std::rotr(w[i - 2], 17) ^ std::rotr(w[i - 2], 19) ^ (w[i - 2] >> 10);
    w[i] = w[i - 16] + s0 + w[i - 7] + s1;
  }
  // ③ 用当前状态初始化 8 个工作变量 a..h（结构化绑定按值拷贝出 8 个元素；h 已被参数名占用，故第 8 个叫 hh）
  auto [a, b, c, d, e, f, g, hh] = h;
  // ④ 64 轮迭代：每轮算出 T1、T2，然后 8 个变量整体「右移一格」，a 与 e 用新值
  //    Σ1(e)、Ch(e,f,g)=e 选 f 否则选 g、Σ0(a)、Maj(a,b,c)=三者多数位
  for (std::size_t i = 0; i < 64; ++i) {
    const auto s1 = std::rotr(e, 6) ^ std::rotr(e, 11) ^ std::rotr(e, 25);
    const auto ch = (e & f) ^ (~e & g);
    const auto t1 = hh + s1 + ch + kK[i] + w[i];
    const auto s0 = std::rotr(a, 2) ^ std::rotr(a, 13) ^ std::rotr(a, 22);
    const auto maj = (a & b) ^ (a & c) ^ (b & c);
    const auto t2 = s0 + maj;
    hh = g;
    g = f;
    f = e;
    e = d + t1;
    d = c;
    c = b;
    b = a;
    a = t1 + t2;
  }
  // ⑤ 把本块结果累加回状态（Davies–Meyer 前馈）
  h[0] += a;
  h[1] += b;
  h[2] += c;
  h[3] += d;
  h[4] += e;
  h[5] += f;
  h[6] += g;
  h[7] += hh;
}

}  // namespace

// 计算整条消息的 SHA-256。
// 消息填充（padding）规则：在消息末尾追加 1 个 0x80 字节（即一个 1 比特后跟 0），再补 0，
// 直到长度 ≡ 56 (mod 64)，最后 8 字节写入「原始消息比特长度」的大端 64 位整数，使总长度为 64 的整数倍。
// 因此：尾部剩余 rem 字节时，若 rem + 1 + 8 ≤ 64 只需 1 个填充块，否则需要 2 个（例如 rem = 56 时）。
Sha256Digest sha256(std::span<const std::uint8_t> data) noexcept {
  // 初始状态 H0：前 8 个质数平方根小数部分的前 32 位（标准规定）
  std::array<std::uint32_t, 8> h = {0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
                                    0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19};
  const std::uint64_t bitLen = static_cast<std::uint64_t>(data.size()) * 8;

  // 整块直接在原缓冲区上压缩（零拷贝），只有尾块进栈上 128 字节缓冲做填充
  std::size_t off = 0;
  for (; off + 64 <= data.size(); off += 64) compress(h, data.subspan(off).first<64>());

  // 尾部：拷贝剩余 rem（0–63）字节到全零缓冲 → 写 0x80 → 在 tailLen 的最后 8 字节写比特长度（大端）
  std::array<std::uint8_t, 128> tail{};
  const std::size_t rem = data.size() - off;
  for (std::size_t i = 0; i < rem; ++i) tail[i] = data[off + i];
  tail[rem] = 0x80;
  const std::size_t tailLen = rem + 1 + 8 <= 64 ? 64 : 128;
  // i = 0 写最低字节到最后一个位置，实现大端存放
  for (std::size_t i = 0; i < 8; ++i) tail[tailLen - 1 - i] = static_cast<std::uint8_t>(bitLen >> (8 * i));
  compress(h, std::span<const std::uint8_t, 64>{tail.data(), 64});
  if (tailLen == 128) compress(h, std::span<const std::uint8_t, 64>{tail.data() + 64, 64});

  // 输出：8 个状态字按大端依次写成 32 字节
  Sha256Digest out{};
  for (std::size_t i = 0; i < 8; ++i) {
    out[i * 4] = static_cast<std::uint8_t>(h[i] >> 24);
    out[i * 4 + 1] = static_cast<std::uint8_t>(h[i] >> 16);
    out[i * 4 + 2] = static_cast<std::uint8_t>(h[i] >> 8);
    out[i * 4 + 3] = static_cast<std::uint8_t>(h[i]);
  }
  return out;
}

// 摘要转十六进制：每个字节拆成高 4 位与低 4 位，各查表得到一个字符。输出恒为 64 个小写字符。
std::string sha256Hex(std::string_view data) {
  static constexpr char kHex[] = "0123456789abcdef";
  // string_view → 字节 span：同一块内存的只读视图，不复制票据明文
  const auto digest = sha256({reinterpret_cast<const std::uint8_t*>(data.data()), data.size()});
  std::string out(64, '\0');
  for (std::size_t i = 0; i < digest.size(); ++i) {
    out[i * 2] = kHex[digest[i] >> 4];
    out[i * 2 + 1] = kHex[digest[i] & 0x0f];
  }
  return out;
}

}  // namespace gs
