// SHA-256 官方测试向量（FIPS 180-4 / NIST CAVS）
//
// 【文件导读】覆盖 sha256.cpp 的正确性：空输入、单块、需要额外填充块的边界、多块长输入。
// 期望值来自标准文档的公开向量，任何一位算错都会导致整串不同。运行：ctest --test-dir build -R sha256_test
#include <string>

#include "check.hpp"
#include "sha256.hpp"

// 空消息：只有一个纯填充块（0x80 + 0 + 长度 0）
TEST_CASE("sha256 empty") {
  CHECK(gs::sha256Hex("") == "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
}

// 3 字节短消息：数据与填充同在一个块
TEST_CASE("sha256 abc") {
  CHECK(gs::sha256Hex("abc") == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
}

// 56 字节：56 + 1 + 8 > 64，长度字段放不进当前块，必须多出一个填充块（tailLen == 128 分支）
TEST_CASE("sha256 two-block message (56 bytes forces extra padding block)") {
  CHECK(gs::sha256Hex("abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq") ==
        "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1");
}

// 100 万个 'a'：大量整块走零拷贝主循环，验证多块累积与 64 位比特长度编码
TEST_CASE("sha256 one million a") {
  CHECK(gs::sha256Hex(std::string(1'000'000, 'a')) ==
        "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0");
}

TEST_MAIN()
