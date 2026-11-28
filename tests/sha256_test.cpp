// SHA-256 官方测试向量（FIPS 180-4 / NIST CAVS）
#include <string>

#include "check.hpp"
#include "sha256.hpp"

TEST_CASE("sha256 empty") {
  CHECK(gs::sha256Hex("") == "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
}

TEST_CASE("sha256 abc") {
  CHECK(gs::sha256Hex("abc") == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
}

TEST_CASE("sha256 two-block message (56 bytes forces extra padding block)") {
  CHECK(gs::sha256Hex("abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq") ==
        "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1");
}

TEST_CASE("sha256 one million a") {
  CHECK(gs::sha256Hex(std::string(1'000'000, 'a')) ==
        "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0");
}

TEST_MAIN()
