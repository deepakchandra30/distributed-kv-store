#include <string>

#include "dkv/codec.hpp"
#include "tests.hpp"
#include "tinytest.hpp"

using namespace tinytest;

void run_codec_tests() {
    section("codec (must stay identical to java/src/dkv/Codec.java)");

    test("escape and unescape round-trip", [] {
        const std::string nasty = "line1\nline2\tcol  spaced \\ backslash\r";
        check_eq(nasty, dkv::unescape(dkv::escape(nasty)), "round-trip must be lossless");
        check(dkv::escape(nasty).find('\n') == std::string::npos, "escaped form must be one line");
        check(dkv::escape(nasty).find('\t') == std::string::npos, "escaped form must have no tabs");
    });

    test("escaping matches the Java encoding exactly", [] {
        check_eq(std::string("a\\nb"), dkv::escape("a\nb"), "newline");
        check_eq(std::string("a\\tb"), dkv::escape("a\tb"), "tab");
        check_eq(std::string("a\\\\b"), dkv::escape("a\\b"), "backslash");
        check_eq(std::string("plain value"), dkv::escape("plain value"), "spaces are left alone");
    });

    // straight out of the Java Codec. if these ever drift the C++ client and the cluster
    // quietly disagree about who owns what, so pin them.
    test("hash64 matches the Java implementation", [] {
        check_eq(8056974233673738534ULL, dkv::hash64(""), "empty string");
        check_eq(1413896704097141903ULL, dkv::hash64("key0"), "key0");
        check_eq(5540904067209686849ULL, dkv::hash64("user:1"), "user:1");
        check_eq(615575503466174914ULL, dkv::hash64("n1#0"), "virtual node token");
        check_eq(8965976371695117781ULL, dkv::hash64("hello world"), "hello world");
    });

    test("hash64 stays inside the 63-bit range shared with Java", [] {
        for (int i = 0; i < 10000; ++i) {
            check(dkv::hash64("key" + std::to_string(i)) <= 0x7fffffffffffffffULL,
                  "hash must fit the signed range Java's TreeMap orders by");
        }
    });

    test("split keeps the remainder in the last field", [] {
        auto parts = dkv::split("VALUE n1:2 1700000000000 hello world again", 4);
        check_eq(size_t(4), parts.size(), "four fields");
        check_eq(std::string("VALUE"), parts[0], "command");
        check_eq(std::string("hello world again"), parts[3], "value keeps its spaces");
    });
}
