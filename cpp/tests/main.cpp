#include <iostream>

#include "tests.hpp"
#include "tinytest.hpp"

int main() {
    std::cout << "dkv c++ test suite\n";
    run_codec_tests();
    run_ring_tests();
    run_client_tests();
    return tinytest::summary();
}
