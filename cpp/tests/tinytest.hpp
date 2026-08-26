// Tiny test harness, same idea as java/test/dkv/Assert.java. No gtest.
#pragma once

#include <chrono>
#include <functional>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <string>

namespace tinytest {

struct State {
    int passed = 0;
    int failed = 0;
    std::string current_failure;
};

inline State& state() {
    static State s;
    return s;
}

inline void section(const std::string& title) {
    std::cout << "\n== " << title << "\n";
}

inline void fail(const std::string& message) {
    if (state().current_failure.empty()) state().current_failure = message;
}

inline void check(bool condition, const std::string& message) {
    if (!condition) fail(message);
}

template <typename A, typename B>
void check_eq(const A& expected, const B& actual, const std::string& message) {
    if (!(expected == actual)) {
        std::ostringstream os;
        os << message << " (expected <" << expected << "> but was <" << actual << ">)";
        fail(os.str());
    }
}

inline void test(const std::string& name, const std::function<void()>& body) {
    state().current_failure.clear();
    const auto t0 = std::chrono::steady_clock::now();
    try {
        body();
    } catch (const std::exception& e) {
        fail(std::string("threw: ") + e.what());
    } catch (...) {
        fail("threw an unknown exception");
    }
    const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                        std::chrono::steady_clock::now() - t0).count();
    if (state().current_failure.empty()) {
        state().passed++;
        std::cout << "  PASS  " << std::left << std::setw(58) << name << std::right
                  << std::setw(5) << ms << " ms\n";
    } else {
        state().failed++;
        std::cout << "  FAIL  " << std::left << std::setw(58) << name << std::right
                  << std::setw(5) << ms << " ms\n"
                  << "        " << state().current_failure << "\n";
    }
}

inline int summary() {
    std::cout << "\n" << (state().failed == 0 ? "ALL TESTS PASSED" : "TESTS FAILED")
              << " - " << state().passed << " passed, " << state().failed << " failed\n";
    return state().failed == 0 ? 0 : 1;
}

}  // namespace tinytest
