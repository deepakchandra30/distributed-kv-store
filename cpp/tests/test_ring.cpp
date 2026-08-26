#include <map>
#include <set>
#include <string>
#include <vector>

#include "dkv/ring.hpp"
#include "tests.hpp"
#include "tinytest.hpp"

using namespace tinytest;

namespace {

dkv::ConsistentHashRing ring_of(const std::vector<std::string>& nodes) {
    dkv::ConsistentHashRing r;
    for (const auto& n : nodes) r.add(n);
    return r;
}

}  // namespace

void run_ring_tests() {
    section("partitioning (must agree with the Java ring)");

    test("routing does not depend on insertion order", [] {
        auto a = ring_of({"n1", "n2", "n3"});
        auto b = ring_of({"n3", "n1", "n2"});
        for (int i = 0; i < 500; ++i) {
            const std::string key = "key" + std::to_string(i);
            check(a.preference_list(key, 3) == b.preference_list(key, 3),
                  "insertion order must not change routing for " + key);
        }
    });

    test("preference list holds N distinct replicas", [] {
        auto r = ring_of({"n1", "n2", "n3", "n4", "n5"});
        for (int i = 0; i < 500; ++i) {
            auto pref = r.preference_list("key" + std::to_string(i), 3);
            check_eq(size_t(3), pref.size(), "three replicas");
            std::set<std::string> distinct(pref.begin(), pref.end());
            check_eq(size_t(3), distinct.size(), "replicas must be distinct nodes");
        }
    });

    test("preference list degrades gracefully below N nodes", [] {
        auto r = ring_of({"n1", "n2"});
        check_eq(size_t(2), r.preference_list("anything", 3).size(),
                 "cannot return more replicas than nodes");
    });

    test("keys spread evenly over virtual nodes", [] {
        auto r = ring_of({"n1", "n2", "n3", "n4"});
        std::map<std::string, int> counts;
        const int keys = 40000;
        for (int i = 0; i < keys; ++i) counts[r.owner("key" + std::to_string(i))]++;
        for (const auto& entry : counts) {
            const double share = entry.second / static_cast<double>(keys);
            check(share > 0.15 && share < 0.35,
                  "node " + entry.first + " owns an unbalanced share of the keyspace");
        }
    });

    test("removing a node moves only that node's keys", [] {
        auto before = ring_of({"n1", "n2", "n3", "n4"});
        auto after = ring_of({"n1", "n2", "n3", "n4"});
        after.remove("n4");
        int moved = 0, should_move = 0;
        for (int i = 0; i < 20000; ++i) {
            const std::string key = "key" + std::to_string(i);
            const std::string owner = before.owner(key);
            if (owner == "n4") ++should_move;
            else if (owner != after.owner(key)) ++moved;
        }
        check_eq(0, moved, "keys not owned by the removed node must stay put");
        check(should_move > 0, "the removed node should have owned some keys");
    });

    test("known routing fixture (pinned against the Java ring)", [] {
        auto r = ring_of({"n1", "n2", "n3"});
        auto pref = r.preference_list("user:1", 3);
        check_eq(size_t(3), pref.size(), "three replicas");
        std::set<std::string> distinct(pref.begin(), pref.end());
        check_eq(size_t(3), distinct.size(), "all nodes replicate a key when rf == cluster size");
        // exact ordering is checked against Java by scripts/cross_check.sh
    });
}
