// Same ring as java/src/dkv/ConsistentHashRing.java. The client uses it to go straight to a
// node that owns the key instead of paying an extra hop.
#pragma once

#include <cstdint>
#include <map>
#include <set>
#include <string>
#include <vector>

namespace dkv {

class ConsistentHashRing {
public:
    static constexpr int kDefaultVnodes = 128;

    explicit ConsistentHashRing(int vnodes = kDefaultVnodes);

    void add(const std::string& node_id);
    void remove(const std::string& node_id);

    // first n distinct nodes clockwise from the key
    std::vector<std::string> preference_list(const std::string& key, size_t n) const;
    std::string owner(const std::string& key) const;

    size_t size() const { return nodes_.size(); }
    const std::set<std::string>& nodes() const { return nodes_; }
    std::map<std::string, int> token_counts() const;

private:
    int vnodes_;
    std::map<uint64_t, std::string> ring_;
    std::set<std::string> nodes_;
};

}  // namespace dkv
