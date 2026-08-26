#include "dkv/ring.hpp"

#include <algorithm>

#include "dkv/codec.hpp"

namespace dkv {

ConsistentHashRing::ConsistentHashRing(int vnodes) : vnodes_(vnodes) {}

void ConsistentHashRing::add(const std::string& node_id) {
    if (!nodes_.insert(node_id).second) return;
    for (int i = 0; i < vnodes_; ++i) {
        ring_[hash64(node_id + "#" + std::to_string(i))] = node_id;
    }
}

void ConsistentHashRing::remove(const std::string& node_id) {
    if (nodes_.erase(node_id) == 0) return;
    for (int i = 0; i < vnodes_; ++i) {
        ring_.erase(hash64(node_id + "#" + std::to_string(i)));
    }
}

std::vector<std::string> ConsistentHashRing::preference_list(const std::string& key, size_t n) const {
    std::vector<std::string> out;
    if (ring_.empty()) return out;
    const size_t want = std::min(n, nodes_.size());

    auto take = [&out, want](const std::string& node) {
        if (std::find(out.begin(), out.end(), node) == out.end()) out.push_back(node);
        return out.size() == want;
    };

    const uint64_t h = hash64(key);
    for (auto it = ring_.lower_bound(h); it != ring_.end(); ++it) {
        if (take(it->second)) return out;
    }
    for (auto it = ring_.begin(); it != ring_.end(); ++it) {
        if (take(it->second)) return out;
    }
    return out;
}

std::string ConsistentHashRing::owner(const std::string& key) const {
    auto pref = preference_list(key, 1);
    return pref.empty() ? std::string() : pref.front();
}

std::map<std::string, int> ConsistentHashRing::token_counts() const {
    std::map<std::string, int> counts;
    for (const auto& entry : ring_) counts[entry.second]++;
    return counts;
}

}  // namespace dkv
