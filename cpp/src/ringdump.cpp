// Same output as java/src/dkv/RingDump.java. scripts/cross_check.sh diffs them.
//
//   dkv_ringdump [nodes csv] [rf] [numKeys]
#include <iostream>
#include <string>

#include "dkv/codec.hpp"
#include "dkv/ring.hpp"

int main(int argc, char** argv) {
    std::string nodes = argc > 1 ? argv[1] : "n1,n2,n3";
    size_t rf = argc > 2 ? static_cast<size_t>(std::stoul(argv[2])) : 3;
    int keys = argc > 3 ? std::stoi(argv[3]) : 32;

    dkv::ConsistentHashRing ring;
    size_t start = 0;
    while (start <= nodes.size()) {
        size_t comma = nodes.find(',', start);
        std::string node = nodes.substr(start, comma == std::string::npos ? std::string::npos : comma - start);
        if (!node.empty()) ring.add(node);
        if (comma == std::string::npos) break;
        start = comma + 1;
    }

    for (int i = 0; i < keys; ++i) {
        std::string key = "key" + std::to_string(i);
        std::cout << key << " " << dkv::hash64(key) << " ";
        auto pref = ring.preference_list(key, rf);
        for (size_t j = 0; j < pref.size(); ++j) {
            if (j) std::cout << ",";
            std::cout << pref[j];
        }
        std::cout << "\n";
    }
    for (const auto& entry : ring.token_counts()) {
        std::cout << "# tokens " << entry.first << " " << entry.second << "\n";
    }
    return 0;
}
