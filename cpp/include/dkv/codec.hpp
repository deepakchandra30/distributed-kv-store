// Same escaping and hashing as java/src/dkv/Codec.java. scripts/cross_check.sh diffs the two.
#pragma once

#include <cstdint>
#include <string>
#include <vector>

namespace dkv {

inline std::string escape(const std::string& s) {
    std::string out;
    out.reserve(s.size() + 8);
    for (char c : s) {
        switch (c) {
            case '\\': out += "\\\\"; break;
            case '\n': out += "\\n";  break;
            case '\r': out += "\\r";  break;
            case '\t': out += "\\t";  break;
            default:   out += c;
        }
    }
    return out;
}

inline std::string unescape(const std::string& s) {
    std::string out;
    out.reserve(s.size());
    for (size_t i = 0; i < s.size(); ++i) {
        if (s[i] != '\\' || i + 1 >= s.size()) {
            out += s[i];
            continue;
        }
        switch (s[++i]) {
            case 'n':  out += '\n'; break;
            case 'r':  out += '\r'; break;
            case 't':  out += '\t'; break;
            case '\\': out += '\\'; break;
            default:   out += s[i];
        }
    }
    return out;
}

// FNV-1a plus the murmur3 finalizer, masked to 63 bits.
// The finalizer is not optional - without it "n1#0", "n1#1", ... hash to adjacent values and
// the ring goes lopsided. The mask keeps Java's signed ordering and ours identical.
inline uint64_t hash64(const std::string& s) {
    uint64_t h = 0xcbf29ce484222325ULL;
    for (unsigned char c : s) {
        h ^= static_cast<uint64_t>(c);
        h *= 0x100000001b3ULL;
    }
    h ^= (h >> 33);
    h *= 0xff51afd7ed558ccdULL;
    h ^= (h >> 33);
    h *= 0xc4ceb9fe1a85ec53ULL;
    h ^= (h >> 33);
    return h & 0x7fffffffffffffffULL;
}

// Split on ' ' into at most limit fields, last one keeps the rest. Same as Java's split(s, n).
inline std::vector<std::string> split(const std::string& s, size_t limit) {
    std::vector<std::string> out;
    size_t start = 0;
    while (out.size() + 1 < limit) {
        size_t sp = s.find(' ', start);
        if (sp == std::string::npos) break;
        out.push_back(s.substr(start, sp - start));
        start = sp + 1;
    }
    out.push_back(s.substr(start));
    return out;
}

}  // namespace dkv
