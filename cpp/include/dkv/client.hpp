// Cluster client.
//
// Knows the ring, so requests go to a node that owns the key, and fall back to the next replica
// (then to any other node) when one is unreachable.
//
// Owns its sockets and is not thread safe - one Client per thread, see src/dkvbench.cpp.
#pragma once

#include <map>
#include <string>
#include <vector>

#include "dkv/ring.hpp"

namespace dkv {

enum class Consistency { One, Quorum, All };

std::string to_string(Consistency cl);
Consistency parse_consistency(const std::string& s);

struct Endpoint {
    std::string id;
    std::string host;
    int port = 0;
};

struct Reply {
    bool ok = false;         // the server answered and did not return ERR
    bool found = false;      // GET only: the key exists
    std::string value;       // GET only
    std::string error;       // set when ok == false
    std::string raw;         // the response line as received
    std::string node;        // which node served the request
};

class Client {
public:
    // spec is "n1=host:port,n2=host:port,...", same string the nodes get
    static std::vector<Endpoint> parse_peers(const std::string& spec);

    explicit Client(std::vector<Endpoint> endpoints,
                    size_t replication_factor = 3,
                    int timeout_ms = 2000);
    ~Client();

    Client(const Client&) = delete;
    Client& operator=(const Client&) = delete;

    Reply put(const std::string& key, const std::string& value, Consistency cl = Consistency::Quorum);
    Reply get(const std::string& key, Consistency cl = Consistency::Quorum);
    Reply del(const std::string& key, Consistency cl = Consistency::Quorum);
    Reply owners(const std::string& key);
    Reply status(const std::string& node_id = "");

    // raw protocol line. key is only used for routing and can be empty
    Reply command(const std::string& line, const std::string& key);

    // who we think owns this key
    std::vector<std::string> route(const std::string& key) const;

    const std::vector<Endpoint>& endpoints() const { return endpoints_; }

private:
    struct Conn {
        int fd = -1;
        std::string buffer;
    };

    Conn* connection(const std::string& node_id);
    void drop(const std::string& node_id);
    bool send_line(Conn& c, const std::string& line);
    bool read_line(Conn& c, std::string* out);
    const Endpoint* endpoint(const std::string& node_id) const;

    std::vector<Endpoint> endpoints_;
    size_t replication_factor_;
    int timeout_ms_;
    ConsistentHashRing ring_;
    std::map<std::string, Conn> conns_;
};

}  // namespace dkv
