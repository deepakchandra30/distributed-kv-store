// Command line client.
//
//   dkvctl --peers n1=127.0.0.1:7101,n2=127.0.0.1:7102,n3=127.0.0.1:7103 put user:1 alice
//   dkvctl --peers ... get user:1 --cl one
//   dkvctl --peers ... owners user:1
//   dkvctl --peers ... status
#include <cstdlib>
#include <iostream>
#include <string>
#include <vector>

#include "dkv/client.hpp"

namespace {

void usage() {
    std::cout <<
        "usage: dkvctl --peers id=host:port,... [--cl one|quorum|all] [--rf N] [--timeout MS] <command>\n"
        "commands:\n"
        "  put <key> <value>   write a key\n"
        "  get <key>           read a key\n"
        "  del <key>           delete a key\n"
        "  owners <key>        show which nodes replicate the key\n"
        "  status              show cluster state as each node sees it\n"
        "  raw <line...>       send a raw protocol line (e.g. raw RGET user:1)\n"
        "\n"
        "\n"
        "  --node <id>  talk to this node only, no failover. with 'raw RGET <key>' that reads\n"
        "               one node's local copy, which is how demo.sh shows a node catching up\n";
}

}  // namespace

int main(int argc, char** argv) {
    std::string peers = "n1=127.0.0.1:7101,n2=127.0.0.1:7102,n3=127.0.0.1:7103";
    dkv::Consistency cl = dkv::Consistency::Quorum;
    size_t rf = 3;
    int timeout_ms = 3000;
    std::string only_node;
    std::vector<std::string> pos;

    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--node" && i + 1 < argc)         only_node = argv[++i];
        else if (a == "--peers" && i + 1 < argc)   peers = argv[++i];
        else if (a == "--cl" && i + 1 < argc)      cl = dkv::parse_consistency(argv[++i]);
        else if (a == "--rf" && i + 1 < argc)      rf = static_cast<size_t>(std::stoul(argv[++i]));
        else if (a == "--timeout" && i + 1 < argc) timeout_ms = std::stoi(argv[++i]);
        else if (a == "--help")                    { usage(); return 0; }
        else                                       pos.push_back(a);
    }
    if (pos.empty()) {
        usage();
        return 2;
    }

    auto endpoints = dkv::Client::parse_peers(peers);
    if (!only_node.empty()) {
        std::vector<dkv::Endpoint> filtered;
        for (const auto& e : endpoints) {
            if (e.id == only_node) filtered.push_back(e);
        }
        if (filtered.empty()) {
            std::cerr << "error: node '" << only_node << "' is not in --peers\n";
            return 2;
        }
        endpoints = filtered;   // pinning to one node disables failover on purpose
    }
    if (endpoints.empty()) {
        std::cerr << "error: no valid peers in '" << peers << "'\n";
        return 2;
    }
    dkv::Client client(endpoints, rf, timeout_ms);

    const std::string& cmd = pos[0];
    if (cmd == "put" && pos.size() >= 3) {
        auto r = client.put(pos[1], pos[2], cl);
        std::cout << (r.ok ? r.raw : "error: " + r.error) << "\n";
        return r.ok ? 0 : 1;
    }
    if (cmd == "get" && pos.size() >= 2) {
        auto r = client.get(pos[1], cl);
        if (!r.ok) {
            std::cerr << "error: " << r.error << "\n";
            return 1;
        }
        std::cout << (r.found ? r.value : "(nil)") << "\n";
        return r.found ? 0 : 1;
    }
    if (cmd == "del" && pos.size() >= 2) {
        auto r = client.del(pos[1], cl);
        std::cout << (r.ok ? r.raw : "error: " + r.error) << "\n";
        return r.ok ? 0 : 1;
    }
    if (cmd == "owners" && pos.size() >= 2) {
        // both sides on purpose: what we worked out locally and what the cluster says
        std::cout << "local :";
        for (const auto& n : client.route(pos[1])) std::cout << " " << n;
        std::cout << "\n";
        auto r = client.owners(pos[1]);
        std::cout << "server: " << (r.ok ? r.raw : "error: " + r.error) << "\n";
        return r.ok ? 0 : 1;
    }
    if (cmd == "raw" && pos.size() >= 2) {
        std::string line = pos[1];
        for (size_t i = 2; i < pos.size(); ++i) line += " " + pos[i];
        auto r = client.command(line, pos.size() > 2 ? pos[2] : std::string());
        std::cout << (r.raw.empty() ? "error: " + r.error : r.raw) << "\n";
        return r.ok ? 0 : 1;
    }
    if (cmd == "status") {
        int failures = 0;
        for (const auto& e : client.endpoints()) {
            auto r = client.status(e.id);
            std::cout << e.id << " (" << e.host << ":" << e.port << ") "
                      << (r.ok ? r.raw : "UNREACHABLE") << "\n";
            if (!r.ok) ++failures;
        }
        return failures == 0 ? 0 : 1;
    }

    usage();
    return 2;
}
