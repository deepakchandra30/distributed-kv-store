#include "dkv/client.hpp"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cctype>
#include <cerrno>
#include <cstring>

#include "dkv/codec.hpp"

namespace dkv {
namespace {

int connect_with_timeout(const std::string& host, int port, int timeout_ms) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(port));
    if (::inet_pton(AF_INET, host.c_str(), &addr.sin_addr) != 1) {
        // not a literal ip, try a name lookup
        addrinfo hints{};
        hints.ai_family = AF_INET;
        hints.ai_socktype = SOCK_STREAM;
        addrinfo* res = nullptr;
        if (::getaddrinfo(host.c_str(), nullptr, &hints, &res) != 0 || res == nullptr) {
            ::close(fd);
            return -1;
        }
        addr.sin_addr = reinterpret_cast<sockaddr_in*>(res->ai_addr)->sin_addr;
        ::freeaddrinfo(res);
    }

    const int flags = ::fcntl(fd, F_GETFL, 0);
    ::fcntl(fd, F_SETFL, flags | O_NONBLOCK);

    int rc = ::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
    if (rc != 0) {
        if (errno != EINPROGRESS) {
            ::close(fd);
            return -1;
        }
        fd_set wset;
        FD_ZERO(&wset);
        FD_SET(fd, &wset);
        timeval tv{timeout_ms / 1000, (timeout_ms % 1000) * 1000};
        if (::select(fd + 1, nullptr, &wset, nullptr, &tv) <= 0) {
            ::close(fd);
            return -1;
        }
        int err = 0;
        socklen_t len = sizeof(err);
        if (::getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &len) != 0 || err != 0) {
            ::close(fd);
            return -1;
        }
    }

    ::fcntl(fd, F_SETFL, flags);
    timeval tv{timeout_ms / 1000, (timeout_ms % 1000) * 1000};
    ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    ::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
    int one = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    return fd;
}

}  // namespace

std::string to_string(Consistency cl) {
    switch (cl) {
        case Consistency::One: return "ONE";
        case Consistency::All: return "ALL";
        default: return "QUORUM";
    }
}

Consistency parse_consistency(const std::string& s) {
    std::string up;
    for (char c : s) up += static_cast<char>(::toupper(c));
    if (up == "ONE") return Consistency::One;
    if (up == "ALL") return Consistency::All;
    return Consistency::Quorum;
}

std::vector<Endpoint> Client::parse_peers(const std::string& spec) {
    std::vector<Endpoint> out;
    size_t start = 0;
    while (start <= spec.size()) {
        size_t comma = spec.find(',', start);
        std::string item = spec.substr(start, comma == std::string::npos ? std::string::npos : comma - start);
        if (!item.empty()) {
            size_t eq = item.find('=');
            size_t colon = item.rfind(':');
            if (eq != std::string::npos && colon != std::string::npos && colon > eq) {
                Endpoint e;
                e.id = item.substr(0, eq);
                e.host = item.substr(eq + 1, colon - eq - 1);
                e.port = std::stoi(item.substr(colon + 1));
                out.push_back(e);
            }
        }
        if (comma == std::string::npos) break;
        start = comma + 1;
    }
    return out;
}

Client::Client(std::vector<Endpoint> endpoints, size_t replication_factor, int timeout_ms)
    : endpoints_(std::move(endpoints)),
      replication_factor_(replication_factor),
      timeout_ms_(timeout_ms) {
    for (const auto& e : endpoints_) ring_.add(e.id);
}

Client::~Client() {
    for (auto& entry : conns_) {
        if (entry.second.fd >= 0) ::close(entry.second.fd);
    }
}

const Endpoint* Client::endpoint(const std::string& node_id) const {
    for (const auto& e : endpoints_) {
        if (e.id == node_id) return &e;
    }
    return nullptr;
}

std::vector<std::string> Client::route(const std::string& key) const {
    return ring_.preference_list(key, replication_factor_);
}

Client::Conn* Client::connection(const std::string& node_id) {
    auto it = conns_.find(node_id);
    if (it != conns_.end() && it->second.fd >= 0) return &it->second;

    const Endpoint* e = endpoint(node_id);
    if (e == nullptr) return nullptr;
    int fd = connect_with_timeout(e->host, e->port, timeout_ms_);
    if (fd < 0) return nullptr;

    Conn& c = conns_[node_id];
    c.fd = fd;
    c.buffer.clear();
    return &c;
}

void Client::drop(const std::string& node_id) {
    auto it = conns_.find(node_id);
    if (it == conns_.end()) return;
    if (it->second.fd >= 0) ::close(it->second.fd);
    conns_.erase(it);
}

bool Client::send_line(Conn& c, const std::string& line) {
    std::string payload = line + "\n";
    size_t sent = 0;
    while (sent < payload.size()) {
        ssize_t n = ::send(c.fd, payload.data() + sent, payload.size() - sent, MSG_NOSIGNAL);
        if (n <= 0) return false;
        sent += static_cast<size_t>(n);
    }
    return true;
}

bool Client::read_line(Conn& c, std::string* out) {
    for (;;) {
        size_t nl = c.buffer.find('\n');
        if (nl != std::string::npos) {
            *out = c.buffer.substr(0, nl);
            c.buffer.erase(0, nl + 1);
            return true;
        }
        char tmp[4096];
        ssize_t n = ::recv(c.fd, tmp, sizeof(tmp), 0);
        if (n <= 0) return false;
        c.buffer.append(tmp, static_cast<size_t>(n));
    }
}

Reply Client::command(const std::string& line, const std::string& key) {
    // replicas first, then everyone else - any node can coordinate any key
    std::vector<std::string> order = key.empty() ? std::vector<std::string>() : route(key);
    for (const auto& e : endpoints_) {
        if (std::find(order.begin(), order.end(), e.id) == order.end()) order.push_back(e.id);
    }

    Reply reply;
    for (const std::string& node : order) {
        Conn* c = connection(node);
        if (c == nullptr) continue;
        if (!send_line(*c, line) || !read_line(*c, &reply.raw)) {
            drop(node);
            // retry once on a new socket, the cached one may be from before a restart
            c = connection(node);
            if (c == nullptr) continue;
            if (!send_line(*c, line) || !read_line(*c, &reply.raw)) {
                drop(node);
                continue;
            }
        }
        reply.node = node;
        if (reply.raw.rfind("ERR", 0) == 0) {
            reply.ok = false;
            reply.error = reply.raw.size() > 4 ? reply.raw.substr(4) : reply.raw;
        } else {
            reply.ok = true;
        }
        return reply;
    }
    reply.ok = false;
    reply.error = "no node reachable";
    return reply;
}

Reply Client::put(const std::string& key, const std::string& value, Consistency cl) {
    return command("PUT " + escape(key) + " " + to_string(cl) + " " + escape(value), key);
}

Reply Client::del(const std::string& key, Consistency cl) {
    return command("DEL " + escape(key) + " " + to_string(cl), key);
}

Reply Client::get(const std::string& key, Consistency cl) {
    Reply r = command("GET " + escape(key) + " " + to_string(cl), key);
    if (!r.ok) return r;
    if (r.raw.rfind("NOTFOUND", 0) == 0) {
        r.found = false;
        return r;
    }
    // VALUE <clock> <ts> <value>
    auto parts = split(r.raw, 4);
    if (parts.size() < 4) {
        r.ok = false;
        r.error = "malformed response: " + r.raw;
        return r;
    }
    r.found = true;
    r.value = unescape(parts[3]);
    return r;
}

Reply Client::owners(const std::string& key) {
    return command("OWNERS " + escape(key), key);
}

Reply Client::status(const std::string& node_id) {
    if (node_id.empty()) return command("STATUS", "");
    Conn* c = connection(node_id);
    Reply reply;
    if (c == nullptr) {
        reply.error = "cannot reach " + node_id;
        return reply;
    }
    if (!send_line(*c, "STATUS") || !read_line(*c, &reply.raw)) {
        drop(node_id);
        reply.error = "cannot reach " + node_id;
        return reply;
    }
    reply.node = node_id;
    reply.ok = reply.raw.rfind("ERR", 0) != 0;
    return reply;
}

}  // namespace dkv
