// Client tests against a mock node in-process, so this suite doesn't need a JVM. The request
// strings asserted here are what Protocol.java documents; demo.sh runs the same client against
// the real thing.
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "dkv/client.hpp"
#include "tests.hpp"
#include "tinytest.hpp"

using namespace tinytest;

namespace {

// line protocol server that answers with whatever the handler returns
class MockNode {
public:
    using Handler = std::function<std::string(const std::string&)>;

    explicit MockNode(Handler handler) : handler_(std::move(handler)) {
        listen_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
        int one = 1;
        ::setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        addr.sin_port = 0;                      // ephemeral
        ::bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
        ::listen(listen_fd_, 16);
        socklen_t len = sizeof(addr);
        ::getsockname(listen_fd_, reinterpret_cast<sockaddr*>(&addr), &len);
        port_ = ntohs(addr.sin_port);
        running_ = true;
        accept_thread_ = std::thread([this] { accept_loop(); });
    }

    ~MockNode() { stop(); }

    int port() const { return port_; }

    std::vector<std::string> requests() {
        std::lock_guard<std::mutex> lock(mutex_);
        return requests_;
    }

    void stop() {
        if (!running_.exchange(false)) return;
        ::shutdown(listen_fd_, SHUT_RDWR);
        ::close(listen_fd_);
        if (accept_thread_.joinable()) accept_thread_.join();
        for (auto& t : conn_threads_) {
            if (t.joinable()) t.join();
        }
        conn_threads_.clear();
    }

private:
    void accept_loop() {
        while (running_) {
            int fd = ::accept(listen_fd_, nullptr, nullptr);
            if (fd < 0) return;
            conn_threads_.emplace_back([this, fd] { serve(fd); });
        }
    }

    void serve(int fd) {
        timeval tv{0, 200000};
        ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        std::string buffer;
        while (running_) {
            char tmp[1024];
            ssize_t n = ::recv(fd, tmp, sizeof(tmp), 0);
            if (n == 0) break;
            if (n < 0) continue;               // recv timeout, check running_ again
            buffer.append(tmp, static_cast<size_t>(n));
            size_t nl;
            while ((nl = buffer.find('\n')) != std::string::npos) {
                std::string line = buffer.substr(0, nl);
                buffer.erase(0, nl + 1);
                {
                    std::lock_guard<std::mutex> lock(mutex_);
                    requests_.push_back(line);
                }
                std::string response = handler_(line) + "\n";
                ::send(fd, response.data(), response.size(), MSG_NOSIGNAL);
            }
        }
        ::close(fd);
    }

    Handler handler_;
    int listen_fd_ = -1;
    int port_ = 0;
    std::atomic<bool> running_{false};
    std::thread accept_thread_;
    std::vector<std::thread> conn_threads_;
    std::mutex mutex_;
    std::vector<std::string> requests_;
};

std::string canned(const std::string& request) {
    if (request.rfind("PUT", 0) == 0)    return "OK n1:1";
    if (request.rfind("DEL", 0) == 0)    return "OK n1:2";
    if (request.rfind("GET missing", 0) == 0) return "NOTFOUND";
    if (request.rfind("GET bad", 0) == 0)     return "ERR consistency QUORUM not met: 1/2 replicas responded";
    if (request.rfind("GET", 0) == 0)    return "VALUE n1:1 1700000000000 hello\\nworld";
    if (request.rfind("STATUS", 0) == 0) return "STATUS id=n1 keys=3 rf=3 peers=n1:SELF,n2:UP hints=0";
    return "ERR unknown command";
}

}  // namespace

void run_client_tests() {
    section("client (request encoding, response parsing, failover)");

    test("put sends the documented request line", [] {
        MockNode node(canned);
        dkv::Client client({{"n1", "127.0.0.1", node.port()}}, 1, 1000);
        auto r = client.put("user:1", "alice", dkv::Consistency::Quorum);
        check(r.ok, "server acked the write");
        auto reqs = node.requests();
        check_eq(size_t(1), reqs.size(), "exactly one request");
        check_eq(std::string("PUT user:1 QUORUM alice"), reqs[0], "wire format");
    });

    test("consistency level travels with the request", [] {
        MockNode node(canned);
        dkv::Client client({{"n1", "127.0.0.1", node.port()}}, 1, 1000);
        client.put("k", "v", dkv::Consistency::All);
        client.get("k", dkv::Consistency::One);
        auto reqs = node.requests();
        check_eq(std::string("PUT k ALL v"), reqs[0], "write CL");
        check_eq(std::string("GET k ONE"), reqs[1], "read CL");
    });

    test("values with newlines survive the round trip", [] {
        MockNode node(canned);
        dkv::Client client({{"n1", "127.0.0.1", node.port()}}, 1, 1000);
        auto r = client.get("k", dkv::Consistency::Quorum);
        check(r.ok && r.found, "value found");
        check_eq(std::string("hello\nworld"), r.value, "escaped newline is decoded");
    });

    test("a missing key is not an error", [] {
        MockNode node(canned);
        dkv::Client client({{"n1", "127.0.0.1", node.port()}}, 1, 1000);
        auto r = client.get("missing", dkv::Consistency::Quorum);
        check(r.ok, "the request itself succeeded");
        check(!r.found, "but the key does not exist");
    });

    test("a server-side ERR is surfaced, not swallowed", [] {
        MockNode node(canned);
        dkv::Client client({{"n1", "127.0.0.1", node.port()}}, 1, 1000);
        auto r = client.get("bad", dkv::Consistency::Quorum);
        check(!r.ok, "must not report success");
        check(r.error.find("QUORUM") != std::string::npos, "error text is preserved: " + r.error);
    });

    test("values with spaces are preserved", [] {
        MockNode node([](const std::string& req) {
            return req.rfind("PUT", 0) == 0 ? "OK n1:1" : "ERR";
        });
        dkv::Client client({{"n1", "127.0.0.1", node.port()}}, 1, 1000);
        client.put("k", "a value with spaces", dkv::Consistency::Quorum);
        check_eq(std::string("PUT k QUORUM a value with spaces"), node.requests()[0],
                 "the value is the rest of the line");
    });

    test("requests prefer a node that owns the key", [] {
        MockNode a(canned), b(canned);
        std::vector<dkv::Endpoint> endpoints = {{"n1", "127.0.0.1", a.port()},
                                                {"n2", "127.0.0.1", b.port()}};
        dkv::Client client(endpoints, 1, 1000);          // rf=1: one owner per key
        const std::string key = "user:1";
        const std::string owner = client.route(key).front();
        client.get(key, dkv::Consistency::Quorum);
        const size_t on_a = a.requests().size();
        const size_t on_b = b.requests().size();
        if (owner == "n1") check(on_a == 1 && on_b == 0, "request went to the owner n1");
        else               check(on_b == 1 && on_a == 0, "request went to the owner n2");
    });

    test("client fails over when the owner is unreachable", [] {
        MockNode a(canned), b(canned);
        std::vector<dkv::Endpoint> endpoints = {{"n1", "127.0.0.1", a.port()},
                                                {"n2", "127.0.0.1", b.port()}};
        dkv::Client client(endpoints, 1, 500);
        const std::string key = "user:1";
        const std::string owner = client.route(key).front();
        if (owner == "n1") a.stop(); else b.stop();

        auto r = client.get(key, dkv::Consistency::Quorum);
        check(r.ok, "the surviving node served the request: " + r.error);
        check(r.node != owner, "and it was not the node we killed");
    });

    test("every node being down is reported as an error, not a hang", [] {
        MockNode node(canned);
        int port = node.port();
        node.stop();
        dkv::Client client({{"n1", "127.0.0.1", port}}, 1, 300);
        auto start = std::chrono::steady_clock::now();
        auto r = client.get("k", dkv::Consistency::Quorum);
        auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                      std::chrono::steady_clock::now() - start).count();
        check(!r.ok, "must fail");
        check_eq(std::string("no node reachable"), r.error, "with a clear message");
        check(ms < 2000, "and it must fail fast, not hang");
    });

    test("peer specs parse the way the nodes are configured", [] {
        auto eps = dkv::Client::parse_peers("n1=127.0.0.1:7101,n2=10.0.0.5:7102");
        check_eq(size_t(2), eps.size(), "two endpoints");
        check_eq(std::string("n1"), eps[0].id, "id");
        check_eq(std::string("10.0.0.5"), eps[1].host, "host");
        check_eq(7102, eps[1].port, "port");
    });
}
