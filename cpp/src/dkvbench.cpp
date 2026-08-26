// Load generator. One client per thread, prints a line a second so you can kill a node
// mid-run and watch what happens to throughput.
//
//   dkvbench --peers n1=127.0.0.1:7101,... --threads 8 --duration 10 --read-pct 50
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "dkv/client.hpp"

namespace {

using Clock = std::chrono::steady_clock;

struct Options {
    std::string peers = "n1=127.0.0.1:7101,n2=127.0.0.1:7102,n3=127.0.0.1:7103";
    int threads = 8;
    int duration_s = 10;
    int64_t ops = 0;          // 0 means run for the duration instead
    int read_pct = 50;
    int keyspace = 10000;
    int value_size = 64;
    size_t rf = 3;
    int timeout_ms = 2000;
    dkv::Consistency cl = dkv::Consistency::Quorum;
};

struct ThreadStats {
    std::vector<double> latencies_ms;
    int64_t reads = 0;
    int64_t writes = 0;
    int64_t errors = 0;
    std::string last_error;
};

double percentile(std::vector<double>& sorted, double p) {
    if (sorted.empty()) return 0.0;
    size_t idx = static_cast<size_t>(p / 100.0 * (sorted.size() - 1));
    return sorted[idx];
}

}  // namespace

int main(int argc, char** argv) {
    Options opt;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--peers" && i + 1 < argc)          opt.peers = argv[++i];
        else if (a == "--threads" && i + 1 < argc)   opt.threads = std::stoi(argv[++i]);
        else if (a == "--duration" && i + 1 < argc)  opt.duration_s = std::stoi(argv[++i]);
        else if (a == "--ops" && i + 1 < argc)       opt.ops = std::stoll(argv[++i]);
        else if (a == "--read-pct" && i + 1 < argc)  opt.read_pct = std::stoi(argv[++i]);
        else if (a == "--keys" && i + 1 < argc)      opt.keyspace = std::stoi(argv[++i]);
        else if (a == "--value-size" && i + 1 < argc) opt.value_size = std::stoi(argv[++i]);
        else if (a == "--rf" && i + 1 < argc)        opt.rf = static_cast<size_t>(std::stoul(argv[++i]));
        else if (a == "--timeout" && i + 1 < argc)   opt.timeout_ms = std::stoi(argv[++i]);
        else if (a == "--cl" && i + 1 < argc)        opt.cl = dkv::parse_consistency(argv[++i]);
        else {
            std::cout << "usage: dkvbench [--peers id=host:port,...] [--threads N] [--duration S]\n"
                         "                [--ops N] [--read-pct 0..100] [--keys N] [--value-size B]\n"
                         "                [--cl one|quorum|all] [--rf N] [--timeout MS]\n";
            return a == "--help" ? 0 : 2;
        }
    }

    auto endpoints = dkv::Client::parse_peers(opt.peers);
    if (endpoints.empty()) {
        std::cerr << "error: no valid peers in '" << opt.peers << "'\n";
        return 2;
    }

    const std::string payload(static_cast<size_t>(opt.value_size), 'x');
    std::vector<ThreadStats> stats(static_cast<size_t>(opt.threads));
    std::atomic<int64_t> completed{0};
    std::atomic<int64_t> errors{0};
    std::atomic<bool> stop{false};

    std::cout << "dkvbench: " << opt.threads << " threads, cl=" << dkv::to_string(opt.cl)
              << ", read-pct=" << opt.read_pct << ", keyspace=" << opt.keyspace;
    if (opt.ops > 0) std::cout << ", ops=" << opt.ops << "\n";
    else             std::cout << ", duration=" << opt.duration_s << "s\n";
    std::cout << "time  ops/s   errors/s  cumulative\n";

    const auto start = Clock::now();
    const auto deadline = start + std::chrono::seconds(opt.duration_s);
    const int64_t per_thread_ops = opt.ops > 0 ? opt.ops / opt.threads : 0;

    std::vector<std::thread> workers;
    workers.reserve(static_cast<size_t>(opt.threads));
    for (int t = 0; t < opt.threads; ++t) {
        workers.emplace_back([&, t] {
            dkv::Client client(endpoints, opt.rf, opt.timeout_ms);
            std::mt19937 rng(static_cast<uint32_t>(1234 + t));
            std::uniform_int_distribution<int> key_dist(0, opt.keyspace - 1);
            std::uniform_int_distribution<int> op_dist(0, 99);
            ThreadStats& s = stats[static_cast<size_t>(t)];
            s.latencies_ms.reserve(4096);

            int64_t done = 0;
            while (!stop.load(std::memory_order_relaxed)) {
                if (per_thread_ops > 0 && done >= per_thread_ops) break;
                if (per_thread_ops == 0 && Clock::now() >= deadline) break;

                const std::string key = "bench:" + std::to_string(key_dist(rng));
                const bool is_read = op_dist(rng) < opt.read_pct;
                const auto t0 = Clock::now();
                dkv::Reply r = is_read ? client.get(key, opt.cl) : client.put(key, payload, opt.cl);
                const double ms = std::chrono::duration<double, std::milli>(Clock::now() - t0).count();

                s.latencies_ms.push_back(ms);
                if (is_read) ++s.reads; else ++s.writes;
                if (!r.ok) {
                    ++s.errors;
                    s.last_error = r.error;
                    errors.fetch_add(1, std::memory_order_relaxed);
                }
                completed.fetch_add(1, std::memory_order_relaxed);
                ++done;
            }
        });
    }

    // one line a second
    int64_t last_ops = 0, last_errors = 0;
    for (int sec = 1;; ++sec) {
        std::this_thread::sleep_for(std::chrono::seconds(1));
        const int64_t now_ops = completed.load();
        const int64_t now_errors = errors.load();
        std::cout << std::setw(4) << sec << "s "
                  << std::setw(7) << (now_ops - last_ops) << " "
                  << std::setw(9) << (now_errors - last_errors) << "  "
                  << now_ops << " ops, " << now_errors << " errors" << std::endl;
        last_ops = now_ops;
        last_errors = now_errors;

        bool finished = true;
        if (opt.ops > 0) finished = now_ops >= opt.ops;
        else             finished = Clock::now() >= deadline;
        if (finished) break;
    }
    stop.store(true);
    for (auto& w : workers) w.join();

    const double elapsed_s = std::chrono::duration<double>(Clock::now() - start).count();
    std::vector<double> all;
    int64_t reads = 0, writes = 0, errs = 0;
    std::string sample_error;
    for (const auto& s : stats) {
        all.insert(all.end(), s.latencies_ms.begin(), s.latencies_ms.end());
        reads += s.reads;
        writes += s.writes;
        errs += s.errors;
        if (sample_error.empty() && !s.last_error.empty()) sample_error = s.last_error;
    }
    std::sort(all.begin(), all.end());

    std::cout << "\nresults\n"
              << "  ops           " << all.size() << " (" << reads << " reads, " << writes << " writes)\n"
              << "  errors        " << errs
              << (errs > 0 ? "  e.g. \"" + sample_error + "\"" : "") << "\n"
              << std::fixed << std::setprecision(1)
              << "  elapsed       " << elapsed_s << " s\n"
              << "  throughput    " << (all.size() / elapsed_s) << " ops/s\n"
              << std::setprecision(3)
              << "  latency p50   " << percentile(all, 50) << " ms\n"
              << "  latency p95   " << percentile(all, 95) << " ms\n"
              << "  latency p99   " << percentile(all, 99) << " ms\n"
              << "  latency max   " << (all.empty() ? 0.0 : all.back()) << " ms\n";
    return errs == 0 ? 0 : 1;
}
