package dkv;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

// Client side of a request: look up the replicas, fan out, return once the consistency
// level is met. Missed replicas get a hint, stale ones get repaired on the read path.
public final class Coordinator {

    private static final class Resp {
        final String node;
        final String line;
        Resp(String node, String line) { this.node = node; this.line = line; }
    }

    private final NodeConfig cfg;
    private final ClusterMap cluster;
    private final ReplicaTransport transport;
    private final HintedHandoff hints;
    private final StorageEngine engine;
    private final ExecutorService io;

    public Coordinator(NodeConfig cfg, ClusterMap cluster, ReplicaTransport transport,
                       HintedHandoff hints, StorageEngine engine, ExecutorService io) {
        this.cfg = cfg;
        this.cluster = cluster;
        this.transport = transport;
        this.hints = hints;
        this.engine = engine;
        this.io = io;
    }

    public String put(String key, String value, ConsistencyLevel cl, boolean deleted) {
        Protocol.validateKey(key);
        List<String> replicas = cluster.replicasFor(key, cfg.replicationFactor);
        if (replicas.isEmpty()) return Protocol.err("no replicas for key");

        // read the current clock first so this version descends from what is already there
        VectorClock base = currentClock(key, replicas);
        VersionedValue write = new VersionedValue(value, base.increment(cfg.nodeId),
                System.currentTimeMillis(), deleted);

        int required = cl.required(replicas.size());
        String request = InternalOps.rputRequest(key, write);

        List<Callable<Resp>> calls = new ArrayList<>(replicas.size());
        for (String node : replicas) {
            calls.add(() -> {
                if (!cluster.isAlive(node)) {          // known down: hint immediately
                    hints.store(node, key, write);
                    return null;
                }
                String response = transport.rpcQuiet(node, request);
                if (!Protocol.isOk(response)) {        // unreachable or rejected: hint
                    hints.store(node, key, write);
                    return null;
                }
                return new Resp(node, response);
            });
        }

        List<Resp> acks = fanout(calls, required, cfg.rpcTimeoutMs);
        if (acks.size() < required) {
            return Protocol.err("consistency " + cl + " not met: " + acks.size() + "/" + required
                    + " replicas acked (hints stored for the rest)");
        }
        return Protocol.OK + " " + write.clock.encode();
    }

    // best effort - whatever answers in time
    private VectorClock currentClock(String key, List<String> replicas) {
        String request = InternalOps.rgetRequest(key);
        List<Callable<Resp>> calls = new ArrayList<>(replicas.size());
        for (String node : replicas) {
            calls.add(() -> {
                if (!cluster.isAlive(node)) return null;
                String r = transport.rpcQuiet(node, request);
                return r == null ? null : new Resp(node, r);
            });
        }
        VectorClock clock = new VectorClock();
        for (Resp r : fanout(calls, 1, cfg.rpcTimeoutMs)) {
            VersionedValue v = parseValue(r.line);
            if (v != null) clock = clock.merge(v.clock);
        }
        return clock;
    }

    public String get(String key, ConsistencyLevel cl) {
        Protocol.validateKey(key);
        List<String> replicas = cluster.replicasFor(key, cfg.replicationFactor);
        if (replicas.isEmpty()) return Protocol.err("no replicas for key");
        int required = cl.required(replicas.size());
        String request = InternalOps.rgetRequest(key);

        List<Callable<Resp>> calls = new ArrayList<>(replicas.size());
        for (String node : replicas) {
            calls.add(() -> {
                if (!cluster.isAlive(node)) return null;
                String r = transport.rpcQuiet(node, request);
                return r == null ? null : new Resp(node, r);
            });
        }

        List<Resp> responses = fanout(calls, required, cfg.rpcTimeoutMs);
        if (responses.size() < required) {
            return Protocol.err("consistency " + cl + " not met: " + responses.size() + "/" + required
                    + " replicas responded");
        }

        VersionedValue winner = null;
        for (Resp r : responses) winner = VersionedValue.reconcile(winner, parseValue(r.line));
        readRepair(key, responses, winner);

        if (winner == null || winner.deleted) return Protocol.NOTFOUND;
        return Protocol.VALUE + " " + winner.clock.encode() + " " + winner.timestampMs
                + " " + Codec.escape(winner.value);
    }

    // read repair: push the winner back to whoever had something older
    private void readRepair(String key, List<Resp> responses, VersionedValue winner) {
        if (winner == null) return;
        String repair = InternalOps.rputRequest(key, winner);
        for (Resp r : responses) {
            VersionedValue seen = parseValue(r.line);
            if (seen != null && seen.clock.compare(winner.clock) == VectorClock.Order.EQUAL
                    && seen.deleted == winner.deleted) {
                continue;
            }
            final String node = r.node;
            io.execute(() -> {
                if (Protocol.isOk(transport.rpcQuiet(node, repair))) {
                    Log.debug(cfg.nodeId + " repair", "repaired " + key + " on " + node);
                }
            });
        }
    }

    private static VersionedValue parseValue(String line) {
        if (line == null || !line.startsWith(Protocol.VALUE)) return null;
        String[] p = line.split(" ", 5);
        if (p.length < 5) return null;
        return VersionedValue.decode(p[1], p[2], p[3], p[4]);
    }

    // returns once `required` results are in, or the deadline passes. the stragglers keep
    // running in the background, which is what we want - their side effect is storing a hint
    private List<Resp> fanout(List<Callable<Resp>> calls, int required, long timeoutMs) {
        ExecutorCompletionService<Resp> ecs = new ExecutorCompletionService<>(io);
        List<Future<Resp>> futures = new ArrayList<>(calls.size());
        for (Callable<Resp> c : calls) futures.add(ecs.submit(c));
        List<Resp> out = new ArrayList<>(required);
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        int pending = calls.size();
        while (out.size() < required && pending > 0) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) break;
            try {
                Future<Resp> f = ecs.poll(remaining, TimeUnit.NANOSECONDS);
                if (f == null) break;
                pending--;
                Resp r = f.get();
                if (r != null) out.add(r);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                Log.debug(cfg.nodeId + " fanout", "call failed: " + e);
            }
        }
        return out;
    }

    public String handleClient(String line) {
        String[] p = line.split(" ", 2);
        String cmd = p[0].toUpperCase();
        try {
            switch (cmd) {
                case "PUT": {
                    String[] a = p[1].split(" ", 3);
                    if (a.length < 3) return Protocol.err("usage: PUT <key> <consistency> <value>");
                    return put(Codec.unescape(a[0]), Codec.unescape(a[2]), ConsistencyLevel.parse(a[1]), false);
                }
                case "GET": {
                    String[] a = p[1].split(" ", 2);
                    return get(Codec.unescape(a[0]), ConsistencyLevel.parse(a.length > 1 ? a[1] : null));
                }
                case "DEL": {
                    String[] a = p[1].split(" ", 2);
                    return put(Codec.unescape(a[0]), "", ConsistencyLevel.parse(a.length > 1 ? a[1] : null), true);
                }
                case "OWNERS": {
                    String key = Codec.unescape(p[1].trim());
                    return "OWNERS " + String.join(",", cluster.replicasFor(key, cfg.replicationFactor));
                }
                case "STATUS":
                    return "STATUS id=" + cfg.nodeId + " keys=" + engine.size()
                            + " rf=" + cfg.replicationFactor
                            + " peers=" + cluster.membershipSummary()
                            + " hints=" + pendingHints();
                default:
                    return Protocol.err("unknown command " + cmd);
            }
        } catch (ArrayIndexOutOfBoundsException e) {
            return Protocol.err("malformed " + cmd);
        } catch (IllegalArgumentException e) {
            return Protocol.err(e.getMessage());
        } catch (Exception e) {
            Log.warn(cfg.nodeId + " client", cmd + " failed: " + e);
            return Protocol.err(e.getClass().getSimpleName());
        }
    }

    private String pendingHints() {
        StringBuilder sb = new StringBuilder();
        for (String t : hints.targets()) {
            long n = hints.pending(t);
            if (n == 0) continue;
            if (sb.length() > 0) sb.append(',');
            sb.append(t).append(':').append(n);
        }
        return sb.length() == 0 ? "0" : sb.toString();
    }
}
