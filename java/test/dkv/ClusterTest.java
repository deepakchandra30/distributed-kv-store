package dkv;

import static dkv.Assert.await;
import static dkv.Assert.check;
import static dkv.Assert.eq;
import static dkv.Assert.test;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

// Tests against a real cluster running inside this JVM - actual sockets, actual replication.
public final class ClusterTest {

    // A cluster of n nodes that can be stopped and restarted node by node.
    static final class Cluster implements AutoCloseable {

        final Map<String, NodeConfig> configs = new LinkedHashMap<>();
        final Map<String, Node> nodes = new LinkedHashMap<>();
        final Path dir;

        Cluster(int n, int rf) throws IOException {
            dir = Files.createTempDirectory("dkv-cluster");
            Map<String, String> peers = new LinkedHashMap<>();
            for (int i = 1; i <= n; i++) peers.put("n" + i, "127.0.0.1:" + freePort());
            for (int i = 1; i <= n; i++) {
                String id = "n" + i;
                NodeConfig c = new NodeConfig();
                c.nodeId = id;
                c.peers.putAll(peers);
                String addr = peers.get(id);
                c.host = addr.substring(0, addr.indexOf(':'));
                c.port = Integer.parseInt(addr.substring(addr.indexOf(':') + 1));
                c.replicationFactor = rf;
                c.dataDir = dir;
                c.vnodes = 64;
                c.heartbeatMs = 200;
                c.failuresBeforeDown = 2;
                c.antiEntropyMs = 700;
                c.rpcTimeoutMs = 500;
                configs.put(id, c);
            }
            for (String id : configs.keySet()) start(id);
        }

        static int freePort() throws IOException {
            try (ServerSocket s = new ServerSocket(0)) { return s.getLocalPort(); }
        }

        void start(String id) throws IOException {
            Node node = new Node(configs.get(id));
            node.start();
            nodes.put(id, node);
        }

        void stop(String id) {
            Node node = nodes.remove(id);
            if (node != null) node.close();
        }

        Node node(String id) { return nodes.get(id); }

        Client client(String id) throws IOException {
            return new Client("127.0.0.1", nodes.get(id).port(), 4000);
        }

        boolean holds(String id, String key, String value) {
            Node n = nodes.get(id);
            if (n == null) return false;
            VersionedValue v = n.storage().get(key);
            return v != null && !v.deleted && v.value.equals(value);
        }

        @Override public void close() {
            for (Node n : nodes.values()) n.close();
            nodes.clear();
        }
    }

    public static void run() {
        Assert.section("replication and fault tolerance (3-node cluster, real sockets)");

        test("a quorum write lands on every replica and reads from any node", () -> {
            try (Cluster c = new Cluster(3, 3); Client k = c.client("n1")) {
                check(Protocol.isOk(k.put("user:1", "alice", ConsistencyLevel.QUORUM)), "write acked");
                await("replication to all 3 replicas", 5000,
                        () -> c.holds("n1", "user:1", "alice")
                           && c.holds("n2", "user:1", "alice")
                           && c.holds("n3", "user:1", "alice"));
                for (String id : new String[]{"n1", "n2", "n3"}) {
                    try (Client any = c.client(id)) {
                        eq("alice", any.get("user:1", ConsistencyLevel.QUORUM),
                                "any node can coordinate a read for any key");
                    }
                }
            }
        });

        test("every node agrees on who owns a key", () -> {
            try (Cluster c = new Cluster(3, 3)) {
                for (int i = 0; i < 50; i++) {
                    String key = "k" + i;
                    String expected = null;
                    for (String id : new String[]{"n1", "n2", "n3"}) {
                        try (Client k = c.client(id)) {
                            String owners = k.owners(key);
                            if (expected == null) expected = owners;
                            else eq(expected, owners, "replica sets must agree for " + key);
                        }
                    }
                }
            }
        });

        test("writes stay available while a node is down, and it catches up on return", () -> {
            try (Cluster c = new Cluster(3, 3); Client k = c.client("n1")) {
                check(Protocol.isOk(k.put("user:1", "alice", ConsistencyLevel.QUORUM)), "initial write");
                await("initial replication", 5000, () -> c.holds("n3", "user:1", "alice"));

                c.stop("n3");
                await("n1 detects n3 is down", 5000, () -> !c.node("n1").cluster().isAlive("n3"));

                // degraded, but 2 of 3 is still a quorum
                check(Protocol.isOk(k.put("user:1", "alice-updated", ConsistencyLevel.QUORUM)),
                        "quorum write must still succeed with one replica down");
                eq("alice-updated", k.get("user:1", ConsistencyLevel.QUORUM), "and be readable");
                await("a hint is parked for the missing replica", 5000,
                        () -> c.node("n1").hints().pending("n3") > 0);

                c.start("n3");
                await("n3 converges after hinted handoff", 15000,
                        () -> c.holds("n3", "user:1", "alice-updated"));
            }
        });

        test("consistency level is honoured: QUORUM refuses, ONE stays available", () -> {
            try (Cluster c = new Cluster(3, 3); Client k = c.client("n1")) {
                check(Protocol.isOk(k.put("cfg:mode", "fast", ConsistencyLevel.ALL)), "write with ALL");
                c.stop("n2");
                c.stop("n3");
                await("n1 sees both peers down", 6000,
                        () -> !c.node("n1").cluster().isAlive("n2") && !c.node("n1").cluster().isAlive("n3"));

                String quorumWrite = k.put("cfg:mode", "slow", ConsistencyLevel.QUORUM);
                check(quorumWrite.startsWith(Protocol.ERR),
                        "a quorum write must fail rather than silently under-replicate: " + quorumWrite);

                // careful: ERR means "not confirmed at this level", not "not applied". n1
                // probably did accept it. atomic commit needs consensus, not quorums.
                check(k.get("cfg:mode", ConsistencyLevel.ONE) != null,
                        "CL=ONE keeps serving reads from the surviving replica");
                check(Protocol.isOk(k.put("cfg:mode", "degraded", ConsistencyLevel.ONE)),
                        "CL=ONE keeps accepting writes, with hints for the rest");
                eq("degraded", k.get("cfg:mode", ConsistencyLevel.ONE), "and reads back what it wrote");
                await("hints are parked for both missing replicas", 5000,
                        () -> c.node("n1").hints().pending("n2") > 0 && c.node("n1").hints().pending("n3") > 0);
            }
        });

        test("a restarted node rebuilds its data from its own log", () -> {
            Cluster c = new Cluster(3, 3);
            try (Client k = c.client("n2")) {
                check(Protocol.isOk(k.put("durable:1", "persisted", ConsistencyLevel.ALL)), "write with ALL");
            }
            c.close();   // whole cluster down

            Node revived = new Node(c.configs.get("n2"));
            revived.start();
            try {
                VersionedValue v = revived.storage().get("durable:1");
                check(v != null && v.value.equals("persisted"),
                        "the value must come back from the write-ahead log, with no peers running");
            } finally {
                revived.close();
            }
        });

        test("deletes replicate and stay deleted", () -> {
            try (Cluster c = new Cluster(3, 3); Client k = c.client("n1")) {
                k.put("tmp:1", "value", ConsistencyLevel.ALL);
                check(Protocol.isOk(k.delete("tmp:1", ConsistencyLevel.QUORUM)), "delete acked");
                eq(null, k.get("tmp:1", ConsistencyLevel.QUORUM), "deleted key reads as absent");
                await("tombstone reaches every replica", 5000,
                        () -> c.node("n3").storage().get("tmp:1") != null
                           && c.node("n3").storage().get("tmp:1").deleted);
            }
        });

        test("concurrent clients across nodes: no lost writes", () -> {
            int threads = 8;
            int perThread = 60;
            try (Cluster c = new Cluster(3, 3)) {
                ExecutorService pool = Executors.newFixedThreadPool(threads);
                CountDownLatch start = new CountDownLatch(1);
                CountDownLatch done = new CountDownLatch(threads);
                AtomicInteger failures = new AtomicInteger();
                String[] ids = {"n1", "n2", "n3"};
                for (int t = 0; t < threads; t++) {
                    final int id = t;
                    pool.execute(() -> {
                        try (Client k = c.client(ids[id % ids.length])) {
                            start.await();
                            for (int i = 0; i < perThread; i++) {
                                if (!Protocol.isOk(k.put("t" + id + ":" + i, "v" + i, ConsistencyLevel.QUORUM))) {
                                    failures.incrementAndGet();
                                }
                            }
                        } catch (Exception e) {
                            failures.incrementAndGet();
                        } finally {
                            done.countDown();
                        }
                    });
                }
                start.countDown();
                check(done.await(60, TimeUnit.SECONDS), "all writers finished");
                pool.shutdownNow();
                eq(0, failures.get(), "no write may fail on a healthy cluster");

                // Read every key back through a different node than wrote it.
                try (Client reader = c.client("n3")) {
                    for (int t = 0; t < threads; t++) {
                        for (int i = 0; i < perThread; i++) {
                            eq("v" + i, reader.get("t" + t + ":" + i, ConsistencyLevel.QUORUM),
                                    "key t" + t + ":" + i + " must be readable from another node");
                        }
                    }
                }
            }
        });

        test("anti-entropy repairs a replica that missed writes entirely", () -> {
            try (Cluster c = new Cluster(3, 3)) {
                c.stop("n3");
                try (Client k = c.client("n1")) {
                    await("n1 sees n3 down", 5000, () -> !c.node("n1").cluster().isAlive("n3"));
                    for (int i = 0; i < 20; i++) {
                        k.put("ae:" + i, "v" + i, ConsistencyLevel.QUORUM);
                    }
                }
                // Drop the hints so only anti-entropy can fix n3.
                Files.list(c.dir.resolve("n1"))
                     .filter(p -> p.getFileName().toString().startsWith("hints-"))
                     .forEach(p -> { try { Files.delete(p); } catch (IOException ignored) { } });
                c.node("n1").hints().flush("n3");   // clears the in-memory log too

                c.start("n3");
                await("n3 is repaired in the background", 20000, () -> {
                    for (int i = 0; i < 20; i++) {
                        if (!c.holds("n3", "ae:" + i, "v" + i)) return false;
                    }
                    return true;
                });
            }
        });
    }
}
