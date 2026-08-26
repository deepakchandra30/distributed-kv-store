package dkv;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

// One node: storage, coordinator, server and the background tasks.
// Nothing happens until start(). Kept embeddable so the tests can run a cluster in one JVM.
public final class Node implements AutoCloseable {

    private final NodeConfig cfg;
    private final ClusterMap cluster;
    private final StorageEngine engine;
    private final InternalOps internal;
    private final ReplicaTransport transport;
    private final HintedHandoff hints;
    private final Coordinator coordinator;
    private final NodeServer server;
    private final FailureDetector detector;
    private final AntiEntropy antiEntropy;
    private final ExecutorService io;
    private final ScheduledExecutorService scheduler;
    private final Path dir;

    public Node(NodeConfig cfg) {
        this.cfg = cfg;
        this.dir = cfg.dataDir.resolve(cfg.nodeId);
        this.cluster = new ClusterMap(cfg.nodeId, cfg.peers, cfg.vnodes);
        this.engine = new StorageEngine(dir.resolve("wal.log"), cfg.fsync, cfg.compactThreshold, cfg.nodeId);
        this.internal = new InternalOps(engine, cluster, cfg.replicationFactor);
        this.io = Executors.newFixedThreadPool(cfg.ioThreads, named("dkv-io"));
        this.scheduler = Executors.newScheduledThreadPool(2, named("dkv-sched"));
        this.transport = new ReplicaTransport(cluster, internal, cfg.rpcTimeoutMs);
        this.hints = new HintedHandoff(dir, cfg.fsync, transport, cfg.nodeId);
        this.coordinator = new Coordinator(cfg, cluster, transport, hints, engine, io);
        this.server = new NodeServer(cfg, coordinator, internal);
        this.detector = new FailureDetector(cluster, transport, scheduler, io,
                cfg.heartbeatMs, cfg.failuresBeforeDown, hints::flush);
        this.antiEntropy = new AntiEntropy(cfg, cluster, transport, internal, scheduler, io);
    }

    private static java.util.concurrent.ThreadFactory named(String prefix) {
        return r -> {
            Thread t = new Thread(r, prefix);
            t.setDaemon(true);
            return t;
        };
    }

    public void start() throws IOException {
        Files.createDirectories(dir);
        long recovered = engine.recover();
        Log.info(cfg.nodeId + " start", "recovered " + recovered + " key(s) from the write-ahead log");
        hints.recover();
        server.start();
        detector.start();
        antiEntropy.start();
        scheduler.scheduleAtFixedRate(engine::maybeCompact, 10, 10, TimeUnit.SECONDS);
        Log.info(cfg.nodeId + " start", cfg.toString());
    }

    @Override public void close() {
        Log.info(cfg.nodeId + " stop", "shutting down " + cfg.nodeId);
        server.close();
        scheduler.shutdownNow();
        io.shutdownNow();
        transport.close();
        try { engine.close(); } catch (IOException e) { Log.warn(cfg.nodeId + " stop", "wal close failed: " + e); }
    }

    public NodeConfig config()          { return cfg; }
    public int port()                   { return server.port(); }
    public StorageEngine storage()      { return engine; }
    public Coordinator coordinator()    { return coordinator; }
    public ClusterMap cluster()         { return cluster; }
    public HintedHandoff hints()        { return hints; }
    public AntiEntropy antiEntropy()    { return antiEntropy; }
    public InternalOps internal()       { return internal; }
}
