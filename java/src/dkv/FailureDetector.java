package dkv;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

// Heartbeats. N missed pings marks a peer down, one good ping marks it up again and
// kicks off the hint handoff.
public final class FailureDetector {

    private final ClusterMap cluster;
    private final ReplicaTransport transport;
    private final ScheduledExecutorService scheduler;
    private final ExecutorService io;
    private final long intervalMs;
    private final int threshold;
    private final Consumer<String> onNodeUp;
    private final ConcurrentHashMap<String, Integer> misses = new ConcurrentHashMap<>();

    public FailureDetector(ClusterMap cluster, ReplicaTransport transport,
                           ScheduledExecutorService scheduler, ExecutorService io,
                           long intervalMs, int threshold, Consumer<String> onNodeUp) {
        this.cluster = cluster;
        this.transport = transport;
        this.scheduler = scheduler;
        this.io = io;
        this.intervalMs = intervalMs;
        this.threshold = threshold;
        this.onNodeUp = onNodeUp;
    }

    public void start() {
        scheduler.scheduleAtFixedRate(this::tick, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    }

    private void tick() {
        for (String peer : cluster.peerIds()) {
            io.execute(() -> probe(peer));
        }
    }

    private void probe(String peer) {
        boolean ok = Protocol.PONG.equals(transport.rpcQuiet(peer, "PING"));
        if (ok) {
            misses.put(peer, 0);
            if (cluster.setAlive(peer, true)) {
                Log.info(cluster.selfId() + " gossip", peer + " is UP");
                io.execute(() -> onNodeUp.accept(peer));
            }
        } else {
            int n = misses.merge(peer, 1, Integer::sum);
            if (n >= threshold && cluster.setAlive(peer, false)) {
                Log.warn(cluster.selfId() + " gossip", peer + " is DOWN after " + n + " missed heartbeats");
            }
        }
    }
}
