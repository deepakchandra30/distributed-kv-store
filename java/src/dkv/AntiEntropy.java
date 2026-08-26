package dkv;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

// Background repair. Compares a digest with each peer first so a healthy cluster costs
// one small RPC per peer per round.
public final class AntiEntropy {

    private final NodeConfig cfg;
    private final ClusterMap cluster;
    private final ReplicaTransport transport;
    private final InternalOps local;
    private final ScheduledExecutorService scheduler;
    private final ExecutorService io;
    // where the last round stopped, per peer
    private final java.util.concurrent.ConcurrentHashMap<String, String> cursors =
            new java.util.concurrent.ConcurrentHashMap<>();

    public AntiEntropy(NodeConfig cfg, ClusterMap cluster, ReplicaTransport transport,
                       InternalOps local, ScheduledExecutorService scheduler, ExecutorService io) {
        this.cfg = cfg;
        this.cluster = cluster;
        this.transport = transport;
        this.local = local;
        this.scheduler = scheduler;
        this.io = io;
    }

    public void start() {
        scheduler.scheduleAtFixedRate(this::tick, cfg.antiEntropyMs, cfg.antiEntropyMs, TimeUnit.MILLISECONDS);
    }

    private void tick() {
        for (String peer : cluster.peerIds()) {
            if (!cluster.isAlive(peer)) continue;
            io.execute(() -> syncWith(peer));
        }
    }

    // one round against one peer
    public int syncWith(String peer) {
        String remote = transport.rpcQuiet(peer, "RDIGEST " + cluster.selfId());
        if (remote == null || !remote.startsWith(Protocol.DIGEST)) return 0;
        String remoteDigest = remote.substring(Protocol.DIGEST.length()).trim();
        String localDigest = local.digestSharedWith(peer);
        if (localDigest.equals(remoteDigest)) return 0;

        Log.debug(cluster.selfId() + " anti-entropy", "digest mismatch with " + peer
                + " (local=" + localDigest + " remote=" + remoteDigest + "), pushing shared keys");

        // bounded per round and picks up where it stopped, otherwise a big keyspace stalls
        // everything for a round. merkle trees would be the proper fix
        int pushed = 0;
        int scanned = 0;
        String from = cursors.getOrDefault(peer, "");
        String last = from;
        for (Map.Entry<String, VersionedValue> e : local.engine().snapshot().entrySet()) {
            if (e.getKey().compareTo(from) <= 0) continue;
            List<String> owners = cluster.replicasFor(e.getKey(), cfg.replicationFactor);
            if (!owners.contains(peer) || !owners.contains(cluster.selfId())) continue;
            if (Protocol.isOk(transport.rpcQuiet(peer, InternalOps.rputRequest(e.getKey(), e.getValue())))) {
                pushed++;
            }
            last = e.getKey();
            if (++scanned >= cfg.antiEntropyBatch) break;
        }
        cursors.put(peer, scanned < cfg.antiEntropyBatch ? "" : last);   // wrap around when done
        if (pushed > 0) Log.info(cluster.selfId() + " anti-entropy", "pushed " + pushed + " key(s) to " + peer);
        return pushed;
    }
}
