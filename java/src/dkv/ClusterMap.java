package dkv;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

// Membership and the ring.
// Liveness does not affect ownership - the ring decides who owns a key so every node
// agrees. Liveness only decides whether we write to a replica now or leave a hint.
public final class ClusterMap {

    public static final class Address {
        public final String host;
        public final int port;
        Address(String host, int port) { this.host = host; this.port = port; }
        @Override public String toString() { return host + ":" + port; }
    }

    private final String selfId;
    private final Map<String, Address> addresses = new LinkedHashMap<>();
    private final ConcurrentHashMap<String, Boolean> alive = new ConcurrentHashMap<>();
    private final ConsistentHashRing ring;

    public ClusterMap(String selfId, Map<String, String> peers, int vnodes) {
        this.selfId = selfId;
        this.ring = new ConsistentHashRing(vnodes);
        for (Map.Entry<String, String> e : peers.entrySet()) {
            int c = e.getValue().lastIndexOf(':');
            addresses.put(e.getKey(), new Address(e.getValue().substring(0, c),
                    Integer.parseInt(e.getValue().substring(c + 1))));
            alive.put(e.getKey(), Boolean.TRUE);
            ring.add(e.getKey());
        }
    }

    public String selfId() { return selfId; }

    public ConsistentHashRing ring() { return ring; }

    public Address address(String nodeId) { return addresses.get(nodeId); }

    public List<String> nodeIds() { return new ArrayList<>(addresses.keySet()); }

    public int clusterSize() { return addresses.size(); }

    public boolean isAlive(String nodeId) {
        return selfId.equals(nodeId) || Boolean.TRUE.equals(alive.get(nodeId));
    }

    // returns true when the liveness state actually flipped.
    public boolean setAlive(String nodeId, boolean up) {
        Boolean prev = alive.put(nodeId, up);
        return prev == null || prev != up;
    }

    public List<String> replicasFor(String key, int replicationFactor) {
        return ring.preferenceList(key, replicationFactor);
    }

    // Peers (excluding self) that share at least one replica set with us.
    public List<String> peerIds() {
        List<String> out = new ArrayList<>();
        for (String id : addresses.keySet()) if (!id.equals(selfId)) out.add(id);
        return out;
    }

    public String membershipSummary() {
        StringBuilder sb = new StringBuilder();
        for (String id : addresses.keySet()) {
            if (sb.length() > 0) sb.append(',');
            sb.append(id).append(':').append(id.equals(selfId) ? "SELF" : (isAlive(id) ? "UP" : "DOWN"));
        }
        return sb.toString();
    }
}
