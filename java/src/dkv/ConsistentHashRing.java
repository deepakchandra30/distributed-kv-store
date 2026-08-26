package dkv;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

// Consistent hashing with virtual nodes.
public final class ConsistentHashRing {

    public static final int DEFAULT_VNODES = 128;

    private final int vnodes;
    private final NavigableMap<Long, String> ring = new TreeMap<>();
    private final Set<String> nodes = new TreeSet<>();

    public ConsistentHashRing() { this(DEFAULT_VNODES); }

    public ConsistentHashRing(int vnodes) { this.vnodes = vnodes; }

    public synchronized void add(String nodeId) {
        if (!nodes.add(nodeId)) return;
        for (int i = 0; i < vnodes; i++) {
            ring.put(Codec.hash64(nodeId + "#" + i), nodeId);
        }
    }

    public synchronized void remove(String nodeId) {
        if (!nodes.remove(nodeId)) return;
        for (int i = 0; i < vnodes; i++) {
            ring.remove(Codec.hash64(nodeId + "#" + i));
        }
    }

    public synchronized Set<String> nodes() { return new TreeSet<>(nodes); }

    public synchronized int size() { return nodes.size(); }

    // The single node that owns key.
    public String owner(String key) {
        List<String> l = preferenceList(key, 1);
        return l.isEmpty() ? null : l.get(0);
    }

    // The first n distinct physical nodes clockwise from the key's position on the ring.
    // Returns fewer only when the cluster is smaller.
    public synchronized List<String> preferenceList(String key, int n) {
        List<String> result = new ArrayList<>(n);
        if (ring.isEmpty()) return result;
        long h = Codec.hash64(key);
        Map<Long, String> tail = ring.tailMap(h, true);
        for (String node : tail.values()) {
            if (!result.contains(node)) result.add(node);
            if (result.size() == n || result.size() == nodes.size()) return result;
        }
        for (String node : ring.values()) {
            if (!result.contains(node)) result.add(node);
            if (result.size() == n || result.size() == nodes.size()) return result;
        }
        return result;
    }

    // Debug view of token distribution: node -> number of tokens.
    public synchronized Map<String, Integer> tokenCounts() {
        Map<String, Integer> counts = new TreeMap<>();
        for (String n : ring.values()) counts.merge(n, 1, Integer::sum);
        return counts;
    }

    public static ConsistentHashRing of(Iterable<String> nodeIds) {
        ConsistentHashRing r = new ConsistentHashRing();
        for (String id : nodeIds) r.add(id);
        return r;
    }

    @Override public synchronized String toString() {
        return "ring(nodes=" + nodes + ", vnodes=" + vnodes + ", tokens=" + ring.size() + ")";
    }

    public List<String> sortedNodes() {
        return Collections.unmodifiableList(new ArrayList<>(nodes()));
    }
}
