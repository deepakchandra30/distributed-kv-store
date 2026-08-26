package dkv;

import java.util.Map;
import java.util.TreeMap;

// Vector clock. Encoded on the wire as "n1:3,n2:1", or "-" when empty.
public final class VectorClock {

    public enum Order { BEFORE, AFTER, EQUAL, CONCURRENT }

    private final TreeMap<String, Long> counters;

    public VectorClock() {
        this.counters = new TreeMap<>();
    }

    private VectorClock(TreeMap<String, Long> counters) {
        this.counters = counters;
    }

    public static VectorClock parse(String s) {
        TreeMap<String, Long> m = new TreeMap<>();
        if (s != null && !s.isEmpty() && !s.equals("-")) {
            for (String part : s.split(",")) {
                int i = part.lastIndexOf(':');
                if (i <= 0) continue;
                m.put(part.substring(0, i), Long.parseLong(part.substring(i + 1)));
            }
        }
        return new VectorClock(m);
    }

    public String encode() {
        if (counters.isEmpty()) return "-";
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<String, Long> e : counters.entrySet()) {
            if (sb.length() > 0) sb.append(',');
            sb.append(e.getKey()).append(':').append(e.getValue());
        }
        return sb.toString();
    }

    public VectorClock increment(String nodeId) {
        TreeMap<String, Long> m = new TreeMap<>(counters);
        m.merge(nodeId, 1L, Long::sum);
        return new VectorClock(m);
    }

    public VectorClock merge(VectorClock other) {
        TreeMap<String, Long> m = new TreeMap<>(counters);
        for (Map.Entry<String, Long> e : other.counters.entrySet()) {
            m.merge(e.getKey(), e.getValue(), Math::max);
        }
        return new VectorClock(m);
    }

    private long get(String node) {
        Long v = counters.get(node);
        return v == null ? 0L : v;
    }

    // How this clock relates to other.
    public Order compare(VectorClock other) {
        boolean thisLE = true;   // this <= other on every entry
        boolean otherLE = true;  // other <= this on every entry
        java.util.Set<String> nodes = new java.util.TreeSet<>(counters.keySet());
        nodes.addAll(other.counters.keySet());
        for (String n : nodes) {
            long a = get(n);
            long b = other.get(n);
            if (a > b) thisLE = false;
            if (b > a) otherLE = false;
        }
        if (thisLE && otherLE) return Order.EQUAL;
        if (thisLE) return Order.BEFORE;
        if (otherLE) return Order.AFTER;
        return Order.CONCURRENT;
    }

    @Override public boolean equals(Object o) {
        return (o instanceof VectorClock) && counters.equals(((VectorClock) o).counters);
    }

    @Override public int hashCode() { return counters.hashCode(); }

    @Override public String toString() { return encode(); }
}
