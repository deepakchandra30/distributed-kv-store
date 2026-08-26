package dkv;

// A value plus the metadata replicas need to merge it. Deletes are tombstones.
public final class VersionedValue {

    public final String value;
    public final VectorClock clock;
    public final long timestampMs;
    public final boolean deleted;

    public VersionedValue(String value, VectorClock clock, long timestampMs, boolean deleted) {
        this.value = value == null ? "" : value;
        this.clock = clock;
        this.timestampMs = timestampMs;
        this.deleted = deleted;
    }

    // Deterministic merge of two versions of the same key. Causally ordered versions resolve to
    // the descendant; concurrent versions fall back to last-writer-wins on wall clock, with the
    // encoded clock as a tie-break so every replica in the cluster picks the same winner.
    public static VersionedValue reconcile(VersionedValue a, VersionedValue b) {
        if (a == null) return b;
        if (b == null) return a;
        switch (a.clock.compare(b.clock)) {
            case BEFORE: return b;
            case AFTER:  return a;
            case EQUAL:  return a.timestampMs >= b.timestampMs ? a : b;
            default:
                if (a.timestampMs != b.timestampMs) {
                    return a.timestampMs > b.timestampMs ? a : b;
                }
                // Same millisecond and concurrent: merge the clocks and break the
                // tie on content so the choice is stable everywhere.
                VersionedValue winner = a.value.compareTo(b.value) >= 0 ? a : b;
                return new VersionedValue(winner.value, a.clock.merge(b.clock),
                        winner.timestampMs, winner.deleted);
        }
    }

    // Wire/WAL form:
    public String encode() {
        return clock.encode() + " " + timestampMs + " " + (deleted ? "D" : "V")
                + " " + Codec.escape(value);
    }

    // Parses #encode(); parts is the already split line.
    public static VersionedValue decode(String clock, String ts, String flag, String value) {
        return new VersionedValue(Codec.unescape(value), VectorClock.parse(clock),
                Long.parseLong(ts), "D".equals(flag));
    }

    @Override public String toString() {
        return (deleted ? "<deleted>" : value) + "@" + clock.encode();
    }
}
