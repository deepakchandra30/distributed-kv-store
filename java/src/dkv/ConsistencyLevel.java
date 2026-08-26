package dkv;

// ONE / QUORUM / ALL. The useful bit is W + R > N: quorum reads overlap quorum writes,
// so a read sees the last acked write.
public enum ConsistencyLevel {
    ONE, QUORUM, ALL;

    public static ConsistencyLevel parse(String s) {
        if (s == null) return QUORUM;
        switch (s.trim().toUpperCase()) {
            case "ONE": return ONE;
            case "ALL": return ALL;
            case "QUORUM": case "": return QUORUM;
            default: throw new IllegalArgumentException("unknown consistency level: " + s);
        }
    }

    // Replicas that must respond, given a replica set of size n.
    public int required(int n) {
        switch (this) {
            case ONE: return 1;
            case ALL: return n;
            default:  return n / 2 + 1;
        }
    }
}
