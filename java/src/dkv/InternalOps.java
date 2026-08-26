package dkv;

// Replica side of the protocol. Touches local storage only, never fans out.
public final class InternalOps {

    private final StorageEngine engine;
    private final ClusterMap cluster;
    private final int replicationFactor;

    public InternalOps(StorageEngine engine, ClusterMap cluster, int replicationFactor) {
        this.engine = engine;
        this.cluster = cluster;
        this.replicationFactor = replicationFactor;
    }

    public StorageEngine engine() { return engine; }

    public boolean handles(String command) {
        return command.equals("RPUT") || command.equals("RGET")
                || command.equals("RDIGEST") || command.equals("PING");
    }

    public String handle(String line) {
        String[] p = line.split(" ", 2);
        String cmd = p[0];
        try {
            switch (cmd) {
                case "PING":
                    return Protocol.PONG;
                case "RPUT": {
                    // RPUT <key> <clock> <ts> <flag> <value>
                    String[] a = p[1].split(" ", 5);
                    if (a.length < 5) return Protocol.err("bad RPUT");
                    String key = Codec.unescape(a[0]);
                    VersionedValue stored = engine.apply(key, VersionedValue.decode(a[1], a[2], a[3], a[4]));
                    return Protocol.OK + " " + stored.clock.encode();
                }
                case "RGET": {
                    String key = Codec.unescape(p[1].trim());
                    VersionedValue v = engine.get(key);
                    if (v == null) return Protocol.NOTFOUND;
                    return Protocol.VALUE + " " + v.encode();
                }
                case "RDIGEST": {
                    String peer = p.length > 1 ? p[1].trim() : cluster.selfId();
                    return Protocol.DIGEST + " " + digestSharedWith(peer);
                }
                default:
                    return Protocol.err("unknown internal command " + cmd);
            }
        } catch (Exception e) {
            return Protocol.err(e.getClass().getSimpleName() + " " + String.valueOf(e.getMessage()));
        }
    }

    // Digest over exactly the keys this node and peer both replicate, so the two sides compute
    // a comparable value.
    public String digestSharedWith(String peer) {
        long h = 0;
        int n = 0;
        for (java.util.Map.Entry<String, VersionedValue> e : engine.snapshot().entrySet()) {
            java.util.List<String> owners = cluster.replicasFor(e.getKey(), replicationFactor);
            if (!owners.contains(peer) || !owners.contains(cluster.selfId())) continue;
            h ^= Codec.hash64(e.getKey() + "=" + e.getValue().clock.encode() + ":" + e.getValue().deleted);
            h = Long.rotateLeft(h, 7) & Long.MAX_VALUE;
            n++;
        }
        return Long.toHexString(h) + ":" + n;
    }

    public static String rputRequest(String key, VersionedValue v) {
        return "RPUT " + Codec.escape(key) + " " + v.encode();
    }

    public static String rgetRequest(String key) {
        return "RGET " + Codec.escape(key);
    }
}
