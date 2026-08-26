package dkv;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.LinkedHashMap;
import java.util.Map;

// Node configuration, built from command line flags.
public final class NodeConfig {

    public String nodeId = "n1";
    public String host = "127.0.0.1";
    public int port = 7101;
    // nodeId -> "host:port" for every node in the cluster, including this one.
    public final Map<String, String> peers = new LinkedHashMap<>();
    public int replicationFactor = 3;
    public Path dataDir = Paths.get("data");
    public boolean fsync = false;
    public long compactThreshold = 20_000;
    public int vnodes = ConsistentHashRing.DEFAULT_VNODES;
    public long heartbeatMs = 500;
    public int failuresBeforeDown = 3;
    public long antiEntropyMs = 5_000;
    public int antiEntropyBatch = 512;
    public int rpcTimeoutMs = 800;
    public int ioThreads = 32;

    public static NodeConfig parse(String[] args) {
        NodeConfig c = new NodeConfig();
        for (int i = 0; i < args.length; i++) {
            String a = args[i];
            switch (a) {
                case "--id":       c.nodeId = args[++i]; break;
                case "--host":     c.host = args[++i]; break;
                case "--port":     c.port = Integer.parseInt(args[++i]); break;
                case "--peers":    parsePeers(c, args[++i]); break;
                case "--rf":       c.replicationFactor = Integer.parseInt(args[++i]); break;
                case "--data-dir": c.dataDir = Paths.get(args[++i]); break;
                case "--fsync":    c.fsync = true; break;
                case "--vnodes":   c.vnodes = Integer.parseInt(args[++i]); break;
                case "--timeout":  c.rpcTimeoutMs = Integer.parseInt(args[++i]); break;
                case "--debug":    Log.setDebug(true); break;
                case "--help":     printUsage(); System.exit(0); break;
                default:
                    throw new IllegalArgumentException("unknown flag: " + a);
            }
        }
        if (c.peers.isEmpty()) c.peers.put(c.nodeId, c.host + ":" + c.port);
        if (!c.peers.containsKey(c.nodeId)) c.peers.put(c.nodeId, c.host + ":" + c.port);
        String self = c.peers.get(c.nodeId);
        c.host = self.substring(0, self.indexOf(':'));
        c.port = Integer.parseInt(self.substring(self.indexOf(':') + 1));
        c.replicationFactor = Math.min(c.replicationFactor, c.peers.size());
        return c;
    }

    private static void parsePeers(NodeConfig c, String spec) {
        for (String p : spec.split(",")) {
            if (p.isBlank()) continue;
            int eq = p.indexOf('=');
            if (eq < 0) throw new IllegalArgumentException("bad peer spec: " + p + " (want id=host:port)");
            c.peers.put(p.substring(0, eq).trim(), p.substring(eq + 1).trim());
        }
    }

    public static void printUsage() {
        System.out.println(String.join("\n",
            "usage: java -cp build/java dkv.Main [flags]",
            "  --id <nodeId>              this node's id (default n1)",
            "  --peers id=host:port,...   every node in the cluster, including this one",
            "  --port <n>                 listen port when --peers omits this node",
            "  --rf <n>                   replication factor (default 3)",
            "  --data-dir <path>          where the write-ahead logs live (default ./data)",
            "  --fsync                    fsync every log record (durable, slower)",
            "  --vnodes <n>               virtual nodes per physical node (default 128)",
            "  --timeout <ms>             replica RPC timeout (default 800)",
            "  --debug                    verbose logging"));
    }

    @Override public String toString() {
        return "NodeConfig{id=" + nodeId + ", addr=" + host + ":" + port
                + ", rf=" + replicationFactor + ", peers=" + peers.keySet() + ", dataDir=" + dataDir + "}";
    }
}
