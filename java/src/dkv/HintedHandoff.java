package dkv;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

// Hints for replicas that were down when a write arrived. Stored in a log per target so
// they survive the coordinator crashing too, and replayed when the node comes back.
public final class HintedHandoff {

    private final Path dir;
    private final boolean fsync;
    private final ReplicaTransport transport;
    private final Map<String, WriteAheadLog> logs = new ConcurrentHashMap<>();
    private final String tag;

    public HintedHandoff(Path dir, boolean fsync, ReplicaTransport transport, String nodeId) {
        this.tag = nodeId + " hint";
        this.dir = dir;
        this.fsync = fsync;
        this.transport = transport;
    }

    private WriteAheadLog logFor(String target) {
        return logs.computeIfAbsent(target, t -> new WriteAheadLog(dir.resolve("hints-" + t + ".log"), fsync));
    }

    public void store(String target, String key, VersionedValue value) {
        WriteAheadLog log = logFor(target);
        synchronized (log) {
            try {
                log.append(key, value);
                Log.debug(tag, "stored hint for " + target + " key=" + key);
            } catch (IOException e) {
                Log.warn(tag, "could not persist hint for " + target + ": " + e);
            }
        }
    }

    public long pending(String target) {
        WriteAheadLog log = logs.get(target);
        return log == null ? 0 : log.entries();
    }

    // Replays every hint held for target. The log is cleared only when all of them are
    // accepted, so a second failure mid-flush loses nothing.
    public int flush(String target) {
        WriteAheadLog log = logs.get(target);
        if (log == null) return 0;
        synchronized (log) {
            List<String> keys = new ArrayList<>();
            List<VersionedValue> values = new ArrayList<>();
            try {
                log.replay((k, v) -> { keys.add(k); values.add(v); });
            } catch (IOException e) {
                Log.warn(tag, "could not read hints for " + target + ": " + e);
                return 0;
            }
            if (keys.isEmpty()) return 0;
            int delivered = 0;
            for (int i = 0; i < keys.size(); i++) {
                String response = transport.rpcQuiet(target, InternalOps.rputRequest(keys.get(i), values.get(i)));
                if (!Protocol.isOk(response)) {
                    Log.warn(tag, "handoff to " + target + " interrupted after " + delivered + " hint(s)");
                    return delivered;
                }
                delivered++;
            }
            try {
                log.truncate();
            } catch (IOException e) {
                Log.warn(tag, "could not clear hint log for " + target + ": " + e);
            }
            Log.info(tag, "handed off " + delivered + " hint(s) to " + target);
            return delivered;
        }
    }

    // Replays hints on start-up for targets that are already reachable.
    public void recover() {
        try {
            if (!java.nio.file.Files.isDirectory(dir)) return;
            try (java.util.stream.Stream<Path> s = java.nio.file.Files.list(dir)) {
                s.filter(p -> p.getFileName().toString().startsWith("hints-"))
                 .forEach(p -> {
                     String name = p.getFileName().toString();
                     String target = name.substring("hints-".length(), name.length() - ".log".length());
                     logFor(target);
                 });
            }
        } catch (IOException e) {
            Log.warn(tag, "could not scan hint logs: " + e);
        }
    }

    public java.util.Set<String> targets() { return logs.keySet(); }
}
