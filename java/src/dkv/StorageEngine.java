package dkv;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;

// In memory map backed by the write ahead log.
// Every write goes through VersionedValue.reconcile, which makes apply() idempotent and
// order independent. That is what lets us replay hints and re-push anti entropy safely.
public final class StorageEngine implements AutoCloseable {

    private final ConcurrentHashMap<String, VersionedValue> map = new ConcurrentHashMap<>();
    private final WriteAheadLog wal;
    private final ReentrantReadWriteLock compactionLock = new ReentrantReadWriteLock();
    private final long compactThreshold;
    private final String tag;

    public StorageEngine(Path walPath, boolean fsync, long compactThreshold) {
        this(walPath, fsync, compactThreshold, "local");
    }

    public StorageEngine(Path walPath, boolean fsync, long compactThreshold, String nodeId) {
        this.wal = new WriteAheadLog(walPath, fsync);
        this.compactThreshold = compactThreshold;
        this.tag = nodeId + " wal";
    }

    // replay the log, returns how many keys came back
    public long recover() {
        try {
            long skipped = wal.replay((k, v) -> map.merge(k, v, (a, b) -> VersionedValue.reconcile(a, b)));
            if (skipped > 0) {
                Log.warn(tag, "dropped " + skipped + " corrupt record(s) during recovery");
            }
            return map.size();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    // merge incoming with what we already have. only touches the log if the state changed
    public VersionedValue apply(String key, VersionedValue incoming) {
        compactionLock.readLock().lock();
        try {
            return map.compute(key, (k, current) -> {
                VersionedValue winner = VersionedValue.reconcile(current, incoming);
                if (current != null && winner == current) return current; // no-op
                try {
                    wal.append(k, winner);
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
                return winner;
            });
        } finally {
            compactionLock.readLock().unlock();
        }
    }

    public VersionedValue get(String key) { return map.get(key); }

    public int size() { return map.size(); }

    public Map<String, VersionedValue> snapshot() { return new TreeMap<>(map); }

    // digest over (key, clock), lets anti entropy skip a peer that already matches
    public String digest() {
        long h = 0;
        int n = 0;
        for (Map.Entry<String, VersionedValue> e : new TreeMap<>(map).entrySet()) {
            h ^= Codec.hash64(e.getKey() + "=" + e.getValue().clock.encode() + ":" + e.getValue().deleted);
            h = Long.rotateLeft(h, 7) & Long.MAX_VALUE;
            n++;
        }
        return Long.toHexString(h) + ":" + n;
    }

    // compaction: rewrite as one record per key
    public void maybeCompact() {
        if (wal.entries() < compactThreshold) return;
        compactionLock.writeLock().lock();
        try {
            Map<String, VersionedValue> snap = snapshot();
            wal.rewrite(snap);
            Log.info(tag, "compacted to " + snap.size() + " records");
        } catch (IOException e) {
            Log.warn(tag, "compaction failed: " + e);
        } finally {
            compactionLock.writeLock().unlock();
        }
    }

    @Override public void close() throws IOException { wal.close(); }
}
