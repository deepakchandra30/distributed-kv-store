package dkv;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.Closeable;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Map;
import java.util.function.BiConsumer;

// Append only log.
// Record format: <checksum>\t<key>\t<clock> <ts> <flag> <value>
// The checksum is there so a half written record at the end of the file (crash during
// append) gets dropped on replay instead of blowing up recovery.
public final class WriteAheadLog implements Closeable {

    private final Path path;
    private final boolean fsync;
    private FileOutputStream fos;
    private BufferedWriter out;
    private long entries;

    public WriteAheadLog(Path path, boolean fsync) {
        this.path = path;
        this.fsync = fsync;
    }

    public Path path() { return path; }

    public synchronized long entries() { return entries; }

    private static String record(String key, VersionedValue v) {
        String payload = Codec.escape(key) + "\t" + v.encode();
        return Long.toHexString(Codec.hash64(payload)) + "\t" + payload;
    }

    public synchronized void append(String key, VersionedValue v) throws IOException {
        if (out == null) {
            Files.createDirectories(path.toAbsolutePath().getParent());
            fos = new FileOutputStream(path.toFile(), true);
            out = new BufferedWriter(new OutputStreamWriter(fos, StandardCharsets.UTF_8));
        }
        out.write(record(key, v));
        out.write('\n');
        out.flush();
        if (fsync) fos.getFD().sync();
        entries++;
    }

    // Replays every valid record in write order. Safe on a missing file.
    public synchronized long replay(BiConsumer<String, VersionedValue> sink) throws IOException {
        entries = 0;
        if (!Files.exists(path)) return 0;
        long skipped = 0;
        try (BufferedReader r = Files.newBufferedReader(path, StandardCharsets.UTF_8)) {
            String line;
            while ((line = r.readLine()) != null) {
                if (line.isEmpty()) continue;
                int t = line.indexOf('\t');
                if (t < 0) { skipped++; continue; }
                String checksum = line.substring(0, t);
                String payload = line.substring(t + 1);
                if (!Long.toHexString(Codec.hash64(payload)).equals(checksum)) { skipped++; continue; }
                int t2 = payload.indexOf('\t');
                if (t2 < 0) { skipped++; continue; }
                String key = Codec.unescape(payload.substring(0, t2));
                String[] p = payload.substring(t2 + 1).split(" ", 4);
                if (p.length < 4) { skipped++; continue; }
                sink.accept(key, VersionedValue.decode(p[0], p[1], p[2], p[3]));
                entries++;
            }
        }
        return skipped;
    }

    // Compaction: replace the log with one record per live key.
    public synchronized void rewrite(Map<String, VersionedValue> snapshot) throws IOException {
        Files.createDirectories(path.toAbsolutePath().getParent());
        Path tmp = path.resolveSibling(path.getFileName() + ".compact");
        try (BufferedWriter w = Files.newBufferedWriter(tmp, StandardCharsets.UTF_8)) {
            for (Map.Entry<String, VersionedValue> e : snapshot.entrySet()) {
                w.write(record(e.getKey(), e.getValue()));
                w.write('\n');
            }
        }
        closeWriter();
        Files.move(tmp, path, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        entries = snapshot.size();
    }

    public synchronized void truncate() throws IOException {
        closeWriter();
        Files.deleteIfExists(path);
        entries = 0;
    }

    private void closeWriter() throws IOException {
        if (out != null) { out.close(); out = null; fos = null; }
    }

    @Override public synchronized void close() throws IOException { closeWriter(); }
}
