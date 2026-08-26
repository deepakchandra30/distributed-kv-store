package dkv;

import static dkv.Assert.check;
import static dkv.Assert.eq;
import static dkv.Assert.test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public final class StorageTest {

    private static Path tempDir(String name) throws Exception {
        return Files.createTempDirectory("dkv-" + name);
    }

    private static VersionedValue value(String v, VectorClock clock, long ts) {
        return new VersionedValue(v, clock, ts, false);
    }

    public static void run() {
        Assert.section("durability (write-ahead log, recovery, compaction)");

        test("state survives a restart", () -> {
            Path dir = tempDir("recover");
            Path wal = dir.resolve("wal.log");
            try (StorageEngine e = new StorageEngine(wal, true, 1_000_000)) {
                e.recover();
                for (int i = 0; i < 200; i++) {
                    e.apply("key" + i, value("v" + i, new VectorClock().increment("n1"), 1000 + i));
                }
            }
            try (StorageEngine reopened = new StorageEngine(wal, true, 1_000_000)) {
                eq(200L, reopened.recover(), "every acknowledged key must come back");
                eq("v42", reopened.get("key42").value, "values must survive the restart");
            }
        });

        test("values with newlines, tabs and spaces round-trip through the log", () -> {
            Path wal = tempDir("escapes").resolve("wal.log");
            String nasty = "line1\nline2\tcol  spaced \\ backslash";
            try (StorageEngine e = new StorageEngine(wal, true, 1_000_000)) {
                e.recover();
                e.apply("weird", value(nasty, new VectorClock().increment("n1"), 1));
            }
            try (StorageEngine e = new StorageEngine(wal, true, 1_000_000)) {
                e.recover();
                eq(nasty, e.get("weird").value, "escaping must be lossless");
            }
        });

        test("a torn record at the tail is dropped, earlier records survive", () -> {
            Path wal = tempDir("torn").resolve("wal.log");
            try (StorageEngine e = new StorageEngine(wal, true, 1_000_000)) {
                e.recover();
                e.apply("good", value("kept", new VectorClock().increment("n1"), 1));
            }
            // Simulate a crash mid-append: a half written record with a bad checksum.
            Files.writeString(wal, "deadbeef\tgood\tn1:9 9 V hal", StandardCharsets.UTF_8,
                    StandardOpenOption.APPEND);
            try (StorageEngine e = new StorageEngine(wal, true, 1_000_000)) {
                e.recover();
                eq("kept", e.get("good").value, "recovery must ignore the corrupt tail");
            }
        });

        test("applying the same record twice is a no-op (idempotent replication)", () -> {
            Path wal = tempDir("idem").resolve("wal.log");
            try (StorageEngine e = new StorageEngine(wal, false, 1_000_000)) {
                e.recover();
                VersionedValue v = value("once", new VectorClock().increment("n1"), 10);
                e.apply("k", v);
                e.apply("k", v);
                e.apply("k", v);
                eq(1, e.size(), "one key");
                eq("once", e.get("k").value, "value unchanged");
            }
        });

        test("out-of-order delivery still converges", () -> {
            Path wal = tempDir("order").resolve("wal.log");
            try (StorageEngine e = new StorageEngine(wal, false, 1_000_000)) {
                e.recover();
                VectorClock c1 = new VectorClock().increment("n1");
                VectorClock c2 = c1.increment("n1");
                e.apply("k", value("new", c2, 20));
                e.apply("k", value("old", c1, 10));   // late delivery of an older write
                eq("new", e.get("k").value, "an older version must never overwrite a newer one");
            }
        });

        test("compaction shrinks the log without losing state", () -> {
            Path dir = tempDir("compact");
            Path wal = dir.resolve("wal.log");
            try (StorageEngine e = new StorageEngine(wal, false, 100)) {
                e.recover();
                VectorClock c = new VectorClock();
                for (int i = 0; i < 500; i++) {
                    c = c.increment("n1");
                    e.apply("hot", value("v" + i, c, i));
                }
                long before = Files.size(wal);
                e.maybeCompact();
                check(Files.size(wal) < before, "compacted log must be smaller");
            }
            try (StorageEngine e = new StorageEngine(wal, false, 100)) {
                e.recover();
                eq("v499", e.get("hot").value, "compaction keeps the live version");
                eq(1, e.size(), "one key survives");
            }
        });

        test("concurrent writers do not lose writes", () -> {
            Path wal = tempDir("concurrent").resolve("wal.log");
            int threads = 8;
            int perThread = 250;
            ExecutorService pool = Executors.newFixedThreadPool(threads);
            try (StorageEngine e = new StorageEngine(wal, false, 1_000_000)) {
                e.recover();
                CountDownLatch start = new CountDownLatch(1);
                CountDownLatch done = new CountDownLatch(threads);
                for (int t = 0; t < threads; t++) {
                    final int id = t;
                    pool.execute(() -> {
                        try {
                            start.await();
                            for (int i = 0; i < perThread; i++) {
                                e.apply("t" + id + ":k" + i,
                                        value("v", new VectorClock().increment("n" + id), i));
                            }
                        } catch (InterruptedException ignored) {
                        } finally {
                            done.countDown();
                        }
                    });
                }
                start.countDown();
                check(done.await(30, TimeUnit.SECONDS), "writers finished");
                eq(threads * perThread, e.size(), "every concurrent write is visible");
            } finally {
                pool.shutdownNow();
            }
        });

        test("tombstones survive recovery", () -> {
            Path wal = tempDir("tombstone").resolve("wal.log");
            VectorClock c = new VectorClock().increment("n1");
            try (StorageEngine e = new StorageEngine(wal, false, 1_000_000)) {
                e.recover();
                e.apply("gone", value("here", c, 1));
                e.apply("gone", new VersionedValue("", c.increment("n1"), 2, true));
            }
            try (StorageEngine e = new StorageEngine(wal, false, 1_000_000)) {
                e.recover();
                check(e.get("gone").deleted, "a delete must not resurrect after a restart");
            }
        });
    }
}
