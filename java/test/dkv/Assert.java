package dkv;

import java.util.function.BooleanSupplier;

// Tiny test harness. Didn't want to pull in JUnit for this.
public final class Assert {

    public interface Body { void run() throws Exception; }

    private static int passed;
    private static int failed;

    private Assert() {}

    public static void test(String name, Body body) {
        long t0 = System.nanoTime();
        try {
            body.run();
            passed++;
            System.out.printf("  PASS  %-58s %5d ms%n", name, (System.nanoTime() - t0) / 1_000_000);
        } catch (Throwable e) {
            failed++;
            System.out.printf("  FAIL  %-58s %5d ms%n", name, (System.nanoTime() - t0) / 1_000_000);
            System.out.println("        " + e);
            for (StackTraceElement el : e.getStackTrace()) {
                if (el.getClassName().startsWith("dkv.")) {
                    System.out.println("        at " + el);
                    break;
                }
            }
        }
    }

    public static void section(String title) {
        System.out.println();
        System.out.println("== " + title);
    }

    public static void check(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
    }

    public static void eq(Object expected, Object actual, String message) {
        if (expected == null ? actual != null : !expected.equals(actual)) {
            throw new AssertionError(message + " (expected <" + expected + "> but was <" + actual + ">)");
        }
    }

    // most of the cluster state settles asynchronously, so poll instead of sleeping
    public static void await(String what, long timeoutMs, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) return;
            Thread.sleep(25);
        }
        throw new AssertionError("timed out after " + timeoutMs + "ms waiting for: " + what);
    }

    public static int failures() { return failed; }

    public static void summary() {
        System.out.println();
        System.out.println((failed == 0 ? "ALL TESTS PASSED" : "TESTS FAILED")
                + " - " + passed + " passed, " + failed + " failed");
    }
}
