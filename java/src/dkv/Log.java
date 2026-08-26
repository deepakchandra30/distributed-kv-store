package dkv;

import java.time.LocalTime;
import java.time.format.DateTimeFormatter;

// Small logger. Callers pass their own node id in the tag so a cluster running in one
// JVM (the tests) still gives readable output.
public final class Log {

    private static final DateTimeFormatter TS = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");
    private static volatile boolean debug = Boolean.getBoolean("dkv.debug");
    private static volatile boolean quiet = Boolean.getBoolean("dkv.quiet");

    private Log() {}

    public static void setDebug(boolean on) { debug = on; }

    // Suppresses INFO/DEBUG (used by the test runner); warnings still print.
    public static void setQuiet(boolean on) { quiet = on; }

    public static void info(String tag, String msg)  { if (!quiet) emit("INFO ", tag, msg); }
    public static void warn(String tag, String msg)  { emit("WARN ", tag, msg); }
    public static void error(String tag, String msg) { emit("ERROR", tag, msg); }
    public static void debug(String tag, String msg) { if (debug && !quiet) emit("DEBUG", tag, msg); }

    private static void emit(String level, String tag, String msg) {
        System.out.println(LocalTime.now().format(TS) + " " + level + " [" + tag + "] " + msg);
    }
}
