package dkv;

// Runs the whole suite: make test-java
public final class TestRunner {

    public static void main(String[] args) {
        boolean verbose = args.length > 0 && args[0].equals("--verbose");
        Log.setQuiet(!verbose);
        long t0 = System.currentTimeMillis();
        System.out.println("dkv java test suite");

        RingTest.run();
        VectorClockTest.run();
        StorageTest.run();
        ClusterTest.run();

        Assert.summary();
        System.out.println("finished in " + (System.currentTimeMillis() - t0) + " ms");
        System.exit(Assert.failures() == 0 ? 0 : 1);
    }
}
