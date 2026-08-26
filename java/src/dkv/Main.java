package dkv;

// Node entry point.
//
//   java -cp build/java dkv.Main --id n1 \
//        --peers n1=127.0.0.1:7101,n2=127.0.0.1:7102,n3=127.0.0.1:7103 --rf 3
public final class Main {

    public static void main(String[] args) throws Exception {
        NodeConfig cfg;
        try {
            cfg = NodeConfig.parse(args);
        } catch (RuntimeException e) {
            System.err.println("error: " + e.getMessage());
            NodeConfig.printUsage();
            System.exit(2);
            return;
        }

        Node node = new Node(cfg);
        Runtime.getRuntime().addShutdownHook(new Thread(node::close, "dkv-shutdown"));
        node.start();

        // Park the main thread; the server runs on its own daemon threads.
        Thread.currentThread().join();
    }
}
