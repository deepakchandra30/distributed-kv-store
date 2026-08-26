package dkv;

// Java command line client. Useful in scripts, the C++ dkvctl does the same thing.
//
//   java -cp build/java dkv.Cli --addr 127.0.0.1:7101 put user:1 alice --cl quorum
//   java -cp build/java dkv.Cli --addr 127.0.0.1:7101 get user:1
public final class Cli {

    public static void main(String[] args) throws Exception {
        String addr = "127.0.0.1:7101";
        ConsistencyLevel cl = ConsistencyLevel.QUORUM;
        java.util.List<String> pos = new java.util.ArrayList<>();
        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--addr": addr = args[++i]; break;
                case "--cl":   cl = ConsistencyLevel.parse(args[++i]); break;
                default:       pos.add(args[i]);
            }
        }
        if (pos.isEmpty()) {
            System.out.println("usage: dkv.Cli [--addr host:port] [--cl one|quorum|all] "
                    + "<put key value | get key | del key | owners key | status>");
            System.exit(2);
        }
        String host = addr.substring(0, addr.lastIndexOf(':'));
        int port = Integer.parseInt(addr.substring(addr.lastIndexOf(':') + 1));

        try (Client c = new Client(host, port, 3000)) {
            switch (pos.get(0)) {
                case "put":    System.out.println(c.put(pos.get(1), pos.get(2), cl)); break;
                case "get": {
                    String v = c.get(pos.get(1), cl);
                    System.out.println(v == null ? "(nil)" : v);
                    break;
                }
                case "del":    System.out.println(c.delete(pos.get(1), cl)); break;
                case "owners": System.out.println(c.owners(pos.get(1))); break;
                case "status": System.out.println(c.status()); break;
                default:       System.out.println(c.raw(String.join(" ", pos)));
            }
        }
    }
}
