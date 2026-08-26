package dkv;

// Prints routing decisions. The C++ build prints the same thing (cpp/src/ringdump.cpp)
// and scripts/cross_check.sh diffs them.
//
// usage: java -cp build/java dkv.RingDump <nodes csv> <rf> <numKeys>
public final class RingDump {

    public static void main(String[] args) {
        String nodes = args.length > 0 ? args[0] : "n1,n2,n3";
        int rf = args.length > 1 ? Integer.parseInt(args[1]) : 3;
        int keys = args.length > 2 ? Integer.parseInt(args[2]) : 32;

        ConsistentHashRing ring = new ConsistentHashRing();
        for (String n : nodes.split(",")) ring.add(n.trim());

        for (int i = 0; i < keys; i++) {
            String key = "key" + i;
            System.out.println(key + " " + Codec.hash64(key) + " "
                    + String.join(",", ring.preferenceList(key, rf)));
        }
        for (java.util.Map.Entry<String, Integer> e : ring.tokenCounts().entrySet()) {
            System.out.println("# tokens " + e.getKey() + " " + e.getValue());
        }
    }
}
