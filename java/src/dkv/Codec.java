package dkv;

// Escaping and hashing. The C++ client has the same code in cpp/include/dkv/codec.hpp,
// so don't change one without the other.
public final class Codec {
    private Codec() {}

    public static String escape(String s) {
        StringBuilder sb = new StringBuilder(s.length() + 8);
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '\\': sb.append("\\\\"); break;
                case '\n': sb.append("\\n"); break;
                case '\r': sb.append("\\r"); break;
                case '\t': sb.append("\\t"); break;
                default: sb.append(c);
            }
        }
        return sb.toString();
    }

    public static String unescape(String s) {
        StringBuilder sb = new StringBuilder(s.length());
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c != '\\' || i + 1 >= s.length()) {
                sb.append(c);
                continue;
            }
            char n = s.charAt(++i);
            switch (n) {
                case 'n': sb.append('\n'); break;
                case 'r': sb.append('\r'); break;
                case 't': sb.append('\t'); break;
                case '\\': sb.append('\\'); break;
                default: sb.append(n);
            }
        }
        return sb.toString();
    }

    // FNV-1a plus the murmur3 finalizer. FNV on its own is terrible here: the vnode tokens
    // ("n1#0", "n1#1", ...) hash to adjacent values, so every node's tokens end up next to each
    // other on the ring and one node gets half the keyspace. Masked to 63 bits so Java's signed
    // TreeMap and C++'s unsigned std::map order the ring the same way.
    public static long hash64(String s) {
        long h = 0xcbf29ce484222325L;
        byte[] bytes = s.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        for (byte b : bytes) {
            h ^= (b & 0xffL);
            h *= 0x100000001b3L;
        }
        h ^= (h >>> 33);
        h *= 0xff51afd7ed558ccdL;
        h ^= (h >>> 33);
        h *= 0xc4ceb9fe1a85ec53L;
        h ^= (h >>> 33);
        return h & Long.MAX_VALUE;
    }
}
