package dkv;

// Line protocol, shared with the C++ client. One request per line, one response per line,
// connections stay open. Keys can't contain whitespace, values are escaped by Codec so they can
// contain anything.
//
// client:
//   PUT <key> <ONE|QUORUM|ALL> <value>   -> OK <clock> | ERR <reason>
//   GET <key> <cl>                       -> VALUE <clock> <ts> <value> | NOTFOUND | ERR <reason>
//   DEL <key> <cl>                       -> OK <clock> | ERR <reason>
//   OWNERS <key>                         -> OWNERS n1,n2,n3
//   STATUS                               -> STATUS id=n1 keys=42 rf=3 peers=... hints=...
//   PING                                 -> PONG
//   QUIT                                 -> BYE
//
// replica to replica:
//   RPUT <key> <clock> <ts> <V|D> <value> -> OK <clock>
//   RGET <key>                            -> VALUE <clock> <ts> <V|D> <value> | NOTFOUND
//   RDIGEST <peerId>                      -> DIGEST <hash>:<count>
public final class Protocol {

    public static final String OK = "OK";
    public static final String ERR = "ERR";
    public static final String VALUE = "VALUE";
    public static final String NOTFOUND = "NOTFOUND";
    public static final String PONG = "PONG";
    public static final String DIGEST = "DIGEST";

    private Protocol() {}

    public static String err(String reason) { return ERR + " " + reason; }

    public static boolean isOk(String response) { return response != null && response.startsWith(OK); }

    public static void validateKey(String key) {
        if (key == null || key.isEmpty()) throw new IllegalArgumentException("empty key");
        for (int i = 0; i < key.length(); i++) {
            if (Character.isWhitespace(key.charAt(i))) {
                throw new IllegalArgumentException("key must not contain whitespace");
            }
        }
    }
}
