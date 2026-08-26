package dkv;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

// Blocking Java client. Used by the tests and by Cli.
public final class Client implements AutoCloseable {

    private final Socket socket;
    private final BufferedReader in;
    private final BufferedWriter out;

    public Client(String host, int port, int timeoutMs) throws IOException {
        socket = new Socket();
        socket.setTcpNoDelay(true);
        socket.connect(new InetSocketAddress(host, port), timeoutMs);
        socket.setSoTimeout(timeoutMs);
        in = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
        out = new BufferedWriter(new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8));
    }

    public synchronized String raw(String request) throws IOException {
        out.write(request);
        out.write('\n');
        out.flush();
        String line = in.readLine();
        if (line == null) throw new EOFException("server closed the connection");
        return line;
    }

    public String put(String key, String value, ConsistencyLevel cl) throws IOException {
        return raw("PUT " + Codec.escape(key) + " " + cl + " " + Codec.escape(value));
    }

    public String delete(String key, ConsistencyLevel cl) throws IOException {
        return raw("DEL " + Codec.escape(key) + " " + cl);
    }

    // returns the value, or null when the key is absent. Throws on ERR.
    public String get(String key, ConsistencyLevel cl) throws IOException {
        String r = raw("GET " + Codec.escape(key) + " " + cl);
        if (r.startsWith(Protocol.NOTFOUND)) return null;
        if (r.startsWith(Protocol.ERR)) throw new IOException(r);
        String[] p = r.split(" ", 4);
        return p.length < 4 ? "" : Codec.unescape(p[3]);
    }

    public String status() throws IOException { return raw("STATUS"); }

    public String owners(String key) throws IOException { return raw("OWNERS " + Codec.escape(key)); }

    @Override public void close() {
        try { raw("QUIT"); } catch (IOException ignored) { }
        try { socket.close(); } catch (IOException ignored) { }
    }
}
