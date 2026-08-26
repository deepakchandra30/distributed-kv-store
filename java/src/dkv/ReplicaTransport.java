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
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

// Node to node RPC. Connections are pooled per peer; calls addressed to ourselves skip
// the network entirely.
public final class ReplicaTransport implements AutoCloseable {

    private static final int POOL_PER_NODE = 8;

    private static final class Conn {
        final Socket socket;
        final BufferedReader in;
        final BufferedWriter out;
        Conn(Socket s) throws IOException {
            this.socket = s;
            this.in = new BufferedReader(new InputStreamReader(s.getInputStream(), StandardCharsets.UTF_8));
            this.out = new BufferedWriter(new OutputStreamWriter(s.getOutputStream(), StandardCharsets.UTF_8));
        }
        void quietClose() { try { socket.close(); } catch (IOException ignored) { } }
    }

    private final ClusterMap cluster;
    private final InternalOps local;
    private final int timeoutMs;
    private final Map<String, Deque<Conn>> pools = new ConcurrentHashMap<>();
    private volatile boolean closed;

    public ReplicaTransport(ClusterMap cluster, InternalOps local, int timeoutMs) {
        this.cluster = cluster;
        this.local = local;
        this.timeoutMs = timeoutMs;
    }

    public String rpc(String nodeId, String request) throws IOException {
        if (nodeId.equals(cluster.selfId())) return local.handle(request);
        Conn c = borrow(nodeId);
        try {
            c.out.write(request);
            c.out.write('\n');
            c.out.flush();
            String response = c.in.readLine();
            if (response == null) throw new EOFException("peer " + nodeId + " closed the connection");
            release(nodeId, c);
            return response;
        } catch (IOException e) {
            c.quietClose();
            throw e;
        }
    }

    // same as rpc() but null instead of an exception, which is what the fan out wants
    public String rpcQuiet(String nodeId, String request) {
        try {
            return rpc(nodeId, request);
        } catch (IOException e) {
            Log.debug(cluster.selfId() + " rpc", nodeId + " failed: " + e);
            return null;
        }
    }

    private Conn borrow(String nodeId) throws IOException {
        Deque<Conn> pool = pools.computeIfAbsent(nodeId, k -> new ArrayDeque<>());
        synchronized (pool) {
            Conn c = pool.poll();
            if (c != null && !c.socket.isClosed() && c.socket.isConnected()) return c;
        }
        ClusterMap.Address a = cluster.address(nodeId);
        if (a == null) throw new IOException("unknown node " + nodeId);
        Socket s = new Socket();
        s.setTcpNoDelay(true);
        s.setSoTimeout(timeoutMs);
        s.connect(new InetSocketAddress(a.host, a.port), timeoutMs);
        return new Conn(s);
    }

    private void release(String nodeId, Conn c) {
        if (closed) { c.quietClose(); return; }
        Deque<Conn> pool = pools.computeIfAbsent(nodeId, k -> new ArrayDeque<>());
        synchronized (pool) {
            if (pool.size() >= POOL_PER_NODE) { c.quietClose(); return; }
            pool.push(c);
        }
    }

    @Override public void close() {
        closed = true;
        for (Deque<Conn> pool : pools.values()) {
            synchronized (pool) {
                for (Conn c : pool) c.quietClose();
                pool.clear();
            }
        }
    }
}
