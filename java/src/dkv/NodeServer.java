package dkv;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;

// TCP front end. Accept loop plus a pool of connection handlers, persistent connections.
// Handlers and the coordinator's fan out use different pools - sharing one deadlocks as
// soon as every thread is waiting on a peer.
public final class NodeServer implements AutoCloseable {

    private final NodeConfig cfg;
    private final Coordinator coordinator;
    private final InternalOps internal;
    private final ExecutorService handlers =
            Executors.newCachedThreadPool(r -> {
                Thread t = new Thread(r, "dkv-conn");
                t.setDaemon(true);
                return t;
            });
    private final java.util.Set<Socket> live = java.util.concurrent.ConcurrentHashMap.newKeySet();
    private ServerSocket serverSocket;
    private Thread acceptThread;
    private volatile boolean running;
    private final AtomicLong connections = new AtomicLong();

    public NodeServer(NodeConfig cfg, Coordinator coordinator, InternalOps internal) {
        this.cfg = cfg;
        this.coordinator = coordinator;
        this.internal = internal;
    }

    public int port() { return serverSocket == null ? cfg.port : serverSocket.getLocalPort(); }

    public long connectionCount() { return connections.get(); }

    public void start() throws IOException {
        serverSocket = new ServerSocket();
        serverSocket.setReuseAddress(true);
        serverSocket.bind(new InetSocketAddress(cfg.host, cfg.port), 256);
        running = true;
        acceptThread = new Thread(this::acceptLoop, "dkv-accept");
        acceptThread.setDaemon(true);
        acceptThread.start();
        Log.info(cfg.nodeId + " server", "listening on " + cfg.host + ":" + port());
    }

    private void acceptLoop() {
        while (running) {
            try {
                Socket s = serverSocket.accept();
                s.setTcpNoDelay(true);
                connections.incrementAndGet();
                live.add(s);
                handlers.execute(() -> serve(s));
            } catch (SocketException e) {
                if (running) Log.warn(cfg.nodeId + " server", "accept failed: " + e);
                return;
            } catch (IOException e) {
                if (running) Log.warn(cfg.nodeId + " server", "accept failed: " + e);
            }
        }
    }

    private void serve(Socket socket) {
        try (Socket s = socket;
             BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream(), StandardCharsets.UTF_8));
             BufferedWriter out = new BufferedWriter(new OutputStreamWriter(s.getOutputStream(), StandardCharsets.UTF_8))) {
            String line;
            while ((line = in.readLine()) != null) {
                if (line.isEmpty()) continue;
                if (line.equalsIgnoreCase("QUIT")) {
                    out.write("BYE\n");
                    out.flush();
                    return;
                }
                String command = line.split(" ", 2)[0].toUpperCase();
                String response = internal.handles(command) ? internal.handle(line) : coordinator.handleClient(line);
                out.write(response);
                out.write('\n');
                out.flush();
            }
        } catch (IOException e) {
            Log.debug(cfg.nodeId + " server", "connection closed: " + e);
        } catch (RuntimeException e) {
            Log.warn(cfg.nodeId + " server", "handler error: " + e);
        } finally {
            live.remove(socket);
        }
    }

    // closing the sockets by hand matters: a handler sitting in readLine() can't be
    // interrupted, so a "stopped" node kept answering heartbeats and nobody detected the
    // failure. took a while to find that one.
    @Override public void close() {
        running = false;
        try { if (serverSocket != null) serverSocket.close(); } catch (IOException ignored) { }
        for (Socket s : live) {
            try { s.close(); } catch (IOException ignored) { }
        }
        live.clear();
        handlers.shutdownNow();
    }
}
