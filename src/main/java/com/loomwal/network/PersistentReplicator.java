package com.loomwal.network;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.concurrent.locks.ReentrantLock;

/**
 * PersistentReplicator
 * =====================
 * Lives on the LEADER. Maintains ONE long-lived TCP socket to a single
 * Follower for the lifetime of the leader's term (or until the connection
 * breaks and is re-established).
 *
 * Why persistent rather than connect-per-entry:
 *   - TCP handshake + TLS (if added later) cost is paid once, not per entry.
 *   - Keeps a single ordered byte stream, so frames naturally arrive at the
 *     follower in the exact order they were sent -- no need to carry extra
 *     sequencing logic at the transport layer.
 *
 * Replication is SYNCHRONOUS from this class's point of view: replicate()
 * blocks the calling thread until the follower's boolean acknowledgment
 * frame is read back. Callers running on virtual threads pay almost nothing
 * for this blocking call (cheap park); callers on platform threads would pay
 * the full round-trip latency directly. In this codebase, replicate() is
 * always invoked from a virtual thread (per-connection handler), so the
 * leader can fan out to many followers concurrently without needing a large
 * platform thread pool for replication alone.
 *
 * Thread-safety: a single ReentrantLock serializes access to the socket
 * streams, because TCP is a byte stream, not a message queue -- two threads
 * writing frames concurrently without coordination would interleave bytes
 * and corrupt the stream. If true pipelining is needed later, this should
 * be replaced with a request-id-tagged async protocol; out of scope here.
 */
public final class PersistentReplicator implements AutoCloseable {

    private final InetSocketAddress followerAddress;
    private final ReentrantLock ioLock = new ReentrantLock();
    private final int connectTimeoutMillis;
    private final int socketTimeoutMillis;

    private volatile Socket socket;
    private volatile DataOutputStream out;
    private volatile DataInputStream in;

    public PersistentReplicator(InetSocketAddress followerAddress) {
        this(followerAddress, 5_000, 10_000);
    }

    public PersistentReplicator(InetSocketAddress followerAddress, int connectTimeoutMillis, int socketTimeoutMillis) {
        this.followerAddress = followerAddress;
        this.connectTimeoutMillis = connectTimeoutMillis;
        this.socketTimeoutMillis = socketTimeoutMillis;
    }

    /** Establishes the persistent connection. Safe to call again after a detected failure to reconnect. */
    public synchronized void connect() throws IOException {
        closeQuietly();
        Socket newSocket = new Socket();
        newSocket.connect(followerAddress, connectTimeoutMillis);
        newSocket.setSoTimeout(socketTimeoutMillis);
        // Disable Nagle's algorithm: we want each frame to hit the wire
        // immediately rather than waiting for more bytes to coalesce.
        // Replication latency matters far more than the tiny extra packet
        // overhead this introduces.
        newSocket.setTcpNoDelay(true);

        this.socket = newSocket;
        this.out = new DataOutputStream(newSocket.getOutputStream());
        this.in = new DataInputStream(newSocket.getInputStream());
    }

    /**
     * Streams a single binary frame to the follower and blocks (the calling
     * virtual thread parks) until a boolean acknowledgment frame comes back.
     *
     * @param payload the raw log entry bytes (already CRC32-able by FrameEncoder)
     * @return true if the follower acknowledged successful, durable application
     *         of the entry; false if the follower explicitly rejected it.
     * @throws IOException if the connection is broken; caller is responsible
     *         for calling connect() again and retrying (simple at-least-once
     *         semantics -- full Raft-style retry/backoff is a later phase).
     */
    public boolean replicate(byte[] payload) throws IOException {
        ioLock.lock();
        try {
            ensureConnected();
            FrameEncoder.writeFrame(out, payload);

            // Block waiting for the ack frame. On a virtual thread this is a
            // cheap park; the carrier thread is freed while we wait on what
            // may be a slow follower or a slow network link.
            FrameEncoder.Frame ackFrame = FrameEncoder.readFrame(in);
            if (ackFrame == null) {
                throw new IOException("Follower closed connection before acknowledging");
            }
            return ackFrame.payload().length > 0 && ackFrame.payload()[0] == 0x01;
        } finally {
            ioLock.unlock();
        }
    }

    private void ensureConnected() throws IOException {
        if (socket == null || socket.isClosed() || !socket.isConnected()) {
            connect();
        }
    }

    private void closeQuietly() {
        try {
            if (socket != null) {
                socket.close();
            }
        } catch (IOException ignored) {
            // Best-effort cleanup before reconnecting.
        }
    }

    public InetSocketAddress getFollowerAddress() {
        return followerAddress;
    }

    @Override
    public void close() {
        ioLock.lock();
        try {
            closeQuietly();
        } finally {
            ioLock.unlock();
        }
    }
}
