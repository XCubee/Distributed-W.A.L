package com.loomwal.server;

import com.loomwal.network.FrameEncoder;
import com.loomwal.storage.GroupCommitEngine;
import com.loomwal.storage.SegmentManager;
import com.loomwal.storage.WalSegment;

import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.channels.FileChannel;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * WalServer
 * =========
 * The raw TCP server every client and replication peer connects to.
 *
 * Command bytes (matches Day 1's wire protocol design):
 *   0x01 APPEND     -> payload is a log entry; goes through GroupCommitEngine.
 *   0x02 READ       -> payload is an 8-byte starting sequence number; server
 *                       streams matching entries back via zero-copy transferTo().
 *   0x03 VOTE       -> Raft leader-election RPC (stubbed: always grants vote
 *                       in this prototype -- full Raft consensus is out of
 *                       scope for Part 1).
 *   0x04 HEARTBEAT  -> Leader liveness ping; follower echoes it back.
 *
 * THREAD MODEL TOGGLE (the heart of this whole exercise):
 *
 *   --threads=virtual  -> Executors.newVirtualThreadPerTaskExecutor()
 *       Every accepted connection gets its OWN virtual thread. Virtual
 *       threads are cheap, JVM-scheduled continuations, NOT OS threads.
 *       Tens of thousands of them can exist concurrently because each one
 *       costs a few hundred bytes of heap, not a ~1MB reserved OS stack.
 *       When a virtual thread calls a blocking operation (socket read,
 *       GroupCommitEngine.appendAndAwaitDurable's future.join(), etc.), the
 *       JVM unmounts it from its carrier OS thread instantly. The carrier
 *       thread is immediately free to run a different virtual thread. This
 *       is why a handful of CPU cores can service tens of thousands of
 *       concurrently BLOCKED connections without exhausting OS resources.
 *
 *   --threads=platform -> Executors.newFixedThreadPool(800)
 *       The legacy comparison model. Exactly 800 OS threads exist, full
 *       stop. The 801st concurrent connection's task simply queues and
 *       waits its turn -- even though it's not doing any real CPU work,
 *       it cannot make progress until an OS thread frees up. This is the
 *       baseline LoadGenerator measures against to demonstrate Loom's win.
 */
public final class WalServer implements AutoCloseable {

    public enum ThreadModel { VIRTUAL, PLATFORM }

    private static final Logger log = Logger.getLogger(WalServer.class.getName());

    private static final byte CMD_APPEND = 0x01;
    private static final byte CMD_READ = 0x02;
    private static final byte CMD_VOTE = 0x03;
    private static final byte CMD_HEARTBEAT = 0x04;

    private final int port;
    private final ThreadModel threadModel;
    private final SegmentManager segmentManager;
    private final GroupCommitEngine commitEngine;

    private ServerSocket serverSocket;
    private ExecutorService executor;
    private final AtomicBoolean running = new AtomicBoolean(false);

    public WalServer(int port, ThreadModel threadModel, SegmentManager segmentManager, GroupCommitEngine commitEngine) {
        this.port = port;
        this.threadModel = threadModel;
        this.segmentManager = segmentManager;
        this.commitEngine = commitEngine;
    }

    public void start() throws IOException {
        this.serverSocket = new ServerSocket(port);
        this.executor = switch (threadModel) {
            // --- VIRTUAL THREAD MODE -----------------------------------
            // Unbounded factory: there is no pool size limit because each
            // virtual thread is so cheap that "bounding" them defeats the
            // purpose. Backpressure, if needed, belongs at a higher layer
            // (e.g. the GroupCommitEngine's queue, or OS socket backlog),
            // not at thread-creation time.
            case VIRTUAL -> Executors.newVirtualThreadPerTaskExecutor();

            // --- PLATFORM THREAD MODE (legacy baseline) -----------------
            // Hard cap of 800 real OS threads. Each one reserves a full
            // native stack (~1MB default) whether it's busy or idle. This
            // is the classic "thread-per-connection" model that virtual
            // threads were designed to replace for I/O-bound workloads.
            case PLATFORM -> Executors.newFixedThreadPool(800);
        };

        running.set(true);
        log.info("WalServer listening on port " + port + " using " + threadModel + " thread model");

        // The accept loop itself runs on the calling (platform) thread --
        // accepting connections is cheap and infrequent relative to the
        // per-connection handling work, so it doesn't need virtualization.
        while (running.get()) {
            try {
                Socket clientSocket = serverSocket.accept();
                clientSocket.setTcpNoDelay(true);
                // Submit the entire connection lifecycle to the executor.
                // In VIRTUAL mode, this line is the only place a virtual
                // thread gets created -- one per connection, exactly as
                // Day 5 specifies.
                executor.submit(() -> handleConnection(clientSocket));
            } catch (IOException e) {
                if (running.get()) {
                    log.log(Level.WARNING, "Accept loop error", e);
                }
                // If running is false, this exception is the expected
                // result of closing serverSocket during shutdown.
            }
        }
    }

    /**
     * Full lifecycle of one client/peer connection. Runs entirely on
     * whatever thread the executor handed us (virtual or platform).
     *
     * Every blocking call inside this method -- socket reads, the
     * GroupCommitEngine future join, the zero-copy transfer -- is a
     * natural park point. On a virtual thread, none of these tie up an
     * OS thread while waiting; on a platform thread, every one of them
     * occupies a full OS thread for the duration.
     */
    private void handleConnection(Socket socket) {
        try (socket;
             InputStream rawIn = socket.getInputStream();
             OutputStream rawOut = socket.getOutputStream()) {

            // A single connection may carry multiple sequential frames
            // (e.g. a replication link sending entry after entry), so we
            // loop until the peer closes the stream.
            while (true) {
                FrameEncoder.Frame frame = FrameEncoder.readFrame(rawIn);
                if (frame == null) {
                    break; // Clean disconnect.
                }

                byte[] payload = frame.payload();
                if (payload.length < 1) {
                    log.warning("Received empty frame payload from " + socket.getRemoteSocketAddress());
                    continue;
                }

                byte commandType = payload[0];
                byte[] body = java.util.Arrays.copyOfRange(payload, 1, payload.length);

                switch (commandType) {
                    case CMD_APPEND -> handleAppend(body, rawOut);
                    case CMD_READ -> handleRead(body, socket, rawOut);
                    case CMD_VOTE -> handleVote(body, rawOut);
                    case CMD_HEARTBEAT -> handleHeartbeat(body, rawOut);
                    default -> log.warning("Unknown command type: 0x" + Integer.toHexString(commandType));
                }
            }
        } catch (IOException e) {
            // Broken pipe / reset connections are routine in a server
            // handling thousands of transient clients -- log at low
            // severity rather than treating every disconnect as an error.
            log.log(Level.FINE, "Connection closed: " + e.getMessage());
        }
    }

    /**
     * CMD_APPEND: hands the entry to GroupCommitEngine and blocks (parks,
     * if on a virtual thread) until it is durably flushed, then replies
     * with the assigned sequence number.
     */
    private void handleAppend(byte[] entryPayload, OutputStream rawOut) throws IOException {
        // THIS is the park point Day 6 describes: thousands of virtual
        // threads call appendAndAwaitDurable() "simultaneously", but only
        // one background platform thread ever touches the disk. Each
        // virtual thread here is suspended cheaply until its batch flushes.
        long assignedSequence = commitEngine.appendAndAwaitDurable(entryPayload);

        byte[] response = java.nio.ByteBuffer.allocate(8).putLong(assignedSequence).array();
        FrameEncoder.writeFrame(rawOut, response);
    }

    /**
     * CMD_READ: payload is an 8-byte starting sequence number. Locates the
     * entry via the segment's O(1) index lookup, then streams from that
     * point to the end of the segment using FileChannel.transferTo() --
     * a ZERO-COPY transfer straight from the OS page cache to the socket's
     * underlying file descriptor, never passing through JVM heap memory.
     */
    private void handleRead(byte[] body, Socket socket, OutputStream rawOut) throws IOException {
        if (body.length < 8) {
            throw new IOException("READ command requires an 8-byte starting sequence number");
        }
        long startSequence = java.nio.ByteBuffer.wrap(body).getLong();

        WalSegment segment = segmentManager.findSegmentFor(startSequence);
        long startPosition = segment.lookupPosition(startSequence);

        FileChannel sourceChannel = segment.getLogChannel();
        long remaining = segment.getWritePosition() - startPosition;

        // Zero-copy: the kernel moves bytes from the page-cache-backed file
        // directly to the socket's send buffer. The JVM application heap
        // never sees these bytes, which is exactly what Day 7 calls for.
        java.nio.channels.WritableByteChannel destChannel = java.nio.channels.Channels.newChannel(rawOut);
        long position = startPosition;
        while (remaining > 0) {
            long transferred = sourceChannel.transferTo(position, remaining, destChannel);
            if (transferred <= 0) {
                break; // Defensive: avoid a tight spin loop if transferTo stalls.
            }
            position += transferred;
            remaining -= transferred;
        }
    }

    /**
     * CMD_VOTE: Raft RequestVote RPC stub. Real leader-election consensus
     * (term comparison, log-completeness checks, majority counting) is
     * intentionally out of scope for this storage/networking-focused
     * prototype -- this just proves the wire format round-trips correctly.
     * Always grants the vote.
     */
    private void handleVote(byte[] body, OutputStream rawOut) throws IOException {
        byte[] response = { 0x01 }; // vote granted
        FrameEncoder.writeFrame(rawOut, response);
    }

    /** CMD_HEARTBEAT: simple liveness echo used by the leader to detect dead followers. */
    private void handleHeartbeat(byte[] body, OutputStream rawOut) throws IOException {
        FrameEncoder.writeFrame(rawOut, body); // echo back unchanged
    }

    @Override
    public void close() throws IOException {
        running.set(false);
        if (serverSocket != null) {
            serverSocket.close();
        }
        if (executor != null) {
            executor.shutdown();
        }
    }
}
