package com.loomwal.network;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.zip.CRC32;

/**
 * FrameEncoder
 * ============
 * Implements the custom TCP binary framing protocol used by every component
 * in this system (leader<->follower replication, client<->leader RPCs).
 *
 * Wire format (all integers BIG ENDIAN, network byte order):
 *
 *   +------------------+------------------+------------------+------------------+
 *   | TotalLength (4B) | CRC32 (4B)       | Timestamp (8B)   | Payload (N bytes)|
 *   +------------------+------------------+------------------+------------------+
 *
 *   - TotalLength : length of (Timestamp + Payload), i.e. everything AFTER the
 *                   CRC32 field. This lets a reader allocate exactly the right
 *                   buffer before reading the rest of the frame.
 *   - CRC32       : checksum computed over (Timestamp bytes + Payload bytes).
 *                   Computed BEFORE the frame is written, and re-verified by
 *                   every reader BEFORE the payload is trusted/applied.
 *   - Timestamp   : epoch millis at encode time. Useful for replication lag
 *                   metrics and as a tie-breaker/debugging aid.
 *   - Payload     : raw application bytes (Raft metadata, log entry, ack, etc).
 *
 * Design rationale:
 *   - We avoid Java serialization entirely (no Serializable, no ObjectStream)
 *     because it is slow, version-fragile, and leaks class metadata onto the
 *     wire. A fixed binary header is constant-time to parse and has zero
 *     reflection overhead -- critical on the hot path where thousands of
 *     virtual threads decode frames concurrently.
 *   - CRC32 is computed over Timestamp+Payload (NOT over TotalLength itself),
 *     mirroring exactly what gets persisted to the WAL segment, so the same
 *     checksum can be reused for on-disk integrity checks in Day 4's design.
 */
public final class FrameEncoder {

    /** 4 (length) + 4 (crc32) + 8 (timestamp) = fixed header size in bytes. */
    public static final int HEADER_LENGTH = 4 + 4 + 8;

    /** Sanity ceiling to refuse to allocate absurd buffers on a corrupt/malicious stream. */
    public static final int MAX_FRAME_BYTES = 64 * 1024 * 1024; // 64MB

    private FrameEncoder() {
        // Static utility class -- no instances.
    }

    /**
     * Immutable decoded frame. Records give us a free constructor,
     * equals/hashCode, and toString with zero boilerplate.
     */
    public record Frame(long timestamp, byte[] payload) {

        /**
         * Encodes this frame to the exact byte[] that should be written to a
         * socket or a memory-mapped WAL segment.
         *
         * Layout produced: [TotalLength][CRC32][Timestamp][Payload]
         */
        public byte[] encode() {
            int bodyLength = 8 + payload.length; // timestamp + payload
            ByteBuffer body = ByteBuffer.allocate(bodyLength).order(ByteOrder.BIG_ENDIAN);
            body.putLong(timestamp);
            body.put(payload);

            CRC32 crc = new CRC32();
            crc.update(body.array(), 0, bodyLength);
            long checksum = crc.getValue(); // CRC32 is unsigned 32-bit; stored in a long

            ByteBuffer frame = ByteBuffer.allocate(HEADER_LENGTH + payload.length)
                    .order(ByteOrder.BIG_ENDIAN);
            frame.putInt(bodyLength);
            frame.putInt((int) checksum); // truncate to 4 bytes; bit pattern is what matters
            frame.put(body.array());
            return frame.array();
        }
    }

    /**
     * Writes a frame directly to an OutputStream (used by PersistentReplicator
     * and simple client connections that are not yet on the group-commit path).
     */
    public static void writeFrame(OutputStream out, byte[] payload) throws IOException {
        Frame frame = new Frame(System.currentTimeMillis(), payload);
        out.write(frame.encode());
        out.flush();
    }

    /**
     * Blocking, virtual-thread-friendly frame reader.
     *
     * IMPORTANT: this method calls InputStream.read(), which is a BLOCKING
     * call. On a virtual thread, when the underlying socket has no data yet,
     * the carrier (OS) thread is released back to the scheduler and the
     * virtual thread "parks" cheaply in JVM-managed memory -- it does NOT
     * tie up a 1MB OS thread stack the way a platform thread would.
     * This is the single biggest reason this server can handle tens of
     * thousands of idle-but-connected clients with only a handful of
     * carrier threads underneath.
     *
     * @return decoded Frame, or null if the stream was closed cleanly
     *         before a new frame began (EOF at a frame boundary).
     * @throws IOException on malformed frame, checksum mismatch, or I/O error.
     */
    public static Frame readFrame(InputStream in) throws IOException {
        byte[] lengthAndCrc = readExactly(in, 8, true);
        if (lengthAndCrc == null) {
            return null; // Clean EOF before any new frame started.
        }

        ByteBuffer headerBuf = ByteBuffer.wrap(lengthAndCrc).order(ByteOrder.BIG_ENDIAN);
        int totalLength = headerBuf.getInt();
        int expectedCrc = headerBuf.getInt();

        if (totalLength < 8 || totalLength > MAX_FRAME_BYTES) {
            throw new IOException("Malformed frame: TotalLength out of bounds (" + totalLength + ")");
        }

        // body = timestamp(8) + payload(totalLength - 8)
        byte[] body = readExactly(in, totalLength, false);
        if (body == null) {
            throw new IOException("Connection closed mid-frame: expected " + totalLength + " more bytes");
        }

        CRC32 crc = new CRC32();
        crc.update(body, 0, body.length);
        int actualCrc = (int) crc.getValue();

        if (actualCrc != expectedCrc) {
            // This is the wire-level twin of the on-disk corruption check in
            // the storage engine: never trust bytes whose checksum doesn't match.
            throw new IOException("CRC32 mismatch: expected=" + expectedCrc + " actual=" + actualCrc
                    + " -- frame rejected, possible network corruption or tampering");
        }

        ByteBuffer bodyBuf = ByteBuffer.wrap(body).order(ByteOrder.BIG_ENDIAN);
        long timestamp = bodyBuf.getLong();
        byte[] payload = new byte[body.length - 8];
        bodyBuf.get(payload);

        return new Frame(timestamp, payload);
    }

    /**
     * Reads exactly {@code n} bytes from the stream, blocking as needed.
     *
     * @param allowCleanEof if true, returns null when EOF happens on the FIRST
     *                      read attempt (i.e., no frame was in flight at all).
     *                      If EOF happens mid-read after some bytes were
     *                      already consumed, that is always an error -- a
     *                      truncated frame, never a "clean" shutdown.
     */
    private static byte[] readExactly(InputStream in, int n, boolean allowCleanEof) throws IOException {
        byte[] buf = new byte[n];
        int read = 0;
        while (read < n) {
            int r = in.read(buf, read, n - read);
            if (r == -1) {
                if (read == 0 && allowCleanEof) {
                    return null;
                }
                throw new IOException("Unexpected EOF after reading " + read + "/" + n + " bytes");
            }
            read += r;
        }
        return buf;
    }

    /**
     * Standalone checksum helper, reused by the storage engine so that the
     * exact same algorithm protects data both on the wire and on disk.
     */
    public static int crc32Of(byte[] data) {
        CRC32 crc = new CRC32();
        crc.update(data);
        return (int) crc.getValue();
    }
}
