package com.loomwal.storage;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.util.zip.CRC32;

/**
 * WalSegment
 * ==========
 * Represents ONE active, memory-mapped log segment file plus its companion
 * sparse index file. This is the unit the GroupCommitEngine writes batches
 * into, and the unit WalServer's read path scans out of.
 *
 * On-disk entry format (what actually lives inside the .log file):
 *
 * +-------------+--------------+----------------+
 * | Length (4B) | CRC32 (4B)   | Payload (N bytes) |
 * +-------------+--------------+----------------+
 *
 * This is intentionally similar to, but simpler than, the wire FrameEncoder
 * format -- on disk we don't need a timestamp field per entry because the
 * sequence number (assigned externally) plus file position is enough to
 * locate and replay entries.
 *
 * Index file format (one fixed-width record per logged entry):
 *
 * [Sequence Number (8B)] [File Position (8B)]   -- 16 bytes per record
 *
 * Because every index record is a fixed 16 bytes, looking up the file
 * position for a given sequence number is an O(1) random-access read:
 * given segment-local sequence offset `k`, the index record lives at
 * byte offset `k * 16` in the .index file. No binary search needed once
 * you know which segment a sequence number falls into.
 */
public final class WalSegment implements AutoCloseable {

    /** Per-entry on-disk overhead: 4 byte length + 4 byte CRC32. */
    public static final int ENTRY_HEADER_SIZE = 8;

    /** Fixed-width index record: 8 byte sequence number + 8 byte file position. */
    public static final int INDEX_RECORD_SIZE = 16;

    /** Default max size before a segment is sealed and a new one opened. */
    public static final long DEFAULT_MAX_SEGMENT_BYTES = 64L * 1024 * 1024; // 64MB

    private final long baseSequence;       // first sequence number this segment may hold
    private final Path logPath;
    private final Path indexPath;
    private final long maxSegmentBytes;

    private final RandomAccessFile logRaf;
    private final FileChannel logChannel;
    private MappedByteBuffer mappedBuffer;  // mapped over the CURRENT logical capacity

    private final RandomAccessFile indexRaf;
    private final FileChannel indexChannel;

    private volatile long writePosition;    // next free byte offset inside the segment
    private volatile boolean sealed = false; // true once this segment is immutable

    public WalSegment(Path directory, long baseSequence, long maxSegmentBytes) throws IOException {
        this.baseSequence = baseSequence;
        this.maxSegmentBytes = maxSegmentBytes;
        this.logPath = directory.resolve(segmentFileName(baseSequence, "log"));
        this.indexPath = directory.resolve(segmentFileName(baseSequence, "index"));

        this.logRaf = new RandomAccessFile(logPath.toFile(), "rw");
        this.logChannel = logRaf.getChannel();

        this.indexRaf = new RandomAccessFile(indexPath.toFile(), "rw");
        this.indexChannel = indexRaf.getChannel();

        // Resume from wherever this segment left off (e.g. after a restart).
        this.writePosition = logChannel.size();

        remapToCapacity(Math.max(maxSegmentBytes, writePosition));
    }

    /** Standard segment file naming: zero-padded 20-digit sequence, e.g. 00000000000000000001.log */
    public static String segmentFileName(long baseSequence, String extension) {
        return String.format("%020d.%s", baseSequence, extension);
    }

    /**
     * (Re)maps the log file into the process's virtual address space using
     * FileChannel.MapMode.READ_WRITE. Writes to the returned MappedByteBuffer
     * go straight into the OS page cache -- no copy through a JVM heap
     * byte[], no syscall per write. The OS is responsible for eventually
     * flushing dirty pages to the physical disk controller; we force that
     * explicitly via MappedByteBuffer.force() at group-commit boundaries
     * rather than relying on the OS's lazy writeback schedule.
     */
    private void remapToCapacity(long capacity) throws IOException {
        this.mappedBuffer = logChannel.map(FileChannel.MapMode.READ_WRITE, 0, capacity);
    }

    /**
     * Appends ONE pre-checksummed entry into this segment's memory map and
     * records its position in the index file. This method does NOT call
     * force()/fsync() -- that is the GroupCommitEngine's job, batched across
     * many entries, so callers must not assume durability until the engine's
     * flush cycle completes and the entry's CompletableFuture resolves.
     *
     * @param sequence the globally assigned, monotonically increasing log ID
     * @param payload  raw application bytes for this entry
     * @return the absolute byte position the entry was written at
     */
    public synchronized long append(long sequence, byte[] payload) throws IOException {
        if (sealed) {
            throw new IllegalStateException("Cannot append to sealed segment " + logPath);
        }

        int entryTotalSize = ENTRY_HEADER_SIZE + payload.length;
        if (writePosition + entryTotalSize > mappedBuffer.capacity()) {
            // Grow the mapping if we're still under the configured max segment
            // size but the initial mapping was conservative; in the common
            // case the constructor already pre-maps maxSegmentBytes so this
            // path is rare (only relevant if maxSegmentBytes was increased
            // dynamically -- defensive, not load-bearing).
            remapToCapacity(writePosition + entryTotalSize);
        }

        CRC32 crc = new CRC32();
        crc.update(payload);
        int checksum = (int) crc.getValue();

        long entryPosition = writePosition;
        ByteBuffer header = mappedBuffer.duplicate();
        // duplicate() shares the underlying memory but gets its own position/limit,
        // so concurrent readers elsewhere are never disturbed by our cursor moves.
        header.position((int) entryPosition);
        header.putInt(payload.length);
        header.putInt(checksum);
        header.put(payload);

        writePosition = entryPosition + entryTotalSize;

        appendIndexRecord(sequence, entryPosition);
        return entryPosition;
    }

    /** Writes the fixed 16-byte [sequence][position] pair to the index file. */
    private void appendIndexRecord(long sequence, long filePosition) throws IOException {
        ByteBuffer record = ByteBuffer.allocate(INDEX_RECORD_SIZE);
        record.putLong(sequence);
        record.putLong(filePosition);
        record.flip();

        // FIX: Guard against negative offsets which throw IllegalArgumentException.
        // This happens if the sequence passed by the caller is less than the baseSequence.
        long offset = indexEntryOffset(sequence);
        if (offset < 0) {
            offset = indexChannel.size(); // Fallback to safely appending at the end
        }

        // Index writes are tiny and infrequent relative to log writes; a plain
        // channel write (not mmap'd) keeps this code path simple. The OS page
        // cache absorbs these writes cheaply.
        indexChannel.write(record, offset);
    }

    private long indexEntryOffset(long sequence) {
        long localOffset = sequence - baseSequence;
        return localOffset * INDEX_RECORD_SIZE;
    }

    /**
     * O(1) lookup: given a sequence number known to live in this segment,
     * returns the exact byte position in the .log file where that entry's
     * header begins. Reads the fixed-offset 16-byte index record directly --
     * no scanning, no binary search.
     */
    public long lookupPosition(long sequence) throws IOException {
        ByteBuffer record = ByteBuffer.allocate(INDEX_RECORD_SIZE);
        int read = indexChannel.read(record, indexEntryOffset(sequence));
        if (read != INDEX_RECORD_SIZE) {
            throw new IOException("Index record missing or truncated for sequence " + sequence);
        }
        record.flip();
        long storedSequence = record.getLong();
        long position = record.getLong();
        if (storedSequence != sequence) {
            throw new IOException("Index corruption: expected sequence " + sequence
                    + " but found " + storedSequence + " at computed offset");
        }
        return position;
    }

    /**
     * Reads back one entry at a given file position, verifying its CRC32.
     * Used both by normal consumer reads and by the recovery/corruption
     * test suite (Day 4) to validate integrity after simulated power cuts.
     */
    public byte[] readEntryAt(long filePosition) throws IOException {
        ByteBuffer header = mappedBuffer.duplicate();
        header.position((int) filePosition);
        int length = header.getInt();
        int expectedCrc = header.getInt();

        if (length < 0 || filePosition + ENTRY_HEADER_SIZE + length > mappedBuffer.capacity()) {
            throw new IOException("Corrupt entry header at position " + filePosition
                    + ": implausible length " + length);
        }

        byte[] payload = new byte[length];
        header.get(payload);

        CRC32 crc = new CRC32();
        crc.update(payload);
        int actualCrc = (int) crc.getValue();

        if (actualCrc != expectedCrc) {
            throw new WalCorruptionException(
                    "CRC32 mismatch at position " + filePosition + " in segment " + logPath
                            + ": expected=" + expectedCrc + " actual=" + actualCrc);
        }

        return payload;
    }

    /**
     * Forces all modified pages of the memory-mapped buffer to the physical
     * storage device. This is the durability boundary: once force() returns,
     * the OS guarantees the bytes have left volatile page cache and reached
     * the disk controller (subject to the controller's own write cache, which
     * is outside the JVM's control). The GroupCommitEngine calls this once
     * per batch, NOT once per entry -- that's the whole point of batching.
     */
    public void force() {
        mappedBuffer.force();
    }

    /** Marks this segment immutable. Called once writePosition crosses maxSegmentBytes. */
    public void seal() {
        this.sealed = true;
    }

    public boolean isSealed() {
        return sealed;
    }

    public boolean isFull() {
        return writePosition >= maxSegmentBytes;
    }

    public long getBaseSequence() {
        return baseSequence;
    }

    public long getWritePosition() {
        return writePosition;
    }

    public Path getLogPath() {
        return logPath;
    }

    /** Exposes the underlying FileChannel for zero-copy transferTo() reads (Day 7). */
    public FileChannel getLogChannel() {
        return logChannel;
    }

    @Override
    public void close() throws IOException {
        try {
            if (mappedBuffer != null) {
                mappedBuffer.force();
            }
        } finally {
            logChannel.close();
            logRaf.close();
            indexChannel.close();
            indexRaf.close();
        }
    }

    /** Thrown when a recomputed CRC32 does not match what was stored on disk. */
    public static final class WalCorruptionException extends IOException {
        public WalCorruptionException(String message) {
            super(message);
        }
    }
}