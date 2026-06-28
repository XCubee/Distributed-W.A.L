package com.loomwal.storage;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.NavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * SegmentManager
 * ==============
 * Owns the full set of segment files for one node's WAL directory:
 *   - Allocates monotonically increasing 64-bit sequence numbers (atomic).
 *   - Decides when the active segment is full and rolls over to a new one.
 *   - Indexes all known segments by their base sequence so reads can find
 *     "which segment holds sequence number X" in O(log n) via a skip-list
 *     navigable map (effectively O(1) in practice since segment count is
 *     small -- dozens to low thousands, not millions).
 *
 * Concurrency model: append() is called from the single GroupCommitEngine
 * background thread ONLY (never from virtual threads directly), so segment
 * rollover does not need to be lock-free -- a simple synchronized block
 * is more than fast enough given it happens at most once per ~64MB of data.
 */
public final class SegmentManager implements AutoCloseable {

    private final Path directory;
    private final long maxSegmentBytes;

    /** Maps baseSequence -> segment, ordered, so floorEntry() finds the right segment for any sequence. */
    private final NavigableMap<Long, WalSegment> segments = new ConcurrentSkipListMap<>();

    private volatile WalSegment activeSegment;

    /** The single source of truth for "what sequence number does the next entry get". */
    private final AtomicLong sequenceCounter;

    public SegmentManager(Path directory) throws IOException {
        this(directory, WalSegment.DEFAULT_MAX_SEGMENT_BYTES);
    }

    public SegmentManager(Path directory, long maxSegmentBytes) throws IOException {
        this.directory = directory;
        this.maxSegmentBytes = maxSegmentBytes;
        Files.createDirectories(directory);

        long resumeSequence = recoverExistingSegments();
        this.sequenceCounter = new AtomicLong(resumeSequence);

        if (activeSegment == null) {
            activeSegment = openNewSegment(0L);
        }
    }

    /**
     * Scans the WAL directory for existing *.log files left over from a
     * previous run, opens each as a WalSegment, and figures out where to
     * resume sequence numbering from. Returns the next sequence number to
     * hand out.
     */
    private long recoverExistingSegments() throws IOException {
        if (!Files.exists(directory)) {
            return 0L;
        }

        long maxBaseSeen = -1;
        try (var stream = Files.list(directory)) {
            var logFiles = stream
                    .filter(p -> p.toString().endsWith(".log"))
                    .sorted()
                    .toList();

            for (Path logFile : logFiles) {
                String fileName = logFile.getFileName().toString();
                long base = Long.parseLong(fileName.substring(0, fileName.indexOf('.')));
                WalSegment segment = new WalSegment(directory, base, maxSegmentBytes);
                segments.put(base, segment);
                maxBaseSeen = Math.max(maxBaseSeen, base);
            }
        }

        if (maxBaseSeen < 0) {
            return 0L;
        }

        WalSegment lastSegment = segments.get(maxBaseSeen);
        // The most recently written segment becomes active again, UNLESS it
        // was already at capacity, in which case we seal it and a fresh
        // segment will be opened by the caller.
        if (lastSegment.isFull()) {
            lastSegment.seal();
            long nextBase = maxBaseSeen + (lastSegment.getWritePosition() / WalSegment.ENTRY_HEADER_SIZE) + 1;
            return estimateNextSequence(lastSegment);
        } else {
            activeSegment = lastSegment;
            return estimateNextSequence(lastSegment);
        }
    }

    /**
     * Best-effort reconstruction of "next sequence number" after a restart by
     * reading the tail of the segment's index file. In a production system
     * this would be backed by a dedicated metadata/manifest file; for this
     * prototype we derive it from the index record count, which is exact as
     * long as the index and log files are consistent (validated by CRC32
     * during recovery reads).
     */
    private long estimateNextSequence(WalSegment segment) throws IOException {
        long indexFileSize = Files.size(segmentIndexPath(segment));
        long recordCount = indexFileSize / WalSegment.INDEX_RECORD_SIZE;
        return segment.getBaseSequence() + recordCount;
    }

    private Path segmentIndexPath(WalSegment segment) {
        return directory.resolve(WalSegment.segmentFileName(segment.getBaseSequence(), "index"));
    }

    /** Atomically allocates the next 64-bit log sequence number. Thread-safe, lock-free. */
    public long nextSequence() {
        return sequenceCounter.getAndIncrement();
    }

    /**
     * Appends an entry to the currently active segment, rolling over to a
     * brand-new segment first if the active one is full. Called exclusively
     * by GroupCommitEngine's background flush thread.
     */
    public synchronized long append(long sequence, byte[] payload) throws IOException {
        if (activeSegment.isFull()) {
            rollover();
        }
        return activeSegment.append(sequence, payload);
    }

    private void rollover() throws IOException {
        activeSegment.seal();
        long newBase = sequenceCounter.get(); // next sequence becomes the new segment's base
        activeSegment = openNewSegment(newBase);
    }

    private WalSegment openNewSegment(long baseSequence) throws IOException {
        WalSegment segment = new WalSegment(directory, baseSequence, maxSegmentBytes);
        segments.put(baseSequence, segment);
        return segment;
    }

    /**
     * Finds the segment that contains a given sequence number, using
     * floorEntry on the base-sequence-sorted map: the correct segment is
     * the one with the largest base sequence that is still <= target.
     */
    public WalSegment findSegmentFor(long sequence) {
        var entry = segments.floorEntry(sequence);
        if (entry == null) {
            throw new IllegalArgumentException("No segment found for sequence " + sequence);
        }
        return entry.getValue();
    }

    public WalSegment getActiveSegment() {
        return activeSegment;
    }

    public long currentSequence() {
        return sequenceCounter.get();
    }

    @Override
    public void close() throws IOException {
        IOException firstError = null;
        for (WalSegment segment : segments.values()) {
            try {
                segment.close();
            } catch (IOException e) {
                if (firstError == null) {
                    firstError = e;
                } else {
                    firstError.addSuppressed(e);
                }
            }
        }
        if (firstError != null) {
            throw firstError;
        }
    }
}
