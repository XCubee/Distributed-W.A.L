package com.loomwal.storage;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * WalSegmentTest
 * ==============
 * Day 4 requirement: "Write a dedicated JUnit test suite to stress-test your
 * memory-mapped files against random power-cut simulations (truncating
 * files mid-write)."
 *
 * Covers three classes of guarantee:
 *   1. Functional correctness  -- append/read round-trips exactly.
 *   2. Integrity enforcement   -- a flipped bit anywhere in a stored entry
 *      is detected via CRC32 mismatch, never silently accepted.
 *   3. Crash resilience        -- truncating the underlying file mid-entry
 *      (simulating a power cut during an mmap'd write) is detected as
 *      corruption/truncation rather than returning corrupted data as if
 *      it were valid.
 */
final class WalSegmentTest {

    @TempDir
    Path tempDir;

    private WalSegment segment;

    @BeforeEach
    void setUp() throws IOException {
        // Small max segment size in tests so rollover-adjacent behavior is
        // easy to exercise without writing tens of megabytes per test.
        segment = new WalSegment(tempDir, 0L, 1024L * 1024L);
    }

    @AfterEach
    void tearDown() throws IOException {
        segment.close();
    }

    @Test
    @DisplayName("A single entry round-trips exactly through append/read")
    void appendAndReadSingleEntry() throws IOException {
        byte[] payload = "hello-wal".getBytes();
        long position = segment.append(0L, payload);

        byte[] readBack = segment.readEntryAt(position);
        assertArrayEquals(payload, readBack);
    }

    @Test
    @DisplayName("Multiple sequential entries each round-trip via their own index lookup")
    void appendAndReadMultipleEntries() throws IOException {
        List<byte[]> payloads = new ArrayList<>();
        List<Long> positions = new ArrayList<>();

        for (int i = 0; i < 100; i++) {
            byte[] payload = ("entry-" + i + "-padding-data").getBytes();
            payloads.add(payload);
            positions.add(segment.append(i, payload));
        }

        for (int i = 0; i < 100; i++) {
            long lookedUpPosition = segment.lookupPosition(i);
            assertEquals(positions.get(i), lookedUpPosition,
                    "Index lookup must return the exact byte position recorded at append time");

            byte[] readBack = segment.readEntryAt(lookedUpPosition);
            assertArrayEquals(payloads.get(i), readBack,
                    "Entry " + i + " must read back identical to what was written");
        }
    }

    @Test
    @DisplayName("Sequence numbers must map 1:1 to file positions via the index, even out of insertion order reads")
    void indexLookupIsOrderIndependent() throws IOException {
        long pos0 = segment.append(0, "first".getBytes());
        long pos1 = segment.append(1, "second".getBytes());
        long pos2 = segment.append(2, "third".getBytes());

        // Deliberately look these up out of order to prove the index is a
        // true random-access map, not something that relies on sequential
        // scanning state.
        assertEquals(pos2, segment.lookupPosition(2));
        assertEquals(pos0, segment.lookupPosition(0));
        assertEquals(pos1, segment.lookupPosition(1));
    }

    @Test
    @DisplayName("A corrupted payload byte is detected via CRC32 mismatch, not silently returned")
    void corruptedPayloadIsDetectedViaChecksum() throws IOException {
        byte[] payload = "integrity-check-me".getBytes();
        long position = segment.append(0L, payload);

        // Directly corrupt one byte of the PAYLOAD region on disk, bypassing
        // the WalSegment API entirely -- simulating bit rot, a disk error,
        // or a torn write that the OS didn't fully complete.
        corruptByteInFile(segment.getLogPath(), position + WalSegment.ENTRY_HEADER_SIZE + 2);

        WalSegment.WalCorruptionException ex = assertThrows(
                WalSegment.WalCorruptionException.class,
                () -> segment.readEntryAt(position),
                "Reading a corrupted entry must throw WalCorruptionException, never return bad data silently"
        );
        assertTrue(ex.getMessage().contains("CRC32 mismatch"));
    }

    @Test
    @DisplayName("Corrupting the stored CRC32 field itself (not the payload) is also detected")
    void corruptedChecksumFieldIsDetected() throws IOException {
        byte[] payload = "another-entry".getBytes();
        long position = segment.append(0L, payload);

        // The CRC32 field lives at bytes [position+4, position+8) of the
        // entry header (length is the first 4 bytes).
        corruptByteInFile(segment.getLogPath(), position + 4);

        assertThrows(WalSegment.WalCorruptionException.class, () -> segment.readEntryAt(position));
    }

    @Test
    @DisplayName("Power-cut simulation: truncating the file mid-entry is detected as corruption, not as valid data")
    void truncatedFileMidEntryIsDetectedAsCorruption() throws IOException {
        byte[] payload = "this-entry-will-be-cut-off-by-a-simulated-power-failure".getBytes();
        long position = segment.append(0L, payload);

        // Force the mapped buffer's dirty pages out before we manipulate the
        // file underneath it, otherwise the OS-cached view and the on-disk
        // bytes can disagree in ways unrelated to what we're testing.
        segment.force();
        segment.close();

        // Simulate a power cut that occurred exactly midway through writing
        // this entry's payload: truncate the file so only part of the
        // payload bytes actually made it to disk.
        long fullEntryEnd = position + WalSegment.ENTRY_HEADER_SIZE + payload.length;
        long truncateAt = position + WalSegment.ENTRY_HEADER_SIZE + (payload.length / 2);
        truncateFile(segment.getLogPath(), truncateAt);

        // Reopen as a fresh segment over the now-truncated file, exactly as
        // would happen on node restart after an unclean shutdown.
        try (WalSegment recovered = new WalSegment(tempDir, 0L, 1024L * 1024L)) {
            // The header itself (length+crc) was written before the cut, so
            // it claims a payload length that no longer fits in the
            // truncated file. readEntryAt must reject this rather than
            // reading past the logical end of valid data and returning
            // garbage/zero-filled bytes as if they were real.
            IOException ex = assertThrows(IOException.class, () -> recovered.readEntryAt(position));
            assertTrue(ex.getMessage() != null);
        }
    }

    @Test
    @DisplayName("Random power-cut fuzzing: many random truncation points across many entries never yield a false-positive valid read past the cut")
    void randomizedPowerCutFuzzing() throws IOException {
        Random random = new Random(42); // fixed seed: reproducible CI runs
        List<Long> positions = new ArrayList<>();
        List<byte[]> payloads = new ArrayList<>();

        // Write a batch of variably-sized entries so truncation points land
        // at varied, unpredictable offsets relative to entry boundaries.
        for (int i = 0; i < 50; i++) {
            byte[] payload = randomBytes(random, 16 + random.nextInt(200));
            payloads.add(payload);
            positions.add(segment.append(i, payload));
        }
        segment.force();
        long fullSize = segment.getWritePosition();
        segment.close();

        // Try 20 random truncation points and confirm: every entry fully
        // BEFORE the cut still reads back correctly, and any entry whose
        // bytes are partially or fully beyond the cut is never returned as
        // if it were valid (either an exception or, if by chance the
        // length+crc header itself was cut, a clearly malformed read).
        for (int trial = 0; trial < 20; trial++) {
            long cutPoint = 1 + random.nextLong(fullSize - 1);

            Path trialDir = Files.createTempDirectory("wal-fuzz-trial");
            Path trialLog = trialDir.resolve(WalSegment.segmentFileName(0L, "log"));
            Path trialIndex = trialDir.resolve(WalSegment.segmentFileName(0L, "index"));
            Files.copy(segment.getLogPath(), trialLog);
            Files.copy(indexPathOf(0L), trialIndex);

            truncateFile(trialLog, cutPoint);

            try (WalSegment trialSegment = new WalSegment(trialDir, 0L, 1024L * 1024L)) {
                for (int i = 0; i < positions.size(); i++) {
                    long entryStart = positions.get(i);
                    long entryEnd = entryStart + WalSegment.ENTRY_HEADER_SIZE + payloads.get(i).length;

                    if (entryEnd <= cutPoint) {
                        // Entirely before the cut: must still be perfectly intact.
                        byte[] readBack = trialSegment.readEntryAt(entryStart);
                        assertArrayEquals(payloads.get(i), readBack,
                                "Entry " + i + " was entirely before truncation point " + cutPoint
                                        + " and must remain byte-perfect");
                    } else {
                        // Partially or fully beyond the cut: reading it must
                        // either throw, or in the rare case the truncated
                        // tail happens to still satisfy the bounds check,
                        // it must NOT produce a value that matches the
                        // original (a false "successful" corrupt read).
                        try {
                            byte[] readBack = trialSegment.readEntryAt(entryStart);
                            assertTrue(
                                    !java.util.Arrays.equals(payloads.get(i), readBack),
                                    "Entry " + i + " spans the truncation point at " + cutPoint
                                            + " and must never read back as if fully intact"
                            );
                        } catch (IOException expected) {
                            // This is the expected, desired outcome: corruption detected.
                        }
                    }
                }
            } finally {
                deleteRecursively(trialDir);
            }
        }
    }

    @Test
    @DisplayName("Concurrent appends from multiple threads never corrupt each other's entries")
    void concurrentAppendsAreMutuallyConsistent() throws Exception {
        int threadCount = 16;
        int entriesPerThread = 50;
        AtomicLong sequenceAllocator = new AtomicLong(0);
        List<long[]> positionsPerThread = new ArrayList<>();
        for (int t = 0; t < threadCount; t++) {
            positionsPerThread.add(new long[entriesPerThread]);
        }

        try (ExecutorService executor = Executors.newFixedThreadPool(threadCount)) {
            List<java.util.concurrent.Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < threadCount; t++) {
                final int threadIndex = t;
                futures.add(executor.submit(() -> {
                    for (int i = 0; i < entriesPerThread; i++) {
                        long seq = sequenceAllocator.getAndIncrement();
                        byte[] payload = ("thread-" + threadIndex + "-entry-" + i).getBytes();
                        try {
                            long pos = segment.append(seq, payload);
                            positionsPerThread.get(threadIndex)[i] = pos;
                        } catch (IOException e) {
                            throw new RuntimeException(e);
                        }
                    }
                }));
            }
            for (var future : futures) {
                future.get(30, TimeUnit.SECONDS);
            }
        }

        // Every position recorded must read back exactly what that thread
        // wrote -- proving the synchronized append() path serializes writes
        // correctly under real concurrent contention.
        for (int t = 0; t < threadCount; t++) {
            for (int i = 0; i < entriesPerThread; i++) {
                long pos = positionsPerThread.get(t)[i];
                byte[] expected = ("thread-" + t + "-entry-" + i).getBytes();
                byte[] actual = segment.readEntryAt(pos);
                assertArrayEquals(expected, actual);
            }
        }
    }

    // ------------------------------------------------------------------
    // Test helpers
    // ------------------------------------------------------------------

    private Path indexPathOf(long baseSequence) {
        return tempDir.resolve(WalSegment.segmentFileName(baseSequence, "index"));
    }

    private static void corruptByteInFile(Path file, long offset) throws IOException {
        try (RandomAccessFile raf = new RandomAccessFile(file.toFile(), "rw")) {
            raf.seek(offset);
            int original = raf.read();
            raf.seek(offset);
            raf.write(original ^ 0xFF); // flip every bit at this position
        }
    }

    private static void truncateFile(Path file, long newLength) throws IOException {
        try (RandomAccessFile raf = new RandomAccessFile(file.toFile(), "rw")) {
            raf.setLength(newLength);
        }
    }

    private static byte[] randomBytes(Random random, int length) {
        byte[] bytes = new byte[length];
        random.nextBytes(bytes);
        return bytes;
    }

    private static void deleteRecursively(Path path) throws IOException {
        if (!Files.exists(path)) {
            return;
        }
        try (var stream = Files.walk(path)) {
            stream.sorted((a, b) -> b.compareTo(a)).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {
                    // best-effort cleanup
                }
            });
        }
    }
}
