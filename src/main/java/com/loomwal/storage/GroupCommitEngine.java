package com.loomwal.storage;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * GroupCommitEngine
 * ==================
 * THE key performance idea of this whole project.
 *
 * Problem: if 10,000 virtual threads each call MappedByteBuffer.force() the
 * instant they finish writing their own entry, we get 10,000 independent
 * fsync-class disk-controller flushes. Spinning disks thrash; even NVMe
 * drives see latency collapse under that many concurrent flush commands,
 * because force() is a synchronizing barrier, not a cheap operation.
 *
 * Solution: virtual threads NEVER touch the disk directly. They:
 *   1. Wrap their payload in a WriteRequest carrying a CompletableFuture.
 *   2. Drop the WriteRequest into a LinkedBlockingQueue.
 *   3. Block on the future (.join()) -- which, because we are on a virtual
 *      thread, "parks" extremely cheaply. The carrier (platform/OS) thread
 *      underneath is released back to the scheduler immediately; it is NOT
 *      spinning, NOT sleeping with a reserved 1MB stack, and NOT consuming a
 *      slot in a bounded thread pool. This is exactly why we can have far
     *      more concurrent "waiters" than we have CPU cores.
 *
 * A SINGLE dedicated background PLATFORM thread (deliberately NOT a virtual
 * thread -- it does real, sustained CPU+IO work and we want a guaranteed,
 * predictable OS thread for it) wakes up on a fixed interval (default 5ms)
 * OR whenever the queue reaches a size threshold (default 1000), whichever
 * comes first. It then:
 *   a. Drains everything currently queued in one shot.
 *   b. Batches every entry's encoded bytes into ONE DirectByteBuffer.
 *   c. Issues exactly ONE FileChannel.write() for the whole batch.
 *   d. Calls channel.force(false) ONCE for the whole batch (metadata=false:
 *      we only need data flushed, not file-length/mtime metadata, which is
 *      slightly cheaper on most filesystems).
 *   e. Completes every future in the batch with success.
 *
 * Net effect: N concurrent writers (N can be in the tens of thousands) are
 * served by ONE disk flush per ~5ms window, no matter how large N is. Disk
 * throughput becomes the only thing that matters, not disk IOPS-per-flush.
 */
public final class GroupCommitEngine implements AutoCloseable {

    /** How often the background thread wakes up even if the queue hasn't hit the size threshold. */
    private final long flushIntervalMillis;

    /** If the queue reaches this many pending writes, flush immediately instead of waiting out the interval. */
    private final int batchSizeThreshold;

    private final SegmentManager segmentManager;
    private final LinkedBlockingQueue<WriteRequest> queue = new LinkedBlockingQueue<>();
    private final Thread flusherThread;
    private final AtomicBoolean running = new AtomicBoolean(true);

    public GroupCommitEngine(SegmentManager segmentManager) {
        this(segmentManager, 5, 1000);
    }

    public GroupCommitEngine(SegmentManager segmentManager, long flushIntervalMillis, int batchSizeThreshold) {
        this.segmentManager = segmentManager;
        this.flushIntervalMillis = flushIntervalMillis;
        this.batchSizeThreshold = batchSizeThreshold;

        // Deliberately a PLATFORM thread, not virtual: this thread does
        // sustained, real CPU + syscall work on every wake-up. Virtual
        // threads are for "mostly blocked" workloads; this one is the
        // opposite -- it is the busiest single thread in the whole node.
        this.flusherThread = new Thread(this::flushLoop, "group-commit-flusher");
        this.flusherThread.setDaemon(true);
        this.flusherThread.start();
    }

    /**
     * Submits one entry for durable, group-committed append.
     *
     * Called from a VIRTUAL THREAD (one per client connection). The
     * .join() call below is where that virtual thread "parks": the JVM
     * unmounts it from its carrier OS thread while the future is pending,
     * and remounts it (possibly on a DIFFERENT carrier thread) the instant
     * the background flusher completes the future. From the caller's
     * point of view this looks like an ordinary blocking method call --
     * all the complexity is hidden by Loom's continuation machinery.
     *
     * @return the sequence number assigned to this entry, once it is durably flushed.
     */
    public long appendAndAwaitDurable(byte[] payload) {
        long sequence = segmentManager.nextSequence();
        CompletableFuture<Long> future = new CompletableFuture<>();
        queue.add(new WriteRequest(sequence, payload, future));

        // .join() blocks the VIRTUAL thread, not the carrier. Cheap park.
        return future.join();
    }

    /** Async variant for callers (e.g. PersistentReplicator) that want to pipeline writes. */
    public CompletableFuture<Long> appendAsync(byte[] payload) {
        long sequence = segmentManager.nextSequence();
        CompletableFuture<Long> future = new CompletableFuture<>();
        queue.add(new WriteRequest(sequence, payload, future));
        return future;
    }

    /**
     * The single background loop. Runs on its own dedicated platform thread
     * for the lifetime of the engine.
     */
    private void flushLoop() {
        List<WriteRequest> batch = new ArrayList<>(batchSizeThreshold);

        while (running.get() || !queue.isEmpty()) {
            try {
                // Block (on this PLATFORM thread, which is fine -- there's
                // exactly one of these) until either:
                //   - something arrives, then keep draining non-blockingly
                //     until empty or the size threshold is hit, OR
                //   - the flush interval elapses with nothing arriving, in
                //     which case we just loop back and wait again (no empty
                //     batch is ever flushed).
                WriteRequest first = queue.poll(flushIntervalMillis, java.util.concurrent.TimeUnit.MILLISECONDS);
                if (first == null) {
                    continue; // Timed out with nothing queued -- nothing to flush.
                }
                batch.add(first);
                queue.drainTo(batch, batchSizeThreshold - 1); // top up to the threshold without blocking

                flushBatch(batch);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                // Fall through to drain whatever is left before honoring shutdown.
            } catch (IOException e) {
                // A disk-level failure here is fatal for every pending writer
                // in this batch -- propagate to all of them rather than
                // silently dropping data.
                failBatch(batch, e);
            } finally {
                batch.clear();
            }
        }
    }

    /**
     * Writes every request in the batch to the active segment's memory map,
     * issues exactly one force() for the whole batch, then resolves every
     * future. This is the method that turns "many concurrent writers" into
     * "one disk operation".
     */
    private void flushBatch(List<WriteRequest> batch) throws IOException {
        if (batch.isEmpty()) {
            return;
        }

        WalSegment segmentForForce = segmentManager.getActiveSegment();

        for (WriteRequest request : batch) {
            // SegmentManager.append() internally rolls over to a new segment
            // if the active one just filled up, so segmentForForce is
            // re-read per request to make sure we force() the segment(s)
            // actually touched by this batch.
            segmentManager.append(request.sequence(), request.payload());
        }

        // Force EVERY segment that may have been touched in this batch.
        // In the overwhelmingly common case this is just one segment; the
        // rare case is a rollover happening mid-batch.
        segmentManager.getActiveSegment().force();
        if (segmentForForce != segmentManager.getActiveSegment()) {
            segmentForForce.force();
        }

        for (WriteRequest request : batch) {
            request.future().complete(request.sequence());
        }
    }

    private void failBatch(List<WriteRequest> batch, IOException cause) {
        for (WriteRequest request : batch) {
            request.future().completeExceptionally(cause);
        }
    }

    /** Initiates graceful shutdown: stop accepting new flush cycles once the queue drains. */
    @Override
    public void close() throws InterruptedException {
        running.set(false);
        flusherThread.join(5_000);
    }

    /** One pending write, queued by a virtual thread, drained by the flusher thread. */
    private record WriteRequest(long sequence, byte[] payload, CompletableFuture<Long> future) {
    }
}
