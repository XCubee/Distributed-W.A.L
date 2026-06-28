package com.loomwal.benchmark;

import com.loomwal.network.FrameEncoder;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;

/**
 * LoadGenerator
 * =============
 * Spawns N concurrent client connections against a running WalServer,
 * each issuing CMD_APPEND requests in a tight loop for a fixed duration,
 * then reports throughput and latency percentiles.
 *
 * Deliberately built on virtual threads itself: a load generator that can
 * only simulate a few hundred concurrent clients (because IT is bottlenecked
 * on platform threads) cannot honestly demonstrate the server's behavior
 * under tens of thousands of real concurrent connections. Using virtual
 * threads here lets one benchmark JVM credibly simulate large client fleets
 * from a single machine.
 *
 * Usage (see LoomWalApplication's CLI parsing):
 *   java -jar loom-wal.jar --mode=test --host=localhost --port=9000 \
 *        --clients=2000 --duration=10 --payload-size=256
 */
public final class LoadGenerator {

    private static final byte CMD_APPEND = 0x01;

    public record BenchmarkResult(
            long totalRequests,
            long totalErrors,
            double throughputOpsPerSec,
            double avgLatencyMillis,
            double p50LatencyMillis,
            double p99LatencyMillis,
            double maxLatencyMillis
    ) {
        public void printReport() {
            System.out.println("=============================================");
            System.out.println(" LoomWAL LoadGenerator Benchmark Report");
            System.out.println("=============================================");
            System.out.printf(" Total Requests   : %,d%n", totalRequests);
            System.out.printf(" Total Errors      : %,d%n", totalErrors);
            System.out.printf(" Throughput        : %,.2f ops/sec%n", throughputOpsPerSec);
            System.out.printf(" Avg Latency       : %.3f ms%n", avgLatencyMillis);
            System.out.printf(" P50 Latency       : %.3f ms%n", p50LatencyMillis);
            System.out.printf(" P99 Latency       : %.3f ms%n", p99LatencyMillis);
            System.out.printf(" Max Latency       : %.3f ms%n", maxLatencyMillis);
            System.out.println("=============================================");
        }
    }

    private final String host;
    private final int port;
    private final int concurrentClients;
    private final long durationSeconds;
    private final int payloadSize;

    public LoadGenerator(String host, int port, int concurrentClients, long durationSeconds, int payloadSize) {
        this.host = host;
        this.port = port;
        this.concurrentClients = concurrentClients;
        this.durationSeconds = durationSeconds;
        this.payloadSize = payloadSize;
    }

    public BenchmarkResult run() throws InterruptedException {
        AtomicLong totalRequests = new AtomicLong();
        AtomicLong totalErrors = new AtomicLong();

        // Each client's individual latency samples are recorded into its own
        // array to avoid any shared-memory contention skewing the benchmark
        // itself; arrays are merged once all clients finish.
        java.util.List<long[]> perClientLatencies = java.util.Collections.synchronizedList(new java.util.ArrayList<>());

        CountDownLatch startGate = new CountDownLatch(1);
        CountDownLatch doneGate = new CountDownLatch(concurrentClients);

        // The load generator's OWN concurrency is virtual-thread based, so
        // we can realistically spin up thousands of simulated clients from
        // one JVM without exhausting this machine's OS thread budget.
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < concurrentClients; i++) {
                executor.submit(() -> {
                    long[] latencies = runClient(startGate, totalRequests, totalErrors);
                    perClientLatencies.add(latencies);
                    doneGate.countDown();
                });
            }

            long benchmarkStart = System.nanoTime();
            startGate.countDown(); // release all clients simultaneously
            doneGate.await();
            long benchmarkEnd = System.nanoTime();

            double elapsedSeconds = (benchmarkEnd - benchmarkStart) / 1_000_000_000.0;
            return summarize(perClientLatencies, totalRequests.get(), totalErrors.get(), elapsedSeconds);
        }
    }

    /**
     * One simulated client: opens a single persistent connection, then
     * fires CMD_APPEND requests back-to-back until durationSeconds elapses,
     * recording the latency of each round trip.
     */
    private long[] runClient(CountDownLatch startGate, AtomicLong totalRequests, AtomicLong totalErrors) {
        java.util.List<Long> latencies = new java.util.ArrayList<>();
        byte[] payload = new byte[payloadSize];
        Arrays.fill(payload, (byte) 'A');

        try {
            startGate.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new long[0];
        }

        long deadline = System.nanoTime() + durationSeconds * 1_000_000_000L;

        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(host, port), 5_000);
            socket.setTcpNoDelay(true);
            OutputStream out = socket.getOutputStream();
            InputStream in = socket.getInputStream();

            while (System.nanoTime() < deadline) {
                long requestStart = System.nanoTime();
                try {
                    sendAppend(out, payload);
                    FrameEncoder.Frame response = FrameEncoder.readFrame(in);
                    if (response == null) {
                        totalErrors.incrementAndGet();
                        break; // server closed the connection
                    }
                    long latencyNanos = System.nanoTime() - requestStart;
                    latencies.add(latencyNanos);
                    totalRequests.incrementAndGet();
                } catch (IOException e) {
                    totalErrors.incrementAndGet();
                    break;
                }
            }
        } catch (IOException e) {
            totalErrors.incrementAndGet();
        }

        return latencies.stream().mapToLong(Long::longValue).toArray();
    }

    private void sendAppend(OutputStream out, byte[] payload) throws IOException {
        ByteBuffer commandPayload = ByteBuffer.allocate(1 + payload.length);
        commandPayload.put(CMD_APPEND);
        commandPayload.put(payload);
        FrameEncoder.writeFrame(out, commandPayload.array());
    }

    private BenchmarkResult summarize(java.util.List<long[]> perClientLatencies, long totalRequests,
                                       long totalErrors, double elapsedSeconds) {
        long[] all = perClientLatencies.stream()
                .flatMapToLong(Arrays::stream)
                .sorted()
                .toArray();

        if (all.length == 0) {
            return new BenchmarkResult(totalRequests, totalErrors, 0, 0, 0, 0, 0);
        }

        double avgNanos = Arrays.stream(all).average().orElse(0);
        double p50Nanos = percentile(all, 0.50);
        double p99Nanos = percentile(all, 0.99);
        double maxNanos = all[all.length - 1];

        double throughput = totalRequests / elapsedSeconds;

        return new BenchmarkResult(
                totalRequests,
                totalErrors,
                throughput,
                avgNanos / 1_000_000.0,
                p50Nanos / 1_000_000.0,
                p99Nanos / 1_000_000.0,
                maxNanos / 1_000_000.0
        );
    }

    private double percentile(long[] sortedValues, double p) {
        int index = (int) Math.ceil(p * sortedValues.length) - 1;
        index = Math.max(0, Math.min(index, sortedValues.length - 1));
        return sortedValues[index];
    }
}
