package com.loomwal;

import com.loomwal.benchmark.LoadGenerator;
import com.loomwal.server.WalServer;
import com.loomwal.storage.GroupCommitEngine;
import com.loomwal.storage.SegmentManager;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.logging.Logger;

/**
 * LoomWalApplication
 * ===================
 * Main entry point. Parses simple {@code --key=value} CLI arguments and
 * dispatches to one of three modes:
 *
 *   --mode=leader    Starts a WalServer that accepts client APPEND/READ
 *                     requests and (in a full build) drives replication to
 *                     followers via PersistentReplicator.
 *   --mode=follower   Starts a WalServer that accepts replicated entries
 *                     and heartbeats from a leader.
 *   --mode=test       Runs LoadGenerator against an already-running server
 *                     to produce a throughput/latency benchmark report.
 *
 * Common flags:
 *   --port=9000              TCP port to bind (leader/follower) or connect to (test)
 *   --host=localhost         Target host (test mode only)
 *   --threads=virtual|platform   Thread model toggle, see WalServer for full rationale
 *   --data-dir=./data        WAL segment directory (leader/follower)
 *   --clients=1000           Concurrent simulated clients (test mode)
 *   --duration=10            Benchmark duration in seconds (test mode)
 *   --payload-size=256       Bytes per simulated log entry (test mode)
 */
public final class LoomWalApplication {

    private static final Logger log = Logger.getLogger(LoomWalApplication.class.getName());

    public static void main(String[] args) throws Exception {
        Map<String, String> options = parseArgs(args);
        String mode = options.getOrDefault("mode", "leader");

        switch (mode) {
            case "leader", "follower" -> runServer(mode, options);
            case "test" -> runBenchmark(options);
            default -> {
                System.err.println("Unknown --mode=" + mode + ". Expected one of: leader, follower, test");
                System.exit(1);
            }
        }
    }

    private static void runServer(String mode, Map<String, String> options) throws Exception {
        int port = Integer.parseInt(options.getOrDefault("port", "9000"));
        String threadsArg = options.getOrDefault("threads", "virtual");
        WalServer.ThreadModel threadModel = switch (threadsArg) {
            case "virtual" -> WalServer.ThreadModel.VIRTUAL;
            case "platform" -> WalServer.ThreadModel.PLATFORM;
            default -> throw new IllegalArgumentException("--threads must be 'virtual' or 'platform', got: " + threadsArg);
        };

        String dataDir = options.getOrDefault("data-dir", "./data-" + mode);
        long maxSegmentBytes = Long.parseLong(options.getOrDefault("max-segment-bytes",
                String.valueOf(64L * 1024 * 1024)));

        log.info("Starting LoomWAL in '" + mode + "' mode | port=" + port
                + " | threadModel=" + threadModel + " | dataDir=" + dataDir);

        SegmentManager segmentManager = new SegmentManager(Path.of(dataDir), maxSegmentBytes);
        GroupCommitEngine commitEngine = new GroupCommitEngine(segmentManager);
        WalServer server = new WalServer(port, threadModel, segmentManager, commitEngine);

        // Graceful shutdown on Ctrl+C / SIGTERM: stop accepting new
        // connections, drain the group-commit queue, force a final flush,
        // close all segment file handles cleanly.
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                log.info("Shutting down LoomWAL...");
                server.close();
                commitEngine.close();
                segmentManager.close();
            } catch (Exception e) {
                log.warning("Error during shutdown: " + e.getMessage());
            }
        }, "shutdown-hook"));

        server.start(); // blocks the main thread in the accept loop until close()
    }

    private static void runBenchmark(Map<String, String> options) throws InterruptedException {
        String host = options.getOrDefault("host", "localhost");
        int port = Integer.parseInt(options.getOrDefault("port", "9000"));
        int clients = Integer.parseInt(options.getOrDefault("clients", "1000"));
        long durationSeconds = Long.parseLong(options.getOrDefault("duration", "10"));
        int payloadSize = Integer.parseInt(options.getOrDefault("payload-size", "256"));

        log.info("Starting benchmark: host=" + host + " port=" + port + " clients=" + clients
                + " duration=" + durationSeconds + "s payloadSize=" + payloadSize);

        LoadGenerator generator = new LoadGenerator(host, port, clients, durationSeconds, payloadSize);
        LoadGenerator.BenchmarkResult result = generator.run();
        result.printReport();
    }

    /** Minimal {@code --key=value} parser. No external CLI library, per the no-dependency constraint. */
    private static Map<String, String> parseArgs(String[] args) {
        Map<String, String> options = new HashMap<>();
        for (String arg : args) {
            if (arg.startsWith("--") && arg.contains("=")) {
                String[] parts = arg.substring(2).split("=", 2);
                options.put(parts[0], parts[1]);
            } else if (arg.startsWith("--")) {
                options.put(arg.substring(2), "true");
            }
        }
        return options;
    }
}
