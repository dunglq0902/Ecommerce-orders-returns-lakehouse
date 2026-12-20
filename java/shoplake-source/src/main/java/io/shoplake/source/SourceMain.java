package io.shoplake.source;

import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Mixin;
import picocli.CommandLine.Option;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.Callable;

@Command(name = "shoplake-source", mixinStandardHelpOptions = true,
        subcommands = {SourceMain.Generate.class, SourceMain.Produce.class})
public final class SourceMain implements Runnable {
    public static void main(String[] args) {
        System.exit(new CommandLine(new SourceMain()).setCaseInsensitiveEnumValuesAllowed(true).execute(args));
    }

    @Override
    public void run() {
        CommandLine.usage(this, System.out);
    }

    @Command(name = "generate", mixinStandardHelpOptions = true,
            subcommands = {Snapshot.class, History.class, Continuous.class})
    static final class Generate implements Runnable {
        @Override
        public void run() {
            CommandLine.usage(this, System.out);
        }
    }

    static final class SourceOptions {
        @Option(names = "--profile", defaultValue = "tiny")
        SourceProfile profile;

        @Option(names = "--dataset", required = true)
        String dataset;

        @Option(names = "--seed", defaultValue = "42")
        long seed;

        @Option(names = "--spool", required = true)
        Path spool;

        @Option(names = "--high-watermark", defaultValue = "0")
        long watermark;

        @Option(names = "--snapshot-id")
        String snapshotId;

        @Option(names = "--batch-rows", defaultValue = "25000")
        int batchRows;

        SourceSettings settings() {
            return new SourceSettings(profile, dataset, seed, watermark, snapshotId == null ? "H" + watermark : snapshotId);
        }
    }

    @Command(name = "snapshot", mixinStandardHelpOptions = true)
    static final class Snapshot implements Callable<Integer> {
        @Mixin
        SourceOptions options;

        @Override
        public Integer call() throws IOException {
            SourceSettings settings = options.settings();
            Spool.Result result = new Spool(options.spool, settings, options.batchRows).writeSnapshot();
            printSummary(settings, "SNAPSHOT", result, null);
            return 0;
        }
    }

    @Command(name = "history", mixinStandardHelpOptions = true)
    static final class History implements Callable<Integer> {
        @Mixin
        SourceOptions options;

        @Option(names = "--events")
        Long count;

        @Option(names = "--from-position")
        Long first;

        @Override
        public Integer call() throws IOException {
            SourceSettings settings = options.settings();
            long start = first == null ? settings.watermark() + 1 : first;
            Spool.Result result = new Spool(options.spool, settings, options.batchRows)
                    .writeCdc(start, count == null ? settings.profile().defaultHistory : count);
            printSummary(settings, "CDC", result, start);
            return 0;
        }
    }

    @Command(name = "continuous", mixinStandardHelpOptions = true)
    static final class Continuous implements Callable<Integer> {
        @Mixin
        SourceOptions options;

        @Option(names = "--landing-uri", required = true)
        URI landingUri;

        @Option(names = "--from-position")
        Long first;

        @Option(names = "--chunk-events", defaultValue = "1000")
        long chunkRows;

        @Option(names = "--max-chunks", defaultValue = "9223372036854775807")
        long maxChunks;

        @Option(names = "--rate", defaultValue = "200")
        long rate;

        @Option(names = "--ack-dir")
        Path ackDirectory;

        @Option(names = "--max-unacked-batches", defaultValue = "0")
        long maxUnacked;

        @Override
        public Integer call() throws IOException, InterruptedException {
            try (Landing landing = new Landing(landingUri)) {
                run(landing);
            }
            return 0;
        }

        void run(Producer.Destination landing) throws IOException, InterruptedException {
            var source = new ContinuousSource(chunkRows, maxChunks, rate, ackDirectory, maxUnacked);
            SourceSettings settings = options.settings();
            source.run(options.spool, settings, options.batchRows, landing, first,
                    (result, position) -> printSummary(settings, "CDC", result, position));
        }
    }

    @Command(name = "produce", mixinStandardHelpOptions = true)
    static final class Produce implements Callable<Integer> {
        @Option(names = "--spool", required = true)
        Path spool;

        @Option(names = "--landing-uri", required = true)
        URI landingUri;

        @Option(names = "--rate", defaultValue = "0", description = "Average rows/second. Zero disables pacing.")
        long rate;

        @Option(names = "--max-batches", defaultValue = "9223372036854775807")
        long maxBatches;

        @Option(names = "--watch")
        boolean watch;

        @Option(names = "--ack-dir")
        Path ackDirectory;

        @Option(names = "--max-unacked-batches", defaultValue = "0")
        long maxUnacked;

        @Override
        public Integer call() throws IOException, InterruptedException {
            try (Landing landing = new Landing(landingUri)) {
                Producer.Delivery result = new Producer(spool, landing, rate, ackDirectory, maxUnacked)
                        .publish(maxBatches, watch);
                System.out.println(Spool.JSON.writeValueAsString(Map.of(
                        "row_count", result.rowCount(), "batch_count", result.batchCount(),
                        "landing_uri", landing.identity())));
            }
            return 0;
        }
    }

    private static void printSummary(SourceSettings settings, String mode, Spool.Result result,
                                     Long startPosition) throws IOException {
        Map<String, Object> summary = new LinkedHashMap<>(settings.identity());
        summary.put("record_type", mode);
        summary.put("row_count", result.rowCount());
        summary.put("batch_count", result.batchCount());
        if (startPosition != null) {
            summary.put("first_source_position", startPosition);
            summary.put("last_source_position", startPosition + (result.rowCount() - 1));
        }
        System.out.println(Spool.JSON.writeValueAsString(summary));
    }
}
