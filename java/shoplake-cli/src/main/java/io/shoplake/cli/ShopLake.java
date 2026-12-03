package io.shoplake.cli;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.shoplake.ingestion.BronzeWriter;
import io.shoplake.ingestion.LakekeeperCatalog;
import io.shoplake.ingestion.V1Batch;
import io.shoplake.ingestion.V1BatchReader;
import io.shoplake.ingestion.V2CommitGroup;
import io.shoplake.ingestion.V2Ingestion;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Mixin;
import picocli.CommandLine.Option;

@Command(name = "shoplake", mixinStandardHelpOptions = true,
        description = "Validate and ingest ShopLake fixtures.",
        subcommands = {ShopLake.Validate.class, ShopLake.Ingest.class, ShopLake.ValidateV2.class, ShopLake.IngestV2.class})
public class ShopLake implements Runnable {
    private static final ObjectMapper JSON = new ObjectMapper();

    public static void main(String[] args) {
        var cli = new CommandLine(new ShopLake());
        cli.setExecutionExceptionHandler((failure, command, parseResult) -> {
            command.getErr().println(failure.getClass().getSimpleName() + ": " + failure.getMessage());
            return 1;
        });
        System.exit(cli.execute(args));
    }

    @Override
    public void run() {
        new CommandLine(this).usage(System.out);
    }

    static final class BatchOptions {
        @Option(names = "--manifest", required = true, description = "Local .manifest.json path. Repeat for each batch.")
        List<Path> manifests;

        List<V1Batch> validateAll() throws IOException {
            var reader = new V1BatchReader();
            var batches = new ArrayList<V1Batch>();
            var ids = new HashSet<String>();
            for (Path manifest : manifests) {
                V1Batch batch = reader.read(manifest);
                if (!ids.add(batch.manifest().batchId())) {
                    throw new IllegalArgumentException("Repeated batch_id " + batch.manifest().batchId());
                }
                batches.add(batch);
            }
            return batches;
        }
    }

    @Command(name = "validate", mixinStandardHelpOptions = true, description = "Validate local v1 batch files.")
    static final class Validate implements Callable<Integer> {
        @Mixin
        BatchOptions options;

        @Option(names = "--events", description = "Include event IDs and canonical payload hashes.")
        boolean events;

        @Override
        public Integer call() throws IOException {
            var summaries = new ArrayList<Map<String, Object>>();
            for (V1Batch batch : options.validateAll()) {
                var manifest = batch.manifest();
                var summary = new java.util.LinkedHashMap<String, Object>();
                summary.put("batch_id", manifest.batchId());
                summary.put("rows", manifest.rowCount());
                summary.put("checksum", manifest.checksum());
                if (events) {
                    summary.put("events", batch.events().stream()
                            .map(event -> Map.of("event_id", event.eventId(), "payload_hash", event.payloadHash()))
                            .toList());
                }
                summaries.add(summary);
            }
            System.out.println(JSON.writeValueAsString(Map.of("batches", summaries)));
            return 0;
        }
    }

    @Command(name = "ingest", mixinStandardHelpOptions = true,
            description = "Write validated v1 batches to an isolated Bronze Iceberg table with one writer.")
    static final class Ingest implements Callable<Integer> {
        @Mixin
        BatchOptions options;

        @Option(names = "--namespace", required = true, description = "Explicit isolated Bronze namespace.")
        String namespace;

        @Option(names = "--table", defaultValue = "events", description = "Iceberg table name (default: events).")
        String table;

        @Option(names = "--run-id", description = "Run ID to record in the snapshot summary.")
        String runId;

        @Override
        public Integer call() throws IOException {
            List<V1Batch> validated = options.validateAll();
            try (var catalog = LakekeeperCatalog.connect()) {
                var writer = new BronzeWriter(catalog, catalog, namespace, table);
                var results = new ArrayList<Map<String, Object>>();
                String effectiveRunId = runId == null ? UUID.randomUUID().toString() : runId;
                Instant startedAt = Instant.now();
                for (V1Batch batch : validated) {
                    var result = writer.append(batch, effectiveRunId, startedAt);
                    results.add(Map.of("batch_id", result.batchId(), "rows", result.rows(),
                            "snapshot_id", result.snapshotId(), "replayed", result.replayed()));
                }
                System.out.println(JSON.writeValueAsString(Map.of("namespace", namespace, "table", table,
                        "run_id", effectiveRunId, "batches", results)));
            }
            return 0;
        }
    }

    @Command(name = "validate-v2", mixinStandardHelpOptions = true, description = "Validate local v2 source batches.")
    static final class ValidateV2 implements Callable<Integer> {
        @Mixin
        BatchOptions options;

        @Override
        public Integer call() throws IOException {
            var group = V2CommitGroup.read(options.manifests);
            System.out.println(JSON.writeValueAsString(Map.of(
                    "dataset_id", group.datasetId(), "commit_group_id", group.groupId(), "rows", group.rows(),
                    "batches", group.batches().stream().map(batch -> Map.of(
                            "batch_id", batch.manifest().batchId(), "events", batch.events().stream()
                                    .map(event -> Map.of("event_id", event.eventId(), "payload_hash", event.payloadHash()))
                                    .toList())).toList())));
            return 0;
        }
    }

    @Command(name = "ingest-v2", mixinStandardHelpOptions = true,
            description = "Validate and atomically append a bounded v2 commit group.")
    static final class IngestV2 implements Callable<Integer> {
        @Mixin
        BatchOptions options;

        @Option(names = "--namespace", required = true, description = "Isolated v2_<scope>_bronze namespace.")
        String namespace;

        @Option(names = "--jdbc-url", description = "PostgreSQL JDBC URL. Defaults to OPS_POSTGRES_DSN.")
        String jdbcUrl;

        @Option(names = "--recover-owner", description = "Existing durable owner UUID. Use once old execution is stopped.")
        UUID recoveryToken;

        @Option(names = "--retry-uncommitted", description = "With --recover-owner, allow an append after proving the old commit is stopped and absent.")
        boolean retryUncommitted;

        @Override
        public Integer call() throws Exception {
            var group = V2CommitGroup.read(options.manifests);
            var results = V2Ingestion.ingest(group, namespace, jdbcUrl, recoveryToken, retryUncommitted);
            System.out.println(JSON.writeValueAsString(Map.of("namespace", namespace, "table", "events",
                    "dataset_id", group.datasetId(), "groups", results)));
            return 0;
        }
    }
}
