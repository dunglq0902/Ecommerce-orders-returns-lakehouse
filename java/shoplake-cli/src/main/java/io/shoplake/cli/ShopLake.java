package io.shoplake.cli;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.shoplake.ingestion.CommitGroup;
import io.shoplake.ingestion.Ingestion;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Mixin;
import picocli.CommandLine.Option;

@Command(name = "shoplake", mixinStandardHelpOptions = true,
        description = "Validate and ingest ShopLake source batches.",
        subcommands = {ShopLake.Validate.class, ShopLake.Ingest.class})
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

    }

    @Command(name = "validate", mixinStandardHelpOptions = true, description = "Validate local source batches.")
    static final class Validate implements Callable<Integer> {
        @Mixin
        BatchOptions options;

        @Override
        public Integer call() throws IOException {
            var group = CommitGroup.read(options.manifests);
            System.out.println(JSON.writeValueAsString(Map.of(
                    "dataset_id", group.datasetId(), "commit_group_id", group.groupId(), "rows", group.rows(),
                    "batches", group.batches().stream().map(batch -> Map.of(
                            "batch_id", batch.manifest().batchId(), "events", batch.events().stream()
                                    .map(event -> Map.of("event_id", event.eventId(), "payload_hash", event.payloadHash()))
                                    .toList())).toList())));
            return 0;
        }
    }

    @Command(name = "ingest", mixinStandardHelpOptions = true,
            description = "Validate and atomically append a bounded commit group.")
    static final class Ingest implements Callable<Integer> {
        @Mixin
        BatchOptions options;

        @Option(names = "--namespace", required = true, description = "Isolated <scope>_bronze namespace.")
        String namespace;

        @Option(names = "--jdbc-url", description = "PostgreSQL JDBC URL. Defaults to OPS_POSTGRES_DSN.")
        String jdbcUrl;

        @Option(names = "--recover-owner", description = "Existing durable owner UUID. Use once old execution is stopped.")
        UUID recoveryToken;

        @Option(names = "--retry-uncommitted", description = "With --recover-owner, allow an append after proving the old commit is stopped and absent.")
        boolean retryUncommitted;

        @Override
        public Integer call() throws Exception {
            var group = CommitGroup.read(options.manifests);
            var results = Ingestion.ingest(group, namespace, jdbcUrl, recoveryToken, retryUncommitted);
            System.out.println(JSON.writeValueAsString(Map.of("namespace", namespace, "table", "events",
                    "dataset_id", group.datasetId(), "groups", results)));
            return 0;
        }
    }
}
