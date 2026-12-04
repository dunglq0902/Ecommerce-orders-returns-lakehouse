package io.shoplake.ingestion;

import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.UUID;

public final class V2Ingestion {
    private V2Ingestion() {}

    public record Result(String commit_group_id, int rows, long snapshot_id, boolean replayed, List<String> batch_ids) {}

    public static List<Result> ingest(V2CommitGroup selected, String namespace, String jdbcUrl,
                                      UUID recoveryToken, boolean retryUncommitted) throws IOException, SQLException {
        if (!namespace.matches("v2_[a-z0-9][a-z0-9_]{0,39}_bronze")) {
            throw new IllegalArgumentException("Use an isolated v2_<scope>_bronze namespace");
        }
        if (retryUncommitted && recoveryToken == null) {
            throw new IllegalArgumentException("--retry-uncommitted requires --recover-owner");
        }
        String fault = System.getenv("SHOPLAKE_V2_TEST_FAILURE");
        String schemaPrefix = namespace.substring(0, namespace.length() - "_bronze".length());

        try (var control = V2Control.open(selected.datasetId(), schemaPrefix, jdbcUrl, recoveryToken);
             var raw = new V2RawStore();
             var catalog = LakekeeperCatalog.connect()) {
            validateBoundary(selected, control.dataset());

            var fresh = new ArrayList<V2Batch>();
            var known = new LinkedHashMap<V2Control.Intent, List<V2Batch>>();
            for (V2Batch batch : selected.batches()) {
                var picked = control.batch(batch.manifest().batchId());
                if (picked == null) {
                    fresh.add(batch);
                } else {
                    if (!picked.checksum().equals(batch.manifest().checksum()) || picked.rows() != batch.manifest().rowCount()) {
                        throw new IllegalArgumentException("Known batch differs from manifest: " + batch.manifest().batchId());
                    }
                    known.computeIfAbsent(picked.group(), ignored -> new ArrayList<>()).add(batch);
                }
            }
            var requested = new HashSet<String>();
            known.keySet().forEach(intent -> requested.add(intent.id()));
            control.verifyRequestedRecovery(requested);
            var bronze = new V2Bronze(catalog, catalog, namespace, selected.datasetId(), control.dataset().warehouseKey());

            var locations = new HashMap<String, V2RawStore.Location>();
            for (V2Batch batch : selected.batches()) {
                control.assertOwner();
                var location = raw.stage(batch);
                var knownBatch = control.batch(batch.manifest().batchId());
                if (knownBatch != null && !location.manifest().equals(knownBatch.rawManifestUri())) {
                    throw new IllegalStateException("Configured Raw location differs from immutable batch registry");
                }
                locations.put(batch.manifest().batchId(), location);
            }

            var results = new ArrayList<Result>();
            for (var entry : known.entrySet()) {
                var intent = entry.getKey();
                var batches = entry.getValue();
                if (intent.committed()) {
                    boolean complete = intent.rows() == rowCount(batches);
                    long snapshot = bronze.findAndVerify(intent, batches, locations, complete).orElseThrow(
                            () -> new IllegalStateException("Confirmed Bronze snapshot was not found for " + intent.id()));
                    results.add(result(intent, batches, snapshot, true));
                    continue;
                }

                V2CommitGroup group = V2CommitGroup.of(batches);
                if (!group.groupId().equals(intent.id()) || !group.checksum().equals(intent.checksum())
                        || group.rows() != intent.rows() || !control.groupBatches(intent.id()).equals(new HashSet<>(batchIds(batches)))) {
                    throw new IllegalArgumentException("Recovery requires all of the original batch manifests for " + intent.id());
                }
                results.add(process(group, intent, locations, bronze, control, retryUncommitted, fault));
            }
            if (!fresh.isEmpty()) {
                V2CommitGroup group = V2CommitGroup.of(fresh);
                var intent = control.prepare(group, locations);
                results.add(process(group, intent, locations, bronze, control, false, fault));
            }
            control.releaseIfReconciled();
            return results;
        }
    }

    private static Result process(V2CommitGroup group, V2Control.Intent intent, Map<String, V2RawStore.Location> locations,
                                  V2Bronze bronze, V2Control control, boolean retryUncommitted, String fault)
            throws IOException, SQLException {
        List<V2Batch> batches = group.batches();
        String eventRows = registryJson(group);
        OptionalLong observed = bronze.findAndVerify(intent, batches, locations, true);
        if (observed.isPresent()) {
            if (!intent.unresolved()) {
                throw new IllegalStateException("Bronze snapshot exists without a committing intent for " + intent.id());
            }
            control.confirm(intent.id(), observed.getAsLong(), eventRows);
            return result(intent, batches, observed.getAsLong(), true);
        }
        if (intent.unresolved() && !retryUncommitted) {
            throw new IllegalStateException("No reconciled Bronze snapshot yet for " + intent.id() + ". Owner "
                    + control.owner() + " remains claimed. Verify that the prior execution stopped before operator retry.");
        }

        control.preflight(intent, eventRows);
        boolean[] started = {false};
        try {
            bronze.append(group, locations, () -> {
                if (Objects.equals(fault, "after_parquet")) {
                    throw new IllegalStateException("Injected interruption after Parquet write and before Iceberg commit");
                }
                control.beginCommit(intent);
                started[0] = true;
            });
        } catch (IOException | SQLException | RuntimeException failure) {
            if (!started[0]) {
                throw failure;
            }
            try {
                control.noteUnknown(intent.id());
                observed = bronze.findAndVerify(intent, batches, locations, true);
                if (observed.isPresent()) {
                    control.confirm(intent.id(), observed.getAsLong(), eventRows);
                    return result(intent, batches, observed.getAsLong(), true);
                }
            } catch (IOException | SQLException | RuntimeException reconciliation) {
                failure.addSuppressed(reconciliation);
            }
            throw recoverable(control, intent, failure);
        }
        if (Objects.equals(fault, "after_iceberg_commit")) {
            control.noteUnknown(intent.id());
            throw recoverable(control, intent,
                    new IllegalStateException("Injected interruption after Iceberg commit and before PostgreSQL registration"));
        }
        try {
            long snapshot = bronze.findAndVerify(intent, batches, locations, true).orElseThrow(
                    () -> new IllegalStateException("Iceberg snapshot is missing from successful append"));
            control.confirm(intent.id(), snapshot, eventRows);
            return result(intent, batches, snapshot, false);
        } catch (IOException | SQLException | RuntimeException failure) {
            throw recoverable(control, intent, failure);
        }
    }

    private static IllegalStateException recoverable(V2Control control, V2Control.Intent intent, Exception cause) {
        return new IllegalStateException("Reconcile Bronze intent " + intent.id() + " using owner " + control.owner()
                + ". Failure: " + cause.getMessage(), cause);
    }

    private static void validateBoundary(V2CommitGroup group, V2Control.Dataset dataset) {
        for (V2Batch batch : group.batches()) {
            var manifest = batch.manifest();
            if (manifest.snapshot()) {
                if (!manifest.snapshotId().equals(dataset.snapshotId())
                        || manifest.highWatermark() != dataset.highWatermark()
                        || manifest.snapshotRows() != dataset.snapshotRows()) {
                    throw new IllegalArgumentException("Snapshot manifest differs from the initialized dataset");
                }
            } else {
                for (var event : batch.events()) {
                    if (event.sourcePosition() - event.transactionSequence() + 1 <= dataset.highWatermark()) {
                        throw new IllegalArgumentException("CDC transaction overlaps snapshot high watermark");
                    }
                }
            }
        }
    }

    private static String registryJson(V2CommitGroup group) throws IOException {
        var rows = V1BatchReader.JSON.createArrayNode();
        for (V2Batch batch : group.batches()) {
            for (V2Batch.Event event : batch.events()) {
                var row = rows.addObject();
                row.put("dataset_id", group.datasetId());
                row.put("entity_type", event.entityType());
                row.put("entity_id", event.entityId());
                row.put("event_id", event.eventId());
                row.put("source_version", event.sourceVersion());
                row.put("payload_hash", event.payloadHash());
                row.put("snapshot_id", event.snapshotId());
                row.put("snapshot_sequence", event.snapshotSequence());
                row.put("source_position", event.sourcePosition());
                row.put("transaction_id", event.transactionId());
                row.put("transaction_sequence", event.transactionSequence());
                row.put("transaction_event_count", event.transactionEventCount());
            }
        }
        return V1BatchReader.JSON.writeValueAsString(rows);
    }

    private static List<String> batchIds(List<V2Batch> batches) {
        return batches.stream().map(batch -> batch.manifest().batchId()).toList();
    }

    private static int rowCount(List<V2Batch> batches) {
        return batches.stream().mapToInt(batch -> batch.manifest().rowCount()).sum();
    }

    private static Result result(V2Control.Intent intent, List<V2Batch> batches, long snapshot, boolean replayed) {
        return new Result(intent.id(), rowCount(batches), snapshot, replayed, batchIds(batches));
    }
}
