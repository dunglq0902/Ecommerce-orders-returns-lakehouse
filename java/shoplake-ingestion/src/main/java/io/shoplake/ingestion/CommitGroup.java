package io.shoplake.ingestion;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;

public record CommitGroup(String datasetId, String groupId, String checksum, int rows, List<Batch> batches) {
    private static final int MAX_BATCHES = 16;
    private static final int MAX_ROWS = 25_000;
    private static final long MAX_BYTES = 64L * 1024 * 1024;

    public static CommitGroup read(List<Path> manifests) throws IOException {
        BatchContract.require(!manifests.isEmpty() && manifests.size() <= MAX_BATCHES,
                "Select between 1 and " + MAX_BATCHES + " manifests per commit");
        var reader = new BatchReader();
        var batches = new ArrayList<Batch>();
        var batchIds = new HashSet<String>();
        long bytes = 0;
        int rows = 0;
        for (Path path : manifests) {
            Batch batch = reader.read(path);
            BatchContract.require(batchIds.add(batch.manifest().batchId()), "Duplicate batch_id in commit group");
            bytes += batch.dataBytes().length + batch.manifestBytes().length;
            rows += batch.manifest().rowCount();
            BatchContract.require(bytes <= MAX_BYTES && rows <= MAX_ROWS,
                    "Commit group exceeds the 64 MiB source byte or 25,000 row limit");
            batches.add(batch);
        }
        return of(batches);
    }

    static CommitGroup of(List<Batch> selection) {
        String datasetId = selection.getFirst().manifest().datasetId();
        var batches = selection.stream()
                .sorted(Comparator.comparing(batch -> batch.manifest().batchId()))
                .toList();
        var fingerprint = new StringBuilder(datasetId).append('\n');
        int rows = 0;
        for (Batch batch : batches) {
            BatchContract.require(datasetId.equals(batch.manifest().datasetId()), "A commit group must use one dataset");
            fingerprint.append(batch.manifest().batchId()).append('\t')
                    .append(batch.manifest().checksum()).append('\t')
                    .append(BatchCodec.sha256(batch.manifestBytes())).append('\n');
            rows += batch.manifest().rowCount();
        }
        String checksum = BatchCodec.sha256(fingerprint.toString().getBytes(StandardCharsets.UTF_8));
        return new CommitGroup(datasetId, "cg-" + checksum, checksum, rows, batches);
    }
}
