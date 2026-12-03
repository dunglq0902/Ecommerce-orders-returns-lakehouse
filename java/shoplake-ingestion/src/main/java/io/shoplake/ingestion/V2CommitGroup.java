package io.shoplake.ingestion;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;

public record V2CommitGroup(String datasetId, String groupId, String checksum, int rows, List<V2Batch> batches) {
    private static final int MAX_BATCHES = 16;
    private static final int MAX_ROWS = 25_000;
    private static final long MAX_BYTES = 64L * 1024 * 1024;

    public static V2CommitGroup read(List<Path> manifests) throws IOException {
        V1BatchReader.require(!manifests.isEmpty() && manifests.size() <= MAX_BATCHES,
                "Select between 1 and " + MAX_BATCHES + " manifests per commit");
        var reader = new V2BatchReader();
        var batches = new ArrayList<V2Batch>();
        var batchIds = new HashSet<String>();
        long bytes = 0;
        int rows = 0;
        for (Path path : manifests) {
            V2Batch batch = reader.read(path);
            V1BatchReader.require(batchIds.add(batch.manifest().batchId()), "Duplicate batch_id in commit group");
            bytes += batch.dataBytes().length + batch.manifestBytes().length;
            rows += batch.manifest().rowCount();
            V1BatchReader.require(bytes <= MAX_BYTES && rows <= MAX_ROWS,
                    "Commit group exceeds the 64 MiB source byte or 25,000 row limit");
            batches.add(batch);
        }
        return of(batches);
    }

    static V2CommitGroup of(List<V2Batch> selection) {
        String datasetId = selection.getFirst().manifest().datasetId();
        var batches = selection.stream()
                .sorted(Comparator.comparing(batch -> batch.manifest().batchId()))
                .toList();
        var fingerprint = new StringBuilder(datasetId).append('\n');
        int rows = 0;
        for (V2Batch batch : batches) {
            V1BatchReader.require(datasetId.equals(batch.manifest().datasetId()), "A commit group must use one dataset");
            fingerprint.append(batch.manifest().batchId()).append('\t')
                    .append(batch.manifest().checksum()).append('\t')
                    .append(V1BatchReader.sha256(batch.manifestBytes())).append('\n');
            rows += batch.manifest().rowCount();
        }
        String checksum = V1BatchReader.sha256(fingerprint.toString().getBytes(StandardCharsets.UTF_8));
        return new V2CommitGroup(datasetId, "cg-" + checksum, checksum, rows, batches);
    }
}
