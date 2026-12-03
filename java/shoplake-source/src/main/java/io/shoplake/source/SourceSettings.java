package io.shoplake.source;

import java.util.Map;

record SourceSettings(SourceProfile profile, String dataset, long seed, long watermark, String snapshotId) {
    SourceSettings {
        if (!dataset.matches("[a-z0-9][a-z0-9_-]{0,62}")) {
            throw new IllegalArgumentException("Invalid dataset ID");
        }
        if (watermark < 0 || watermark == Long.MAX_VALUE) {
            throw new IllegalArgumentException("Snapshot watermark must be in the range [0, Long.MAX_VALUE)");
        }
        if (!snapshotId.matches("[A-Za-z0-9][A-Za-z0-9_.-]{0,63}")) {
            throw new IllegalArgumentException("Invalid snapshot ID");
        }
    }

    Map<String, Object> identity() {
        return Map.of("schema_version", 2, "dataset_id", dataset, "source_system", Events.SOURCE,
                "profile", profile.name(), "seed", seed, "snapshot_high_watermark", watermark,
                "snapshot_id", snapshotId, "snapshot_row_count", profile.snapshotRows());
    }
}
