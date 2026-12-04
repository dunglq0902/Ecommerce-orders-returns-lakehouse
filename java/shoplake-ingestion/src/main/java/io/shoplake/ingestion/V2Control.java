package io.shoplake.ingestion;

import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;

final class V2Control implements AutoCloseable {
    private final Connection db;
    private final String datasetId;
    private final Dataset dataset;
    private final UUID owner;
    private boolean release;

    record Dataset(String warehouseKey, String snapshotId, long highWatermark, long snapshotRows) {}

    record Intent(String id, String checksum, int rows, String status, Long snapshotId) {
        boolean committed() {
            return status.equals("BRONZE_COMMITTED");
        }

        boolean unresolved() {
            return status.equals("COMMITTING") || status.equals("COMMIT_UNKNOWN");
        }
    }

    record BatchIntent(Intent group, String checksum, int rows, String rawManifestUri) {}

    static V2Control open(String datasetId, String schemaPrefix, String jdbcUrl, UUID recoveryToken) throws SQLException {
        Connection connection = connect(jdbcUrl);
        try {
            return new V2Control(connection, datasetId, schemaPrefix, recoveryToken);
        } catch (SQLException | RuntimeException failure) {
            try {
                connection.close();
            } catch (SQLException closeFailure) {
                failure.addSuppressed(closeFailure);
            }
            throw failure;
        }
    }

    private V2Control(Connection connection, String datasetId, String schemaPrefix, UUID recoveryToken) throws SQLException {
        db = connection;
        this.datasetId = datasetId;
        try (var statement = db.prepareStatement("""
                SELECT warehouse_key, snapshot_id, snapshot_high_watermark, snapshot_row_count
                FROM shoplake_v2.datasets WHERE dataset_id=?
                """)) {
            statement.setString(1, datasetId);
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) {
                    throw new IllegalArgumentException("Initialize v2 dataset before ingestion: " + datasetId);
                }
                dataset = new Dataset(rows.getString(1), rows.getString(2), rows.getLong(3), rows.getLong(4));
            }
        }
        try (var statement = db.prepareStatement("SELECT pg_try_advisory_lock(hashtextextended(?, 0))")) {
            statement.setString(1, dataset.warehouseKey());
            try (var rows = statement.executeQuery()) {
                rows.next();
                if (!rows.getBoolean(1)) {
                    throw new IllegalStateException("Another session owns the v2 warehouse writer lock");
                }
            }
        }
        owner = recoveryToken == null ? UUID.randomUUID() : recoveryToken;
        db.setAutoCommit(false);
        if (recoveryToken == null) {
            try (var statement = db.prepareStatement("""
                    INSERT INTO shoplake_v2.writer_ownership (warehouse_key, owner_token)
                    VALUES (?, ?) ON CONFLICT DO NOTHING
                    """)) {
                statement.setString(1, dataset.warehouseKey());
                statement.setObject(2, owner);
                if (statement.executeUpdate() != 1) {
                    throw new IllegalStateException("A durable v2 writer claim already exists; recover its owner token");
                }
            }
        } else {
            assertOwner();
        }
        bindSchemaPrefix(schemaPrefix);
        db.commit();
        db.setAutoCommit(true);
        release = recoveryToken == null;
    }

    Dataset dataset() {
        return dataset;
    }

    UUID owner() {
        return owner;
    }

    void assertOwner() throws SQLException {
        try (var statement = db.prepareStatement("""
                SELECT 1 FROM shoplake_v2.writer_ownership WHERE warehouse_key=? AND owner_token=?
                """)) {
            statement.setString(1, dataset.warehouseKey());
            statement.setObject(2, owner);
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) {
                    throw new IllegalStateException("Durable writer token does not own this v2 warehouse");
                }
            }
        }
    }

    private void bindSchemaPrefix(String schemaPrefix) throws SQLException {
        try (var statement = db.prepareStatement("SELECT shoplake_v2.bind_dataset_scope(?, ?, ?)")) {
            statement.setString(1, datasetId);
            statement.setString(2, dataset.warehouseKey());
            statement.setString(3, schemaPrefix);
            statement.execute();
        }
    }

    void verifyRequestedRecovery(Set<String> requested) throws SQLException {
        assertOwner();
        try (var statement = db.prepareStatement("""
                SELECT g.commit_group_id
                FROM shoplake_v2.commit_groups AS g JOIN shoplake_v2.datasets USING (dataset_id)
                WHERE warehouse_key=? AND g.status IN ('COMMITTING', 'COMMIT_UNKNOWN')
                """)) {
            statement.setString(1, dataset.warehouseKey());
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    release = false;
                    if (!requested.contains(rows.getString(1))) {
                        throw new IllegalStateException("Unresolved Bronze group must be supplied before another append: "
                                + rows.getString(1));
                    }
                }
            }
        }
    }

    BatchIntent batch(String id) throws SQLException {
        try (var statement = db.prepareStatement("""
                SELECT g.commit_group_id, g.group_hash, g.expected_rows, g.status, g.bronze_snapshot_id,
                       b.checksum, b.row_count, b.raw_manifest_uri
                FROM shoplake_v2.source_batches AS b
                JOIN shoplake_v2.commit_groups AS g USING (dataset_id, commit_group_id)
                WHERE b.dataset_id=? AND b.batch_id=?
                """)) {
            statement.setString(1, datasetId);
            statement.setString(2, id);
            try (var rows = statement.executeQuery()) {
                return rows.next() ? new BatchIntent(readIntent(rows), rows.getString(6), rows.getInt(7), rows.getString(8)) : null;
            }
        }
    }

    Set<String> groupBatches(String groupId) throws SQLException {
        var ids = new HashSet<String>();
        try (var statement = db.prepareStatement("""
                SELECT batch_id FROM shoplake_v2.source_batches WHERE dataset_id=? AND commit_group_id=?
                """)) {
            statement.setString(1, datasetId);
            statement.setString(2, groupId);
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    ids.add(rows.getString(1));
                }
            }
        }
        return ids;
    }

    Intent prepare(V2CommitGroup group, Map<String, V2RawStore.Location> raw) throws SQLException {
        assertOwner();
        db.setAutoCommit(false);
        try {
            try (var statement = db.prepareStatement("""
                    INSERT INTO shoplake_v2.commit_groups (dataset_id, commit_group_id, group_hash, expected_rows)
                    VALUES (?, ?, ?, ?)
                    """)) {
                statement.setString(1, datasetId);
                statement.setString(2, group.groupId());
                statement.setString(3, group.checksum());
                statement.setInt(4, group.rows());
                statement.executeUpdate();
            }
            try (var statement = db.prepareStatement("""
                    INSERT INTO shoplake_v2.source_batches
                    (dataset_id, batch_id, commit_group_id, checksum, row_count, raw_manifest_uri)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """)) {
                for (var batch : group.batches()) {
                    var manifest = batch.manifest();
                    statement.setString(1, datasetId);
                    statement.setString(2, manifest.batchId());
                    statement.setString(3, group.groupId());
                    statement.setString(4, manifest.checksum());
                    statement.setInt(5, manifest.rowCount());
                    statement.setString(6, raw.get(manifest.batchId()).manifest());
                    statement.addBatch();
                }
                statement.executeBatch();
            }
            db.commit();
        } catch (SQLException | RuntimeException failure) {
            db.rollback();
            throw failure;
        } finally {
            db.setAutoCommit(true);
        }
        return new Intent(group.groupId(), group.checksum(), group.rows(), "PREPARED", null);
    }

    void preflight(Intent intent, String eventRows) throws SQLException {
        assertOwner();
        db.setAutoCommit(false);
        try {
            if (!intent.unresolved()) {
                changeStatus(intent.id(), "PREPARED", "COMMITTING");
            }
            // Evaluate the exact registration protocol while still able to roll it back.
            register(intent.id(), 1L, eventRows);
        } finally {
            db.rollback();
            db.setAutoCommit(true);
        }
    }

    void beginCommit(Intent intent) throws SQLException {
        assertOwner();
        release = false;
        if (!intent.status().equals("COMMITTING")) {
            changeStatus(intent.id(), intent.status(), "COMMITTING");
        }
    }

    void noteUnknown(String groupId) throws SQLException {
        assertOwner();
        changeStatus(groupId, "COMMITTING", "COMMIT_UNKNOWN");
    }

    void confirm(String groupId, long snapshotId, String eventRows) throws SQLException {
        assertOwner();
        db.setAutoCommit(false);
        try {
            register(groupId, snapshotId, eventRows);
            db.commit();
        } catch (SQLException | RuntimeException failure) {
            db.rollback();
            throw failure;
        } finally {
            db.setAutoCommit(true);
        }
    }

    void releaseIfReconciled() throws SQLException {
        release = true;
        verifyRequestedRecovery(Set.of());
    }

    private static Intent readIntent(ResultSet rows) throws SQLException {
        return new Intent(rows.getString(1), rows.getString(2), rows.getInt(3), rows.getString(4), rows.getObject(5, Long.class));
    }

    private void changeStatus(String groupId, String oldStatus, String status) throws SQLException {
        try (var statement = db.prepareStatement("""
                UPDATE shoplake_v2.commit_groups SET status=?
                WHERE dataset_id=? AND commit_group_id=? AND status=?
                """)) {
            statement.setString(1, status);
            statement.setString(2, datasetId);
            statement.setString(3, groupId);
            statement.setString(4, oldStatus);
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("Commit state changed for " + groupId);
            }
        }
    }

    private void register(String groupId, long snapshotId, String eventRows) throws SQLException {
        try (var statement = db.prepareStatement("SELECT shoplake_v2.confirm_bronze_commit(?, ?, ?, CAST(? AS jsonb))")) {
            statement.setString(1, datasetId);
            statement.setString(2, groupId);
            statement.setLong(3, snapshotId);
            statement.setString(4, eventRows);
            statement.execute();
        }
        try (var statement = db.prepareStatement("""
                SELECT 1 FROM jsonb_to_recordset(CAST(? AS jsonb))
                    AS incoming(event_id text, entity_type text, entity_id text, snapshot_sequence bigint)
                JOIN shoplake_v2.event_registry AS registered
                    ON registered.dataset_id=? AND registered.entity_type=incoming.entity_type
                    AND registered.entity_id=incoming.entity_id
                    AND registered.snapshot_sequence IS NOT NULL AND registered.event_id<>incoming.event_id
                WHERE incoming.snapshot_sequence IS NOT NULL
                LIMIT 1
                """)) {
            statement.setString(1, eventRows);
            statement.setString(2, datasetId);
            try (var rows = statement.executeQuery()) {
                if (rows.next()) {
                    throw new IllegalArgumentException("A snapshot entity appeared more than once");
                }
            }
        }
    }

    private static Connection connect(String jdbcOverride) throws SQLException {
        String url = jdbcOverride == null ? System.getenv("OPS_POSTGRES_DSN") : jdbcOverride;
        if (url == null || url.isBlank()) {
            throw new IllegalArgumentException("Set OPS_POSTGRES_DSN or pass --jdbc-url");
        }
        var settings = new Properties();
        for (var pair : Map.of("OPS_POSTGRES_USER", "user", "OPS_POSTGRES_PASSWORD", "password").entrySet()) {
            String value = System.getenv(pair.getKey());
            if (value != null) {
                settings.setProperty(pair.getValue(), value);
            }
        }
        if (url.startsWith("postgresql://") || url.startsWith("postgres://")) {
            URI uri;
            try {
                uri = URI.create(url);
            } catch (IllegalArgumentException failure) {
                throw new IllegalArgumentException("OPS_POSTGRES_DSN must be a valid PostgreSQL URI");
            }
            if (uri.getHost() == null || uri.getRawPath() == null || uri.getRawPath().length() < 2 || uri.getFragment() != null) {
                throw new IllegalArgumentException("OPS_POSTGRES_DSN must include host and database");
            }
            if (uri.getRawUserInfo() != null) {
                String[] credentials = uri.getRawUserInfo().split(":", 2);
                settings.setProperty("user", decode(credentials[0]));
                if (credentials.length == 2) {
                    settings.setProperty("password", decode(credentials[1]));
                }
            }
            var target = new StringBuilder("jdbc:postgresql://").append(uri.getHost());
            if (uri.getPort() >= 0) {
                target.append(':').append(uri.getPort());
            }
            target.append(uri.getRawPath());
            if (uri.getRawQuery() != null) {
                target.append('?').append(uri.getRawQuery());
            }
            url = target.toString();
        } else if (!url.startsWith("jdbc:postgresql:")) {
            throw new IllegalArgumentException("Use a PostgreSQL URI or JDBC PostgreSQL URL");
        }
        return DriverManager.getConnection(url, settings);
    }

    private static String decode(String userInfo) {
        return URLDecoder.decode(userInfo.replace("+", "%2B"), StandardCharsets.UTF_8);
    }

    @Override
    public void close() throws SQLException {
        try (db) {
            if (release) {
                try (var statement = db.prepareStatement("""
                        DELETE FROM shoplake_v2.writer_ownership WHERE warehouse_key=? AND owner_token=?
                        """)) {
                    statement.setString(1, dataset.warehouseKey());
                    statement.setObject(2, owner);
                    statement.executeUpdate();
                }
            }
        }
    }
}
