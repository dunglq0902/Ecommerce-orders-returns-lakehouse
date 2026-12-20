package io.shoplake.ingestion;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.util.Arrays;
import java.util.Map;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.core.checksums.ResponseChecksumValidation;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.S3Exception;

final class RawStore implements AutoCloseable {
    private final S3Client s3;
    private final String bucket;

    RawStore() {
        this(System.getenv());
    }

    RawStore(Map<String, String> env) {
        bucket = LakekeeperCatalog.required(env, "S3_RAW_BUCKET");
        s3 = S3Client.builder()
                .endpointOverride(URI.create(LakekeeperCatalog.endpoint(env, "S3_ENDPOINT_URL")))
                .region(Region.of(env.getOrDefault("S3_REGION", "us-east-1")))
                .forcePathStyle(true)
                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(
                        LakekeeperCatalog.required(env, "S3_ACCESS_KEY_ID"),
                        LakekeeperCatalog.required(env, "S3_SECRET_ACCESS_KEY"))))
                .requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED)
                .responseChecksumValidation(ResponseChecksumValidation.WHEN_REQUIRED)
                .build();
    }

    record Location(String data, String manifest) {}

    Location stage(Batch batch, String registeredManifest) throws IOException {
        Batch.Manifest manifest = batch.manifest();
        String prefix = "dataset_id=" + manifest.datasetId() + "/";
        prefix += manifest.snapshot() ? "snapshot/snapshot_id=" + manifest.snapshotId() : "cdc";
        prefix += "/batch_id=" + manifest.batchId() + "/";
        String root = "s3://" + bucket + "/";
        // Bronze source_uri must stay byte-for-byte identical during replay and recovery.
        if ((root + "v2/" + prefix + "manifest.json").equals(registeredManifest)) {
            prefix = "v2/" + prefix;
        }
        String dataKey = prefix + "events.jsonl";
        String manifestKey = prefix + "manifest.json";
        if (registeredManifest == null) {
            immutablePut(dataKey, batch.dataBytes(), "application/x-ndjson");
            immutablePut(manifestKey, batch.manifestBytes(), "application/json");
        } else {
            if (!registeredManifest.equals(root + manifestKey)) {
                throw new IllegalStateException("Configured Raw location differs from immutable batch registry");
            }
            if (!verifyExisting(dataKey, batch.dataBytes()) || !verifyExisting(manifestKey, batch.manifestBytes())) {
                throw new IOException("Registered Raw object missing for batch " + manifest.batchId());
            }
        }
        return new Location(root + dataKey, root + manifestKey);
    }

    private void immutablePut(String key, byte[] bytes, String contentType) throws IOException {
        if (verifyExisting(key, bytes)) {
            return;
        }
        try {
            s3.putObject(request -> request.bucket(bucket).key(key).contentType(contentType).ifNoneMatch("*"),
                    RequestBody.fromBytes(bytes));
        } catch (S3Exception concurrent) {
            if (concurrent.statusCode() != 412) {
                throw concurrent;
            }
        }
        if (!verifyExisting(key, bytes)) {
            throw new IOException("S3 object was not visible after PUT: " + key);
        }
    }

    private boolean verifyExisting(String key, byte[] expected) throws IOException {
        try (InputStream stream = s3.getObject(request -> request.bucket(bucket).key(key))) {
            byte[] chunk = new byte[64 * 1024];
            int offset = 0;
            int count;
            while ((count = stream.read(chunk)) != -1) {
                if (offset + count > expected.length
                        || !Arrays.equals(chunk, 0, count, expected, offset, offset + count)) {
                    throw new IOException("Immutable Raw object differs from batch bytes: " + key);
                }
                offset += count;
            }
            if (offset != expected.length) {
                throw new IOException("Immutable Raw object length differs from batch: " + key);
            }
            return true;
        } catch (S3Exception absent) {
            if (absent.statusCode() == 404) {
                return false;
            }
            throw absent;
        }
    }

    @Override
    public void close() {
        s3.close();
    }
}
