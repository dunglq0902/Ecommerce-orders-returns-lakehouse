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

final class V2RawStore implements AutoCloseable {
    private final S3Client s3;
    private final String bucket;

    V2RawStore() {
        Map<String, String> env = System.getenv();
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

    Location stage(V2Batch batch) throws IOException {
        V2Batch.Manifest manifest = batch.manifest();
        String prefix = "v2/dataset_id=" + manifest.datasetId() + "/";
        prefix += manifest.snapshot() ? "snapshot/snapshot_id=" + manifest.snapshotId() : "cdc";
        prefix += "/batch_id=" + manifest.batchId() + "/";
        String dataKey = prefix + "events.jsonl";
        String manifestKey = prefix + "manifest.json";
        immutablePut(dataKey, batch.dataBytes(), "application/x-ndjson");
        immutablePut(manifestKey, batch.manifestBytes(), "application/json");
        return new Location("s3://" + bucket + "/" + dataKey, "s3://" + bucket + "/" + manifestKey);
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
