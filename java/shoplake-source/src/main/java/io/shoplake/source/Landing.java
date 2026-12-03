package io.shoplake.source;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Path;

final class Landing implements Producer.Destination, AutoCloseable {
    private final S3Client s3;
    private final URI uri;
    private final String bucket;
    private final String prefix;

    Landing(URI uri) {
        if (!"s3".equals(uri.getScheme()) || uri.getHost() == null || uri.getUserInfo() != null
                || uri.getPort() != -1 || uri.getFragment() != null || uri.getQuery() != null
                || !uri.getRawPath().matches("(?:/[A-Za-z0-9_-][A-Za-z0-9_.-]*)*/?")) {
            throw new IllegalArgumentException("Landing URI must be s3://bucket/flat/prefix/");
        }
        this.uri = uri;
        bucket = uri.getHost();
        String path = uri.getRawPath();
        prefix = path.length() <= 1 ? "" : path.substring(1) + (path.endsWith("/") ? "" : "/");
        String region = System.getenv().getOrDefault("S3_REGION", "us-east-1");
        s3 = S3Client.builder()
                .endpointOverride(URI.create(requireEnv("S3_ENDPOINT_URL")))
                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(
                        requireEnv("S3_ACCESS_KEY_ID"), requireEnv("S3_SECRET_ACCESS_KEY"))))
                .region(Region.of(region))
                .forcePathStyle(true)
                .build();
    }

    private static String requireEnv(String key) {
        String value = System.getenv(key);
        if (value == null || value.isBlank()) throw new IllegalArgumentException("Missing environment variable " + key);
        return value;
    }

    @Override
    public String identity() {
        return uri.getScheme() + "://" + bucket + "/" + prefix;
    }

    @Override
    public void put(String name, Path data, String expectedHash, String contentType) throws IOException {
        String key = prefix + name;
        if (verifyExisting(key, expectedHash)) return;
        try {
            s3.putObject(PutObjectRequest.builder().bucket(bucket).key(key).ifNoneMatch("*")
                    .contentType(contentType).build(), RequestBody.fromFile(data));
        } catch (S3Exception e) {
            if (e.statusCode() != 412 && e.statusCode() != 409) throw e;
            if (!verifyExisting(key, expectedHash)) throw e;
        }
    }

    private boolean verifyExisting(String key, String expectedHash) throws IOException {
        try (var object = s3.getObject(GetObjectRequest.builder().bucket(bucket).key(key).build())) {
            if (!Spool.hash(object).equals(expectedHash)) {
                throw new IOException("Landing object already exists with different bytes: " + key);
            }
            return true;
        } catch (S3Exception e) {
            if (e.statusCode() == 404) return false;
            throw e;
        }
    }

    @Override
    public void close() {
        s3.close();
    }
}
