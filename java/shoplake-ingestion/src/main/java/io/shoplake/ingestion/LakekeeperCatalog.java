package io.shoplake.ingestion;

import java.io.IOException;
import java.net.URI;
import java.util.HashMap;
import java.util.Map;

import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.rest.RESTCatalog;

public final class LakekeeperCatalog {
    private LakekeeperCatalog() {}

    public static RESTCatalog connect() throws IOException {
        var environment = System.getenv();
        var properties = new HashMap<String, String>();
        properties.put("uri", endpoint(environment, "CATALOG_URI"));
        properties.put("warehouse", environment.getOrDefault("CATALOG_WAREHOUSE", "shoplake"));
        properties.put("io-impl", ClientS3FileIO.class.getName());
        // Validate configuration before opening an HTTP connection.
        storageProperties(environment);
        optional(environment, properties, "CATALOG_TOKEN", "token");
        optional(environment, properties, "CATALOG_CREDENTIAL", "credential");
        if (properties.containsKey("token") && properties.containsKey("credential")) {
            throw new IllegalArgumentException("Choose CATALOG_TOKEN or CATALOG_CREDENTIAL");
        }
        var catalog = new RESTCatalog();
        try {
            catalog.initialize("shoplake", properties);
            String expected = environment.get("WAREHOUSE_ID");
            if (expected != null && !expected.isBlank() && !expected.equals(catalog.properties().get("prefix"))) {
                throw new IllegalArgumentException("Catalog warehouse name resolves to a different warehouse UUID");
            }
            return catalog;
        } catch (RuntimeException failure) {
            try {
                catalog.close();
            } catch (IOException closed) {
                failure.addSuppressed(closed);
            }
            throw failure;
        }
    }

    private static Map<String, String> storageProperties(Map<String, String> environment) {
        return Map.of(
                "s3.endpoint", endpoint(environment, "S3_ENDPOINT_URL"),
                "s3.access-key-id", required(environment, "S3_ACCESS_KEY_ID"),
                "s3.secret-access-key", required(environment, "S3_SECRET_ACCESS_KEY"),
                "client.region", environment.getOrDefault("S3_REGION", "us-east-1"),
                "s3.path-style-access", "true");
    }

    private static String endpoint(Map<String, String> environment, String name) {
        URI uri;
        try {
            uri = URI.create(required(environment, name));
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException("Invalid or missing HTTP(S) endpoint " + name);
        }
        if (!("http".equalsIgnoreCase(uri.getScheme()) || "https".equalsIgnoreCase(uri.getScheme()))
                || uri.getHost() == null || uri.getRawUserInfo() != null
                || uri.getRawQuery() != null || uri.getRawFragment() != null) {
            throw new IllegalArgumentException("Invalid HTTP(S) endpoint " + name);
        }
        return uri.toString();
    }

    private static String required(Map<String, String> environment, String name) {
        String value = environment.get(name);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing environment variable " + name);
        }
        return value;
    }

    private static void optional(Map<String, String> environment, Map<String, String> properties,
                                 String environmentKey, String propertyKey) {
        String value = environment.get(environmentKey);
        if (value != null && !value.isBlank()) {
            properties.put(propertyKey, value);
        }
    }

    /**
     * The catalog advertises the cluster's S3 endpoint. Static client credentials
     * and an explicit endpoint let processes outside the cluster read the same warehouse.
     */
    public static final class ClientS3FileIO extends S3FileIO {
        @Override
        public void initialize(Map<String, String> properties) {
            var settings = new HashMap<>(properties);
            settings.putAll(storageProperties(System.getenv()));
            super.initialize(settings);
        }
    }
}
