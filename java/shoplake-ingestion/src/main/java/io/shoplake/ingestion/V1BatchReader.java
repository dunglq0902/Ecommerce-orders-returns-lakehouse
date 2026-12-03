package io.shoplake.ingestion;

import static io.shoplake.ingestion.V1Batch.SOURCE_SYSTEM;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.core.json.JsonWriteFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;

/** Evaluates the bounded V1 JSONL contract before an Iceberg append can begin. */
public final class V1BatchReader {
    static final int MANIFEST_LIMIT = 64 * 1024;
    static final int DATA_LIMIT = 32 * 1024 * 1024;
    static final int ROW_LIMIT = 25_000;
    private static final Pattern NON_WHITESPACE = Pattern.compile("\\S", Pattern.UNICODE_CHARACTER_CLASS);
    static final Pattern BATCH_ID = Pattern.compile("[A-Za-z0-9][A-Za-z0-9_.-]*");
    static final Pattern SHA_256 = Pattern.compile("[0-9a-f]{64}");
    private static final Pattern WINDOWS_DRIVE = Pattern.compile("^[A-Za-z]:.*");
    static final DateTimeFormatter CANONICAL_TIME = new DateTimeFormatterBuilder().appendInstant(6).toFormatter();
    static final ObjectMapper JSON = new ObjectMapper(JsonFactory.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .disable(JsonWriteFeature.WRITE_HEX_UPPER_CASE)
            .build())
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final Set<String> MANIFEST_FIELDS =
            Set.of("batch_id", "file_name", "checksum", "row_count", "received_at", "source_system");
    private static final Set<String> EVENT_FIELDS = Set.of(
            "event_id", "entity_type", "entity_id", "source_version", "schema_version", "occurred_at", "payload");
    private static final Set<String> PAYLOAD_FIELDS = Set.of("created_at", "updated_at", "deleted_at", "source_system");

    public V1Batch read(Path manifestPath) throws IOException {
        Path manifestFile = manifestPath.toRealPath();
        V1Batch.Manifest manifest;
        try {
            manifest = manifest(JSON.readTree(utf8(readBounded(manifestFile, MANIFEST_LIMIT))));
        } catch (IOException | IllegalArgumentException ex) {
            throw new IllegalArgumentException(manifestFile + ": invalid manifest: " + ex.getMessage(), ex);
        }
        Path dataFile = manifestFile.getParent().resolve(manifest.fileName()).toRealPath();
        require(dataFile.startsWith(manifestFile.getParent()), "file_name resolves outside manifest directory");
        byte[] dataBytes = readBounded(dataFile, DATA_LIMIT);
        require(sha256(dataBytes).equals(manifest.checksum()), dataFile + ": checksum mismatch");

        String[] lines = utf8(dataBytes).split("\n", -1);
        int lineCount = lines[lines.length - 1].isEmpty() ? lines.length - 1 : lines.length;
        require(lineCount == manifest.rowCount(), dataFile + ": row_count mismatch");
        var eventIds = new HashSet<String>();
        var events = new ArrayList<V1Batch.Event>(lineCount);
        for (int i = 0; i < lineCount; i++) {
            try {
                V1Batch.Event event = event(JSON.readTree(lines[i]));
                require(eventIds.add(event.eventId()), "duplicate event_id");
                events.add(event);
            } catch (IOException | IllegalArgumentException ex) {
                throw new IllegalArgumentException(dataFile + ": line " + (i + 1) + ": " + ex.getMessage(), ex);
            }
        }
        return new V1Batch(manifest, dataFile.toUri().toString(), events);
    }

    private static V1Batch.Manifest manifest(JsonNode value) {
        require(value != null && value.isObject(), "expected a manifest object");
        var manifest = (ObjectNode) value;
        if (manifest.has("sha256") && !manifest.has("checksum")) {
            manifest.set("checksum", manifest.remove("sha256"));
        }
        requireFields(manifest, MANIFEST_FIELDS);
        String batchId = text(manifest, "batch_id");
        require(BATCH_ID.matcher(batchId).matches(), "invalid batch_id");
        String fileName = fileName(manifest);
        String checksum = text(manifest, "checksum");
        require(SHA_256.matcher(checksum).matches(), "invalid checksum");
        require(SOURCE_SYSTEM.equals(text(manifest, "source_system")), "unsupported source_system");
        return new V1Batch.Manifest(
                batchId, fileName, checksum, (int) positive(manifest, "row_count", ROW_LIMIT),
                timestamp(manifest, "received_at"));
    }

    static String fileName(JsonNode manifest) {
        String fileName = text(manifest, "file_name");
        require(fileName.endsWith(".jsonl")
                        && !fileName.startsWith("/")
                        && !fileName.contains("\\")
                        && !fileName.contains("://")
                        && fileName.indexOf('\0') < 0
                        && !WINDOWS_DRIVE.matcher(fileName).matches()
                        && !Arrays.asList(fileName.split("/")).contains(".."),
                "file_name must be a relative .jsonl path without traversal");
        return fileName;
    }

    private static V1Batch.Event event(JsonNode event) throws IOException {
        requireFields(event, EVENT_FIELDS);
        String entityType = text(event, "entity_type");
        String entityId = text(event, "entity_id");
        String eventId = text(event, "event_id");
        long sourceVersion = positive(event, "source_version", Long.MAX_VALUE);
        positive(event, "schema_version", 1);
        Instant occurredAt = timestamp(event, "occurred_at");
        JsonNode payload = event.get("payload");
        validatePayload(entityType, entityId, payload, false);
        ObjectNode identity = JSON.createObjectNode();
        identity.put("entity_type", entityType);
        identity.put("entity_id", entityId);
        identity.put("source_version", sourceVersion);
        identity.put("schema_version", 1);
        identity.put("occurred_at", CANONICAL_TIME.format(occurredAt));
        identity.set("payload", payload);
        return new V1Batch.Event(eventId, entityType, entityId, sourceVersion, occurredAt,
                canonicalJson(payload), sha256(canonicalJson(identity).getBytes(StandardCharsets.UTF_8)));
    }

    static void validatePayload(String entityType, String entityId, JsonNode value, boolean v2) {
        Set<String> entityFields = switch (entityType) {
            case "product" -> Set.of("product_id", "product_name", "category", "list_price_vnd");
            case "customer" -> Set.of("customer_id", "name", "segment", "email", "phone", "address");
            case "order" -> Set.of("order_id", "status", "completed_at");
            case "order_item" -> Set.of("order_item_id", "order_id", "product_id", "quantity", "unit_price_vnd", "line_amount_vnd");
            case "return" -> Set.of("return_id", "order_id", "order_item_id", "status", "return_quantity", "refund_amount_vnd", "returned_at");
            default -> throw new IllegalArgumentException("unsupported entity_type");
        };
        var fields = new HashSet<>(PAYLOAD_FIELDS);
        fields.addAll(entityFields);
        require(v2 || !entityType.equals("customer"), "unsupported entity_type");
        if (v2 && entityType.equals("order")) {
            fields.add("customer_id");
        }
        requireFields(value, fields);
        var payload = (ObjectNode) value;
        require(entityId.equals(text(payload, entityType + "_id")), "entity_id must match the payload primary key");
        require(SOURCE_SYSTEM.equals(text(payload, "source_system")), "unsupported source_system");
        Instant created = normalizeTimestamp(payload, "created_at");
        Instant updated = normalizeTimestamp(payload, "updated_at");
        require(!updated.isBefore(created), "updated_at must not precede created_at");
        if (!payload.get("deleted_at").isNull()) {
            inRange(normalizeTimestamp(payload, "deleted_at"), created, updated, "deleted_at");
        }
        switch (entityType) {
            case "product" -> {
                text(payload, "product_name");
                text(payload, "category");
                positive(payload, "list_price_vnd", Long.MAX_VALUE);
            }
            case "customer" -> {
                for (String field : Set.of("name", "email", "phone", "address")) {
                    text(payload, field);
                }
                require(Set.of("prospect", "regular", "frequent", "vip").contains(text(payload, "segment")),
                        "invalid customer segment");
            }
            case "order" -> {
                if (v2) {
                    text(payload, "customer_id");
                }
                String status = text(payload, "status");
                require(Set.of("pending", "completed", "cancelled").contains(status), "invalid order status");
                boolean completed = !payload.get("completed_at").isNull();
                require(completed == status.equals("completed"), "completed_at is required only for completed orders");
                if (completed) {
                    inRange(normalizeTimestamp(payload, "completed_at"), created, updated, "completed_at");
                }
            }
            case "order_item" -> {
                text(payload, "order_id");
                text(payload, "product_id");
                long quantity = positive(payload, "quantity", Integer.MAX_VALUE);
                long price = positive(payload, "unit_price_vnd", Long.MAX_VALUE);
                long amount = positive(payload, "line_amount_vnd", Long.MAX_VALUE);
                require(price <= Long.MAX_VALUE / quantity && quantity * price == amount,
                        "line_amount_vnd must equal quantity * unit_price_vnd");
            }
            case "return" -> {
                text(payload, "order_id");
                text(payload, "order_item_id");
                require(Set.of("requested", "refunded", "rejected").contains(text(payload, "status")),
                        "invalid return status");
                positive(payload, "return_quantity", Integer.MAX_VALUE);
                positive(payload, "refund_amount_vnd", Long.MAX_VALUE);
                inRange(normalizeTimestamp(payload, "returned_at"), created, updated, "returned_at");
            }
        }
    }

    private static Instant normalizeTimestamp(ObjectNode object, String field) {
        Instant instant = timestamp(object, field);
        object.put(field, CANONICAL_TIME.format(instant));
        return instant;
    }

    static Instant timestamp(JsonNode object, String field) {
        String value = text(object, field);
        if (value.length() > 10 && value.charAt(10) == ' ') {
            value = value.substring(0, 10) + 'T' + value.substring(11);
        }
        try {
            Instant normalized = OffsetDateTime.parse(value).toInstant().truncatedTo(ChronoUnit.MICROS);
            int year = normalized.atOffset(java.time.ZoneOffset.UTC).getYear();
            require(year >= 1 && year <= 9999, "timestamp outside V1 year range");
            return normalized;
        } catch (java.time.DateTimeException ex) {
            throw new IllegalArgumentException(field + " must be an ISO-8601 timestamp with a timezone", ex);
        }
    }

    private static void inRange(Instant value, Instant start, Instant end, String field) {
        require(!value.isBefore(start) && !value.isAfter(end), field + " must be between created_at and updated_at");
    }

    static void requireFields(JsonNode object, Set<String> expected) {
        require(object != null && object.isObject(), "expected a JSON object");
        var actual = new HashSet<String>();
        object.fieldNames().forEachRemaining(actual::add);
        require(expected.equals(actual), "expected exactly the fields " + new TreeSet<>(expected));
    }

    static String text(JsonNode object, String field) {
        JsonNode value = object.get(field);
        require(value != null && value.isTextual() && NON_WHITESPACE.matcher(value.textValue()).find(),
                field + " must be a nonempty string");
        require(StandardCharsets.UTF_8.newEncoder().canEncode(value.textValue()), field + " contains an unpaired surrogate");
        return value.textValue();
    }

    static long positive(JsonNode object, String field, long max) {
        JsonNode value = object.get(field);
        require(value != null && value.isIntegralNumber() && value.canConvertToLong()
                        && value.longValue() > 0 && value.longValue() <= max,
                field + " must be a positive integer no larger than " + max);
        return value.longValue();
    }

    static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalArgumentException(message);
        }
    }

    static byte[] readBounded(Path path, int limit) throws IOException {
        try (var input = Files.newInputStream(path)) {
            byte[] bytes = input.readNBytes(limit + 1);
            require(bytes.length <= limit, path + " exceeds " + limit + " bytes");
            return bytes;
        }
    }

    static String utf8(byte[] bytes) throws IOException {
        return StandardCharsets.UTF_8.newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT)
                .decode(ByteBuffer.wrap(bytes)).toString();
    }

    static String canonicalJson(JsonNode object) throws IOException {
        return JSON.writeValueAsString(sortObjectKeys(object));
    }

    private static ObjectNode sortObjectKeys(JsonNode object) {
        ObjectNode ordered = JSON.createObjectNode();
        var names = new TreeSet<String>();
        object.fieldNames().forEachRemaining(names::add);
        for (String name : names) {
            JsonNode value = object.get(name);
            ordered.set(name, value.isObject() ? sortObjectKeys(value) : value);
        }
        return ordered;
    }

    static String sha256(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }
}
