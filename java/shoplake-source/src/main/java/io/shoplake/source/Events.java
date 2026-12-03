package io.shoplake.source;

import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

final class Events {
    static final String SOURCE = "synthetic_shop";
    static final Instant SNAPSHOT_TIME = Instant.parse("2026-09-01T00:00:00Z");
    static final Instant FIRST_HISTORY = SNAPSHOT_TIME.plusSeconds(86_400);
    static final long MAX_HISTORY_ORDINAL = 100_000_000_000L;
    private static final DateTimeFormatter TIME = new DateTimeFormatterBuilder().appendInstant(6).toFormatter(Locale.ROOT);
    private static final String[] CATEGORIES = {"apparel", "grocery", "electronics", "home", "outdoors"};

    record Row(long position, Instant observedAt, Map<String, Object> json) {}

    private final SourceSettings settings;
    private final SourceProfile profile;

    Events(SourceSettings settings) {
        this.settings = settings;
        this.profile = settings.profile();
    }

    Row snapshot(long sequence) {
        long productIndex = sequence - profile.customers;
        long orderIndex = productIndex - profile.products;
        long itemIndex = orderIndex - profile.orders;
        String type;
        Map<String, Object> payload;
        Instant occurred;
        if (productIndex < 1) {
            type = "customer";
            occurred = SNAPSHOT_TIME.minusSeconds(180L * 86_400);
            payload = customer(sequence, occurred);
        } else if (orderIndex < 1) {
            type = "product";
            occurred = SNAPSHOT_TIME.minusSeconds(150L * 86_400);
            payload = product(productIndex, occurred, occurred, category(productIndex));
        } else if (itemIndex < 1) {
            type = "order";
            occurred = saleTime(orderIndex);
            payload = order(orderIndex, occurred);
        } else {
            type = "order_item";
            long order = (itemIndex - 1) / SourceProfile.ITEMS_PER_ORDER + 1;
            occurred = saleTime(order);
            payload = item(itemIndex, order, occurred);
        }
        Map<String, Object> event = envelope(type, 1, "SNAPSHOT", "SNAPSHOT", occurred, payload);
        event.put("source_position", null);
        event.put("snapshot_id", settings.snapshotId());
        event.put("snapshot_sequence", sequence);
        return new Row(sequence, SNAPSHOT_TIME, event);
    }

    Row cdc(long position) {
        long ordinal = position - settings.watermark() - 1;
        if (ordinal < 0 || ordinal >= MAX_HISTORY_ORDINAL) {
            throw new IllegalArgumentException("CDC position exceeds the supported generation interval");
        }
        long cycle = ordinal / 5;
        int step = (int) (ordinal % 5);
        long orderIndex = profile.orders + cycle + 1;
        long itemIndex = profile.items() + cycle + 1;
        Instant orderedAt = FIRST_HISTORY.plusSeconds(cycle);
        Instant refundedAt = orderedAt.plusSeconds(86_401);
        String type;
        String operation = "INSERT";
        long version = 1;
        Instant occurred = orderedAt;
        int sequence = 1;
        int count = 1;
        Map<String, Object> payload;
        switch (step) {
            case 0 -> {
                type = "order";
                count = 2;
                payload = order(orderIndex, orderedAt);
            }
            case 1 -> {
                type = "order_item";
                sequence = 2;
                count = 2;
                payload = item(itemIndex, orderIndex, orderedAt);
            }
            case 2 -> {
                type = "return";
                occurred = refundedAt.minusSeconds(1);
                payload = returned(cycle + 1, orderIndex, itemIndex, occurred, occurred, "requested");
            }
            case 3 -> {
                type = "return";
                operation = "UPDATE";
                version = 2;
                occurred = refundedAt;
                payload = returned(cycle + 1, orderIndex, itemIndex, occurred.minusSeconds(1), occurred, "refunded");
            }
            case 4 -> {
                type = "product";
                operation = "UPDATE";
                long productIndex = cycle % profile.products + 1;
                version = cycle / profile.products + 2;
                occurred = refundedAt.plusSeconds(1);
                payload = product(productIndex, SNAPSHOT_TIME.minusSeconds(150L * 86_400), occurred,
                        category(productIndex + version - 1));
            }
            default -> throw new IllegalStateException("Unreachable CDC cycle step");
        }
        Map<String, Object> event = envelope(type, version, "CDC", operation, occurred, payload);
        event.put("source_position", position);
        event.put("transaction_id", "TX" + (position - sequence + 1));
        event.put("transaction_sequence", sequence);
        event.put("transaction_event_count", count);
        return new Row(position, FIRST_HISTORY.plusSeconds(86_410 + ordinal), event);
    }

    private Map<String, Object> envelope(String type, long version, String recordType, String operation,
                                        Instant occurred, Map<String, Object> payload) {
        String entityId = (String) payload.get(type + "_id");
        Map<String, Object> event = new LinkedHashMap<>();
        event.put("dataset_id", settings.dataset());
        event.put("entity_type", type);
        event.put("entity_id", entityId);
        event.put("event_id", type + "-" + entityId + "-v" + version);
        event.put("occurred_at", time(occurred));
        event.put("operation", operation);
        event.put("payload", payload);
        event.put("record_type", recordType);
        event.put("schema_version", 2);
        event.put("source_system", SOURCE);
        event.put("source_version", version);
        return event;
    }

    private Map<String, Object> customer(long customer, Instant created) {
        Map<String, Object> payload = audit(created, created);
        payload.put("customer_id", "C" + customer);
        payload.put("name", "ShopLake Customer " + customer);
        payload.put("email", "customer" + customer + "@example.test");
        payload.put("phone", "+000" + customer);
        payload.put("address", "Synthetic Block " + (customer % 200 + 1));
        payload.put("segment", segment(customer));
        return payload;
    }

    private Map<String, Object> product(long product, Instant created, Instant updated, String category) {
        Map<String, Object> payload = audit(created, updated);
        payload.put("product_id", "P" + product);
        payload.put("product_name", "ShopLake Product " + product);
        payload.put("category", category);
        payload.put("list_price_vnd", price(product));
        return payload;
    }

    private Map<String, Object> order(long order, Instant created) {
        Map<String, Object> payload = audit(created, created);
        payload.put("order_id", "O" + order);
        payload.put("customer_id", "C" + customerFor(order));
        payload.put("status", "completed");
        payload.put("completed_at", time(created));
        return payload;
    }

    private Map<String, Object> item(long item, long order, Instant created) {
        long product = productFor(item);
        int quantity = 1 + (int) bounded(item ^ 0x99A5L, 3);
        long price = price(product);
        Map<String, Object> payload = audit(created, created);
        payload.put("order_item_id", "I" + item);
        payload.put("order_id", "O" + order);
        payload.put("product_id", "P" + product);
        payload.put("quantity", quantity);
        payload.put("unit_price_vnd", price);
        payload.put("line_amount_vnd", price * quantity);
        return payload;
    }

    private Map<String, Object> returned(long id, long order, long item, Instant created, Instant updated, String status) {
        Map<String, Object> payload = audit(created, updated);
        payload.put("return_id", "R" + id);
        payload.put("order_id", "O" + order);
        payload.put("order_item_id", "I" + item);
        payload.put("status", status);
        payload.put("returned_at", time(created));
        payload.put("return_quantity", 1);
        payload.put("refund_amount_vnd", Math.max(1, price(productFor(item)) * 4 / 5));
        return payload;
    }

    private Map<String, Object> audit(Instant created, Instant updated) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("created_at", time(created));
        payload.put("updated_at", time(updated));
        payload.put("deleted_at", null);
        payload.put("source_system", SOURCE);
        return payload;
    }

    private Instant saleTime(long order) {
        return SNAPSHOT_TIME.minusSeconds(1 + bounded(order ^ 0x332EL, 120L * 86_400));
    }

    private String segment(long customer) {
        if (customer <= profile.customers * 20 / 100) return "prospect";
        if (customer <= profile.customers * 70 / 100) return "regular";
        if (customer <= profile.customers * 95 / 100) return "frequent";
        return "vip";
    }

    private long customerFor(long order) {
        long within = (order - 1) % profile.orders + 1;
        long regularEnd = Math.max(1, profile.orders * 15 / 100);
        long frequentEnd = Math.max(regularEnd + 1, profile.orders * 65 / 100);
        long first;
        long last;
        if (within <= regularEnd) {
            first = profile.customers * 20 / 100 + 1;
            last = profile.customers * 70 / 100;
        } else if (within <= frequentEnd) {
            first = profile.customers * 70 / 100 + 1;
            last = profile.customers * 95 / 100;
        } else {
            first = profile.customers * 95 / 100 + 1;
            last = profile.customers;
        }
        return first + bounded(order ^ 0x7631L, last - first + 1);
    }

    private long productFor(long item) {
        long group = bounded(item ^ 0x1731L, 100);
        long popular = Math.max(1, profile.products / 10);
        return 1 + bounded(item ^ 0x923AL, group < 65 ? popular : profile.products);
    }

    private long price(long product) {
        return 10_000 + 1_000 * bounded(product ^ 0x349AL, 120);
    }

    private String category(long product) {
        return CATEGORIES[(int) bounded(product ^ 0x8273L, CATEGORIES.length)];
    }

    private long bounded(long key, long bound) {
        long value = key + settings.seed() * 0x9e3779b97f4a7c15L;
        value = (value ^ (value >>> 30)) * 0xbf58476d1ce4e5b9L;
        value = (value ^ (value >>> 27)) * 0x94d049bb133111ebL;
        return Long.remainderUnsigned(value ^ (value >>> 31), bound);
    }

    static String time(Instant value) {
        return TIME.format(value);
    }
}
