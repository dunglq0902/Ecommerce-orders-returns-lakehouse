package io.shoplake.ingestion;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class RawStoreTest {
    private final Map<String, byte[]> objects = new ConcurrentHashMap<>();
    private final List<String> writes = new CopyOnWriteArrayList<>();
    private HttpServer server;
    private RawStore store;

    @BeforeEach
    void open() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/raw/", exchange -> {
            try (exchange) {
                String key = exchange.getRequestURI().getPath().substring("/raw/".length());
                if (exchange.getRequestMethod().equals("PUT")) {
                    writes.add(key);
                    boolean conditional = "*".equals(exchange.getRequestHeaders().getFirst("If-None-Match"));
                    boolean created = conditional && objects.putIfAbsent(key, payload(exchange)) == null;
                    exchange.sendResponseHeaders(created ? 200 : 412, -1);
                } else {
                    byte[] bytes = objects.get(key);
                    if (bytes == null) {
                        exchange.sendResponseHeaders(404, -1);
                    } else {
                        exchange.sendResponseHeaders(200, bytes.length);
                        exchange.getResponseBody().write(bytes);
                    }
                }
            }
        });
        server.start();
        store = new RawStore(Map.of("S3_RAW_BUCKET", "raw", "S3_ACCESS_KEY_ID", "test", "S3_SECRET_ACCESS_KEY", "test",
                "S3_ENDPOINT_URL", "http://127.0.0.1:" + server.getAddress().getPort()));
    }

    // HTTPServer strips HTTP framing but not the SDK's signed aws-chunked envelope.
    private static byte[] payload(HttpExchange exchange) throws IOException {
        var body = exchange.getRequestBody();
        if (exchange.getRequestHeaders().getFirst("x-amz-decoded-content-length") == null) {
            return body.readAllBytes();
        }
        var out = new ByteArrayOutputStream();
        while (true) {
            var line = new StringBuilder();
            int ch;
            while ((ch = body.read()) != '\n') {
                if (ch == -1) throw new IOException("Missing chunk header");
                line.append((char) ch);
            }
            int size = Integer.parseInt(line.toString().trim().split(";", 2)[0], 16);
            if (size == 0) return out.toByteArray();
            out.write(body.readNBytes(size));
            if (body.read() != '\r' || body.read() != '\n') throw new IOException("Invalid chunk");
        }
    }

    @AfterEach
    void close() {
        server.stop(0);
        store.close();
    }

    @Test
    void stagesFreshCdcOnceAndReplaysRegisteredSnapshotAtItsOriginalLocation() throws Exception {
        var reader = new BatchReader();
        var cdc = reader.read(Path.of("../../fixtures/C101.manifest.json"));
        String current = "dataset_id=shoplake-tiny/cdc/batch_id=C101/";
        var staged = store.stage(cdc, null);
        assertEquals("s3://raw/" + current + "manifest.json", staged.manifest());
        assertEquals(staged, store.stage(cdc, staged.manifest()));

        var snapshot = reader.read(Path.of("../../fixtures/S01.manifest.json"));
        String legacy = "v2/dataset_id=shoplake-tiny/snapshot/snapshot_id=H100/batch_id=S01/";
        objects.put(legacy + "events.jsonl", snapshot.dataBytes());
        objects.put(legacy + "manifest.json", snapshot.manifestBytes());
        String uri = "s3://raw/" + legacy + "manifest.json";
        assertEquals(new RawStore.Location("s3://raw/" + legacy + "events.jsonl", uri), store.stage(snapshot, uri));
        assertEquals(List.of(current + "events.jsonl", current + "manifest.json"), writes);
    }

    @Test
    void missingOrConflictingRegisteredObjectsNeverFallBackOrCreateCopies() throws Exception {
        var cdc = new BatchReader().read(Path.of("../../fixtures/C101.manifest.json"));
        String key = "dataset_id=shoplake-tiny/cdc/batch_id=C101/";
        objects.put(key + "events.jsonl", cdc.dataBytes());
        objects.put(key + "manifest.json", cdc.manifestBytes());
        String uri = "s3://raw/v2/" + key + "manifest.json";
        assertThrows(IOException.class, () -> store.stage(cdc, uri));
        objects.put("v2/" + key + "events.jsonl", cdc.dataBytes());
        objects.put("v2/" + key + "manifest.json", new byte[]{1});
        assertThrows(IOException.class, () -> store.stage(cdc, uri));
        assertThrows(IllegalStateException.class, () -> store.stage(cdc, uri.replace("C101", "C102")));
        assertThrows(IllegalStateException.class, () -> store.stage(cdc, uri.replace("raw/", "other/")));
        assertTrue(writes.isEmpty());
    }
}
