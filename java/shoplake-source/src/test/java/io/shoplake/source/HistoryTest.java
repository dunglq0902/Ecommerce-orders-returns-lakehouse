package io.shoplake.source;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import picocli.CommandLine;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

class HistoryTest {
    @TempDir
    Path temp;

    private static void history(Path spool, String... interval) {
        var args = new ArrayList<>(List.of("generate", "history", "--dataset", "tiny",
                "--spool", spool.toString(), "--seed", "73", "--high-watermark", "100"));
        args.addAll(List.of(interval));
        assertEquals(0, new CommandLine(new SourceMain()).setCaseInsensitiveEnumValuesAllowed(true)
                .execute(args.toArray(String[]::new)));
    }

    private static List<String> rows(Path spool, long first) throws IOException {
        List<String> rows = new ArrayList<>();
        try (var files = Files.list(spool)) {
            for (Path path : files.filter(p -> p.toString().endsWith(".manifest.json")).sorted().toList()) {
                var manifest = Spool.JSON.readTree(Files.readAllBytes(path));
                var batch = Spool.transfer(path);
                var lines = Files.readAllLines(batch.data());
                assertEquals(lines.size(), batch.rowCount());
                assertEquals(first + rows.size(), manifest.get("first_source_position").asLong());
                for (String line : lines) {
                    assertEquals(first + rows.size(), Spool.JSON.readTree(line).get("source_position").asLong());
                    rows.add(line);
                }
                assertEquals(first + rows.size() - 1, manifest.get("last_source_position").asLong());
            }
        }
        return rows;
    }

    @Test
    void consecutiveCliRangesAndRetryMatchDefaultHistoryAcrossSplitTransaction() throws IOException {
        Path full = temp.resolve("full");
        Path split = temp.resolve("split");
        history(full);
        List<String> expected = rows(full, 101);
        assertEquals(10, expected.size());

        // End on the order at 106 and resume with its item at 107.
        history(split, "--events", "6");
        assertEquals(expected.subList(0, 6), rows(split, 101));
        for (int attempt = 0; attempt < 2; attempt++) {
            history(split, "--from-position", "107", "--events", "4", "--batch-rows", "3");
            assertEquals(expected, rows(split, 101));
        }
        var order = Spool.JSON.readTree(expected.get(5));
        var item = Spool.JSON.readTree(expected.get(6));
        assertEquals(order.get("transaction_id"), item.get("transaction_id"));
        assertEquals(2, order.get("transaction_event_count").asInt());
        assertEquals(2, item.get("transaction_sequence").asInt());
    }

    @Test
    void rejectsInvalidRangesBeforeWritingAndAllowsLastSupportedPosition() throws IOException {
        var settings = new SourceSettings(SourceProfile.TINY, "tiny", 73, 100, "H100");
        Path path = temp.resolve("bounds");
        var spool = new Spool(path, settings, 1);
        long last = settings.watermark() + Events.MAX_HISTORY_ORDINAL;
        assertThrows(IllegalArgumentException.class, () -> spool.writeCdc(100, 1));
        assertThrows(IllegalArgumentException.class, () -> spool.writeCdc(101, 0));
        assertThrows(IllegalArgumentException.class, () -> spool.writeCdc(last, 2));
        assertThrows(IllegalArgumentException.class, () -> spool.writeCdc(101, Long.MAX_VALUE));
        assertFalse(Files.exists(path));
        assertEquals(new Spool.Result(1, 1), spool.writeCdc(last, 1));
        assertEquals(1, rows(path, last).size());
    }
}
