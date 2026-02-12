package com.surgiflow.alert;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

class AlertStoreTest {

    @Test
    void shouldAckExistingAlert() {
        AlertStore store = new AlertStore();
        AlertRecord record = new AlertRecord();
        record.setAlertId("a-1");
        record.setCreatedTs(Instant.now());
        record.setStatus("OPEN");
        store.upsert(record);

        AlertRecord acked = store.ack("a-1").orElseThrow();
        assertEquals("ACKED", acked.getStatus());
        assertNotNull(acked.getAckedTs());
    }

    @Test
    void shouldReturnEmptyWhenAckingUnknownAlert() {
        AlertStore store = new AlertStore();
        assertTrue(store.ack("does-not-exist").isEmpty());
    }

    @Test
    void shouldMergeDuplicateByFingerprintWithinWindow() {
        AlertStore store = new AlertStore();

        AlertRecord first = new AlertRecord();
        first.setAlertId("a-1");
        first.setSiteId("site-01");
        first.setProcedureId("proc-01");
        first.setSeverity("HIGH");
        first.setMessage("Pressure spike detected");
        first.setFingerprint("site-01|proc-01|high|pressure spike detected");
        first.setCreatedTs(Instant.now());

        AlertRecord second = new AlertRecord();
        second.setAlertId("a-2");
        second.setSiteId("site-01");
        second.setProcedureId("proc-01");
        second.setSeverity("HIGH");
        second.setMessage("Pressure spike detected");
        second.setFingerprint("site-01|proc-01|high|pressure spike detected");
        second.setCreatedTs(Instant.now().plusSeconds(10));

        store.upsert(first);
        AlertRecord merged = store.upsert(second);

        assertEquals("a-1", merged.getAlertId());
        assertEquals(2, merged.getOccurrences());
        assertEquals(1, store.list(Optional.empty(), Optional.empty(), 100).size());
    }

    @Test
    void shouldExposeAlertStats() {
        AlertStore store = new AlertStore();

        AlertRecord open = new AlertRecord();
        open.setAlertId("a-1");
        open.setSeverity("CRITICAL");
        open.setStatus("OPEN");
        open.setCreatedTs(Instant.now());
        open.setSiteId("site-01");
        open.setProcedureId("proc-01");
        open.setMessage("Critical issue");

        AlertRecord acked = new AlertRecord();
        acked.setAlertId("a-2");
        acked.setSeverity("HIGH");
        acked.setStatus("OPEN");
        acked.setCreatedTs(Instant.now());
        acked.setSiteId("site-01");
        acked.setProcedureId("proc-01");
        acked.setMessage("High issue");

        store.upsert(open);
        store.upsert(acked);
        store.ack("a-2");

        Map<String, Object> stats = store.stats();

        assertEquals(2L, stats.get("total_alerts"));
        assertEquals(1L, stats.get("open_alerts"));
        assertEquals(1L, stats.get("acked_alerts"));
        assertEquals(1L, stats.get("critical_open_alerts"));
    }
}
