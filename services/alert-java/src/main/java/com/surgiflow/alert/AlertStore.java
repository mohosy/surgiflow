package com.surgiflow.alert;

import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class AlertStore {
    private final Map<String, AlertRecord> alerts = new ConcurrentHashMap<>();
    private final Map<String, String> fingerprintToAlertId = new ConcurrentHashMap<>();
    private final Duration dedupeWindow = Duration.ofSeconds(120);

    public AlertRecord upsert(AlertRecord alert) {
        normalize(alert);

        if (alert.getFingerprint() != null && !alert.getFingerprint().isBlank()) {
            String existingId = fingerprintToAlertId.get(alert.getFingerprint());
            if (existingId != null) {
                AlertRecord existing = alerts.get(existingId);
                if (existing != null && shouldMerge(existing, alert)) {
                    merge(existing, alert);
                    alerts.put(existingId, existing);
                    return existing;
                }
            }
        }

        alerts.put(alert.getAlertId(), alert);
        if (alert.getFingerprint() != null && !alert.getFingerprint().isBlank()) {
            fingerprintToAlertId.put(alert.getFingerprint(), alert.getAlertId());
        }
        return alert;
    }

    public List<AlertRecord> list(Optional<String> severity, Optional<String> status, int limit) {
        List<AlertRecord> values = new ArrayList<>();
        for (AlertRecord alert : alerts.values()) {
            if (severity.isPresent() && !severity.get().equalsIgnoreCase(alert.getSeverity())) {
                continue;
            }
            if (status.isPresent() && !status.get().equalsIgnoreCase(alert.getStatus())) {
                continue;
            }
            values.add(alert);
        }

        values.sort(Comparator.comparing(AlertRecord::getCreatedTs, Comparator.nullsLast(Comparator.reverseOrder())));
        return values.stream().limit(limit).toList();
    }

    public Optional<AlertRecord> ack(String alertId) {
        AlertRecord alert = alerts.get(alertId);
        if (alert == null) {
            return Optional.empty();
        }
        alert.setStatus("ACKED");
        alert.setAckedTs(Instant.now());
        alerts.put(alertId, alert);
        return Optional.of(alert);
    }

    public Map<String, Object> stats() {
        long total = alerts.size();
        long open = alerts.values().stream().filter(a -> "OPEN".equalsIgnoreCase(a.getStatus())).count();
        long acked = alerts.values().stream().filter(a -> "ACKED".equalsIgnoreCase(a.getStatus())).count();
        long criticalOpen = alerts.values().stream()
                .filter(a -> "OPEN".equalsIgnoreCase(a.getStatus()))
                .filter(a -> "CRITICAL".equalsIgnoreCase(a.getSeverity()))
                .count();

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("total_alerts", total);
        out.put("open_alerts", open);
        out.put("acked_alerts", acked);
        out.put("critical_open_alerts", criticalOpen);
        out.put("unique_fingerprints", fingerprintToAlertId.size());
        return out;
    }

    private void normalize(AlertRecord alert) {
        if (alert.getStatus() == null) {
            alert.setStatus("OPEN");
        }
        if (alert.getOccurrences() == null || alert.getOccurrences() < 1) {
            alert.setOccurrences(1);
        }
        if (alert.getCreatedTs() == null) {
            alert.setCreatedTs(Instant.now());
        }
        if ((alert.getFingerprint() == null || alert.getFingerprint().isBlank())
                && alert.getSiteId() != null
                && alert.getProcedureId() != null
                && alert.getSeverity() != null
                && alert.getMessage() != null) {
            alert.setFingerprint(
                    String.format(
                            "%s|%s|%s|%s",
                            alert.getSiteId(),
                            alert.getProcedureId(),
                            alert.getSeverity(),
                            alert.getMessage()
                    ).toLowerCase()
            );
        }
    }

    private boolean shouldMerge(AlertRecord existing, AlertRecord incoming) {
        if (!"OPEN".equalsIgnoreCase(existing.getStatus())) {
            return false;
        }
        if (existing.getCreatedTs() == null || incoming.getCreatedTs() == null) {
            return true;
        }
        Instant cutoff = existing.getCreatedTs().plus(dedupeWindow);
        return !incoming.getCreatedTs().isAfter(cutoff);
    }

    private void merge(AlertRecord existing, AlertRecord incoming) {
        int existingOccurrences = existing.getOccurrences() == null ? 1 : existing.getOccurrences();
        int incomingOccurrences = incoming.getOccurrences() == null ? 1 : incoming.getOccurrences();
        existing.setOccurrences(existingOccurrences + incomingOccurrences);

        if (incoming.getCreatedTs() != null &&
                (existing.getCreatedTs() == null || incoming.getCreatedTs().isAfter(existing.getCreatedTs()))) {
            existing.setCreatedTs(incoming.getCreatedTs());
        }

        if (incoming.getSeverity() != null) {
            existing.setSeverity(incoming.getSeverity());
        }
        if (incoming.getMessage() != null) {
            existing.setMessage(incoming.getMessage());
        }
    }
}
