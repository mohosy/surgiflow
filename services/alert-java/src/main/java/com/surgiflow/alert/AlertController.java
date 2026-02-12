package com.surgiflow.alert;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.List;
import java.util.Map;
import java.util.Optional;

@RestController
@RequestMapping("/v1/alerts")
public class AlertController {

    private final AlertStore store;

    public AlertController(AlertStore store) {
        this.store = store;
    }

    @GetMapping("/live")
    public List<AlertRecord> liveAlerts(
            @RequestParam(required = false) String severity,
            @RequestParam(required = false) String status,
            @RequestParam(defaultValue = "100") int limit
    ) {
        int safeLimit = Math.max(1, Math.min(limit, 500));
        return store.list(Optional.ofNullable(severity), Optional.ofNullable(status), safeLimit);
    }

    @PostMapping("/{alertId}/ack")
    public AlertRecord ack(@PathVariable String alertId) {
        return store.ack(alertId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Alert not found"));
    }

    @GetMapping("/stats")
    public Map<String, Object> stats() {
        return store.stats();
    }

    @GetMapping("/healthz")
    @ResponseStatus(HttpStatus.OK)
    public String healthz() {
        return "ok";
    }
}
