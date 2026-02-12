package com.surgiflow.alert;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class AlertConsumer {
    private static final Logger log = LoggerFactory.getLogger(AlertConsumer.class);

    private final AlertStore store;
    private final ObjectMapper mapper;

    public AlertConsumer(AlertStore store) {
        this.store = store;
        this.mapper = new ObjectMapper();
        this.mapper.findAndRegisterModules();
        this.mapper.setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
    }

    @KafkaListener(topics = "alerts.v1")
    public void consume(String payload) {
        try {
            AlertRecord record = mapper.readValue(payload, AlertRecord.class);
            store.upsert(record);
        } catch (Exception ex) {
            log.warn("Failed to parse alert payload", ex);
        }
    }
}
