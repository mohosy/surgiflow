package com.surgiflow.flink;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.time.Instant;
import java.util.Locale;
import java.util.UUID;

public class TelemetryJob {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final OutputTag<String> DLQ_TAG = new OutputTag<>("dlq-events", TypeInformation.of(String.class));

    public static void main(String[] args) throws Exception {
        ParameterTool params = ParameterTool.fromArgs(args);
        String kafkaBootstrapServers = params.get("kafkaBootstrapServers", "redpanda:9092");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(10000);

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(kafkaBootstrapServers)
                .setTopics("robot.telemetry.raw.v1")
                .setGroupId("flink-telemetry-job")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<String> raw = env.fromSource(source, WatermarkStrategy.noWatermarks(), "raw-source");

        SingleOutputStreamOperator<String> enriched = raw.process(new ProcessFunction<String, String>() {
            @Override
            public void processElement(String payload, Context ctx, Collector<String> out) {
                try {
                    out.collect(enrichEvent(payload));
                } catch (Exception ex) {
                    try {
                        ctx.output(DLQ_TAG, createDlqRecord(payload, ex.getMessage()));
                    } catch (Exception ignored) {
                        // Intentionally drop unrecoverable payload handling errors.
                    }
                }
            }
        }).name("validate-and-enrich");

        KafkaSink<String> enrichedSink = KafkaSink.<String>builder()
                .setBootstrapServers(kafkaBootstrapServers)
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic("robot.telemetry.enriched.v1")
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .build();

        enriched.sinkTo(enrichedSink).name("enriched-sink");

        DataStream<String> alerts = enriched.process(new ProcessFunction<String, String>() {
            @Override
            public void processElement(String value, Context ctx, Collector<String> out) throws Exception {
                JsonNode node = MAPPER.readTree(value);
                double anomalyScore = node.path("anomaly_score").asDouble(0.0);
                String severity = node.path("severity").asText("LOW");
                if (anomalyScore >= 0.75 && ("HIGH".equals(severity) || "CRITICAL".equals(severity))) {
                    out.collect(createAlertRecord(node));
                }
            }
        }).name("alerts-process");

        KafkaSink<String> alertsSink = KafkaSink.<String>builder()
                .setBootstrapServers(kafkaBootstrapServers)
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic("alerts.v1")
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .build();

        alerts.sinkTo(alertsSink).name("alerts-sink");

        DataStream<String> dlq = enriched.getSideOutput(DLQ_TAG);
        KafkaSink<String> dlqSink = KafkaSink.<String>builder()
                .setBootstrapServers(kafkaBootstrapServers)
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic("robot.telemetry.dlq.v1")
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .build();
        dlq.sinkTo(dlqSink).name("dlq-sink");

        env.execute("SurgiFlow Telemetry Job");
    }

    static String enrichEvent(String payload) throws Exception {
        JsonNode node = MAPPER.readTree(payload);
        String metricName = node.path("metric_name").asText();
        double metricValue = node.path("metric_value").asDouble(0.0);

        Score score = score(metricName, metricValue);
        ObjectNode enriched = (ObjectNode) node.deepCopy();

        Instant now = Instant.now();
        Instant eventTs = Instant.parse(node.path("event_ts").asText());
        long eventAgeMs = Math.max(0L, now.toEpochMilli() - eventTs.toEpochMilli());

        String anomalyBand = score.value() >= 0.9 ? "SEVERE" : (score.value() >= 0.75 ? "ELEVATED" : "NORMAL");

        enriched.put("anomaly_score", score.value());
        enriched.put("severity", score.severity());
        enriched.put("reason", score.reason());
        enriched.put("pipeline_ts", now.toString());
        enriched.put("event_age_ms", eventAgeMs);
        enriched.put("lag_bucket", lagBucket(eventAgeMs));
        enriched.put("anomaly_band", anomalyBand);
        enriched.put("dedupe_key", dedupeKey(node, score));
        return MAPPER.writeValueAsString(enriched);
    }

    static String createAlertRecord(JsonNode node) throws Exception {
        String siteId = node.path("site_id").asText();
        String procedureId = node.path("procedure_id").asText();
        String severity = node.path("severity").asText();
        String reason = node.path("reason").asText("Anomaly detected");

        ObjectNode alert = MAPPER.createObjectNode();
        alert.put("alert_id", UUID.randomUUID().toString());
        alert.put("site_id", siteId);
        alert.put("procedure_id", procedureId);
        alert.put("severity", severity);
        alert.put("message", reason);
        alert.put("status", "OPEN");
        alert.put("created_ts", Instant.now().toString());
        alert.put("anomaly_score", node.path("anomaly_score").asDouble(0.0));
        alert.put("metric_name", node.path("metric_name").asText("unknown"));
        alert.put("metric_value", node.path("metric_value").asDouble(0.0));
        alert.put("fingerprint", String.format(Locale.ROOT, "%s|%s|%s|%s", siteId, procedureId, severity, reason).toLowerCase(Locale.ROOT));
        alert.put("occurrences", 1);
        return MAPPER.writeValueAsString(alert);
    }

    static String createDlqRecord(String rawPayload, String error) throws Exception {
        ObjectNode dlq = MAPPER.createObjectNode();
        dlq.put("dlq_id", UUID.randomUUID().toString());
        dlq.put("source_topic", "robot.telemetry.raw.v1");
        dlq.put("error", error == null ? "unknown error" : error);
        dlq.put("raw_payload", rawPayload);
        dlq.put("created_ts", Instant.now().toString());
        return MAPPER.writeValueAsString(dlq);
    }

    static String lagBucket(long eventAgeMs) {
        if (eventAgeMs < 2500) {
            return "LOW";
        }
        if (eventAgeMs < 10000) {
            return "MEDIUM";
        }
        return "HIGH";
    }

    static String dedupeKey(JsonNode node, Score score) {
        String site = node.path("site_id").asText();
        String procedure = node.path("procedure_id").asText();
        String metric = node.path("metric_name").asText();
        String severity = score.severity();
        return String.format(Locale.ROOT, "%s|%s|%s|%s", site, procedure, metric, severity).toLowerCase(Locale.ROOT);
    }

    static Score score(String metricName, double metricValue) {
        double score = 0.0;
        String reason = "Within expected range";

        switch (metricName) {
            case "pressure" -> {
                if (metricValue > 80.0) {
                    score = metricValue >= 120.0 ? 1.0 : Math.min(1.0, 0.5 + (metricValue - 80.0) / 40.0 * 0.5);
                    reason = "Pressure spike detected";
                }
            }
            case "temperature" -> {
                if (metricValue > 39.5) {
                    score = metricValue >= 45.0 ? 1.0 : Math.min(1.0, 0.5 + (metricValue - 39.5) / 5.5 * 0.5);
                    reason = "Temperature above expected range";
                }
            }
            case "latency_ms" -> {
                if (metricValue > 260.0) {
                    score = metricValue >= 600.0 ? 1.0 : Math.min(1.0, 0.5 + (metricValue - 260.0) / 340.0 * 0.5);
                    reason = "Control-path latency elevated";
                }
            }
            case "vibration" -> {
                if (metricValue > 7.0) {
                    score = metricValue >= 15.0 ? 1.0 : Math.min(1.0, 0.5 + (metricValue - 7.0) / 8.0 * 0.5);
                    reason = "Instrument vibration elevated";
                }
            }
            default -> {
                score = 0.0;
                reason = "Unknown metric";
            }
        }

        String severity;
        if (score >= 0.9) {
            severity = "CRITICAL";
        } else if (score >= 0.75) {
            severity = "HIGH";
        } else if (score >= 0.5) {
            severity = "MEDIUM";
        } else {
            severity = "LOW";
        }

        return new Score(Math.round(score * 1000.0) / 1000.0, severity, reason);
    }

    record Score(double value, String severity, String reason) {}
}
