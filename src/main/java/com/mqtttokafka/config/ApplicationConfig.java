package com.mqtttokafka.config;

import com.fasterxml.jackson.annotation.JsonProperty;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;

/**
 * Configuration class for MQTT to Kafka Gateway application
 * Maps configuration properties from application.properties
 */
@Component
@ConfigurationProperties(prefix = "gateway")
public class ApplicationConfig {

    @JsonProperty("istTime")
    private String istTime;

    private MqttConfig mqtt;
    private KafkaConfig kafkaPublish;
    private ErrorConfig error;
    private HeartbeatConfig heartbeat;

    // Getters and Setters
    public String getIstTime() {
        return istTime;
    }

    public void setIstTime(String istTime) {
        this.istTime = istTime;
    }

    public MqttConfig getMqtt() {
        return mqtt;
    }

    public void setMqtt(MqttConfig mqtt) {
        this.mqtt = mqtt;
    }

    public KafkaConfig getKafkaPublish() {
        return kafkaPublish;
    }

    public void setKafkaPublish(KafkaConfig kafkaPublish) {
        this.kafkaPublish = kafkaPublish;
    }

    public ErrorConfig getError() {
        return error;
    }

    public void setError(ErrorConfig error) {
        this.error = error;
    }

    public HeartbeatConfig getHeartbeat() {
        return heartbeat;
    }

    public void setHeartbeat(HeartbeatConfig heartbeat) {
        this.heartbeat = heartbeat;
    }

    /**
     * MQTT Configuration
     */
    public static class MqttConfig {
        @JsonProperty("mqtt_host")
        private String host;
        @JsonProperty("mqtt_port")
        private int port;
        @JsonProperty("mqtt_topic")
        private String topic;
        @JsonProperty("mqtt_client_id")
        private String clientId;

        public String getHost() {
            return host;
        }

        public void setHost(String host) {
            this.host = host;
        }

        public int getPort() {
            return port;
        }

        public void setPort(int port) {
            this.port = port;
        }

        public String getTopic() {
            return topic;
        }

        public void setTopic(String topic) {
            this.topic = topic;
        }

        public String getClientId() {
            return clientId;
        }

        public void setClientId(String clientId) {
            this.clientId = clientId;
        }
    }

    /**
     * Kafka Configuration
     */
    public static class KafkaConfig {
        @JsonProperty("kafka_server")
        private String server;
        @JsonProperty("kafka_client_id")
        private String clientId;
        @JsonProperty("kafka_topic")
        private String topic;
        @JsonProperty("no_of_producers")
        private int numberOfProducers = 3;

        public String getServer() {
            return server;
        }

        public void setServer(String server) {
            this.server = server;
        }

        public String getClientId() {
            return clientId;
        }

        public void setClientId(String clientId) {
            this.clientId = clientId;
        }

        public String getTopic() {
            return topic;
        }

        public void setTopic(String topic) {
            this.topic = topic;
        }

        public int getNumberOfProducers() {
            return numberOfProducers;
        }

        public void setNumberOfProducers(int numberOfProducers) {
            this.numberOfProducers = numberOfProducers;
        }
    }

    /**
     * Error Configuration
     */
    public static class ErrorConfig {
        private String topic;
        private ErrorData data;

        public String getTopic() {
            return topic;
        }

        public void setTopic(String topic) {
            this.topic = topic;
        }

        public ErrorData getData() {
            return data;
        }

        public void setData(ErrorData data) {
            this.data = data;
        }

        public static class ErrorData {
            private String id;
            private String rtu;
            private String code;
            private String dt;
            private String receivedDt;
            private String transmissionDt;
            private String packetType;
            private String packetId;
            private String categoryId;
            private List<Map<String, Object>> trg;

            // Getters and Setters
            public String getId() { return id; }
            public void setId(String id) { this.id = id; }
            public String getRtu() { return rtu; }
            public void setRtu(String rtu) { this.rtu = rtu; }
            public String getCode() { return code; }
            public void setCode(String code) { this.code = code; }
            public String getDt() { return dt; }
            public void setDt(String dt) { this.dt = dt; }
            public String getReceivedDt() { return receivedDt; }
            public void setReceivedDt(String receivedDt) { this.receivedDt = receivedDt; }
            public String getTransmissionDt() { return transmissionDt; }
            public void setTransmissionDt(String transmissionDt) { this.transmissionDt = transmissionDt; }
            public String getPacketType() { return packetType; }
            public void setPacketType(String packetType) { this.packetType = packetType; }
            public String getPacketId() { return packetId; }
            public void setPacketId(String packetId) { this.packetId = packetId; }
            public String getCategoryId() { return categoryId; }
            public void setCategoryId(String categoryId) { this.categoryId = categoryId; }
            public List<Map<String, Object>> getTrg() { return trg; }
            public void setTrg(List<Map<String, Object>> trg) { this.trg = trg; }
        }
    }

    /**
     * Heartbeat Configuration
     */
    public static class HeartbeatConfig {
        private String topic;
        private Map<String, Object> data;
        @JsonProperty("cron_trigger")
        private String cronTrigger;
        @JsonProperty("trigger_at")
        private int triggerAt;

        public String getTopic() {
            return topic;
        }

        public void setTopic(String topic) {
            this.topic = topic;
        }

        public Map<String, Object> getData() {
            return data;
        }

        public void setData(Map<String, Object> data) {
            this.data = data;
        }

        public String getCronTrigger() {
            return cronTrigger;
        }

        public void setCronTrigger(String cronTrigger) {
            this.cronTrigger = cronTrigger;
        }

        public int getTriggerAt() {
            return triggerAt;
        }

        public void setTriggerAt(int triggerAt) {
            this.triggerAt = triggerAt;
        }
    }
}
