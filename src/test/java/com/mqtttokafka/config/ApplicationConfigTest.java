package com.mqtttokafka.config;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for ApplicationConfig
 */
class ApplicationConfigTest {

    private ApplicationConfig config;

    @BeforeEach
    void setUp() {
        config = new ApplicationConfig();
    }

    @Test
    void testApplicationConfigCreation() {
        assertNotNull(config);
    }

    @Test
    void testIstTimeGetterAndSetter() {
        String testIstTime = "+05:30";
        config.setIstTime(testIstTime);
        assertEquals(testIstTime, config.getIstTime());
    }

    @Test
    void testMqttConfigGetterAndSetter() {
        ApplicationConfig.MqttConfig mqttConfig = new ApplicationConfig.MqttConfig();
        mqttConfig.setHost("localhost");
        mqttConfig.setPort(1883);
        mqttConfig.setTopic("test/topic");
        mqttConfig.setClientId("test-client");

        config.setMqtt(mqttConfig);

        assertNotNull(config.getMqtt());
        assertEquals("localhost", config.getMqtt().getHost());
        assertEquals(1883, config.getMqtt().getPort());
        assertEquals("test/topic", config.getMqtt().getTopic());
        assertEquals("test-client", config.getMqtt().getClientId());
    }

    @Test
    void testKafkaConfigGetterAndSetter() {
        ApplicationConfig.KafkaConfig kafkaConfig = new ApplicationConfig.KafkaConfig();
        kafkaConfig.setServer("localhost:9092");
        kafkaConfig.setClientId("kafka-client");
        kafkaConfig.setTopic("test-topic");
        kafkaConfig.setNumberOfProducers(3);

        config.setKafkaPublish(kafkaConfig);

        assertNotNull(config.getKafkaPublish());
        assertEquals("localhost:9092", config.getKafkaPublish().getServer());
        assertEquals("kafka-client", config.getKafkaPublish().getClientId());
        assertEquals("test-topic", config.getKafkaPublish().getTopic());
        assertEquals(3, config.getKafkaPublish().getNumberOfProducers());
    }

    @Test
    void testErrorConfigGetterAndSetter() {
        ApplicationConfig.ErrorConfig errorConfig = new ApplicationConfig.ErrorConfig();
        errorConfig.setTopic("error-topic");

        ApplicationConfig.ErrorConfig.ErrorData errorData = new ApplicationConfig.ErrorConfig.ErrorData();
        errorData.setId("test-id");
        errorData.setCode("70001");
        errorData.setPacketType("ERROR");
        errorConfig.setData(errorData);

        config.setError(errorConfig);

        assertNotNull(config.getError());
        assertEquals("error-topic", config.getError().getTopic());
        assertNotNull(config.getError().getData());
        assertEquals("test-id", config.getError().getData().getId());
        assertEquals("70001", config.getError().getData().getCode());
        assertEquals("ERROR", config.getError().getData().getPacketType());
    }

    @Test
    void testHeartbeatConfigGetterAndSetter() {
        ApplicationConfig.HeartbeatConfig heartbeatConfig = new ApplicationConfig.HeartbeatConfig();
        heartbeatConfig.setTopic("heartbeat-topic");
        heartbeatConfig.setCronTrigger("second");
        heartbeatConfig.setTriggerAt(30);

        config.setHeartbeat(heartbeatConfig);

        assertNotNull(config.getHeartbeat());
        assertEquals("heartbeat-topic", config.getHeartbeat().getTopic());
        assertEquals("second", config.getHeartbeat().getCronTrigger());
        assertEquals(30, config.getHeartbeat().getTriggerAt());
    }

    @Test
    void testMqttConfigDefaultValues() {
        ApplicationConfig.MqttConfig mqttConfig = new ApplicationConfig.MqttConfig();
        
        // Test default values
        assertNull(mqttConfig.getHost());
        assertEquals(0, mqttConfig.getPort());
        assertNull(mqttConfig.getTopic());
        assertNull(mqttConfig.getClientId());
    }

    @Test
    void testKafkaConfigDefaultValues() {
        ApplicationConfig.KafkaConfig kafkaConfig = new ApplicationConfig.KafkaConfig();
        
        // Test default values
        assertNull(kafkaConfig.getServer());
        assertNull(kafkaConfig.getClientId());
        assertNull(kafkaConfig.getTopic());
        assertEquals(3, kafkaConfig.getNumberOfProducers()); // Default value from constructor
    }

    @Test
    void testErrorDataGettersAndSetters() {
        ApplicationConfig.ErrorConfig.ErrorData errorData = new ApplicationConfig.ErrorConfig.ErrorData();
        
        errorData.setId("device-001");
        errorData.setRtu("rtu-001");
        errorData.setCode("70001");
        errorData.setDt("2023-01-01 12:00:00");
        errorData.setReceivedDt("2023-01-01 12:00:01");
        errorData.setTransmissionDt("2023-01-01 12:00:02");
        errorData.setPacketType("ERROR");
        errorData.setPacketId("packet-001");
        errorData.setCategoryId("cat-001");

        assertEquals("device-001", errorData.getId());
        assertEquals("rtu-001", errorData.getRtu());
        assertEquals("70001", errorData.getCode());
        assertEquals("2023-01-01 12:00:00", errorData.getDt());
        assertEquals("2023-01-01 12:00:01", errorData.getReceivedDt());
        assertEquals("2023-01-01 12:00:02", errorData.getTransmissionDt());
        assertEquals("ERROR", errorData.getPacketType());
        assertEquals("packet-001", errorData.getPacketId());
        assertEquals("cat-001", errorData.getCategoryId());
    }
}
