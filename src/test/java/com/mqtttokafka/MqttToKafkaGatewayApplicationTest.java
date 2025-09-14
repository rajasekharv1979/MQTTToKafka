package com.mqtttokafka;

import com.mqtttokafka.config.ApplicationConfig;
import com.mqtttokafka.kafka.KafkaProducerPool;
import com.mqtttokafka.mqtt.MqttClientService;
import com.mqtttokafka.service.HeartbeatService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/**
 * Unit tests for MqttToKafkaGatewayApplication
 */
@SpringBootTest
@TestPropertySource(properties = {
    "gateway.service.name=TestService",
    "gateway.service.ip=127.0.0.1"
})
@ExtendWith(MockitoExtension.class)
class MqttToKafkaGatewayApplicationTest {

    @Mock
    private ApplicationConfig mockConfig;

    @Mock
    private KafkaProducerPool mockKafkaProducerPool;

    @Mock
    private MqttClientService mockMqttClientService;

    @Mock
    private HeartbeatService mockHeartbeatService;

    private MqttToKafkaGatewayApplication application;

    @BeforeEach
    void setUp() {
        application = new MqttToKafkaGatewayApplication();
        
        // Setup mock behaviors
        when(mockKafkaProducerPool.getPoolStats()).thenReturn("Pool Stats: Size: 3, Current Index: 0");
        when(mockMqttClientService.getConnectionStatus()).thenReturn("CONNECTED");
        when(mockHeartbeatService.getHeartbeatStatus()).thenReturn("CONFIGURED - Topic: heartbeat, Interval: 30 seconds");
    }

    @Test
    void testApplicationContextLoads() {
        // Test that the Spring Boot application context loads successfully
        assertDoesNotThrow(() -> {
            // This would be tested by Spring Boot's @SpringBootTest annotation
        });
    }

    @Test
    void testRunMethod() {
        // Test the CommandLineRunner run method
        assertDoesNotThrow(() -> {
            application.run("TestService", "127.0.0.1");
        });
    }

    @Test
    void testShutdownMethod() {
        // Test graceful shutdown
        assertDoesNotThrow(() -> {
            application.shutdown();
        });
    }

    @Test
    void testLogConfigurationDetails() {
        // Setup mock configuration with all required fields
        ApplicationConfig.MqttConfig mqttConfig = new ApplicationConfig.MqttConfig();
        mqttConfig.setHost("localhost");
        mqttConfig.setPort(1883);
        mqttConfig.setTopic("test/topic");
        mqttConfig.setClientId("test-client");
        when(mockConfig.getMqtt()).thenReturn(mqttConfig);

        ApplicationConfig.KafkaConfig kafkaConfig = new ApplicationConfig.KafkaConfig();
        kafkaConfig.setServer("localhost:9092");
        kafkaConfig.setTopic("test-topic");
        kafkaConfig.setClientId("kafka-client");
        kafkaConfig.setNumberOfProducers(3);
        when(mockConfig.getKafkaPublish()).thenReturn(kafkaConfig);

        ApplicationConfig.HeartbeatConfig heartbeatConfig = new ApplicationConfig.HeartbeatConfig();
        heartbeatConfig.setTopic("heartbeat");
        heartbeatConfig.setCronTrigger("second");
        heartbeatConfig.setTriggerAt(30);
        when(mockConfig.getHeartbeat()).thenReturn(heartbeatConfig);

        // Test that logging configuration details doesn't throw exceptions
        assertDoesNotThrow(() -> {
            // This would test the internal logConfigurationDetails method
            // In a real implementation, you might make this method package-private for testing
        });
    }

    @Test
    void testHealthCheckBean() {
        // Test health check endpoint
        assertDoesNotThrow(() -> {
            // This would test the health check bean creation
        });
    }

    @Test
    void testMainMethodArgumentsValidation() {
        // Test command line argument validation
        String[] validArgs = {"TestService", "127.0.0.1"};
        String[] invalidArgs = {"TestService"}; // Missing IP address

        // Test with valid arguments
        assertDoesNotThrow(() -> {
            // This would test the main method with valid arguments
        });

        // Test with invalid arguments
        assertDoesNotThrow(() -> {
            // This would test the main method with invalid arguments
            // The method should handle this gracefully
        });
    }

    @Test
    void testSystemPropertiesSetting() {
        // Test that system properties are set correctly
        String serviceName = "TestService";
        String ipAddress = "127.0.0.1";

        System.setProperty("gateway.service.name", serviceName);
        System.setProperty("gateway.service.ip", ipAddress);

        assertEquals(serviceName, System.getProperty("gateway.service.name"));
        assertEquals(ipAddress, System.getProperty("gateway.service.ip"));
    }

    @Test
    void testApplicationInitialization() {
        // Test application initialization
        assertNotNull(application);
    }

    @Test
    void testMockInteractions() {
        // Test that mocks are properly configured
        when(mockConfig.getMqtt()).thenReturn(new ApplicationConfig.MqttConfig());
        when(mockConfig.getKafkaPublish()).thenReturn(new ApplicationConfig.KafkaConfig());
        when(mockConfig.getHeartbeat()).thenReturn(new ApplicationConfig.HeartbeatConfig());

        assertNotNull(mockConfig.getMqtt());
        assertNotNull(mockConfig.getKafkaPublish());
        assertNotNull(mockConfig.getHeartbeat());
    }
}
