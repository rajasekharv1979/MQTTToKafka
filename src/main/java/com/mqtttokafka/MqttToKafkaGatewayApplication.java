package com.mqtttokafka;

import com.mqtttokafka.config.ApplicationConfig;
import com.mqtttokafka.kafka.KafkaProducerPool;
import com.mqtttokafka.mqtt.MqttClientService;
import com.mqtttokafka.service.HeartbeatService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.scheduling.annotation.EnableScheduling;

import javax.annotation.PreDestroy;

/**
 * Main Spring Boot Application for MQTT to Kafka Gateway
 * High-performance message gateway with connection pooling and async processing
 */
@SpringBootApplication
@EnableScheduling
public class MqttToKafkaGatewayApplication implements CommandLineRunner {
    
    private static final Logger logger = LoggerFactory.getLogger(MqttToKafkaGatewayApplication.class);
    
    @Autowired
    private ApplicationConfig config;
    
    @Autowired
    private KafkaProducerPool kafkaProducerPool;
    
    @Autowired
    private MqttClientService mqttClientService;
    
    @Autowired
    private HeartbeatService heartbeatService;
    
    public static void main(String[] args) {
        // Validate command line arguments
        if (args.length < 2) {
            logger.error("Incorrect Parameters! Usage: java -jar mqtt-to-kafka-gateway.jar <service_name> <ip_address>");
            System.exit(1);
        }
        
        // Set system properties for service name and IP
        System.setProperty("gateway.service.name", args[0]);
        System.setProperty("gateway.service.ip", args[1]);
        
        logger.info("Starting MQTT to Kafka Gateway Application...");
        logger.info("Service Name: {}", args[0]);
        logger.info("IP Address: {}", args[1]);
        
        SpringApplication.run(MqttToKafkaGatewayApplication.class, args);
    }
    
    @Override
    public void run(String... args) throws Exception {
        logger.info("MQTT to Kafka Gateway Application started successfully!");
        logger.info("Configuration loaded: {}", config != null ? "SUCCESS" : "FAILED");
        logger.info("Kafka Producer Pool: {}", kafkaProducerPool.getPoolStats());
        logger.info("MQTT Connection Status: {}", mqttClientService.getConnectionStatus());
        logger.info("Heartbeat Status: {}", heartbeatService.getHeartbeatStatus());
        
        // Log configuration details
        logConfigurationDetails();
        
        // Keep the application running
        Runtime.getRuntime().addShutdownHook(new Thread(this::shutdown));
    }
    
    /**
     * Log configuration details for debugging
     */
    private void logConfigurationDetails() {
        try {
            if (config.getMqtt() != null) {
                logger.info("MQTT Config - Host: {}, Port: {}, Topic: {}, ClientId: {}", 
                    config.getMqtt().getHost(),
                    config.getMqtt().getPort(),
                    config.getMqtt().getTopic(),
                    config.getMqtt().getClientId());
            }
            
            if (config.getKafkaPublish() != null) {
                logger.info("Kafka Config - Server: {}, Topic: {}, ClientId: {}, Producers: {}", 
                    config.getKafkaPublish().getServer(),
                    config.getKafkaPublish().getTopic(),
                    config.getKafkaPublish().getClientId(),
                    config.getKafkaPublish().getNumberOfProducers());
            }
            
            if (config.getHeartbeat() != null) {
                logger.info("Heartbeat Config - Topic: {}, Trigger: {}, Interval: {}", 
                    config.getHeartbeat().getTopic(),
                    config.getHeartbeat().getCronTrigger(),
                    config.getHeartbeat().getTriggerAt());
            }
            
        } catch (Exception e) {
            logger.error("Error logging configuration details: {}", e.getMessage());
        }
    }
    
    /**
     * Graceful shutdown
     */
    @PreDestroy
    public void shutdown() {
        logger.info("Shutting down MQTT to Kafka Gateway Application...");
        
        try {
            // Close Kafka producer pool
            if (kafkaProducerPool != null) {
                kafkaProducerPool.close();
            }
            
            // MQTT client cleanup is handled by @PreDestroy in MqttClientService
            
            logger.info("Application shutdown completed successfully");
            
        } catch (Exception e) {
            logger.error("Error during application shutdown: {}", e.getMessage(), e);
        }
    }
    
    /**
     * Health check endpoint (can be used for monitoring)
     */
    @Bean
    public String healthCheck() {
        return "MQTT to Kafka Gateway is running";
    }
}
