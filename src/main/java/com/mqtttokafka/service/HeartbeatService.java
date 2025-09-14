package com.mqtttokafka.service;

import com.mqtttokafka.config.ApplicationConfig;
import com.mqtttokafka.kafka.KafkaProducerPool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

/**
 * Heartbeat Service for sending periodic health status to Kafka
 */
@Service
public class HeartbeatService {
    
    private static final Logger logger = LoggerFactory.getLogger(HeartbeatService.class);
    
    @Autowired
    private ApplicationConfig config;
    
    @Autowired
    private KafkaProducerPool kafkaProducerPool;
    
    @Value("${gateway.service.name:MQTTToKafkaGateway}")
    private String serviceName;
    
    @Value("${gateway.service.ip:localhost}")
    private String ipAddress;
    
    private DateTimeFormatter timestampFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    
    @PostConstruct
    public void initialize() {
        logger.info("Heartbeat Service initialized for service: {} at IP: {}", serviceName, ipAddress);
    }
    
    /**
     * Send heartbeat message to Kafka
     * This method is called by the scheduler based on configuration
     */
    public void sendHeartbeat() {
        try {
            Map<String, Object> heartbeatMessage = createHeartbeatMessage();
            String heartbeatJson = convertToJson(heartbeatMessage);
            
            // Send heartbeat asynchronously
            CompletableFuture<Void> future = kafkaProducerPool.sendAsync(
                config.getHeartbeat().getTopic(),
                heartbeatJson.getBytes(),
                "HeartBeat Msg"
            ).thenAccept(metadata -> {
                logger.debug("Heartbeat sent successfully to topic: {}", config.getHeartbeat().getTopic());
            }).exceptionally(throwable -> {
                logger.error("Error sending heartbeat: {}", throwable.getMessage());
                return null;
            });
            
        } catch (Exception e) {
            logger.error("Error in framing heartbeat message: {}", e.getMessage(), e);
        }
    }
    
    /**
     * Create heartbeat message structure
     */
    private Map<String, Object> createHeartbeatMessage() {
        Map<String, Object> heartbeatMessage = new HashMap<>();
        
        // Copy base heartbeat data from configuration
        Map<String, Object> baseData = config.getHeartbeat().getData();
        if (baseData != null) {
            heartbeatMessage.putAll(baseData);
        }
        
        // Add service-specific information
        heartbeatMessage.put("serviceId", serviceName);
        heartbeatMessage.put("ipAddress", ipAddress);
        heartbeatMessage.put("timestamp", getCurrentTimestamp());
        heartbeatMessage.put("status", "RUNNING");
        heartbeatMessage.put("uptime", getUptime());
        
        return heartbeatMessage;
    }
    
    /**
     * Get current timestamp with IST timezone
     */
    private String getCurrentTimestamp() {
        return LocalDateTime.now().format(timestampFormatter) + config.getIstTime();
    }
    
    /**
     * Get application uptime (simplified implementation)
     */
    private long getUptime() {
        return System.currentTimeMillis() - getStartTime();
    }
    
    private static final long startTime = System.currentTimeMillis();
    
    private long getStartTime() {
        return startTime;
    }
    
    /**
     * Convert object to JSON (simplified implementation)
     * In production, use Jackson ObjectMapper
     */
    private String convertToJson(Map<String, Object> data) {
        StringBuilder json = new StringBuilder("{");
        boolean first = true;
        
        for (Map.Entry<String, Object> entry : data.entrySet()) {
            if (!first) {
                json.append(",");
            }
            json.append("\"").append(entry.getKey()).append("\":");
            
            Object value = entry.getValue();
            if (value instanceof String) {
                json.append("\"").append(value).append("\"");
            } else {
                json.append(value);
            }
            first = false;
        }
        
        json.append("}");
        return json.toString();
    }
    
    /**
     * Scheduled method for sending heartbeat based on configuration
     * This will be called by Spring's scheduler based on the cron expression
     */
    @Scheduled(fixedDelayString = "${gateway.heartbeat.interval:30000}")
    public void scheduledHeartbeat() {
        // Only send heartbeat if the service is configured to do so
        if (config.getHeartbeat() != null && config.getHeartbeat().getTopic() != null) {
            sendHeartbeat();
        }
    }
    
    /**
     * Manual heartbeat trigger for testing
     */
    public CompletableFuture<Void> triggerHeartbeat() {
        return CompletableFuture.runAsync(this::sendHeartbeat);
    }
    
    /**
     * Get heartbeat configuration status
     */
    public String getHeartbeatStatus() {
        if (config.getHeartbeat() == null) {
            return "NOT_CONFIGURED";
        }
        
        return String.format("CONFIGURED - Topic: %s, Interval: %d seconds", 
            config.getHeartbeat().getTopic(),
            config.getHeartbeat().getTriggerAt());
    }
}
